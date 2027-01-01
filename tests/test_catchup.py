import uuid

import pytest
import sqlalchemy

from lake import catchup
from tests.conftest import TEST_URI


@pytest.fixture
def engine():
    e = sqlalchemy.create_engine(TEST_URI)
    yield e
    e.dispose()


@pytest.fixture
def mirror(engine):
    m = catchup.Mirror(engine, "catchup_" + uuid.uuid4().hex[:10])
    m.create()
    yield m
    m.drop()


def seed(t, n=40):
    catchup.insert(t, [(f"c{i:03d}", "basic", 100 + i) for i in range(n)])


def test_changes_follow_inserts_updates_and_deletes(cat, mirror):
    t = catchup.create_source(cat)
    seed(t)
    assert catchup.sync(mirror, t).method == "incremental"
    catchup.update(t, [("c001", "pro", 900)])
    catchup.delete(t, ["c002", "c003"])
    catchup.insert(t, [("c100", "basic", 5)])
    s = catchup.sync(mirror, t)
    assert (s.method, s.snapshots_read) == ("incremental", 4)  # the update is two snapshots
    assert mirror.read() == catchup.state(t)


def test_a_rewrite_that_keeps_rows_is_not_a_change(cat):
    t = catchup.create_source(cat)
    seed(t)
    before = t.current_snapshot().snapshot_id
    catchup.delete(t, ["c005"])  # rewrites the file; 39 rows survive it
    ch = catchup.changes_since(t, before)
    assert ch.upserts == {} and ch.deletes == {"c005"}


def test_an_expired_checkpoint_is_refused_not_skipped(cat, mirror):
    t = catchup.create_source(cat)
    seed(t)
    catchup.sync(mirror, t)
    catchup.delete(t, ["c007"])
    catchup.insert(t, [("c200", "pro", 1)])
    keep = catchup.insert(t, [("c201", "pro", 2)])
    assert catchup.expire_before(t, keep) >= 3
    with pytest.raises(catchup.HistoryExpired):
        catchup.changes_since(t, mirror.checkpoint()[0])


def test_the_naive_restart_loses_the_deletion_and_the_insert(cat, mirror):
    t = catchup.create_source(cat)
    seed(t)
    catchup.sync_naive(mirror, t)
    catchup.delete(t, ["c007"])
    catchup.insert(t, [("c200", "pro", 1)])
    keep = catchup.insert(t, [("c201", "pro", 2)])
    catchup.expire_before(t, keep)
    s = catchup.sync_naive(mirror, t)
    assert s.method == "restart from oldest"
    diff = catchup.compare(mirror.read(), catchup.state(t))
    assert diff == {"missing": ["c200"], "resurrected": ["c007"], "wrong_value": []}


def test_reconciliation_is_exact_with_changes_arriving_meanwhile(cat, mirror):
    t = catchup.create_source(cat)
    seed(t)
    catchup.sync(mirror, t)
    catchup.delete(t, ["c007"])
    catchup.insert(t, [("c200", "pro", 1)])
    keep = catchup.insert(t, [("c201", "pro", 2)])
    catchup.expire_before(t, keep)

    def meanwhile(_pinned):
        catchup.insert(t, [("c300", "basic", 3)])
        catchup.delete(t, ["c010"])

    s = catchup.sync(mirror, t, on_break=meanwhile)
    assert s.method == "full reconciliation" and s.snapshots_read == 2
    assert catchup.compare(mirror.read(), catchup.state(t)) == {"missing": [], "resurrected": [], "wrong_value": []}
    assert mirror.checkpoint()[0] == t.current_snapshot().snapshot_id


def test_a_crash_while_staging_or_swapping_leaves_the_old_copy_whole(cat, mirror):
    t = catchup.create_source(cat)
    seed(t, 250)
    catchup.sync(mirror, t)
    old, old_cp = mirror.read(), mirror.checkpoint()
    catchup.delete(t, ["c007"])
    pinned = t.current_snapshot().snapshot_id
    with pytest.raises(RuntimeError):
        catchup.stage(mirror, t, pinned, "w1", crash_after=100)
    assert mirror.read() == old and mirror.checkpoint() == old_cp
    st = catchup.stage(mirror, t, pinned, "w1")
    with pytest.raises(RuntimeError):
        catchup.publish(mirror, st, crash_before_commit=True)
    assert mirror.read() == old and mirror.checkpoint() == old_cp
    st = catchup.stage(mirror, t, pinned, "w1")
    catchup.publish(mirror, st)
    assert mirror.read() == catchup.state(t)


def test_a_stale_worker_cannot_publish_over_a_newer_watermark(cat, mirror):
    t = catchup.create_source(cat)
    seed(t)
    catchup.sync(mirror, t)
    s1 = t.current_snapshot().snapshot_id
    slow = catchup.stage(mirror, t, s1, "slow")  # pinned before the deletion
    catchup.delete(t, ["c007"])
    s2 = t.current_snapshot().snapshot_id
    fast = catchup.stage(mirror, t, s2, "fast")
    catchup.publish(mirror, fast)
    with pytest.raises(catchup.StaleWatermark):
        catchup.publish(mirror, slow)
    assert "c007" not in mirror.read() and mirror.checkpoint()[0] == s2
