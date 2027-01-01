"""A reader comes back after the change history it needs has expired (lake/catchup.py).

2,000 customers in an Iceberg table; a billing copy in PostgreSQL follows it
by reading each snapshot's changes. The reader is away while eight changes
land, and retention expires the snapshot it stopped at and the four after
it. Two readers come back from the same checkpoint: the tempting one that
restarts from the oldest snapshot still retained, and the careful one that
notices the break, reconciles at a pinned snapshot and catches up. While
the careful one reconciles, one insert and one deletion land at the source.

Then the controls: a crash while staging, a crash after the swap before the
commit, and a slower worker trying to publish an older watermark.

Runs in its own catalog in the test database (LAKE_TEST_PG_URI), with the
copies in a throwaway schema and a temporary warehouse, and removes all of
them afterwards. Writes results/catchup.txt, results/catchup.json and
docs/catchup-data.js.

    python scripts/catchup.py
"""

import json
import os
import random
import sys
import tempfile
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import sqlalchemy  # noqa: E402
from sqlalchemy import text  # noqa: E402

from lake import catchup  # noqa: E402
from lake.config import catalog  # noqa: E402

TEST_URI = os.environ.get("LAKE_TEST_PG_URI", "postgresql+psycopg2://postgres@127.0.0.1:5433/lakehouse_test")
PLANS = ["basic", "team", "pro"]


def main():
    out, lines = {}, []

    def say(s=""):
        print(s)
        lines.append(s)

    rng = random.Random(20270101)
    name = "catchup" + uuid.uuid4().hex[:8]
    engine = sqlalchemy.create_engine(TEST_URI)
    with tempfile.TemporaryDirectory() as wh:
        cat = catalog(name, uri=TEST_URI, warehouse=wh)
        careful = catchup.Mirror(engine, f"{name}_careful")
        naive = catchup.Mirror(engine, f"{name}_naive")
        try:
            t = catchup.create_source(cat)
            catchup.insert(t, [(f"c{i:04d}", rng.choice(PLANS), rng.randrange(0, 50_000)) for i in range(2000)])
            for m in (careful, naive):
                m.create()
                catchup.sync(m, t)
            checkpoint = careful.checkpoint()[0]
            timeline = [{"snapshot": checkpoint, "what": "2,000 customers loaded; both copies synced here", "checkpoint": True}]

            # Away: eight changes land.
            away = [
                ("update", [("c0042", "pro", 12_000)], "c0042 upgraded to pro"),
                ("delete", ["c0117"], "c0117 closed their account"),
                ("insert", [("c2000", "team", 0)], "c2000 signed up"),
                ("update", [("c0500", "basic", 300)], "c0500 downgraded to basic"),
                ("insert", [("c2001", "basic", 0)], "c2001 signed up"),
                ("delete", ["c0999"], "c0999 closed their account"),
                ("update", [("c0042", "pro", 11_500)], "c0042 used credit"),
                ("insert", [("c2002", "pro", 0)], "c2002 signed up"),
            ]
            ids = []
            for kind, arg, what in away:
                sid = {"insert": catchup.insert, "delete": catchup.delete, "update": catchup.update}[kind](t, arg)
                ids.append(sid)
                timeline.append({"snapshot": sid, "what": what})
            # Retention moves past the checkpoint and the first four changes
            # (the update commits as two snapshots, so count by change).
            first_kept = ids[4]
            expired = catchup.expire_before(t, first_kept)
            t.refresh()
            retained = {s.snapshot_id for s in t.snapshots()}
            for e in timeline:
                e["expired"] = e["snapshot"] not in retained
            say(f"source: {len(catchup.state(t))} customers, {len(t.snapshots())} snapshots retained, {expired} expired (the checkpoint and the first four changes)")
            out["expired_snapshots"] = expired

            # The tempting reader.
            n = catchup.sync_naive(naive, t)
            ndiff = catchup.compare(naive.read(), catchup.state(t))
            say(f"restart from oldest: finished without an error, read {n.snapshots_read} snapshots, {n.bytes_read:,} bytes;"
                f" missing {ndiff['missing']}, resurrected {ndiff['resurrected']}, wrong value {ndiff['wrong_value']}")

            # The careful reader, with an insert and a deletion landing during the reconciliation.
            arrived = []

            def meanwhile(pinned):
                arrived.append(catchup.insert(t, [("c2003", "team", 0)]))
                arrived.append(catchup.delete(t, ["c1500"]))
                timeline.append({"snapshot": arrived[0], "what": "c2003 signed up, during the reconciliation", "expired": False})
                timeline.append({"snapshot": arrived[1], "what": "c1500 closed their account, during the reconciliation", "expired": False})

            start = time.perf_counter()
            c = catchup.sync(careful, t, on_break=meanwhile)
            caught_up = time.perf_counter() - start
            source = catchup.state(t)
            cdiff = catchup.compare(careful.read(), source)
            rebuild = catchup.state(t)  # a clean rebuild reads the current snapshot whole
            full_bytes = sum(f.file.file_size_in_bytes for f in t.scan().plan_files())
            say(f"careful: noticed \"{c.noticed}\"; reconciled at the pinned snapshot, then read {c.snapshots_read} snapshots that landed meanwhile;"
                f" {c.bytes_read:,} bytes; missing {cdiff['missing']}, resurrected {cdiff['resurrected']}, wrong value {cdiff['wrong_value']};"
                f" caught up in {caught_up * 1000:.0f} ms")
            # The naive reader's next run, for the same comparison after the late changes.
            catchup.sync_naive(naive, t)
            ndiff = catchup.compare(naive.read(), source)
            say(f"restart from oldest, after its next run: missing {ndiff['missing']}, resurrected {ndiff['resurrected']}, wrong value {ndiff['wrong_value']}")
            assert careful.read() == rebuild and cdiff == {"missing": [], "resurrected": [], "wrong_value": []}
            assert ndiff["resurrected"] == ["c0117"] and ndiff["missing"] == ["c2000"] and ndiff["wrong_value"] == ["c0500"]
            out["naive"] = {**ndiff, "bytes_read": n.bytes_read, "snapshots_read": n.snapshots_read, "error": None}
            out["careful"] = {**cdiff, "bytes_read": c.bytes_read, "full_table_bytes": full_bytes,
                              "snapshots_after_pin": c.snapshots_read, "ms_to_catch_up": round(caught_up * 1000, 1),
                              "noticed": c.noticed}

            # Controls.
            old, old_cp = careful.read(), careful.checkpoint()
            catchup.delete(t, ["c0001"])
            pinned = t.current_snapshot().snapshot_id
            try:
                catchup.stage(careful, t, pinned, "crash", crash_after=1000)
            except RuntimeError:
                pass
            crash_staging = careful.read() == old and careful.checkpoint() == old_cp
            st = catchup.stage(careful, t, pinned, "crash")
            try:
                catchup.publish(careful, st, crash_before_commit=True)
            except RuntimeError:
                pass
            crash_swap = careful.read() == old and careful.checkpoint() == old_cp
            say(f"control, crash while staging: old copy whole and checkpoint unchanged: {crash_staging}")
            say(f"control, crash after the swap, before the commit: old copy whole and checkpoint unchanged: {crash_swap}")
            slow = catchup.stage(careful, t, pinned, "slow")
            catchup.delete(t, ["c0002"])
            fast = catchup.stage(careful, t, t.current_snapshot().snapshot_id, "fast")
            catchup.publish(careful, fast)
            try:
                catchup.publish(careful, slow)
                stale = "published (wrong)"
            except catchup.StaleWatermark:
                stale = "refused"
            fenced = "c0002" not in careful.read() and careful.read() == catchup.state(t)
            say(f"control, a slower worker publishing an older watermark: {stale}; copy still matches the source: {fenced}")
            assert crash_staging and crash_swap and stale == "refused" and fenced
            out["controls"] = {"crash_while_staging_old_copy_whole": crash_staging,
                               "crash_after_swap_old_copy_whole": crash_swap,
                               "stale_worker": stale, "copy_matches_after_fence": fenced}
            out["timeline"] = [{**e, "snapshot": str(e["snapshot"])} for e in timeline]
        finally:
            for m in (careful, naive):
                m.drop()
            with cat.engine.begin() as conn:
                for tb in ("iceberg_tables", "iceberg_namespace_properties"):
                    conn.execute(text(f"DELETE FROM {tb} WHERE catalog_name = :n"), {"n": name})
            cat.engine.dispose()
            engine.dispose()

    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    with open(os.path.join(ROOT, "results", "catchup.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    with open(os.path.join(ROOT, "results", "catchup.json"), "w") as f:
        json.dump(out, f, indent=2)
        f.write("\n")
    with open(os.path.join(ROOT, "docs", "catchup-data.js"), "w") as f:
        f.write("// Written by scripts/catchup.py. Do not edit.\nwindow.CATCHUP = " + json.dumps(out) + ";\n")


if __name__ == "__main__":
    main()
