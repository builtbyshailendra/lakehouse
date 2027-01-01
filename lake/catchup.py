"""A reader that comes back after the change history it needs has expired.

A downstream copy (here: a PostgreSQL table, `mirror`) follows an Iceberg
table by reading what each new snapshot added and removed. It keeps one
checkpoint: the last snapshot it applied. Snapshot expiry removes old
snapshots from the table's metadata. If the reader was away longer than the
table keeps history, its checkpoint snapshot is gone, and so are the
snapshots right after it.

The tempting fix, "start again from the oldest snapshot still there", looks
fine: the job runs, nothing errors, the copy is mostly right. But whatever
happened in the expired snapshots is skipped. An insert there is missing
from the copy for good, and a deletion there leaves a row the source no
longer has.

This module does it the careful way:

1. **Notice the break.** The checkpoint snapshot must still be an ancestor
   of the current snapshot. If it isn't, incremental reading is refused.
2. **Reconcile at a known watermark.** Pin one snapshot S, read the whole
   table as of S, and stage it in a new table. Changes keep arriving at the
   source meanwhile; they belong after S.
3. **Publish in one transaction, with a fence.** The staged copy replaces the
   mirror and the checkpoint moves to S in the same PostgreSQL transaction,
   only if S is newer than the stored watermark. Readers see the whole old
   copy or the whole new one. A slower worker that pinned an older S can't
   publish over a newer one.
4. **Catch up** from S with ordinary incremental reads.

Changes are derived from the snapshot's manifest entries: rows in data files
it ADDED minus rows in data files it DELETED. PyIceberg writes deletes and
overwrites copy-on-write, so a row that survives a rewrite appears on both
sides and cancels out.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import In
from pyiceberg.manifest import ManifestEntryStatus
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.snapshots import ancestors_of
from pyiceberg.types import LongType, NestedField, StringType
from sqlalchemy import Engine, text

NAMESPACE = "cdc"
SCHEMA = Schema(
    NestedField(1, "key", StringType(), required=True),
    NestedField(2, "plan", StringType(), required=True),
    NestedField(3, "credit", LongType(), required=True),
)
ARROW = pa.schema([pa.field("key", pa.string(), False), pa.field("plan", pa.string(), False),
                   pa.field("credit", pa.int64(), False)])


class HistoryExpired(Exception):
    """The checkpoint snapshot is no longer in the table's history."""


class StaleWatermark(Exception):
    """Another worker already published a newer watermark."""


# ---------------------------------------------------------------- the source

def create_source(cat: Catalog, name: str = "customers") -> Table:
    cat.create_namespace_if_not_exists(NAMESPACE)
    return cat.create_table(f"{NAMESPACE}.{name}", SCHEMA)


def rows(records: list[tuple[str, str, int]]) -> pa.Table:
    return pa.Table.from_pylist([{"key": k, "plan": p, "credit": c} for k, p, c in records], schema=ARROW)


def insert(t: Table, records: list[tuple[str, str, int]]) -> int:
    t.append(rows(records))
    return t.current_snapshot().snapshot_id


def delete(t: Table, keys: list[str]) -> int:
    t.delete(In("key", keys))
    return t.current_snapshot().snapshot_id


def update(t: Table, records: list[tuple[str, str, int]]) -> int:
    """Replace the rows with these keys in one transaction (PyIceberg commits it as two snapshots: the delete, then the append)."""
    with t.transaction() as tx:
        tx.delete(In("key", [k for k, _, _ in records]))
        tx.append(rows(records))
    t.refresh()
    return t.current_snapshot().snapshot_id


def state(t: Table, snapshot_id: int | None = None) -> dict[str, tuple[str, int]]:
    """The whole table as of a snapshot: key -> (plan, credit)."""
    if snapshot_id is None and t.current_snapshot() is None:
        return {}
    a = t.scan(snapshot_id=snapshot_id).to_arrow()
    return {k: (p, c) for k, p, c in zip(a["key"].to_pylist(), a["plan"].to_pylist(), a["credit"].to_pylist())}


# ---------------------------------------------------------------- changes

@dataclass
class Changes:
    upserts: dict[str, tuple[str, int]] = field(default_factory=dict)
    deletes: set[str] = field(default_factory=set)
    snapshots: list[int] = field(default_factory=list)
    bytes_read: int = 0


def _read(t: Table, path: str) -> pa.Table:
    with t.io.new_input(path).open() as f:
        return pq.read_table(f)


def _delta(t: Table, s, out: Changes) -> None:
    """Fold one snapshot's row changes into `out`."""
    added, removed = [], []
    for m in s.manifests(t.io):
        for e in m.fetch_manifest_entry(t.io, discard_deleted=False):
            if e.snapshot_id != s.snapshot_id:
                continue
            if e.status == ManifestEntryStatus.ADDED:
                added.append(e.data_file)
            elif e.status == ManifestEntryStatus.DELETED:
                removed.append(e.data_file)
    before, after = {}, {}
    for side, files in ((before, removed), (after, added)):
        for df in files:
            out.bytes_read += df.file_size_in_bytes
            a = _read(t, df.file_path)
            for k, p, c in zip(a["key"].to_pylist(), a["plan"].to_pylist(), a["credit"].to_pylist()):
                side[k] = (p, c)
    for k, v in after.items():
        if before.get(k) != v:
            out.upserts[k] = v
            out.deletes.discard(k)
    for k in before.keys() - after.keys():
        out.deletes.add(k)
        out.upserts.pop(k, None)
    out.snapshots.append(s.snapshot_id)


def changes_since(t: Table, checkpoint: int | None, upto: int | None = None) -> Changes:
    """Row changes in the snapshots after `checkpoint` up to `upto` (default:
    current). Refuses, with HistoryExpired, if `checkpoint` is not an
    ancestor of `upto` any more, or, with no checkpoint, if the start of the
    table's history has expired."""
    t.refresh()
    md = t.metadata
    head = md.snapshot_by_id(upto) if upto is not None else t.current_snapshot()
    out = Changes()
    if head is None or head.snapshot_id == checkpoint:
        return out
    chain = []
    for s in ancestors_of(head, md):
        if s.snapshot_id == checkpoint:
            break
        chain.append(s)
    else:
        if checkpoint is not None:
            raise HistoryExpired(f"snapshot {checkpoint} is no longer in the history of snapshot {head.snapshot_id}")
        if chain and chain[-1].parent_snapshot_id is not None:
            raise HistoryExpired(f"the history before snapshot {chain[-1].snapshot_id} has expired")
    for s in reversed(chain):
        _delta(t, s, out)
    return out


def oldest_retained(t: Table) -> int:
    t.refresh()
    return list(ancestors_of(t.current_snapshot(), t.metadata))[-1].snapshot_id


def expire_before(t: Table, snapshot_id: int) -> int:
    """Expire every ancestor older than this snapshot, like a retention window
    that has moved past them. Returns how many were expired."""
    t.refresh()
    older = []
    for s in ancestors_of(t.current_snapshot(), t.metadata):
        if s.sequence_number < t.metadata.snapshot_by_id(snapshot_id).sequence_number:
            older.append(s.snapshot_id)
    if older:
        t.maintenance.expire_snapshots().by_ids(older).commit()
        t.refresh()
    return len(older)


# ---------------------------------------------------------------- the reader

class Mirror:
    """The downstream copy in PostgreSQL, under its own schema."""

    def __init__(self, engine: Engine, schema: str, consumer: str = "billing"):
        self.engine, self.schema, self.consumer = engine, schema, consumer

    def create(self) -> None:
        s = self.schema
        with self.engine.begin() as c:
            c.execute(text(f"CREATE SCHEMA IF NOT EXISTS {s}"))
            c.execute(text(f"CREATE TABLE IF NOT EXISTS {s}.mirror (key text PRIMARY KEY, plan text NOT NULL, credit bigint NOT NULL)"))
            c.execute(text(f"""CREATE TABLE IF NOT EXISTS {s}.checkpoint (
                consumer text PRIMARY KEY, snapshot_id bigint, watermark bigint NOT NULL,
                method text NOT NULL, updated_at timestamptz NOT NULL DEFAULT clock_timestamp())"""))

    def drop(self) -> None:
        with self.engine.begin() as c:
            c.execute(text(f"DROP SCHEMA IF EXISTS {self.schema} CASCADE"))

    def checkpoint(self) -> tuple[int | None, int]:
        with self.engine.connect() as c:
            r = c.execute(text(f"SELECT snapshot_id, watermark FROM {self.schema}.checkpoint WHERE consumer = :c"),
                          {"c": self.consumer}).first()
        return (r[0], r[1]) if r else (None, -1)

    def read(self) -> dict[str, tuple[str, int]]:
        with self.engine.connect() as c:
            return {k: (p, cr) for k, p, cr in c.execute(text(f"SELECT key, plan, credit FROM {self.schema}.mirror"))}

    def apply(self, ch: Changes, t: Table, method: str = "incremental") -> None:
        """Apply changes and move the checkpoint, in one transaction."""
        if not ch.snapshots:
            return
        head = t.metadata.snapshot_by_id(ch.snapshots[-1])
        s = self.schema
        with self.engine.begin() as c:
            if ch.deletes:
                c.execute(text(f"DELETE FROM {s}.mirror WHERE key = ANY(:k)"), {"k": sorted(ch.deletes)})
            if ch.upserts:
                c.execute(text(f"""INSERT INTO {s}.mirror (key, plan, credit) VALUES (:k, :p, :c)
                    ON CONFLICT (key) DO UPDATE SET plan = EXCLUDED.plan, credit = EXCLUDED.credit"""),
                          [{"k": k, "p": p, "c": cr} for k, (p, cr) in sorted(ch.upserts.items())])
            self._move(c, head.snapshot_id, head.sequence_number, method)

    def _move(self, c, snapshot_id: int, watermark: int, method: str) -> None:
        r = c.execute(text(f"""INSERT INTO {self.schema}.checkpoint (consumer, snapshot_id, watermark, method)
            VALUES (:c, :s, :w, :m)
            ON CONFLICT (consumer) DO UPDATE SET snapshot_id = EXCLUDED.snapshot_id, watermark = EXCLUDED.watermark,
                method = EXCLUDED.method, updated_at = clock_timestamp()
            WHERE {self.schema}.checkpoint.watermark < EXCLUDED.watermark"""),
                      {"c": self.consumer, "s": snapshot_id, "w": watermark, "m": method})
        if r.rowcount != 1:
            raise StaleWatermark(f"watermark {watermark} is not newer than the stored one")


@dataclass
class Staged:
    snapshot_id: int
    watermark: int
    table: str
    rows: int
    bytes_read: int


def stage(mirror: Mirror, t: Table, snapshot_id: int, tag: str, crash_after: int | None = None) -> Staged:
    """Read the whole table as of one snapshot into a staging table. Nothing
    readers use is touched. `crash_after` raises after that many rows, for
    the crash test."""
    t.refresh()
    snap = t.metadata.snapshot_by_id(snapshot_id)
    scan = t.scan(snapshot_id=snapshot_id)
    files = list(scan.plan_files())
    a = scan.to_arrow()
    name = f"{mirror.schema}.staged_{tag}"
    with mirror.engine.begin() as c:
        c.execute(text(f"DROP TABLE IF EXISTS {name}"))
        c.execute(text(f"CREATE TABLE {name} (LIKE {mirror.schema}.mirror INCLUDING ALL)"))
    recs = [{"k": k, "p": p, "c": cr} for k, p, cr in zip(a["key"].to_pylist(), a["plan"].to_pylist(), a["credit"].to_pylist())]
    with mirror.engine.begin() as c:
        for i in range(0, len(recs), 100):
            if crash_after is not None and i >= crash_after:
                raise RuntimeError(f"worker died after staging {i} of {len(recs)} rows")
            c.execute(text(f"INSERT INTO {name} (key, plan, credit) VALUES (:k, :p, :c)"), recs[i:i + 100])
    return Staged(snapshot_id, snap.sequence_number, name, len(recs), sum(f.file.file_size_in_bytes for f in files))


def publish(mirror: Mirror, st: Staged, crash_before_commit: bool = False) -> None:
    """Swap the staged copy in and move the checkpoint to its watermark, in
    one transaction, only if that watermark is newer than the stored one."""
    s = mirror.schema
    with mirror.engine.begin() as c:
        c.execute(text(f"LOCK TABLE {s}.checkpoint IN EXCLUSIVE MODE"))
        mirror._move(c, st.snapshot_id, st.watermark, "full reconciliation")
        c.execute(text(f"DROP TABLE {s}.mirror"))
        c.execute(text(f"ALTER TABLE {st.table} RENAME TO mirror"))
        if crash_before_commit:
            raise RuntimeError("worker died after the swap, before the commit")


@dataclass
class Sync:
    method: str                 # incremental, full reconciliation, or restart from oldest
    snapshots_read: int = 0
    bytes_read: int = 0
    seconds: float = 0.0
    watermark_snapshot: int | None = None
    noticed: str = ""


def sync(mirror: Mirror, t: Table, on_break=None) -> Sync:
    """One careful sync: incremental if the history allows, otherwise a full
    reconciliation at a pinned snapshot and an incremental catch-up after it.
    `on_break(pinned)` runs between pinning and publishing (the demo commits
    source changes there)."""
    start = time.perf_counter()
    cp, _ = mirror.checkpoint()
    try:
        ch = changes_since(t, cp)
        mirror.apply(ch, t)
        return Sync("incremental", len(ch.snapshots), ch.bytes_read, time.perf_counter() - start)
    except HistoryExpired as e:
        noticed = str(e)
    pinned = t.current_snapshot().snapshot_id
    if on_break:
        on_break(pinned)
    st = stage(mirror, t, pinned, "reconcile")
    publish(mirror, st)
    ch = changes_since(t, pinned)
    mirror.apply(ch, t)
    return Sync("full reconciliation", len(ch.snapshots), st.bytes_read + ch.bytes_read,
                time.perf_counter() - start, pinned, noticed)


def sync_naive(mirror: Mirror, t: Table) -> Sync:
    """The tempting fix: if the checkpoint is gone, carry on from the oldest
    snapshot still retained, as if it came right after the checkpoint. No
    error, no warning."""
    start = time.perf_counter()
    cp, _ = mirror.checkpoint()
    method = "incremental"
    try:
        ch = changes_since(t, cp)
    except HistoryExpired:
        method = "restart from oldest"
        t.refresh()
        ch = Changes()
        for s in reversed(list(ancestors_of(t.current_snapshot(), t.metadata))):
            _delta(t, s, ch)
    mirror.apply(ch, t, method)
    return Sync(method, len(ch.snapshots), ch.bytes_read, time.perf_counter() - start)


# ---------------------------------------------------------------- comparing

def compare(mirror: dict, source: dict) -> dict:
    """Keys missing, keys resurrected (deleted at the source, still in the
    copy) and keys with a different value."""
    return {
        "missing": sorted(source.keys() - mirror.keys()),
        "resurrected": sorted(mirror.keys() - source.keys()),
        "wrong_value": sorted(k for k in source.keys() & mirror.keys() if source[k] != mirror[k]),
    }
