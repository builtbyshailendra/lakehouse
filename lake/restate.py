"""Restatements after month-end close: row revisions and per-currency adjustments.

A supplier sends a corrected file after the month's statement was signed off.
The signed-off numbers must stay readable exactly as they were, the corrected
numbers must be readable too, and every unit of difference between them must
lead back to the row that changed and the file revision that changed it.

Four Iceberg tables in the `ledger` namespace:

    lines        the current state: one row per line, money in integer minor units
    revisions    every version of every line, append-only
    adjustments  new minus old, per line and per currency, for every change
    quarantine   rows refused, with the reason

Month-end close is a tag on `lines` (`close-2026-11`), as in step 3: time
travel to the tag gives the signed-off statement, unchanged.

How a file is applied, row by row:
    same content as the current version (reordered, repeated)  nothing
    new content, higher source revision                        new revision + adjustment
    new content, same or older source revision                 quarantine
    one line twice in one file with different content          quarantine
    more decimals than the currency has                        quarantine

Currencies are never added together: totals and adjustments are keyed by
currency, and a line that changes currency gets two adjustments, one taking
the old amount out in the old currency and one putting the new amount in.

The four tables are separate commits. `lines` is written last and the other
three skip rows they already hold, so a run that stopped halfway is finished
by running the same file again.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import IntegerType, LongType, NestedField, StringType

NAMESPACE = "ledger"
BATCH = "restate.batch-id"

# ISO 4217 minor units: how many decimals an amount in this currency may have.
MINOR_UNITS = {"USD": 2, "EUR": 2, "INR": 2, "GBP": 2, "JPY": 0}

LINES = Schema(
    NestedField(1, "line_id", StringType(), required=True),
    NestedField(2, "period", StringType(), required=True),  # 2026-11
    NestedField(3, "team", StringType(), required=True),
    NestedField(4, "currency", StringType(), required=True),
    NestedField(5, "amount_minor", LongType(), required=True),
    NestedField(6, "source_file", StringType(), required=True),
    NestedField(7, "source_revision", IntegerType(), required=True),
    NestedField(8, "row_sha", StringType(), required=True),
    identifier_field_ids=[1],
)
REVISIONS = Schema(
    NestedField(1, "line_id", StringType(), required=True),
    NestedField(2, "line_revision", IntegerType(), required=True),  # 1, 2, ... per line
    NestedField(3, "period", StringType(), required=True),
    NestedField(4, "team", StringType(), required=True),
    NestedField(5, "currency", StringType(), required=True),
    NestedField(6, "amount_minor", LongType(), required=True),
    NestedField(7, "source_file", StringType(), required=True),
    NestedField(8, "source_revision", IntegerType(), required=True),
    NestedField(9, "row_sha", StringType(), required=True),
    NestedField(10, "batch_id", StringType(), required=True),
)
ADJUSTMENTS = Schema(
    NestedField(1, "line_id", StringType(), required=True),
    NestedField(2, "period", StringType(), required=True),
    NestedField(3, "currency", StringType(), required=True),
    NestedField(4, "delta_minor", LongType(), required=True),
    NestedField(5, "from_line_revision", IntegerType(), required=False),  # null: a new line
    NestedField(6, "to_line_revision", IntegerType(), required=True),
    NestedField(7, "source_file", StringType(), required=True),
    NestedField(8, "source_revision", IntegerType(), required=True),
    NestedField(9, "batch_id", StringType(), required=True),
)
QUARANTINE = Schema(
    NestedField(1, "line_id", StringType(), required=True),
    NestedField(2, "source_file", StringType(), required=True),
    NestedField(3, "source_revision", IntegerType(), required=True),
    NestedField(4, "reason", StringType(), required=True),
    NestedField(5, "row", StringType(), required=True),  # the row as received, JSON
    NestedField(6, "batch_id", StringType(), required=True),
)
SCHEMAS = {"lines": LINES, "revisions": REVISIONS, "adjustments": ADJUSTMENTS, "quarantine": QUARANTINE}
PROPERTIES = {"write.parquet.compression-codec": "zstd"}


def create(cat: Catalog) -> dict[str, Table]:
    cat.create_namespace_if_not_exists(NAMESPACE)
    return {n: cat.create_table_if_not_exists(f"{NAMESPACE}.{n}", schema=s, properties=PROPERTIES)
            for n, s in SCHEMAS.items()}


def open_tables(cat: Catalog) -> dict[str, Table]:
    try:
        return {n: cat.load_table(f"{NAMESPACE}.{n}") for n in SCHEMAS}
    except NoSuchTableError:
        return create(cat)


def to_minor(amount: str, currency: str) -> int:
    """'1234.5' USD -> 123450. Refuses more decimals than the currency has,
    rather than rounding money nobody asked to round."""
    exp = MINOR_UNITS.get(currency)
    if exp is None:
        raise ValueError(f"unknown currency {currency!r}")
    try:
        d = Decimal(amount)
    except InvalidOperation:
        raise ValueError(f"amount {amount!r} is not a number") from None
    scaled = d.scaleb(exp)
    if scaled != scaled.to_integral_value():
        raise ValueError(f"{amount} {currency} has more decimals than {currency} allows ({exp})")
    return int(scaled)


def from_minor(minor: int, currency: str) -> str:
    exp = MINOR_UNITS[currency]
    return f"{Decimal(minor).scaleb(-exp):.{exp}f} {currency}"


def row_sha(period: str, team: str, currency: str, amount_minor: int) -> str:
    """The content of a line, not its position in the file or the file's name."""
    return hashlib.sha256(f"{period}|{team}|{currency}|{amount_minor}".encode()).hexdigest()[:16]


@dataclass
class ApplyResult:
    batch_id: str
    rows_in_file: int
    unchanged: int = 0
    duplicates: int = 0
    new_lines: int = 0
    revised: int = 0
    quarantined: list[dict] = field(default_factory=list)
    adjustments: list[dict] = field(default_factory=list)
    seconds: float = 0.0


def _arrow(rows: list[dict], schema: Schema) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=schema.as_arrow())


def _existing(table: Table, cols: list[str]) -> set[tuple]:
    t = table.scan(selected_fields=tuple(cols)).to_arrow()
    return set(zip(*(t.column(c).to_pylist() for c in cols))) if t.num_rows else set()


def apply_file(tables: dict[str, Table], rows: list[dict], source_file: str, source_revision: int,
               batch_id: str) -> ApplyResult:
    """Apply one supplier file. rows: dicts with line_id, period, team,
    currency and amount as a decimal string."""
    t0 = time.perf_counter()
    res = ApplyResult(batch_id=batch_id, rows_in_file=len(rows))

    def refuse(r: dict, reason: str) -> None:
        res.quarantined.append({"line_id": str(r.get("line_id", "")), "source_file": source_file,
                                "source_revision": source_revision, "reason": reason,
                                "row": json.dumps(r, sort_keys=True), "batch_id": batch_id})

    # 1. Read the file: normalise, and settle repeats within it.
    seen: dict[str, dict] = {}
    conflicted: set[str] = set()
    for r in rows:
        lid = str(r["line_id"])
        try:
            minor = to_minor(str(r["amount"]), r["currency"])
        except ValueError as e:
            refuse(r, str(e))
            continue
        n = {"line_id": lid, "period": r["period"], "team": r["team"], "currency": r["currency"],
             "amount_minor": minor, "row_sha": row_sha(r["period"], r["team"], r["currency"], minor), "raw": r}
        if lid in conflicted:
            refuse(r, "this line appears more than once in the file with different content")
        elif lid in seen:
            if seen[lid]["row_sha"] == n["row_sha"]:
                res.duplicates += 1
            else:
                conflicted.add(lid)
                refuse(seen.pop(lid)["raw"], "this line appears more than once in the file with different content")
                refuse(r, "this line appears more than once in the file with different content")
        else:
            seen[lid] = n

    # 2. Compare with the current state.
    cur = {r["line_id"]: r for r in tables["lines"].scan().to_arrow().to_pylist()}
    last_rev: dict[str, int] = {}
    written: dict[tuple, int] = {}  # a revision already written by a run that stopped before `lines`
    by_line: dict[str, list[int]] = {}
    for r in tables["revisions"].scan(selected_fields=("line_id", "line_revision", "source_file", "source_revision",
                                                       "row_sha")).to_arrow().to_pylist():
        last_rev[r["line_id"]] = max(last_rev.get(r["line_id"], 0), r["line_revision"])
        written[(r["line_id"], r["source_file"], r["source_revision"], r["row_sha"])] = r["line_revision"]
        by_line.setdefault(r["line_id"], []).append(r["line_revision"])
    new_revisions, new_adjustments = [], []
    for lid, n in seen.items():
        old = cur.get(lid)
        if old is not None and old["row_sha"] == n["row_sha"]:
            res.unchanged += 1
            continue
        if old is not None and source_revision <= old["source_revision"]:
            refuse(n["raw"], f"different content under source revision {source_revision}, which is not newer "
                             f"than the revision already applied ({old['source_revision']})")
            continue
        line_rev = written.get((lid, source_file, source_revision, n["row_sha"])) or last_rev.get(lid, 0) + 1
        prev = max((v for v in by_line.get(lid, []) if v < line_rev), default=None)
        rec = {k: n[k] for k in ("line_id", "period", "team", "currency", "amount_minor", "row_sha")}
        rec |= {"line_revision": line_rev, "source_file": source_file, "source_revision": source_revision,
                "batch_id": batch_id}
        new_revisions.append(rec)
        common = {"line_id": lid, "period": n["period"], "to_line_revision": line_rev, "source_file": source_file,
                  "source_revision": source_revision, "batch_id": batch_id}
        if old is None:
            res.new_lines += 1
            new_adjustments.append(common | {"currency": n["currency"], "delta_minor": n["amount_minor"],
                                             "from_line_revision": None})
        else:
            res.revised += 1
            if old["currency"] == n["currency"]:
                new_adjustments.append(common | {"currency": n["currency"], "from_line_revision": prev,
                                                 "delta_minor": n["amount_minor"] - old["amount_minor"]})
            else:  # two currencies: never net them
                new_adjustments.append(common | {"currency": old["currency"], "from_line_revision": prev,
                                                 "delta_minor": -old["amount_minor"]})
                new_adjustments.append(common | {"currency": n["currency"], "from_line_revision": prev,
                                                 "delta_minor": n["amount_minor"]})
        cur[lid] = {"line_id": lid, "period": n["period"], "team": n["team"], "currency": n["currency"],
                    "amount_minor": n["amount_minor"], "source_file": source_file,
                    "source_revision": source_revision, "row_sha": n["row_sha"]}

    # 3. Write. The side tables skip rows they already hold, then lines goes last.
    props = {BATCH: batch_id}
    have_q = _existing(tables["quarantine"], ["line_id", "source_file", "source_revision", "row"])
    q = [r for r in res.quarantined if (r["line_id"], r["source_file"], r["source_revision"], r["row"]) not in have_q]
    if q:
        tables["quarantine"].append(_arrow(q, QUARANTINE), snapshot_properties=props)
    have_r = _existing(tables["revisions"], ["line_id", "source_file", "source_revision", "row_sha"])
    rv = [r for r in new_revisions if (r["line_id"], r["source_file"], r["source_revision"], r["row_sha"]) not in have_r]
    if rv:
        tables["revisions"].append(_arrow(rv, REVISIONS), snapshot_properties=props)
    have_a = _existing(tables["adjustments"], ["line_id", "currency", "to_line_revision"])
    ad = [a for a in new_adjustments if (a["line_id"], a["currency"], a["to_line_revision"]) not in have_a]
    if ad:
        tables["adjustments"].append(_arrow(ad, ADJUSTMENTS), snapshot_properties=props)
    if new_revisions:
        tables["lines"].overwrite(_arrow(sorted(cur.values(), key=lambda r: r["line_id"]), LINES),
                                  snapshot_properties=props)
    res.adjustments = new_adjustments
    res.seconds = time.perf_counter() - t0
    return res


def close(tables: dict[str, Table], period: str) -> str:
    """Sign off a month: tag the current statement."""
    name = f"close-{period}"
    snap = tables["lines"].current_snapshot()
    tables["lines"].manage_snapshots().create_tag(snap.snapshot_id, name).commit()
    return name


def _lines_at(tables: dict[str, Table], tag: str | None) -> pa.Table:
    t = tables["lines"]
    if tag is None:
        return t.scan().to_arrow()
    ref = t.metadata.refs.get(tag)
    if ref is None:
        raise LookupError(f"no tag {tag}")
    return t.scan(snapshot_id=ref.snapshot_id).to_arrow()


def statement(tables: dict[str, Table], period: str, tag: str | None = None) -> dict[str, int]:
    """Totals for one period, one per currency, in minor units. tag=None is
    the corrected view; a close tag is the statement as signed off."""
    db = duckdb.connect()
    db.register("lines", _lines_at(tables, tag))
    rows = db.sql("SELECT currency, sum(amount_minor)::BIGINT AS total FROM lines "
                      "WHERE period = $p GROUP BY currency ORDER BY currency", params={"p": period}).fetchall()
    return dict(rows)


def reports_covering(tables: dict[str, Table], period: str) -> list[str]:
    """The signed-off statements a change to this period touches."""
    return sorted(n for n in tables["lines"].metadata.refs if n == f"close-{period}")


def trace(tables: dict[str, Table], period: str, currency: str) -> dict:
    """From a changed total to the rows and file revisions that changed it."""
    t0 = time.perf_counter()
    tag = f"close-{period}"
    signed = statement(tables, period, tag).get(currency, 0)
    corrected = statement(tables, period).get(currency, 0)
    tag_snap = tables["lines"].metadata.refs[tag].snapshot_id
    # adjustments written after the close: the batches of lines snapshots after the tag
    after, seen_tag = set(), False
    for s in tables["lines"].snapshots():
        if seen_tag and s.summary:
            after.add(s.summary.additional_properties.get(BATCH))
        seen_tag = seen_tag or s.snapshot_id == tag_snap
    db = duckdb.connect()
    db.register("adj", tables["adjustments"].scan().to_arrow())
    db.register("revs", tables["revisions"].scan().to_arrow())
    found = db.sql("""
        SELECT a.line_id, a.delta_minor, a.source_file, a.source_revision, a.batch_id,
               o.amount_minor AS before_minor, o.currency AS before_currency, o.source_revision AS before_source_revision,
               n.amount_minor AS after_minor, n.currency AS after_currency, n.team
        FROM adj a
        LEFT JOIN revs o ON o.line_id = a.line_id AND o.line_revision = a.from_line_revision
        JOIN revs n ON n.line_id = a.line_id AND n.line_revision = a.to_line_revision
        WHERE a.period = $p AND a.currency = $c AND a.batch_id IN (SELECT unnest($b::VARCHAR[]))
        ORDER BY a.line_id, a.to_line_revision""", params={"p": period, "c": currency, "b": sorted(after)}).fetchall()
    cols = ["line_id", "delta_minor", "source_file", "source_revision", "batch_id", "before_minor", "before_currency",
            "before_source_revision", "after_minor", "after_currency", "team"]
    changes = [dict(zip(cols, r)) for r in found]
    explained = sum(c["delta_minor"] for c in changes)
    return {"period": period, "currency": currency, "report": tag, "signed_off_minor": signed,
            "corrected_minor": corrected, "difference_minor": corrected - signed, "explained_minor": explained,
            "unexplained_minor": corrected - signed - explained, "changes": changes,
            "reports_affected": reports_covering(tables, period), "ms": round((time.perf_counter() - t0) * 1000, 1)}


TEAMS = ["payments", "search", "ml-platform", "data", "web", "mobile", "identity", "observability"]


def sample(period: str, n: int = 400) -> list[dict]:
    """A supplier's invoice lines for one month, deterministic: most in USD,
    every third in JPY (no minor unit), amounts as the supplier writes them."""
    out = []
    for i in range(n):
        h = int(hashlib.sha256(f"{period}/{i}".encode()).hexdigest()[:8], 16)
        cur = "JPY" if i % 3 == 0 else "USD"
        amount = str(h % 900_000 + 1_000) if cur == "JPY" else f"{h % 5_000_000 / 100:.2f}"
        out.append({"line_id": f"{period}-{i:05d}", "period": period, "team": TEAMS[h % len(TEAMS)],
                    "currency": cur, "amount": amount})
    return out
