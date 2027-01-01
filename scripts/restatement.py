"""A corrected supplier file after month-end close (lake/restate.py).

October and November are loaded and signed off. Then November's file comes
back as revision 2 with one USD line and one JPY line corrected, and is
applied twice. The controls follow: revision 2 resent reordered with
repeats, revision 2's content under a reused revision number, and a line
that appears twice with different amounts.

Runs in its own catalog in the test database (LAKE_TEST_PG_URI) and a
temporary warehouse, and removes both afterwards. Writes
results/restatement.txt, results/restatement.json and docs/restatement-data.js.

    python scripts/restatement.py
"""

import json
import os
import random
import statistics
import sys
import tempfile
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from sqlalchemy import text  # noqa: E402

from lake import restate  # noqa: E402
from lake.config import catalog  # noqa: E402

TEST_URI = os.environ.get("LAKE_TEST_PG_URI", "postgresql+psycopg2://postgres@127.0.0.1:5433/lakehouse_test")
NOV, OCT = "2026-11", "2026-10"
FILE = "invoice-2026-11.csv"


def amended(rows):
    rows = [dict(r) for r in rows]
    usd = next(r for r in rows if r["currency"] == "USD")
    jpy = next(r for r in rows if r["currency"] == "JPY")
    usd["amount"] = f"{float(usd['amount']) + 9:.2f}"
    jpy["amount"] = str(int(jpy["amount"]) - 1200)
    return rows


def money(d):
    return {c: restate.from_minor(v, c) for c, v in sorted(d.items())}


def snapshots(t):
    return {n: len(x.snapshots()) for n, x in t.items()}


def main():
    out, lines = {}, []

    def say(s=""):
        print(s)
        lines.append(s)

    cat = catalog("restate" + uuid.uuid4().hex[:8], uri=TEST_URI, warehouse=tempfile.mkdtemp(prefix="restate-wh-"))
    try:
        t = restate.create(cat)
        nov1 = restate.sample(NOV)
        restate.apply_file(t, restate.sample(OCT), "invoice-2026-10.csv", 1, "oct-r1")
        restate.close(t, OCT)
        restate.apply_file(t, nov1, FILE, 1, "nov-r1")
        restate.close(t, NOV)
        signed = restate.statement(t, NOV, "close-2026-11")
        say(f"Signed off: November {money(signed)}; October {money(restate.statement(t, OCT, 'close-2026-10'))}")

        nov2 = amended(nov1)
        r1 = restate.apply_file(t, nov2, FILE, 2, "nov-r2")
        snaps, totals = snapshots(t), restate.statement(t, NOV)
        r2 = restate.apply_file(t, nov2, FILE, 2, "nov-r2-replay")
        drift = {"new_revisions": r2.revised + r2.new_lines, "new_adjustments": len(r2.adjustments),
                 "new_snapshots": sum(snapshots(t).values()) - sum(snaps.values()),
                 "total_change_minor": {c: restate.statement(t, NOV)[c] - totals[c] for c in totals}}
        say(f"Revision 2, first run: {r1.revised} lines revised, {len(r1.adjustments)} adjustments, "
            f"{r1.unchanged} unchanged ({r1.seconds * 1000:.0f} ms)")
        say(f"Revision 2, second run: {r2.revised} revised, {len(r2.adjustments)} adjustments, {r2.unchanged} unchanged; "
            f"drift {drift}")

        traces, ms = {}, {}
        for cur in ("USD", "JPY"):
            runs = [restate.trace(t, NOV, cur) for _ in range(9)]
            traces[cur] = runs[-1]
            ms[cur] = statistics.median(r["ms"] for r in runs)
            tr = traces[cur]
            [c] = tr["changes"]
            say(f"{cur}: signed off {restate.from_minor(tr['signed_off_minor'], cur)}, corrected "
                f"{restate.from_minor(tr['corrected_minor'], cur)}, difference {tr['difference_minor']} minor units, "
                f"explained {tr['explained_minor']}, unexplained {tr['unexplained_minor']}; traced to {c['line_id']} "
                f"revision {c['before_source_revision']} -> {c['source_revision']} of {c['source_file']} "
                f"in {ms[cur]:.1f} ms (median of 9); reports affected {tr['reports_affected']}")
        oct_ok = restate.statement(t, OCT) == restate.statement(t, OCT, "close-2026-10")
        say(f"October unchanged by November's correction: {oct_ok}")
        assert restate.statement(t, NOV, "close-2026-11") == signed, "the signed-off statement changed"
        assert all(tr["unexplained_minor"] == 0 for tr in traces.values()), "a difference is unexplained"
        assert drift["new_revisions"] == drift["new_adjustments"] == drift["new_snapshots"] == 0, "replay drifted"
        assert oct_ok, "October's close changed"

        # Controls
        resent = nov2 + nov2[:50]
        random.Random(7).shuffle(resent)
        c1 = restate.apply_file(t, [dict(r) for r in resent], FILE, 2, "nov-r2-resent")
        plain_replace = sum(restate.to_minor(r["amount"], r["currency"]) for r in resent if r["currency"] == "USD") \
            - sum(restate.to_minor(r["amount"], r["currency"]) for r in nov2 if r["currency"] == "USD")
        reused = amended(amended(nov1))
        c2 = restate.apply_file(t, reused, FILE, 2, "nov-r2-reused")
        clash = [dict(r) for r in nov2] + [dict(nov2[4], amount="1.00")]
        c3 = restate.apply_file(t, clash, FILE, 3, "nov-clash")
        controls = {
            "resent_reordered_with_repeats": {"adjustments": len(c1.adjustments), "duplicates": c1.duplicates,
                                              "plain_replace_usd_change_minor": plain_replace},
            "reused_revision_different_content": {"adjustments": len(c2.adjustments),
                                                  "quarantined": [q["line_id"] for q in c2.quarantined],
                                                  "reason": c2.quarantined[0]["reason"] if c2.quarantined else ""},
            "one_line_twice_different_amounts": {"adjustments": len(c3.adjustments),
                                                 "quarantined": [q["line_id"] for q in c3.quarantined]},
        }
        say(f"Resent reordered with 50 repeats: {len(c1.adjustments)} adjustments ({c1.duplicates} repeats ignored); "
            f"replacing the month with that file would have added {plain_replace} USD minor units")
        say(f"Different content under reused revision 2: {len(c2.adjustments)} adjustments, "
            f"{len(c2.quarantined)} lines quarantined: {c2.quarantined[0]['reason'] if c2.quarantined else ''}")
        say(f"One line twice with different amounts: {len(c3.adjustments)} adjustments, "
            f"{len(c3.quarantined)} rows quarantined")
        final = restate.statement(t, NOV)
        say(f"November now {money(final)}, kept per currency; never one total across currencies")
        assert c1.adjustments == [] and c2.adjustments == [] and len(c2.quarantined) == 2 and len(c3.quarantined) == 2

        out = {"signed_off": signed, "corrected": final, "replay_drift": drift, "trace_ms_median": ms,
               "traces": traces, "controls": controls, "october_unchanged": oct_ok,
               "amended_rows": [r for r, o in zip(nov2, nov1) if r != o]}
    finally:
        with cat.engine.begin() as c:
            for tb in ("iceberg_tables", "iceberg_namespace_properties"):
                c.execute(text(f"DELETE FROM {tb} WHERE catalog_name = :n"), {"n": cat.name})
        cat.engine.dispose()

    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    with open(os.path.join(ROOT, "results", "restatement.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    body = json.dumps(out, indent=1, default=str)
    with open(os.path.join(ROOT, "results", "restatement.json"), "w", encoding="utf-8") as f:
        f.write(body + "\n")
    with open(os.path.join(ROOT, "docs", "restatement-data.js"), "w", encoding="utf-8") as f:
        f.write("// Written by: python scripts/restatement.py\nwindow.RESTATEMENT = " + body + ";\n")


if __name__ == "__main__":
    main()
