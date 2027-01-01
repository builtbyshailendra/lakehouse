"""Restatements after month-end close (lake/restate.py)."""

import random

import pytest

from lake import restate

NOV, OCT = "2026-11", "2026-10"


@pytest.fixture
def ledger(cat):
    t = restate.create(cat)
    restate.apply_file(t, restate.sample(OCT), "invoice-2026-10.csv", 1, "oct-r1")
    restate.close(t, OCT)
    restate.apply_file(t, restate.sample(NOV), "invoice-2026-11.csv", 1, "nov-r1")
    restate.close(t, NOV)
    return t


def amended():
    """The November file, revision 2: one USD line and one JPY line corrected."""
    rows = [dict(r) for r in restate.sample(NOV)]
    usd = next(r for r in rows if r["currency"] == "USD")
    jpy = next(r for r in rows if r["currency"] == "JPY")
    usd["amount"] = f"{float(usd['amount']) + 9:.2f}"
    jpy["amount"] = str(int(jpy["amount"]) - 1200)
    return rows, usd["line_id"], jpy["line_id"]


def test_minor_units_never_round():
    assert restate.to_minor("1234.5", "USD") == 123450
    assert restate.to_minor("1200", "JPY") == 1200
    for amount, cur in [("10.5", "JPY"), ("1.001", "USD"), ("abc", "USD"), ("1", "XXX")]:
        with pytest.raises(ValueError):
            restate.to_minor(amount, cur)
    assert restate.from_minor(123450, "USD") == "1234.50 USD"


def test_an_amended_row_is_traced_to_the_cent_and_the_yen(ledger):
    signed = restate.statement(ledger, NOV, "close-2026-11")
    rows, usd_id, jpy_id = amended()
    first = restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-r2")
    assert (first.revised, first.new_lines, len(first.adjustments)) == (2, 0, 2)
    # the signed-off statement is untouched; the corrected view moved by exactly the adjustments
    assert restate.statement(ledger, NOV, "close-2026-11") == signed
    now = restate.statement(ledger, NOV)
    assert now == {"JPY": signed["JPY"] - 1200, "USD": signed["USD"] + 900}
    for cur, line, delta in [("USD", usd_id, 900), ("JPY", jpy_id, -1200)]:
        t = restate.trace(ledger, NOV, cur)
        assert t["unexplained_minor"] == 0 and t["difference_minor"] == delta
        [c] = t["changes"]
        assert (c["line_id"], c["delta_minor"], c["before_source_revision"], c["source_revision"]) == (line, delta, 1, 2)
        assert c["after_minor"] - c["before_minor"] == delta
        assert t["reports_affected"] == ["close-2026-11"]
    # October's close is not touched
    assert restate.statement(ledger, OCT) == restate.statement(ledger, OCT, "close-2026-10")
    assert restate.trace(ledger, OCT, "USD")["changes"] == []


def test_replaying_the_amended_file_changes_nothing(ledger):
    rows, _, _ = amended()
    restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-r2")
    snaps = {n: len(t.snapshots()) for n, t in ledger.items()}
    before = restate.statement(ledger, NOV)
    again = restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-r2-replay")
    assert (again.revised, again.new_lines, again.adjustments, again.quarantined) == (0, 0, [], [])
    assert again.unchanged == len(rows)
    assert restate.statement(ledger, NOV) == before
    assert {n: len(t.snapshots()) for n, t in ledger.items()} == snaps


def test_reordered_and_repeated_rows_cause_no_adjustment(ledger):
    rows = restate.sample(NOV)
    shuffled = rows + rows[:50]
    random.Random(7).shuffle(shuffled)
    r = restate.apply_file(ledger, shuffled, "invoice-2026-11-resent.csv", 3, "nov-resent")
    assert (r.revised, r.adjustments, r.quarantined, r.duplicates) == (0, [], [], 50)


def test_different_content_under_a_reused_revision_is_quarantined(ledger):
    rows, usd_id, jpy_id = amended()
    before = restate.statement(ledger, NOV)
    r = restate.apply_file(ledger, rows, "invoice-2026-11.csv", 1, "nov-r1-again")
    assert r.adjustments == [] and {q["line_id"] for q in r.quarantined} == {usd_id, jpy_id}
    assert all("not newer" in q["reason"] for q in r.quarantined)
    assert restate.statement(ledger, NOV) == before
    held = ledger["quarantine"].scan().to_arrow()
    assert held.num_rows == 2


def test_one_line_twice_with_different_content_is_quarantined(ledger):
    rows = restate.sample(NOV)
    clash = dict(rows[1], amount="1.00")
    r = restate.apply_file(ledger, rows + [clash], "invoice-2026-11.csv", 2, "nov-clash")
    assert [q["line_id"] for q in r.quarantined] == [rows[1]["line_id"]] * 2
    assert r.adjustments == []


def test_a_currency_change_is_two_adjustments_never_netted(ledger):
    rows = [dict(r) for r in restate.sample(NOV)]
    usd = next(r for r in rows if r["currency"] == "USD")
    old_minor = restate.to_minor(usd["amount"], "USD")
    usd["currency"], usd["amount"] = "JPY", "15000"
    before = restate.statement(ledger, NOV)
    r = restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-fx")
    assert sorted((a["currency"], a["delta_minor"]) for a in r.adjustments) == [("JPY", 15000), ("USD", -old_minor)]
    after = restate.statement(ledger, NOV)
    assert after == {"JPY": before["JPY"] + 15000, "USD": before["USD"] - old_minor}
    for cur in ("USD", "JPY"):
        assert restate.trace(ledger, NOV, cur)["unexplained_minor"] == 0


def test_a_line_added_after_close_is_an_adjustment_from_nothing(ledger):
    extra = {"line_id": "2026-11-late", "period": NOV, "team": "web", "currency": "USD", "amount": "42.00"}
    r = restate.apply_file(ledger, restate.sample(NOV) + [extra], "invoice-2026-11.csv", 2, "nov-late")
    assert r.new_lines == 1 and r.adjustments[0]["from_line_revision"] is None
    t = restate.trace(ledger, NOV, "USD")
    assert t["difference_minor"] == 4200 and t["unexplained_minor"] == 0


def test_a_run_that_stops_before_the_statement_is_finished_by_running_again(ledger, monkeypatch):
    rows, _, _ = amended()
    real = type(ledger["lines"]).overwrite

    def crash(self, *a, **k):
        raise RuntimeError("killed before the statement commit")
    monkeypatch.setattr(type(ledger["lines"]), "overwrite", crash)
    with pytest.raises(RuntimeError):
        restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-r2")
    monkeypatch.setattr(type(ledger["lines"]), "overwrite", real)
    for t in ledger.values():
        t.refresh()
    restate.apply_file(ledger, rows, "invoice-2026-11.csv", 2, "nov-r2")
    assert ledger["revisions"].scan().to_arrow().num_rows == 2 * 400 + 2
    assert ledger["adjustments"].scan().to_arrow().num_rows == 2 * 400 + 2
    for cur in ("USD", "JPY"):
        assert restate.trace(ledger, NOV, cur)["unexplained_minor"] == 0
