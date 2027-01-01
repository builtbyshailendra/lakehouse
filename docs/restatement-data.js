// Written by: python scripts/restatement.py
window.RESTATEMENT = {
 "signed_off": {
  "JPY": 60547852,
  "USD": 654994037
 },
 "corrected": {
  "JPY": 60546652,
  "USD": 654994937
 },
 "replay_drift": {
  "new_revisions": 0,
  "new_adjustments": 0,
  "new_snapshots": 0,
  "total_change_minor": {
   "JPY": 0,
   "USD": 0
  }
 },
 "trace_ms_median": {
  "USD": 65.1,
  "JPY": 65.0
 },
 "traces": {
  "USD": {
   "period": "2026-11",
   "currency": "USD",
   "report": "close-2026-11",
   "signed_off_minor": 654994037,
   "corrected_minor": 654994937,
   "difference_minor": 900,
   "explained_minor": 900,
   "unexplained_minor": 0,
   "changes": [
    {
     "line_id": "2026-11-00001",
     "delta_minor": 900,
     "source_file": "invoice-2026-11.csv",
     "source_revision": 2,
     "batch_id": "nov-r2",
     "before_minor": 1720747,
     "before_currency": "USD",
     "before_source_revision": 1,
     "after_minor": 1721647,
     "after_currency": "USD",
     "team": "data"
    }
   ],
   "reports_affected": [
    "close-2026-11"
   ],
   "ms": 65.8
  },
  "JPY": {
   "period": "2026-11",
   "currency": "JPY",
   "report": "close-2026-11",
   "signed_off_minor": 60547852,
   "corrected_minor": 60546652,
   "difference_minor": -1200,
   "explained_minor": -1200,
   "unexplained_minor": 0,
   "changes": [
    {
     "line_id": "2026-11-00000",
     "delta_minor": -1200,
     "source_file": "invoice-2026-11.csv",
     "source_revision": 2,
     "batch_id": "nov-r2",
     "before_minor": 880202,
     "before_currency": "JPY",
     "before_source_revision": 1,
     "after_minor": 879002,
     "after_currency": "JPY",
     "team": "ml-platform"
    }
   ],
   "reports_affected": [
    "close-2026-11"
   ],
   "ms": 65.0
  }
 },
 "controls": {
  "resent_reordered_with_repeats": {
   "adjustments": 0,
   "duplicates": 50,
   "plain_replace_usd_change_minor": 71675511
  },
  "reused_revision_different_content": {
   "adjustments": 0,
   "quarantined": [
    "2026-11-00000",
    "2026-11-00001"
   ],
   "reason": "different content under source revision 2, which is not newer than the revision already applied (2)"
  },
  "one_line_twice_different_amounts": {
   "adjustments": 0,
   "quarantined": [
    "2026-11-00004",
    "2026-11-00004"
   ]
  }
 },
 "october_unchanged": true,
 "amended_rows": [
  {
   "line_id": "2026-11-00000",
   "period": "2026-11",
   "team": "ml-platform",
   "currency": "JPY",
   "amount": "879002"
  },
  {
   "line_id": "2026-11-00001",
   "period": "2026-11",
   "team": "data",
   "currency": "USD",
   "amount": "17216.47"
  }
 ]
};
