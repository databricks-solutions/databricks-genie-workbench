""" at 5.2, step 2 (uc 1.41): a persona's row never counts toward a base figure.

The headline, the trends and the scorecard read combined verdicts through ``store.combined_scores`` and
``scorecard._scores``; both return the base asks' rows only, and a null persona (a row from before 5.2) is base's.
Synthetic data only.
"""

from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import CATALOG, SCHEMA

RUN = "run-synthetic-p6"
SETTINGS = EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA, job_id=None, warehouse_id=None)
ROWS = [
    {"run_id": RUN, "question_id": "q1", "check_id": "rows_match", "outcome": "pass", "reason": None,
     "evidence_json": None, "persona": "base", "grader_kind": "exact"},
    {"run_id": RUN, "question_id": "q1", "check_id": "rows_match", "outcome": "fail", "reason": None,
     "evidence_json": None, "persona": "analyst", "grader_kind": "exact"},   # a persona's verdict: not a base figure
    {"run_id": RUN, "question_id": "q2", "check_id": "rows_match", "outcome": "fail", "reason": None,
     "evidence_json": None, "persona": None, "grader_kind": "exact"},        # a legacy row: base's
]


def _stub_reads(monkeypatch):
    monkeypatch.setattr(store, "_runs_in", lambda settings, run_ids, candidates_of: ("IN (:r0)", {"r0": RUN}))
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, sql, params: [dict(r) for r in ROWS])


def test_wi_m3_05_21_6_combined_scores_for_a_headline_are_base_only(monkeypatch):
    _stub_reads(monkeypatch)
    rows = store.combined_scores(SETTINGS, [RUN])
    assert sorted((r["question_id"], r["outcome"]) for r in rows) == [("q1", "pass"), ("q2", "fail")]
    assert all((r.get("persona") or "base") == "base" for r in rows)


def test_wi_m3_05_21_6_the_scorecard_reads_base_verdicts_only(monkeypatch):
    _stub_reads(monkeypatch)
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, sql, params: [dict(r) for r in ROWS])
    rows = scorecard._scores(SETTINGS, RUN)
    assert sorted((r["question_id"], r["outcome"]) for r in rows) == [("q1", "pass"), ("q2", "fail")]
