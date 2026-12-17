"""JUDGE-1 (api 1.195): no per-run calibration reaches a user. The level scorecard's judge_trust is
empty, an AI judge's verdict counts in its figure (groundedness), and a stored row an older run wrote ``uncalibrated``
reads as its evidence's verdict through the one rule (contracts.score.counted_outcome) at the store's read boundary.
The warehouse is SQLite (_g1e_fakes). Synthetic data only."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import RUN_A, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scorecard_rig import TABLES, iid, item_row, seed_run

URL = f"/runs/{RUN_A}/scorecard/by-level"


def _seed(g1e, judged: str, evidence: dict | None = None):
    g1e.warehouse.create_contract_tables(*TABLES, "calibrations")
    items = [item_row(f"c-{i}", "certified") for i in range(3)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(3)})
    for i in range(3):
        g1e.warehouse.insert("scores", run_id=RUN_A, question_id=iid(f"c-{i}"), repeat=0, check_id="groundedness",
                             outcome=judged, grader_kind="ai",
                             evidence_json=json.dumps(evidence) if evidence is not None else None)


def test_judge1_the_level_scorecard_shows_no_judge_trust_and_counts_the_judges_verdict(g1e):
    _seed(g1e, "pass", {"verdict": "pass"})
    body = g1e.get(URL).json()
    validate_against(contract("api/openapi.yaml"), "LevelScorecard", body)
    assert body["judge_trust"] == []
    assert body["answer_quality"]["groundedness"]["evaluable"] == 3
    assert body["answer_quality"]["groundedness"]["value"] == 1.0


def test_judge1_an_older_runs_uncalibrated_row_counts_as_its_verdict(g1e):
    _seed(g1e, "uncalibrated", {"verdict": "fail"})
    body = g1e.get(URL).json()
    assert body["answer_quality"]["groundedness"] == {"value": 0.0, "evaluable": 3, "total": 3}


def test_judge1_the_store_reads_an_uncalibrated_row_through_the_one_rule(g1e):
    rows = store.counted_rows([
        {"check_id": "groundedness", "outcome": "uncalibrated", "evidence_json": json.dumps({"verdict": "pass"})},
        {"check_id": "reference_wrong", "outcome": "uncalibrated", "evidence_json": json.dumps({"pick": "reference_wrong"})},
        {"check_id": "groundedness", "outcome": "uncalibrated", "evidence_json": None},
        {"check_id": "rows_match", "outcome": "fail"},
    ])
    assert [r["outcome"] for r in rows] == ["pass", "fail", "not_evaluable", "fail"]


def test_judge1_the_run_summary_counts_no_uncalibrated_questions(g1e):
    _seed(g1e, "uncalibrated", {"verdict": "pass"})
    body = g1e.get(f"/runs/{RUN_A}/scorecard").json()
    assert body["uncalibrated_questions"] == 0
