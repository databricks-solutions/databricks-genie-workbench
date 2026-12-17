"""(api 1.143): RunSummary.questions_left_out, how many of the pinned version's questions prepare left out of
the run, by why, from runs.config_json: awaiting_approval.items and rejected.items (uc 1.30, 1.31) and run_keys.retired's
entries. The lead's walk on dev: a run of a 7-question benchmark version read "2 questions
× 2" with nothing saying where the other 5 went. null when nothing was left out; a count off its record reads as 0."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_ux2_18_api import (  # noqa: F401 - ux and g1e are fixtures
    CALLER,
    R1,
    R2,
    R3,
    REF,
    V1,
    day,
    g1e,
    runs_by_id,
    ux,
)


def _run(wh, run_id: str, config: dict, status: str = "failed") -> None:
    wh.insert("runs", run_id=run_id, scope="finance-revenue", question_set_ref=REF,
              question_set_version=V1, status=status, phase="prepare",
              triggered_by=CALLER, eval_identity="app", repeats=2,
              config_json=json.dumps({"schema_version": 1, **config}), job_run_id=None,
              started_at=day(1), finished_at=day(1), cost_json=None,
              error="prepare: genie_one_history delete_failed" if status == "failed" else None)


LEFT_OUT = {"awaiting_approval": {"pattern_ids": ["p1", "p2"], "items": 4},
            "rejected": {"pattern_ids": ["p3"], "items": 0},
            "run_keys": {"retired": {"q6": "route_failed"}}}


def test_h1_a_run_that_left_questions_out_says_how_many_by_why(ux):
    _run(ux.warehouse, R1, LEFT_OUT)
    run = runs_by_id(ux)[R1]
    assert run["questions_left_out"] == {"awaiting_approval": 4, "rejected": 0, "retired": 1}
    validate_against(contract("api/openapi.yaml"), "RunSummary", run)
    assert ux.get(f"/runs/{R1}").json()["run"]["questions_left_out"] == {"awaiting_approval": 4, "rejected": 0,
                                                                          "retired": 1}


def test_h1_a_run_that_left_none_out_has_null(ux):
    _run(ux.warehouse, R2, {"run_keys": {"retired": {}}}, status="succeeded")
    _run(ux.warehouse, R3, {}, status="succeeded")
    runs = runs_by_id(ux)
    assert runs[R2]["questions_left_out"] is None and runs[R3]["questions_left_out"] is None


def test_h1_a_count_off_its_record_reads_as_zero_and_the_list_still_reads(ux):
    _run(ux.warehouse, R1, {"awaiting_approval": {"items": "four"}, "rejected": {"items": 2},
                            "run_keys": {"retired": ["q6"]}})
    _run(ux.warehouse, R2, {"awaiting_approval": {"items": -3}})
    runs = runs_by_id(ux)
    assert runs[R1]["questions_left_out"] == {"awaiting_approval": 0, "rejected": 2, "retired": 0}
    assert runs[R2]["questions_left_out"] is None
