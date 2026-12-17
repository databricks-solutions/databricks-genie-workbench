""", api 1.125: RunSummary.follow_ups_held, how many of the version's follow_up questions
prepare held out of the run (uc 1.54 runs.config_json.follow_ups_held.items). null when the run held none; a record off
its contract reads as null, so one bad row doesn't break the runs list."""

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


def _run(wh, run_id: str, config: dict) -> None:
    wh.insert("runs", run_id=run_id, scope="finance-revenue", question_set_ref=REF,
              question_set_version=V1, status="succeeded", phase="publish",
              triggered_by=CALLER, eval_identity="app", repeats=2,
              config_json=json.dumps({"schema_version": 1, **config}), job_run_id=None,
              started_at=day(1), finished_at=day(1), cost_json=None, error=None)


def test_wi_m3g_07_a_run_that_held_follow_ups_says_how_many(ux):
    _run(ux.warehouse, R1, {"follow_ups_held": {"items": 3, "reason": "conversation_not_run"}})
    run = runs_by_id(ux)[R1]
    assert run["follow_ups_held"] == 3
    validate_against(contract("api/openapi.yaml"), "RunSummary", run)
    assert ux.get(f"/runs/{R1}").json()["run"]["follow_ups_held"] == 3


def test_wi_m3g_07_a_run_that_held_none_has_null(ux):
    _run(ux.warehouse, R2, {})
    assert runs_by_id(ux)[R2]["follow_ups_held"] is None


def test_wi_m3g_07_a_record_off_its_contract_reads_as_null_and_the_list_still_reads(ux):
    _run(ux.warehouse, R1, {"follow_ups_held": {"items": "three", "reason": "conversation_not_run"}})
    _run(ux.warehouse, R3, {"follow_ups_held": {"items": 0, "reason": "conversation_not_run"}})
    runs = runs_by_id(ux)
    assert runs[R1]["follow_ups_held"] is None
    assert runs[R3]["follow_ups_held"] is None
