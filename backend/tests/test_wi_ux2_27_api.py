"""api 1.75: RunSummary.eval_principal_name, the evaluation identity's display name prepare
recorded beside eval_principal (runs.config_json.eval_principal_name); null for an app run and for a run
from before 1.75. Frames 03 and 12 show it; the screens never show eval_principal."""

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

NAME = "g1e-finance-eval"  # the frame's evaluation identity (synthetic)


def _run(wh, run_id: str, *, identity: str, config: dict) -> None:
    wh.insert("runs", run_id=run_id, scope="finance-revenue", question_set_ref=REF,
              question_set_version=V1, status="succeeded", phase="publish",
              triggered_by=CALLER, eval_identity=identity, repeats=2,
              config_json=json.dumps(config), job_run_id=None,
              started_at=day(1), finished_at=day(1), cost_json=None, error=None)


def test_wi_ux2_27_run_summary_returns_the_recorded_display_name(ux):
    _run(ux.warehouse, R1, identity="eval_sp",
         config={"schema_version": 1, "eval_principal": "fictional-sp", "eval_principal_name": NAME})
    run = runs_by_id(ux)[R1]
    assert run["eval_principal_name"] == NAME
    validate_against(contract("api/openapi.yaml"), "RunSummary", run)


def test_wi_ux2_27_a_run_from_before_1_75_has_no_name(ux):
    _run(ux.warehouse, R2, identity="eval_sp", config={"schema_version": 1, "eval_principal": "fictional-sp"})
    assert runs_by_id(ux)[R2]["eval_principal_name"] is None


def test_wi_ux2_27_an_app_run_has_no_name(ux):
    _run(ux.warehouse, R3, identity="app", config={"schema_version": 1, "eval_principal_name": NAME})
    assert runs_by_id(ux)[R3]["eval_principal_name"] is None


def test_wi_ux2_27_the_run_detail_returns_the_name(ux):
    _run(ux.warehouse, R1, identity="eval_sp",
         config={"schema_version": 1, "eval_principal": "fictional-sp", "eval_principal_name": NAME})
    assert ux.get(f"/runs/{R1}").json()["run"]["eval_principal_name"] == NAME
