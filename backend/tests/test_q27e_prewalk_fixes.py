"""(the pre-walk review part 2's fixes), the backend's share.

- X2: POST /runs refuses a second run of a question set while one of it is queued or running: 409 MissingGrantsError
  with code run_going (api 1.142), no runs row and no job run. Two runs of one set would each clear the same role's
  Genie One history under the other.
- B2: a generated benchmark is named by its scope's name, else its scope ID.
- X4: GET /runs/{run_id}/map is registered once (the dead 501 stub is gone).
"""

from __future__ import annotations

import pytest

from backend.routers import genie_one_eval as router_module
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    M1_JOB_PARAMETERS,
    MEMBER,
    QS_DIR,
    contract,
    g1e,
    validate_against,
)

REF = f"{QS_DIR}/finance.yaml"
START = {"question_set_ref": REF}
GOING = "A run of this benchmark is already going. Wait for it to finish, or open it."
RUN_A = "11111111-1111-4111-8111-111111111111"


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)


# ── X2: one run of a question set at a time ──────────────────────────────────────────────────────────────────────


def _going(rig, status="running", *, ref=REF, job_run_id: int | None = 111):
    """A run row as a started job leaves it: queued or running, with its job run recorded (None: the start failed)."""
    rig.warehouse.create_runs_table()
    rig.warehouse.insert("runs", run_id=RUN_A, scope="finance-revenue", question_set_ref=ref, question_set_version=None,
                         status=status, phase="ask", triggered_by="admin@example.com", eval_identity="app", repeats=2,
                         config_json='{"schema_version": 1}', job_run_id=job_run_id,
                         started_at="2026-12-06T10:00:00+00:00", finished_at=None, cost_json=None, error=None)


@pytest.mark.parametrize("status", ["queued", "running"])
def test_q27e_a_second_run_of_a_set_already_going_is_refused(g1e, status):
    _going(g1e, status)

    response = g1e.post("/runs", json=START)

    assert response.status_code == 409, response.text
    body = response.json()
    assert body == {"detail": GOING, "missing_grants": [], "code": "run_going"}
    validate_against(contract("api/openapi.yaml"), "MissingGrantsError", body)
    assert [r["run_id"] for r in g1e.warehouse.rows("runs")] == [RUN_A]  # no new runs row
    assert g1e.ws.run_now_calls == []  # no job run


@pytest.mark.parametrize("status", ["succeeded", "partial", "failed", "cancelled"])
def test_q27e_a_finished_run_of_the_set_doesnt_block(g1e, status):
    _going(g1e, status)

    response = g1e.post("/runs", json=START)

    assert response.status_code == 200, response.text
    assert len(g1e.ws.run_now_calls) == 1


def test_q27e_a_run_of_another_set_going_doesnt_block(g1e):
    _going(g1e, ref=f"{QS_DIR}/other.yaml")

    response = g1e.post("/runs", json=START)

    assert response.status_code == 200, response.text


def test_q27e_a_row_with_no_job_run_is_a_failed_start_and_doesnt_block(g1e):
    _going(g1e, "queued", job_run_id=None)

    assert g1e.post("/runs", json=START).status_code == 200


def test_q27e_a_job_run_the_jobs_api_says_ended_doesnt_block_though_its_row_reads_running(g1e, monkeypatch):
    from backend.services import genie_one_eval_jobs as jobs

    _going(g1e)
    monkeypatch.setattr(jobs, "job_run_ended", lambda job_run_id: True)

    assert g1e.post("/runs", json=START).status_code == 200


def test_q27e_a_job_run_that_cant_be_read_keeps_the_run_going(g1e):
    _going(g1e)
    g1e.ws.fail.add("get_run")

    assert g1e.post("/runs", json=START).status_code == 409


def test_q27e_missing_grants_are_still_reported_first(g1e, monkeypatch):
    from backend.services import genie_one_eval_grants as grants

    _going(g1e)
    monkeypatch.setattr(grants, "missing_required", lambda checklist: ["app_sp.catalog.use_catalog"])

    body = g1e.post("/runs", json=START).json()

    assert body["missing_grants"] == ["app_sp.catalog.use_catalog"]
    assert "code" not in body


# ── B2: a generated benchmark's name ─────────────────────────────────────────────────────────────────────────────


@pytest.fixture
def member(monkeypatch):
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER is in it


def _scope(rig, scope_id: str, definition: str):
    rig.warehouse.create_contract_tables("scopes", "benchmark_items")
    rig.warehouse.insert("scopes", scope_id=scope_id, version=1, definition_json=definition, created_by="owner@example.com",
                         created_at="2026-12-01T09:00:00+00:00")
    rig.warehouse.insert(
        "benchmark_items", item_id="g-1", scope_id=scope_id, scope_version=1, benchmark_version=1,
        question="How many orders?", restatement="orders", item_kind="keyed", expect="answer",
        key_strength="governed", provenance="{}", pattern_id="orders:count", holdout=False, review="auto_qualified",
        qualification_json='{"state": "qualified"}', created_at="2026-12-01T09:00:00+00:00")


def test_q27e_a_generated_benchmark_is_named_by_its_scopes_name(g1e, member):
    _scope(g1e, "finance-revenue", '{"name": "Finance revenue"}')

    listed = {b["benchmark_id"]: b for b in g1e.get("/benchmarks", headers=MEMBER).json()}

    assert listed["finance_revenue"]["name"] == "Finance revenue"
    assert listed["finance_revenue"]["scope_id"] == "finance-revenue"


def test_q27e_a_scope_with_no_name_names_its_benchmark_by_its_id(g1e, member):
    _scope(g1e, "finance-revenue", "{}")

    listed = {b["benchmark_id"]: b for b in g1e.get("/benchmarks", headers=MEMBER).json()}

    assert listed["finance_revenue"]["name"] == "finance-revenue"


# ── X4: one map route ───────────────────────────────────────────────────────────────────────────────────────────


def test_q27e_the_run_map_route_is_registered_once():
    routes = [r for r in router_module.router.routes
              if getattr(r, "path", "").endswith("/runs/{run_id}/map") and "GET" in getattr(r, "methods", set())]
    assert len(routes) == 1
