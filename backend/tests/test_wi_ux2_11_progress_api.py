"""'s backend half (1.7j, api 1.37): a generate run's progress, and the scope's latest generate run.

The job writes generate_progress (uc 1.25); the API reads it as the app service principal beside the run's row. A
missing table or row, or one that isn't a GenerateProgress, reads as null, never an error."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401
from backend.tests.test_wi_m3g_19_reads import _has, _seed_run

API = "api/openapi.yaml"
PROGRESS = contract("package/benchmark.yaml")["examples"]["GenerateProgress"]
RUN_1 = "5d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
RUN_2 = "6e2d3c4b-5f60-4b7c-9d8e-0f1a2b3c4d5e"


def _seed_progress(rig, generate_run_id, progress):  # noqa: F811
    if not _has(rig, "generate_progress"):
        rig.warehouse.create_contract_tables("generate_progress")
    rig.warehouse.insert("generate_progress", generate_run_id=generate_run_id, updated_at=PROGRESS["updated_at"],
                         progress_json=progress if isinstance(progress, str) else json.dumps(progress))


def test_wi_ux2_11_a_generate_run_carries_its_progress(rig):  # noqa: F811
    rig.resolved()
    rig.user.calls.clear()  # the setup's resolve reads the agent as the caller; the progress is read after it
    _seed_run(rig, generate_run_id=RUN_1, status="running", summary=None)
    _seed_progress(rig, RUN_1, PROGRESS)
    body = rig.get(f"/scopes/{SCOPE}/generate/{RUN_1}").json()
    assert body["progress"] == PROGRESS
    validate_against(contract(API), "GenerateRun", body)
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}  # read as the service principal


def test_wi_ux2_11_no_progress_table_or_row_reads_as_null(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, generate_run_id=RUN_1)
    assert rig.get(f"/scopes/{SCOPE}/generate/{RUN_1}").json()["progress"] is None  # the job hasn't created it
    _seed_progress(rig, RUN_2, PROGRESS)  # another run's row
    body = rig.get(f"/scopes/{SCOPE}/generate/{RUN_1}").json()
    assert body["progress"] is None
    validate_against(contract(API), "GenerateRun", body)


def test_wi_ux2_11_a_progress_row_that_isnt_a_generate_progress_reads_as_null(rig):  # noqa: F811
    rig.resolved()
    for run_id, bad in ((RUN_1, "{not json"), (RUN_2, {**PROGRESS, "generated": PROGRESS["generated"] + 1})):
        _seed_run(rig, generate_run_id=run_id)
        _seed_progress(rig, run_id, bad)
        response = rig.get(f"/scopes/{SCOPE}/generate/{run_id}")
        assert response.status_code == 200 and response.json()["progress"] is None


def test_wi_ux2_11_latest_is_the_scopes_newest_generate_run_with_its_progress(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, generate_run_id=RUN_1)
    rig.warehouse.insert(
        "generate_runs", generate_run_id=RUN_2, scope_id=SCOPE, scope_version=2, plan_version=1,
        benchmark_version=None, status="running", phase="qualify", triggered_by="someone", job_run_id=987654322,
        summary_json=None, started_at="2026-11-04T10:00:00+00:00", finished_at=None, error=None)
    _seed_progress(rig, RUN_2, PROGRESS)
    response = rig.get(f"/scopes/{SCOPE}/generate/latest")
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["generate_run_id"], body["status"], body["progress"]) == (RUN_2, "running", PROGRESS)
    validate_against(contract(API), "GenerateRun", body)


def test_wi_ux2_11_latest_breaks_a_started_at_tie_by_the_larger_id(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, generate_run_id=RUN_2)
    _seed_run(rig, generate_run_id=RUN_1)
    assert rig.get(f"/scopes/{SCOPE}/generate/latest").json()["generate_run_id"] == RUN_2


def test_wi_ux2_11_latest_is_404_for_a_scope_with_no_generate_run_or_an_unknown_scope(rig):  # noqa: F811
    rig.resolved()
    assert rig.get(f"/scopes/{SCOPE}/generate/latest").status_code == 404  # no generate_runs table yet
    _seed_run(rig, generate_run_id=RUN_1, scope_id="another-scope")
    assert rig.get(f"/scopes/{SCOPE}/generate/latest").status_code == 404
    assert rig.get("/scopes/no-such-scope/generate/latest").status_code == 404
