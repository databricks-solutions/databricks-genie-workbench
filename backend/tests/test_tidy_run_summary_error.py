""" (api RunSummary.error, ScopeSummaryRun.error): a list's run carries runs.error exactly as RunDetail.error
gives it (results.shown_error), from the row 's one rule gave, so the Benchmarks card says why its latest run
stopped in the run page's words. Synthetic IDs only."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from types import SimpleNamespace

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    MEMBER,
    QS_DIR,
    contract,
    g1e,
    task,
    validate_against,
)
from backend.tests.test_g1e_benchmarks import (  # noqa: F401 - rig is a fixture
    _name,
    _scope,
    rig,
)

REF = f"{QS_DIR}/finance.yaml"
RUN_A = "22222222-2222-4222-8222-222222222222"
GENERATED_RUN = "00000000-0000-4000-8000-0000000000d1"
OLD = "2026-12-06T10:00:00+00:00"


def _runs_table(rig):  # noqa: F811
    try:
        rig.warehouse.rows("runs")
    except sqlite3.OperationalError:  # the first run's tables, as prepare creates them
        rig.warehouse.create_contract_tables("runs", "questions")


def _row(rig, *, status, error, phase="grade", ref=REF, run_id=RUN_A, scope_id=None, started_at=OLD):  # noqa: F811
    _runs_table(rig)
    rig.warehouse.insert("runs", run_id=run_id, scope=scope_id or "finance-revenue", scope_id=scope_id,
                         scope_version=1 if scope_id else None, benchmark_version=1 if scope_id else None,
                         question_set_ref=ref, question_set_version=None, status=status, phase=phase,
                         triggered_by="admin@example.com", eval_identity="app", repeats=1,
                         config_json=json.dumps({"dataset_ref": ref}), job_run_id=111, started_at=started_at,
                         finished_at=None if status in ("queued", "running") else started_at, cost_json=None, error=error)


def _listed_runs(rig) -> list[dict]:  # noqa: F811
    listed = {r["run_id"]: r for r in rig.get("/runs").json()}[RUN_A]
    per_set = {r["run_id"]: r for r in rig.get("/runs?per_set=true").json()}[RUN_A]
    return [listed, per_set]


def test_tidy_a_listed_run_whose_job_ended_carries_w64s_error_as_run_detail_gives_it(rig):  # noqa: F811
    _row(rig, status="running", error=None)
    rig.ws.job_run_state = ("INTERNAL_ERROR", "FAILED", 1_765_000_000_000)
    rig.ws.job_run_tasks = [task("prepare", "TERMINATED", "SUCCESS", 1, 2), task("ask", "TERMINATED", "SUCCESS", 2, 3),
                            task("grade", "TERMINATED", "TIMEDOUT", 3, 4)]

    listed = _listed_runs(rig)
    detail = rig.get(f"/runs/{RUN_A}").json()

    assert detail["error"] == "grade: timed_out"
    api = contract("api/openapi.yaml")
    for run in (*listed, detail["run"]):
        assert (run["status"], run["error"]) == ("failed", "grade: timed_out")
        validate_against(api, "RunSummary", run)


def test_tidy_a_listed_runs_error_is_shown_errors_never_the_stored_message(rig):  # noqa: F811
    _row(rig, status="failed", error="ask: RuntimeError: secret host and token text")
    detail = rig.get(f"/runs/{RUN_A}").json()
    assert detail["error"] == "ask: RuntimeError"
    assert [run["error"] for run in _listed_runs(rig)] == ["ask: RuntimeError", "ask: RuntimeError"]


def test_tidy_a_run_with_no_error_lists_null(rig):  # noqa: F811
    _row(rig, status="succeeded", error=None)
    assert [run["error"] for run in _listed_runs(rig)] == [None, None]


def test_tidy_a_benchmarks_latest_run_carries_its_runs_error(rig, monkeypatch):  # noqa: F811
    _scope(rig, benchmark_version=1)
    _row(rig, status="failed", error="prepare: genie_one_mcp missing", ref=_name("finance_revenue", 1),
         run_id=GENERATED_RUN, scope_id="finance-revenue", phase="prepare", started_at="2026-12-03T09:00:00+00:00")
    rig.warehouse.insert("questions", run_id=GENERATED_RUN, question_id="q-1", kind="target",
                         question="What was net revenue?", expectations_json="{}")
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    response = rig.get("/benchmarks", headers=MEMBER)
    assert response.status_code == 200, response.text
    run = {b["benchmark_id"]: b for b in response.json()}["finance_revenue"]["latest_run"]
    assert (run["run_id"], run["status"], run["error"]) == (GENERATED_RUN, "failed", "prepare: genie_one_mcp missing")
    validate_against(contract("api/openapi.yaml"), "ScopeSummaryRun", run)


def test_tidy_an_imported_sets_run_on_the_list_keeps_its_error():
    run = SimpleNamespace(run_id=RUN_A, status="cancelled", started_at=datetime(2026, 12, 6, tzinfo=UTC), finished_at=None,
                          triggered_by="admin@example.com", headline=None, fixes_waiting=None, error="grade: cancelled")
    assert benchmarks._set_run(run).error == "grade: cancelled"
    assert benchmarks._set_run(SimpleNamespace(**{**vars(run), "error": None})).error is None
