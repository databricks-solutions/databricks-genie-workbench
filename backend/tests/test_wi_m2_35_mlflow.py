"""RunSummary.mlflow, "Not recorded in MLflow".

api 1.12 RunMlflow, decided from the runs row only, in the contract's order.
One test per reason, and the R-07 rows of `
"""

from __future__ import annotations

import json

import pytest

from backend.services.genie_one_eval_results import run_mlflow
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    QS_DIR,
    RUN_A,
    contract,
    g1e,
    validate_against,
)

FOLDER = {"experiment_folder": "/Users/app-sp/genie-one-eval"}


def _row(status="failed", error=None, mlflow_run_id=None, config=FOLDER):
    """A runs row as the summary read returns it, with the config's folder extracted."""
    readable = isinstance(config, dict)
    folder = config.get("experiment_folder") if readable else None
    return {"status": status, "error": error, "mlflow_run_id": mlflow_run_id,
            "mlflow_experiment_folder": folder, "config_readable": 1 if readable else 0}


def _mlflow(**kwargs) -> tuple:
    m = run_mlflow(_row(**kwargs))
    return m.status, m.reason, m.step


def test_wi_m2_35_mlflow_recorded_shows_no_line():
    for status in ("succeeded", "partial", "failed", "running"):
        assert _mlflow(status=status, mlflow_run_id="abc") == ("recorded", None, None)


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m2_35_mlflow_pending_while_preparing(status):
    assert _mlflow(status=status) == ("pending", None, None)
    assert _mlflow(status=status, error="prepare: mlflow_unavailable:run X") == (
        "pending", None, None)


@pytest.mark.parametrize("step", ["experiment", "dataset_import", "dataset_pin", "run"])
def test_wi_m2_35_mlflow_unavailable_reason_with_step(step):
    assert _mlflow(error=f"prepare: mlflow_unavailable:{step} MlflowException") == (
        "not_recorded", "mlflow_unavailable", step)
    assert _mlflow(error=f"prepare: mlflow_unavailable:{step}") == (
        "not_recorded", "mlflow_unavailable", step)


@pytest.mark.parametrize("error", [
    "prepare: mlflow_unavailable:experiments MlflowException",
    "prepare: mlflow_unavailable: experiment",
    "prepare: mlflow_unavailable:",
    "prepare: mlflow_unavailable:Run X"])
def test_wi_m2_35_mlflow_unknown_step_is_null(error):
    assert _mlflow(error=error) == ("not_recorded", "unknown", None)


@pytest.mark.parametrize("config", [{}, {"experiment_folder": ""}, {"experiment_folder": None}])
def test_wi_m2_35_mlflow_no_folder_reason(config):
    for status in ("succeeded", "failed", "cancelled"):
        assert _mlflow(status=status, config=config) == (
            "not_recorded", "no_experiment_folder", None)


def test_wi_m2_35_mlflow_pre_m2_run_is_no_experiment_folder(g1e):
    """An row (the router's config_json, no folder key) end to end."""
    g1e.warehouse.create_runs_table()
    g1e.warehouse.create_job_tables()
    g1e.warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"{QS_DIR}/finance.yaml", status="succeeded",
        phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=1,
        started_at="2026-10-29T10:00:00+00:00",
        config_json=json.dumps({"schema_version": 1, "eval_identity": "app"}))
    [summary] = g1e.get("/runs").json()
    assert summary["mlflow"] == {"status": "not_recorded", "reason": "no_experiment_folder",
                                 "step": None}
    validate_against(contract("api/openapi.yaml"), "RunSummary", summary)
    detail = g1e.get(f"/runs/{RUN_A}").json()
    assert detail["run"]["mlflow"] == summary["mlflow"]


@pytest.mark.parametrize("status", ["failed", "cancelled"])
def test_wi_m2_35_mlflow_stopped_before_mlflow(status):
    assert _mlflow(status=status, error="prepare: eval_identity scope_unreadable") == (
        "not_recorded", "stopped_before_mlflow", None)
    # An unreadable config_json can't show a folder either way: the status still decides.
    assert _mlflow(status=status, config="{truncated") == (
        "not_recorded", "stopped_before_mlflow", None)


def test_wi_m2_35_mlflow_other_phase_error_not_counted():
    for error in ("grade: mlflow_unavailable:run X", "ask: prepare: mlflow_unavailable:run X",
                  "prepare:mlflow_unavailable:run X", "prepare: mlflow_unavailablex:run X"):
        assert _mlflow(error=error) == ("not_recorded", "stopped_before_mlflow", None), error


def test_wi_m2_35_mlflow_anything_else_is_unknown():
    # A finished run with a folder and no MLflow run (rules it out), or an
    # unreadable config_json on a finished run.
    assert _mlflow(status="succeeded") == ("not_recorded", "unknown", None)
    assert _mlflow(status="partial", config="{truncated") == ("not_recorded", "unknown", None)


def test_wi_m2_35_mlflow_read_error_is_502(g1e):
    """R-07 error: a runs read that fails is the routes' 502, never a made-up mlflow."""
    from backend.services import genie_one_eval_store as store

    def refused(*a, **k):
        raise store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] no SELECT on runs")
    g1e.monkeypatch.setattr(store, "execute", refused)
    for path in ("/runs", f"/runs/{RUN_A}"):
        response = g1e.get(path)
        assert response.status_code == 502, path
        assert "mlflow" not in response.text, path


def test_wi_m2_35_mlflow_through_the_route_reads_delta_only(g1e):
    g1e.warehouse.create_runs_table()
    g1e.warehouse.create_job_tables()
    g1e.warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"{QS_DIR}/finance.yaml", status="failed",
        phase="prepare", triggered_by="admin@example.com", eval_identity="eval_sp", repeats=1,
        started_at="2026-11-03T10:00:00+00:00", error="prepare: mlflow_unavailable:dataset_pin X",
        config_json=json.dumps(FOLDER))
    [summary] = g1e.get("/runs").json()
    assert summary["mlflow"] == {"status": "not_recorded", "reason": "mlflow_unavailable",
                                 "step": "dataset_pin"}
    assert not any("mlflow" in c.lower() for c in g1e.ws.calls)
