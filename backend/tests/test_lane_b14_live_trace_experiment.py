"""(the MVP's dev blocker, cause 1 of the readiness report): a live ask's trace lands whole in the chat
experiment, whatever experiment the app process has active.

On Databricks Apps the workbench sets its own MLFLOW_EXPERIMENT_ID, so MLflow's active experiment is the workbench's,
not the chat's. The live ask's trace step (production_deps' trace_obs, through tracing/build.record_trace) must name
the chat experiment for the trace and every span itself, never through the process-global set_experiment or
activate (the app serves concurrent requests). Real local MLflow, as the journeys use; nothing reaches a workspace.
A refused experiment lookup logs the same "trace build failed" line as a refused build, so one log read settles it."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import mlflow
import pytest
from mlflow import MlflowClient

from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.tracing import experiment

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
FOLDER = "/Users/someone/g1e"
AT = datetime(2026, 12, 5, 9, tzinfo=UTC)


@pytest.fixture
def local_mlflow(tmp_path, monkeypatch):
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    # The app's own experiment, active process-wide, as app.yaml's MLFLOW_EXPERIMENT_ID makes it on Apps.
    workbench = MlflowClient().create_experiment("/Shared/genie-workbench")
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", workbench)
    mlflow.set_experiment(experiment_id=workbench)
    yield workbench
    mlflow.set_tracking_uri(previous)


def _deps(monkeypatch):
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    monkeypatch.setattr(live, "user_target", lambda settings, token, zone=None: object())
    settings = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                            warehouse_id="wh-1", experiment_folder=FOLDER)
    return live.production_deps(settings, "t0ken", caller="member@example.com", session_id="a" * 32)


def _obs() -> Observation:
    return Observation(run_id=RUN, question_id="ask-1", repeat=1, identity="caller", status="completed", error=None,
                       asked_at=AT, completed_at=AT, error_at=None, polls=1, final_answer="Revenue was 3.9 million.",
                       run_as="user", persona="base")


def test_a_live_asks_trace_lands_whole_in_the_chat_experiment_whatever_is_active(local_mlflow, monkeypatch):
    traced = _deps(monkeypatch).trace(_obs(), Question(id="ask-1", question="What was revenue?"), RUN)
    assert (traced.trace_status, bool(traced.trace_id)) == ("ok", True)
    chat = mlflow.get_experiment_by_name(experiment.experiment_path(FOLDER, live.SCOPE)).experiment_id
    trace = MlflowClient().get_trace(traced.trace_id)
    assert trace.info.experiment_id == chat
    assert len(trace.data.spans) > 1  # the root and its children, read back together
    client = MlflowClient()
    assert client.search_traces(locations=[local_mlflow]) == []  # nothing in the workbench's experiment
    assert {s.trace_id for s in trace.data.spans} == {traced.trace_id}
    assert mlflow.tracking.fluent._get_experiment_id() == local_mlflow  # the process's active one is untouched


def test_a_refused_experiment_logs_the_trace_build_line_and_the_ask_keeps_its_answer(local_mlflow, monkeypatch, caplog):
    from databricks.sdk.errors import PermissionDenied

    def refused(folder, scope):
        raise PermissionDenied("not allowed")

    monkeypatch.setattr(experiment, "ensure_experiment", refused)
    with caplog.at_level(logging.WARNING):
        traced = _deps(monkeypatch).trace(_obs(), Question(id="ask-1", question="What was revenue?"), RUN)
    assert (traced.trace_status, traced.trace_id, traced.final_answer) == ("failed", None, "Revenue was 3.9 million.")
    assert f"trace build failed: run {RUN} question ask-1 repeat 1: PermissionDenied" in caplog.text
