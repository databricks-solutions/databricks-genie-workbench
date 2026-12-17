"""(cause 2 of the MVP readiness report): recording a verdict never depends on the trace's export having
landed inside the live ask's stream.

A live ask builds its trace and reads it back for a second and a half; an export still on its way then ends the
read-back ``not_read_back``, the answer's observation holds no trace, and the person's verdict, seconds later, was a
409 ``answer_has_no_trace``. Now the verdict reads the trace again, through the one read the live ask's build uses
(tracing/build.landed_trace), finds it by the answer's identity in the chat experiment, records the verdict on it and
writes the trace onto the observation. A trace that never arrives is still the 409. Real local MLflow, as the journeys
use; nothing reaches a workspace."""

from __future__ import annotations

from datetime import UTC, datetime

import mlflow
import pytest
from mlflow import MlflowClient

from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.tracing import build, experiment

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
FOLDER = "/Users/someone/g1e"
AT = datetime(2026, 12, 5, 9, tzinfo=UTC)
REF = f"{RUN}:ask-1:1"
ASKER = "42"
INTERACTIVE = {"mode": "interactive", "run_as": "user", "asked_by": ASKER, "asked_as_user": []}


@pytest.fixture
def local_mlflow(tmp_path, monkeypatch):
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    yield
    mlflow.set_tracking_uri(previous)


class _Store:
    def __init__(self):
        self.written: list[Observation] = []

    def upsert_observation(self, obs, created_at=None):
        self.written.append(obs)


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                        warehouse_id="wh-1", experiment_folder=FOLDER)


def _deps(monkeypatch):
    monkeypatch.setattr(live, "principal_id", lambda token: ASKER)
    monkeypatch.setattr(live, "user_target", lambda settings, token, zone=None: object())
    return live.production_deps(_settings(), "t0ken", caller="member@example.com", session_id="a" * 32)


def _obs(answer: str = "Revenue was 3.9 million.") -> Observation:
    return Observation(run_id=RUN, question_id="ask-1", repeat=1, identity="caller", status="completed", error=None,
                       asked_at=AT, completed_at=AT, error_at=None, polls=1, final_answer=answer,
                       run_as="user", persona="base")


def _ask_whose_read_back_runs_out(monkeypatch, obs: Observation) -> Observation:
    """The live ask's trace step while the export hasn't landed: every read-back finds nothing."""
    monkeypatch.setattr(build, "READ_BACK_DELAYS", ())
    with monkeypatch.context() as m:
        m.setattr(build.mlflow, "get_trace", lambda trace_id, silent=False: None)
        traced = _deps(monkeypatch).trace(obs, Question(id="ask-1", question="What was revenue?"), RUN)
    assert (traced.trace_status, traced.trace_id) == ("failed", None)  # the stream ended with no trace
    return traced


def _grade(stored: Observation, store: _Store, recorded: list[dict]) -> dict:
    def record(**kw):
        recorded.append(kw)
        return {"recorded": True, "trace_id": kw["trace_id"], "assessment_id": "a-1"}

    return live.record_verdict(
        REF, principal=ASKER, verdict="right", note=None, run_config_of=lambda run_id: INTERACTIVE,
        observation_of=lambda run_id, question_id, repeat: stored, record=record,
        recover=live.trace_recoverer(_settings(), store=store))


def test_a_verdict_seconds_later_finds_the_trace_a_live_read_back_ran_out_on(local_mlflow, monkeypatch):
    stored = _ask_whose_read_back_runs_out(monkeypatch, _obs())
    store, recorded = _Store(), []

    written = _grade(stored, store, recorded)

    chat = experiment.ensure_experiment(FOLDER, live.SCOPE)
    trace = MlflowClient().get_trace(written["trace_id"])
    assert trace.info.experiment_id == chat
    assert (trace.info.tags[conventions.RUN_ID], trace.info.tags[conventions.QUESTION_ID]) == (RUN, "ask-1")
    assert [r["trace_id"] for r in recorded] == [trace.info.trace_id]  # the verdict is on the answer's own trace
    assert [(o.trace_id, o.trace_status) for o in store.written] == [(trace.info.trace_id, "ok")]


def test_a_trace_that_never_arrives_is_still_answer_has_no_trace(local_mlflow, monkeypatch):
    stored = _obs().model_copy(update={"trace_status": "failed"})  # no trace was ever exported
    store, recorded = _Store(), []

    with pytest.raises(live.LiveAskNoTrace):
        _grade(stored, store, recorded)
    assert (recorded, store.written) == ([], [])


def test_another_answers_trace_under_the_same_question_is_not_taken(local_mlflow, monkeypatch):
    _ask_whose_read_back_runs_out(monkeypatch, _obs("Revenue was 3.9 million."))
    stored = _obs("Revenue was 4.2 million.").model_copy(update={"trace_status": "failed"})  # asked again, no trace
    store, recorded = _Store(), []

    with pytest.raises(live.LiveAskNoTrace):
        _grade(stored, store, recorded)
    assert (recorded, store.written) == ([], [])
