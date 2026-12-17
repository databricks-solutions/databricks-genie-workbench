"""(the live dev smoke): after one live ask and one Right on dev, the app's log alone says which way the trace
went, so the first log read after the demo walk is decisive ( lists the lines).

- A live ask whose trace landed logs one line that says so, with its trace; a failed build keeps 's one line.
- A verdict that had to read the trace again logs whether it found it, and a failed re-read names the allow-listed
  class (build.failure_class), as the build's own line does. Never a message.
Real local MLflow, as the journeys use; nothing reaches a workspace."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import mlflow
import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.tracing import build, experiment

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
FOLDER = "/Users/someone/g1e"
AT = datetime(2026, 12, 5, 9, tzinfo=UTC)


@pytest.fixture
def local_mlflow(tmp_path, monkeypatch):
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    yield
    mlflow.set_tracking_uri(previous)


class _Store:
    def upsert_observation(self, obs, created_at=None):
        pass


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                        warehouse_id="wh-1", experiment_folder=FOLDER)


def _deps(monkeypatch):
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    monkeypatch.setattr(live, "user_target", lambda settings, token, zone=None: object())
    return live.production_deps(_settings(), "t0ken", caller="member@example.com", session_id="a" * 32)


def _obs() -> Observation:
    return Observation(run_id=RUN, question_id="ask-1", repeat=1, identity="caller", status="completed", error=None,
                       asked_at=AT, completed_at=AT, error_at=None, polls=1, final_answer="Revenue was 3.9 million.",
                       run_as="user", persona="base")


QUESTION = Question(id="ask-1", question="What was revenue?")


def _lines(caplog, level) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == level and RUN in r.getMessage()]


def test_a_live_ask_whose_trace_landed_logs_it_with_its_trace(local_mlflow, monkeypatch, caplog):
    with caplog.at_level(logging.INFO):
        traced = _deps(monkeypatch).trace(_obs(), QUESTION, RUN)
    assert traced.trace_status == "ok"
    ok = _lines(caplog, logging.INFO)
    assert len(ok) == 1 and traced.trace_id in ok[0] and "ask-1" in ok[0]
    assert _lines(caplog, logging.WARNING) == []


def test_a_re_read_that_finds_the_trace_logs_it_and_one_that_finds_none_says_so(local_mlflow, monkeypatch, caplog):
    monkeypatch.setattr(build, "READ_BACK_DELAYS", ())
    with monkeypatch.context() as m:
        m.setattr(build.mlflow, "get_trace", lambda trace_id, silent=False: None)
        stored = _deps(monkeypatch).trace(_obs(), QUESTION, RUN)
    recover = live.trace_recoverer(_settings(), store=_Store())
    caplog.clear()
    with caplog.at_level(logging.INFO):
        found = recover(stored)
    assert found.trace_id and [line for line in _lines(caplog, logging.INFO) if found.trace_id in line]

    caplog.clear()
    other = _obs().model_copy(update={"question_id": "ask-2", "trace_status": "failed"})
    with caplog.at_level(logging.INFO):
        assert recover(other).trace_id is None
    none = [r for r in caplog.records if "ask-2" in r.getMessage()]
    assert [r.levelno for r in none] == [logging.WARNING]


def test_a_failed_re_read_names_the_allow_listed_class_as_the_build_line_does(local_mlflow, monkeypatch, caplog):
    from databricks.sdk.errors import PermissionDenied

    def refused(*args, **kwargs):
        raise PermissionDenied("not allowed: secret detail")

    monkeypatch.setattr(build.mlflow, "search_traces", refused)
    stored = _obs().model_copy(update={"trace_status": "failed"})
    experiment.ensure_experiment(FOLDER, live.SCOPE)
    with caplog.at_level(logging.INFO):
        assert live.trace_recoverer(_settings(), store=_Store())(stored).trace_id is None
    failed = _lines(caplog, logging.WARNING)
    assert len(failed) == 1 and failed[0].endswith(build.failure_class(PermissionDenied("x")))
    assert "secret detail" not in caplog.text
