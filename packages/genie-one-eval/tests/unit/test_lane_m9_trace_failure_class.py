"""Lane M9 (item 3): a trace build that fails says why in the log, by class, never by message. record_trace's warning
carries the failure's allow-listed class (the route_error rule: an explicit list, else ``other``): a TraceBuildError by
its code, an MLflow error by its class and listed ErrorCode, a listed built-in by its name. No message, URL or path
reaches the log. Synthetic data only; nothing reaches MLflow.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import pytest
from mlflow.exceptions import MlflowException, RestException

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.tracing import build
from genie_one_eval.tracing.build import TraceBuildError, TraceRun, failure_class, record_trace

SECRET = "https://workspace.example.invalid/api/2.0/mlflow/private-detail"
ASKED = datetime(2026, 12, 4, 9, 0, tzinfo=timezone.utc)


def _obs() -> Observation:
    return Observation(run_id="run-synthetic-m9", question_id="q-synthetic-1", repeat=1, identity="app",
                       status="completed", asked_at=ASKED, completed_at=ASKED + timedelta(seconds=2), polls=1,
                       final_answer="answer")


def _run() -> TraceRun:
    return TraceRun(run_id="run-synthetic-m9", scope="chat", set_kind="", experiment_id="123", model_id=None)


def _question() -> Question:
    return Question(id="q-synthetic-1", question="What?", persona="default")


@pytest.mark.parametrize("exc", [
    TraceBuildError.at("not_read_back", "x"),
    RestException({"error_code": "PERMISSION_DENIED", "message": SECRET}),
    MlflowException(SECRET),
    PermissionError(SECRET),
    ConnectionError(SECRET),
    type("SomethingElse", (Exception,), {})(SECRET),
])
def test_m9_a_failed_build_logs_its_class_and_never_its_message(monkeypatch, caplog, exc):
    def boom(*a, **k):
        raise exc

    monkeypatch.setattr(build, "build_trace", boom)
    with caplog.at_level(logging.WARNING, logger=build.log.name):
        out = record_trace(_obs(), _question(), _run())
    assert out.trace_status == "failed"
    text = " ".join(r.getMessage() for r in caplog.records)
    assert "trace build failed" in text
    assert failure_class(exc) in text  # the class the log names is the allow-listed one
    assert SECRET not in text and "private-detail" not in text


def test_m9_the_failure_class_names_what_the_build_met():
    assert failure_class(TraceBuildError.at("not_read_back", "x")) == "TraceBuildError:not_read_back"
    assert failure_class(TraceBuildError.at("spans_missing", "x")) == "TraceBuildError:spans_missing"
    assert failure_class(TraceBuildError("x")) == "TraceBuildError"
    assert failure_class(RestException({"error_code": "PERMISSION_DENIED", "message": SECRET})) == (
        "MlflowError:PERMISSION_DENIED")
    assert failure_class(MlflowException(SECRET)).startswith("MlflowError:")
    assert failure_class(PermissionError(SECRET)) == "PermissionError"
    assert failure_class(type("SomethingElse", (Exception,), {})(SECRET)) == "other"  # off the list: no reflection


def test_m9_a_code_or_error_code_off_its_list_is_never_written():
    assert failure_class(TraceBuildError.at("made up text", "x")) == "TraceBuildError"
    named = failure_class(RestException({"error_code": "NOT_A_CODE " + SECRET, "message": "m"}))
    assert named.startswith("MlflowError") and "NOT_A_CODE" not in named and SECRET not in named

    class OddCode(Exception):
        error_code = "NOT_A_CODE " + SECRET

    assert failure_class(OddCode()) == "other"


def test_m9_each_trace_build_error_the_builder_raises_carries_a_listed_code(monkeypatch):
    # The read-back that never finds the trace, and an observation with no end time: each failure names its step.
    obs = _obs()
    with pytest.raises(TraceBuildError) as no_end:
        build.build_trace(obs.model_copy(update={"completed_at": None}), _question(), _run())
    assert no_end.value.code in build.TRACE_BUILD_CODES
    with pytest.raises(TraceBuildError) as no_experiment:
        build.build_trace(obs, _question(), TraceRun(run_id=obs.run_id, scope="chat", set_kind="",
                                                     experiment_id=None, model_id=None))
    assert no_experiment.value.code in build.TRACE_BUILD_CODES
