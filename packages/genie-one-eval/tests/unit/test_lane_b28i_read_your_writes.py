"""Lane B28i (the lead's walk 3; mlflow_conventions 1.44 assessments.human_verdict.read_your_writes).

On a Unity Catalog trace, MLflow's get_trace read lagged a verdict log_feedback had just acknowledged, so Chat's notes
check and accept_answer refused the caller's own Right. A verdict just recorded is now the one read: the write MLflow
acknowledged is laid over MLflow's read until that read holds it. The fake MLflow here acknowledges each write at once
and shows it in get_trace only when told to, as the UC store did. Synthetic data only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.tracing import verdict

TRACE = "trace:/cat_a.schema_b.g1e_trace/" + "0" * 32
ME, OTHER = "1001", "2002"


class LaggingMlflow:
    """Writes are acknowledged at once; get_trace shows only the assessments ``publish`` has let through."""

    def __init__(self):
        self.written: list[SimpleNamespace] = []
        self.visible = 0
        self.calls: list[str] = []

    def publish(self, n: int | None = None):
        self.visible = len(self.written) if n is None else n

    def get_trace(self, trace_id):
        return SimpleNamespace(info=SimpleNamespace(assessments=list(self.written[: self.visible])))

    def _new(self, value, source, valid=None):
        a = SimpleNamespace(name=verdict.VERDICT_NAME, value=value, source=source, valid=valid,
                            assessment_id=f"a-{len(self.written) + 1}")
        self.written.append(a)
        return a

    def log_feedback(self, *, trace_id, name, value, source, rationale=None):
        self.calls.append("log")
        return self._new(value, source)

    def override_feedback(self, *, trace_id, assessment_id, value, source, rationale=None):
        self.calls.append(f"override:{assessment_id}")
        for a in self.written:
            if a.assessment_id == assessment_id:
                a.valid = False
        return self._new(value, source)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    verdict.reset_acknowledged_for_tests()
    clock = [1000.0]
    monkeypatch.setattr(verdict, "_now", lambda: clock[0])
    yield clock
    verdict.reset_acknowledged_for_tests()


def _current(api, who=ME):
    return verdict.current_verdict(trace_id=TRACE, source_id=who, mlflow_api=api)


def test_b28i_a_verdict_just_recorded_is_the_one_read_before_mlflow_shows_it():
    api = LaggingMlflow()
    written = verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    assert written.recorded and written.assessment_id == "a-1"
    assert _current(api) == verdict.VerdictState(verdict="right", assessment_id="a-1")  # MLflow shows none yet


def test_b28i_the_same_verdict_again_writes_nothing_while_mlflow_lags():
    api = LaggingMlflow()
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    again = verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    assert (again.recorded, again.assessment_id, api.calls) == (False, "a-1", ["log"])


def test_b28i_a_changed_verdict_overrides_the_acknowledged_one_not_a_second_log():
    api = LaggingMlflow()
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    changed = verdict.record_verdict(trace_id=TRACE, verdict="wrong", source_id=ME, mlflow_api=api)
    assert api.calls == ["log", "override:a-1"]
    assert _current(api) == verdict.VerdictState(verdict="wrong", assessment_id=changed.assessment_id)
    api.publish(1)  # MLflow now shows a-1 (still valid in its view) but not yet a-2
    assert _current(api).verdict == "wrong"


def test_b28i_once_mlflow_shows_the_write_its_read_alone_counts():
    api = LaggingMlflow()
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    api.publish()
    api.written[0].value = "wrong"  # MLflow's own answer from now on, whatever it is
    assert _current(api).verdict == "wrong"


def test_b28i_an_acknowledged_write_is_carried_for_a_bounded_time_only(_fresh):
    api = LaggingMlflow()
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    _fresh[0] += verdict.ACKNOWLEDGED_FOR_S + 1
    assert _current(api) == verdict.VerdictState(verdict=None, assessment_id=None)


def test_b28i_another_persons_write_is_never_laid_over_my_read():
    api = LaggingMlflow()
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=OTHER, mlflow_api=api)
    assert _current(api, ME) == verdict.VerdictState(verdict=None, assessment_id=None)


def test_b28i_the_carried_time_is_the_contracts():
    from genie_one_eval.contracts import mlflow_conventions as conventions

    assert verdict.ACKNOWLEDGED_FOR_S == conventions.HUMAN_VERDICT_ACKNOWLEDGED_FOR_S == 900
