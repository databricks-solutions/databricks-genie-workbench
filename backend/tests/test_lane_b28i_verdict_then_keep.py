""": grade -> keep never refuses its own write. A Right just recorded is the
caller's current verdict for every read-back the app makes (GET /ask/{ref}/verdict, Chat's notes check, accept_answer),
while the Unity Catalog trace store hasn't shown it yet. MLflow is a lagging fake here; synthetic data only."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_live_ask as live
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.tracing import verdict as verdict_mod

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:q-1:1"
ME = "1001"
TRACE = "trace:/cat_a.schema_b.g1e_trace/" + "0" * 32
T0 = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)


class LaggingMlflow:
    """Acknowledges each verdict write at once, and shows none of them in get_trace (the UC store's lag)."""

    def __init__(self):
        self.written: list[SimpleNamespace] = []
        self.visible = 0
        self.calls: list[str] = []

    def get_trace(self, trace_id):
        return SimpleNamespace(info=SimpleNamespace(assessments=list(self.written[: self.visible])))

    def _new(self, value, source):
        a = SimpleNamespace(name=verdict_mod.VERDICT_NAME, value=value, source=source, valid=None,
                            assessment_id=f"a-{len(self.written) + 1}")
        self.written.append(a)
        return a

    def log_feedback(self, *, trace_id, name, value, source, rationale=None):
        self.calls.append("log")
        return self._new(value, source)

    def override_feedback(self, *, trace_id, assessment_id, value, source, rationale=None):
        self.calls.append(f"override:{assessment_id}")
        return self._new(value, source)


@pytest.fixture
def lagging(monkeypatch):
    api = LaggingMlflow()
    reset = getattr(verdict_mod, "reset_acknowledged_for_tests", lambda: None)  # absent before the fix: red, not an error
    reset()
    monkeypatch.setattr(verdict_mod, "_get_trace", lambda _api, trace_id: api.get_trace(trace_id))
    monkeypatch.setattr(verdict_mod, "_log_feedback", lambda _api, **kw: api.log_feedback(**kw))
    monkeypatch.setattr(verdict_mod, "_override_feedback", lambda _api, **kw: api.override_feedback(**kw))
    yield api
    reset()


def _observation() -> Observation:
    return Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                       completed_at=T0 + timedelta(seconds=20), polls=2, final_answer="Revenue was 42.",
                       citations=[], trace_id=TRACE, trace_status="ok")


READERS = dict(principal=ME, run_config_of=lambda run_id: {"mode": "interactive", "asked_by": ME},
               observation_of=lambda run_id, question_id, repeat: _observation())


def test_b28i_a_right_just_recorded_is_read_back_by_every_reader_before_mlflow_shows_it(lagging):
    written = live.record_verdict(REF, verdict="right", note=None, **READERS)
    assert written["recorded"] is True and lagging.visible == 0  # MLflow's read shows nothing yet
    assert live.read_verdict(REF, **READERS)["verdict"] == "right"  # GET /ask/{ref}/verdict and Chat's notes check
    kept = live.accepted_answer(REF, **READERS)  # accept_answer
    assert (kept["assessment_id"], kept["final_answer"]) == (written["assessment_id"], "Revenue was 42.")


def test_b28i_a_wrong_just_recorded_over_a_right_is_never_kept(lagging):
    live.record_verdict(REF, verdict="right", note=None, **READERS)
    live.record_verdict(REF, verdict="wrong", note=None, **READERS)
    assert lagging.calls == ["log", "override:a-1"]
    with pytest.raises(live.LiveAskNotRight):
        live.accepted_answer(REF, **READERS)
