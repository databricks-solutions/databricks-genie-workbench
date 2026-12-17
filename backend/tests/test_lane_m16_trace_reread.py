"""(review of 's verdict-time trace re-read): the re-read never raises. When the trace is found but
writing it back onto the answer's observation fails, the verdict is still recorded on the found trace (the next read
finds it again), never a 500 with nothing recorded. 's rig: real local MLflow, a fake store."""

from __future__ import annotations

from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_lane_b15_trace_reread import (  # noqa: F401 (the fixture)
    ASKER, INTERACTIVE, REF, _ask_whose_read_back_runs_out, _obs, _settings, local_mlflow,
)


class _FailingStore:
    def upsert_observation(self, obs, created_at=None):
        raise ConnectionError("the warehouse is away")


def test_a_found_trace_is_graded_even_when_writing_it_back_fails(local_mlflow, monkeypatch):  # noqa: F811
    stored = _ask_whose_read_back_runs_out(monkeypatch, _obs())
    recorded = []

    def record(**kw):
        recorded.append(kw)
        return {"recorded": True, "trace_id": kw["trace_id"], "assessment_id": "a-1"}

    out = live.record_verdict(
        REF, principal=ASKER, verdict="right", note=None, run_config_of=lambda run_id: INTERACTIVE,
        observation_of=lambda run_id, question_id, repeat: stored, record=record,
        recover=live.trace_recoverer(_settings(), store=_FailingStore()))
    assert out["recorded"] is True and out["trace_id"]
    assert [r["trace_id"] for r in recorded] == [out["trace_id"]]
