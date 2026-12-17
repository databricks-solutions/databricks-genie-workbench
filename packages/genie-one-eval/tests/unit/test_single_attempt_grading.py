"""Grading shares the restricted wheel's deadline; expiry is not a missing verdict."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from genie_one_eval import pipeline
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.jobs import execution_limits
from genie_one_eval.scorers import run
from genie_one_eval.tracing import build

from . import test_lane_b28p_group_ask as g
from . import test_wi_m2_02_reread as handoff
from .test_wi_m1_review_r1 import _cfg

TRACE = SimpleNamespace(experiment_id="exp", model_id="model")


@pytest.fixture
def bounded(monkeypatch):
    sleeps = []

    def remaining():
        left = 2 - sum(sleeps)
        if left < 1:
            raise execution_limits.ExecutionStopped("execution_window_expired")
        return left

    monkeypatch.setattr(execution_limits, "single_attempt", lambda: True)
    monkeypatch.setattr(execution_limits, "remaining_seconds", remaining)
    store = g.FakeStore()
    store.upsert_scores = Mock()
    return pipeline.Services(store, files=None, judge=object(), sleep=sleeps.append), sleeps


def test_ingestion_stops_before_another_poll_or_evaluation(bounded, monkeypatch):
    s, sleeps = bounded
    q = Question(id="q0", question="Q0?")
    obs = g._obs(g.RUN, q.id, 1, "1001")
    polls = []

    def missing(ids):
        if ids:
            polls.append(sum(sleeps))
        return {}

    monkeypatch.setattr(build, "record_trace", lambda *_: SimpleNamespace(trace_id="new", trace_status="ok"))
    monkeypatch.setattr(build, "load_traces", missing)
    evaluate = Mock(return_value=run.Evaluation([], []))
    monkeypatch.setattr(run, "evaluate_run", evaluate)
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        pipeline._mlflow_after_scores(g.RUN, _cfg(), [q], {q.id: [obs]}, [], TRACE, s)
    assert sleeps == [1, 1] and polls == [0, 1]
    evaluate.assert_not_called()
    assert s.store.rows[g.RUN]["config_json"] == "{}"


def test_handoff_stops_before_reread_after_expiry(bounded):
    s, sleeps = bounded
    s.store = handoff.Store()
    s.conversations = handoff._reader(listed_from=99)
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        pipeline._joined([handoff._obs("q1", at=0)], s, run_id=g.RUN)
    assert sleeps == [2] and s.conversations.listings == 1


@pytest.mark.parametrize("turn", [False, True], ids=["questions", "turn"])
@pytest.mark.parametrize("failure", ["stopped", "timeout", "late_result"])
def test_evaluation_uses_remaining_time_and_never_falls_back(bounded, monkeypatch, turn, failure):
    s, sleeps = bounded
    budgets = []

    def within(seconds, call):
        budgets.append(seconds)
        if failure == "stopped":
            raise execution_limits.ExecutionStopped("execution_window_expired")
        sleeps.append(seconds)
        if failure == "timeout":
            raise TimeoutError
        return run.Evaluation([], [])

    monkeypatch.setattr(pipeline, "_within", within)
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        if turn:
            t = SimpleNamespace(requests=SimpleNamespace(asked=True), observations=[], question=None, rows=[])
            pipeline._judge_conversation_turns(g.RUN, _cfg(), pipeline._GradedConversations(turns=[t]), TRACE, s)
        else:
            pipeline._mlflow_after_scores(g.RUN, _cfg(), [], {}, [], TRACE, s)
    assert budgets == [2]
    s.store.upsert_scores.assert_not_called()
    assert s.store.rows[g.RUN]["config_json"] == "{}"


@pytest.mark.parametrize("slow", ["observations", "record", "ingestion", "upsert", "error_read"])
def test_slow_grade_io_cannot_carry_work_over_expiry(bounded, monkeypatch, slow):
    s, sleeps = bounded
    q = Question(id="q0", question="Q0?")
    observations = [g._obs(g.RUN, q.id, i, "1001") for i in (1, 2)]
    started = []

    def operation(name):
        started.append((name, sum(sleeps)))
        if name == slow:
            sleeps.append(3)

    def read(_):
        operation("observations")
        if slow == "observations":
            raise TimeoutError
        if slow == "error_read":
            raise OSError
        return observations

    def record(o, *_):
        operation("record")
        return SimpleNamespace(trace_id=f"tr-{o.repeat}", trace_status="ok")

    def load(ids):
        if ids:
            operation("ingestion")
        return dict.fromkeys(ids, True)

    def get(rid):
        operation("error_read")
        return s.store.rows[rid]

    monkeypatch.setattr(s.store, "observations", read)
    monkeypatch.setattr(s.store, "get_run", get)
    monkeypatch.setattr(s.store, "upsert_observation", lambda *a, **k: operation("upsert"))
    monkeypatch.setattr(build, "record_trace", record)
    monkeypatch.setattr(build, "load_traces", load)
    monkeypatch.setattr(build, "in_sync", lambda trace, *_: trace is True)
    evaluate = Mock(return_value=run.Evaluation([], []))
    monkeypatch.setattr(run, "evaluate_run", evaluate)
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        pipeline._mlflow_after_scores(g.RUN, _cfg(), [q], {q.id: observations}, [], TRACE, s)
    assert started[-1] == (slow, 0)
    assert s.store.rows[g.RUN]["config_json"] == "{}"
    s.store.upsert_scores.assert_not_called()
    evaluate.assert_not_called()


@pytest.mark.parametrize("late_failure", [False, True])
def test_slow_turn_trace_does_not_dispatch_again_or_record_a_fallback(bounded, monkeypatch, late_failure):
    s, sleeps = bounded
    q = Question(id="q0", question="Q0?")
    observations = [g._obs(g.RUN, q.id, i, "1001") for i in (1, 2)]
    turn = SimpleNamespace(requests=SimpleNamespace(asked=True), question=q, observations=observations,
                           rows=[], conversation=q, question_turn=1)

    def record(*_):
        sleeps.append(3)
        if late_failure:
            raise TimeoutError
        return SimpleNamespace(trace_id="new", trace_status="ok")

    monkeypatch.setattr(build, "record_trace", record)
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        pipeline._judge_conversation_turns(g.RUN, _cfg(), pipeline._GradedConversations(turns=[turn]), TRACE, s)
    assert sleeps == [3] and not s.store.obs
    assert s.store.rows[g.RUN]["config_json"] == "{}"
    s.store.upsert_scores.assert_not_called()
