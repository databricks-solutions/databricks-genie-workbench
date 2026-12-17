"""WI-M3-06 verdicts and traces: a finished session's conversation verdict is written once, its two session
judges' verdicts are their outcomes (JUDGE-1) and sit in no measure, and each live per-turn trace carries the run ID and the
session ID beside the observations. Synthetic data only.
"""

from pathlib import Path

import yaml

from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.report import scorecard
from genie_one_eval.simulate import Scenario, SessionSpec, run_session

from .wi_m3_06_fakes import (  # noqa: F401 -- _fake_session_traces is an autouse fixture
    IDENTITY, NOW, PERSONA, RUN, ConversationTarget, FakeJudge, ReachedAt, RecordingStore, RecordingTracer,
    ScriptedUserModel, _fake_session_traces, analyst_route,
)

REPO = Path(__file__).resolve().parents[4]
SCENARIO = Scenario(question_id="q-analyst-1", persona=PERSONA, goal="Learn how revenue moved",
                    opening="How did revenue move?", max_turns=2)
CHECKS = ("knowledge_retention", "conversation_completeness")


def _run(target, *, judge=None, tracer=None, store=None):
    store = store if store is not None else RecordingStore()
    result = run_session(SessionSpec(SCENARIO, analyst_route(target), repeat=1), run_id=RUN, identity=IDENTITY,
                         store=store, now=NOW, user_model=ScriptedUserModel(), goal_check=ReachedAt(None),
                         judge=judge or FakeJudge(), tracer=tracer if tracer is not None else RecordingTracer())
    return result, store


def test_wi_m3_06_4_a_finished_session_writes_its_conversation_verdict_once_as_the_session_judges_verdicts():
    judge = FakeJudge(passed=True)
    result, store = _run(ConversationTarget(), judge=judge)
    assert len(store.score_writes) == 1  # written once, at the session's end
    assert set(judge.asked) == set(CHECKS)
    assert {s.check_id for s in store.scores} == set(CHECKS)
    assert len(store.scores) == len(CHECKS)  # one row per check for the session
    assert {s.outcome for s in store.scores} == {"pass"}  # JUDGE-1: the verdict is the outcome
    assert {s.evidence["verdict"] for s in store.scores} == {"pass"}  # and rides in the evidence
    assert {(s.run_id, s.question_id, s.repeat, s.persona) for s in store.scores} == {
        (RUN, "q-analyst-1", 1, PERSONA)}


def test_wi_m3_06_4_a_failing_judge_verdict_is_recorded_as_a_fail():
    _, store = _run(ConversationTarget(), judge=FakeJudge(passed=False))
    assert {(s.outcome, s.evidence["verdict"]) for s in store.scores} == {("fail", "fail")}


def test_wi_m3_06_4_the_session_judges_read_the_sessions_own_turns():
    # KnowledgeRetention: the conversation up to each turn, in order; ConversationCompleteness: the whole session.
    judge = FakeJudge()
    tracer = RecordingTracer()
    result, _ = _run(ConversationTarget(), judge=judge, tracer=tracer)
    turns = len(result.turns)
    by_check = {}
    for check, size in zip(judge.asked, judge.sizes):
        by_check.setdefault(check, []).append(size)
    assert by_check["knowledge_retention"] == list(range(1, turns + 1))
    assert by_check["conversation_completeness"] == [turns]
    assert tracer.turns[0]["message"] == SCENARIO.opening
    assert tracer.turns[0]["answer"] == result.turns[0].final_answer


def test_wi_m3_06_4_knowledge_retention_fails_the_session_when_any_turn_fails():
    # MLflow's KnowledgeRetention aggregate is worst case: one "no" turn makes the session "no".
    class FailsOnSecondCall(FakeJudge):
        def ask(self, prompt, traces, *, run_id):
            verdict = super().ask(prompt, traces, run_id=run_id)
            if prompt.id == "knowledge_retention" and len(traces) == 2:
                return verdict.__class__(passed=False, rationale="")
            return verdict

    _, store = _run(ConversationTarget(), judge=FailsOnSecondCall())
    by_check = {s.check_id: s.evidence["verdict"] for s in store.scores}
    assert by_check == {"knowledge_retention": "fail", "conversation_completeness": "pass"}


def test_wi_m3_06_4_a_session_judge_that_fails_is_not_evaluable_and_the_other_still_reads():
    judge = FakeJudge(raise_for=frozenset({"conversation_completeness"}))
    result, store = _run(ConversationTarget(), judge=judge)
    by_check = {s.check_id: s for s in store.scores}
    assert by_check["conversation_completeness"].outcome == "not_evaluable"
    assert by_check["conversation_completeness"].reason
    assert by_check["knowledge_retention"].outcome == "pass"
    assert len(store.score_writes) == 1


def test_wi_m3_06_4_a_session_with_no_turn_trace_is_not_evaluable_and_no_judge_runs():
    from genie_one_eval.simulate import NullTracer

    judge = FakeJudge()
    _, store = _run(ConversationTarget(), judge=judge, tracer=NullTracer())
    assert judge.asked == []
    assert {(s.outcome, s.reason) for s in store.scores} == {("not_evaluable", "no_trace")}


def test_wi_m3_06_4_the_session_judges_sit_in_no_measure_and_place_no_step():
    checks = {c_["id"]: c_ for c_ in
              yaml.safe_load((REPO / "contracts/package/diagnosis.yaml").read_text())["check_ids"]}
    for check in CHECKS:
        assert checks[check]["measure"] is None
        assert checks[check]["step"] is None
        assert checks[check]["tier"] == "ai"
        assert checks[check]["makes_miss"] is False
        tier, measure, _ = scorecard.CHECKS[check]
        assert (tier, measure) == ("ai", None)  # the scorecard reads them, in no percentage
    assert "uncalibrated" in c.FEEDBACK_VALUES


def test_wi_m3_06_6_each_live_turn_trace_carries_the_run_id_and_the_session_id_beside_the_observation():
    tracer = RecordingTracer()
    _, store = _run(ConversationTarget(), tracer=tracer)
    assert len(tracer.turns) == len(store.observations)
    session_ids = {o.session_id for o in store.observations}
    assert len(session_ids) == 1
    for trace, obs in zip(tracer.turns, store.observations):
        assert trace["run_id"] == RUN
        assert trace["session_id"] == obs.session_id
        assert trace["session_id"] != obs.conversation_id  # the session is not the Genie One conversation
        assert (trace["turn"], trace["persona"], trace["question_id"]) == (obs.turn, PERSONA, "q-analyst-1")
    assert {c.RUN_ID, c.SESSION_ID} <= set(c.SIMULATE_TRACE_TAGS)


def test_wi_m3_06_6_the_live_trace_records_the_target_that_was_used():
    # mlflow_conventions targets: the API ask and the MCP ask are both names the trace may record, and each
    # turn records the target its session asked through, not a fixed one.
    from genie_one_eval.targets.genie_one_api import ApiAskTarget
    from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget

    assert {ApiAskTarget.contract_name, GenieOneMcpTarget.contract_name} == set(c.TARGETS)
    for name in c.TARGETS:
        tracer = RecordingTracer()
        _run(ConversationTarget(contract_name=name), tracer=tracer)
        assert {t["target"] for t in tracer.turns} == {name}


def test_wi_m3_06_6_a_target_the_contract_doesnt_name_is_refused_before_any_ask():
    import pytest

    target = ConversationTarget(contract_name="not_a_target")
    with pytest.raises(TypeError):
        _run(target)
    assert target.asks == []
