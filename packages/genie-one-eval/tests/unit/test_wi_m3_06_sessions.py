"""WI-M3-06 at the session level: one simulated session is one Genie One conversation, a turn that errors ends
its session, and the sessions run on our own driver with no MLflow simulator path (.2, .3, .5; the
human's SC3), with the per-turn goal check ending a session early. Every ask goes through ``ask.ask_question`` to a fake
target; nothing leaves the process. Synthetic data only.
"""

import ast
import sys
from pathlib import Path

import genie_one_eval
from genie_one_eval import ask
from genie_one_eval.simulate import Scenario, SessionSpec, run_session, simulate
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS
from genie_one_eval.store.fake import FakeSqlEngine

from .wi_m3_06_fakes import (  # noqa: F401 -- _fake_session_traces is an autouse fixture
    IDENTITY, NOW, PERSONA, RUN, RUN_AS, ConversationTarget, FakeJudge, ReachedAt, RecordingStore, ScriptedUserModel,
    _fake_session_traces, analyst_route,
)

SCENARIO = Scenario(question_id="q-analyst-1", persona=PERSONA, goal="Learn how revenue moved last quarter",
                    opening="How did revenue move last quarter?", max_turns=3)
CHECKS = {"knowledge_retention", "conversation_completeness"}


def _run(target, *, scenario=SCENARIO, goal=None, user=None, judge=None, store=None, tracer=None):
    store = store if store is not None else RecordingStore()
    result = run_session(SessionSpec(scenario, analyst_route(target), repeat=1), run_id=RUN, identity=IDENTITY,
                         store=store, now=NOW, user_model=user or ScriptedUserModel(),
                         goal_check=goal or ReachedAt(None), judge=judge or FakeJudge(), tracer=tracer)
    return result, store


def test_wi_m3_06_1_every_turn_carries_one_conversation_id_and_each_observation_its_turn():
    target = ConversationTarget()
    result, store = _run(target)
    # the first ask opens the conversation; every ask after it continues the one Genie One returned
    convs = target.conversations()
    assert convs[0] is None and set(convs[1:]) == {"conv-1"}
    assert [o.turn for o in store.observations] == list(range(1, len(store.observations) + 1))
    assert {o.conversation_id for o in store.observations} == {"conv-1"}
    session_ids = {o.session_id for o in store.observations}
    assert len(session_ids) == 1 and None not in session_ids
    assert len(store.observations) == SCENARIO.max_turns and result.ended == "max_turns"


def test_wi_m3_06_1_ask_question_passes_the_conversation_the_turn_and_the_session_through():
    target = ConversationTarget()
    store = RecordingStore()
    obs = ask.ask_question("Follow-up?", run_id=RUN, identity=IDENTITY, question_id="q-analyst-1", repeat=1,
                           route=analyst_route(target), store=store, now=NOW, conversation_id="conv-9", turn=2,
                           session_id="s-1")
    assert target.asks == [("Follow-up?", "conv-9")]
    assert (obs.turn, obs.session_id, obs.conversation_id) == (2, "s-1", "conv-9")
    assert store.observations == [obs]


def test_wi_m3_06_1_a_plain_ask_carries_no_turn_and_no_session():
    target = ConversationTarget()
    obs = ask.ask_question("Plain?", run_id=RUN, identity=IDENTITY, question_id="q-analyst-1", repeat=1,
                           route=analyst_route(target), store=RecordingStore(), now=NOW)
    assert target.asks == [("Plain?", None)]
    assert (obs.turn, obs.session_id) == (None, None)


def test_wi_m3_06_1_the_turns_of_one_session_are_separate_rows_in_the_store():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval")
    _run(ConversationTarget(), store=store)
    rows = [r for r in engine.tables[store.full(OBSERVATIONS)].rows if r["run_id"] == RUN]
    assert sorted(int(r["turn"]) for r in rows) == list(range(1, SCENARIO.max_turns + 1))  # never one row overwritten


def test_wi_m3_06_2_two_sessions_of_one_persona_use_two_conversations_and_keep_the_role():
    target = ConversationTarget()
    second = Scenario(question_id="q-analyst-2", persona=PERSONA, goal="Find the top region",
                      opening="Which region led?", max_turns=2)
    store = RecordingStore()
    results = simulate([SessionSpec(SCENARIO, analyst_route(target), 1), SessionSpec(second, analyst_route(target), 1)],
                       run_id=RUN, identity=IDENTITY, store=store, now=NOW, user_model=ScriptedUserModel(),
                       goal_check=ReachedAt(None), judge=FakeJudge(), max_workers=2)
    convs = [{o.conversation_id for o in r.turns} for r in results]
    assert all(len(c) == 1 for c in convs)  # each session stays in one conversation
    assert convs[0] != convs[1]  # and the two sessions use two
    assert {(o.persona, o.run_as) for o in store.observations} == {(PERSONA, RUN_AS)}  # no session switches role


def test_wi_m3_06_2_sessions_run_concurrently_and_the_identitys_concurrency_limit_holds_across_them():
    # The fake counts the asks in flight and enforces nothing: the identity's limit is what simulate is given as
    # max_workers, so the in-flight count can't pass it unless the driver runs more sessions than that.
    limit = 2
    target = ConversationTarget(delay=0.05)
    specs = [SessionSpec(Scenario(question_id=f"q-{i}", persona=PERSONA, goal="g", opening=f"Question {i}?",
                                  max_turns=2), analyst_route(target), 1) for i in range(limit * 2)]
    results = simulate(specs, run_id=RUN, identity=IDENTITY, store=RecordingStore(), now=NOW,
                       user_model=ScriptedUserModel(), goal_check=ReachedAt(None), judge=FakeJudge(),
                       max_workers=limit)
    assert all(r.ended == "max_turns" for r in results) and len(results) == len(specs)  # every session ran
    assert target.max_in_flight <= limit  # the limit held across the sessions
    assert target.max_in_flight > 1  # and the sessions did run at once, not one after another


def test_wi_m3_06_3_a_turn_that_errors_ends_the_session_and_keeps_the_completed_turns():
    target = ConversationTarget(error_at_turn=2)
    judge = FakeJudge()
    result, store = _run(target, judge=judge)
    assert result.ended == "turn_errored"
    assert len(target.asks) == 2  # the session stopped at the errored turn: nothing asked after it
    assert [(o.turn, o.status) for o in store.observations] == [(1, "completed"), (2, "error")]
    assert judge.asked == []  # no judge ran on an errored session
    assert {(s.check_id, s.outcome, s.reason) for s in store.scores} == {
        (c, "not_evaluable", "turn_errored") for c in CHECKS}


def test_wi_m3_06_3_a_turn_the_target_raises_on_is_a_turn_error_too():
    target = ConversationTarget(raise_at_turn=2)
    result, store = _run(target)
    assert result.ended == "turn_errored"
    assert len(target.asks) == 2
    assert {(s.outcome, s.reason) for s in store.scores} == {("not_evaluable", "turn_errored")}
    # The raised turn is recorded as its own error observation, with an allow-listed code
    # and the session's turn and ID, and the session ends there (no third turn is asked)
    raised = [o for o in store.observations if o.turn == 2]
    assert [(o.status, o.error.code, o.session_id) for o in raised] == [("error", "ask_raised", result.session_id)]
    assert [o.turn for o in store.observations] == [1, 2]


def test_wi_m3_06_3_a_user_model_that_fails_ends_the_session_and_no_judge_runs():
    target = ConversationTarget()
    judge = FakeJudge()
    result, store = _run(target, user=ScriptedUserModel(raise_on_call=1), judge=judge)
    assert result.ended == "user_model_errored"
    assert len(target.asks) == 1 and [o.turn for o in store.observations] == [1]
    assert judge.asked == []
    assert {(s.outcome, s.reason) for s in store.scores} == {("not_evaluable", "user_model_errored")}


def test_wi_m3_06_goal_reached_ends_the_session_early_so_the_script_is_a_maximum():
    target = ConversationTarget()
    result, store = _run(target, goal=ReachedAt(1))
    assert result.ended == "goal"
    assert len(target.asks) == 1
    assert [o.turn for o in store.observations] == [1]


def test_wi_m3_06_5_the_sessions_run_on_our_driver_with_no_mlflow_simulator_path(monkeypatch):
    """AC-WI-M3-06.5, restated: the scripted sessions run on our own driver, every model call through the gateway
    seam; there is no MLflow simulator path. The package imports no mlflow.genai.simulators, and a session still runs
    with that module blocked."""
    simulate_dir = Path(genie_one_eval.__file__).parent / "simulate"
    for path in simulate_dir.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom):
                assert not (node.module or "").startswith("mlflow.genai.simulators"), path.name
            if isinstance(node, ast.Import):
                assert not any(a.name.startswith("mlflow.genai.simulators") for a in node.names), path.name
    monkeypatch.setitem(sys.modules, "mlflow.genai.simulators", None)
    target = ConversationTarget()
    second = Scenario(question_id="q-analyst-2", persona=PERSONA, goal="g", opening="Second?", max_turns=2)
    store = RecordingStore()
    results = simulate([SessionSpec(SCENARIO, analyst_route(target), 1), SessionSpec(second, analyst_route(target), 1)],
                       run_id=RUN, identity=IDENTITY, store=store, now=NOW, user_model=ScriptedUserModel(),
                       goal_check=ReachedAt(None), judge=FakeJudge(), max_workers=1)
    assert [r.ended for r in results] == ["max_turns", "max_turns"]
    first, second_session = results
    assert [o.turn for o in first.turns] == list(range(1, SCENARIO.max_turns + 1))
    assert [o.turn for o in second_session.turns] == list(range(1, second.max_turns + 1))
    assert len({o.conversation_id for o in first.turns}) == 1
    assert len({o.conversation_id for o in second_session.turns}) == 1
    assert {o.conversation_id for o in first.turns} != {o.conversation_id for o in second_session.turns}
    assert target.asks[0][0] == SCENARIO.opening  # the first turn is the scenario's own opening


def test_wi_m3_06_session_observations_are_on_their_session_repeat():
    result, store = _run(ConversationTarget())
    assert {o.repeat for o in store.observations} == {1}
    assert all(o.question_id == SCENARIO.question_id and o.persona == PERSONA for o in store.observations)
