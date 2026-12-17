"""One scripted conversation, one session (AC-WI-M3-06.1 to .4).

A session asks its turns through ``ask.ask_question`` with the route its persona resolved once: no second client, and
no role switch between turns. Its first ask opens a Genie One conversation; every later turn of the
session continues that one, so the session maps to exactly one conversation. Each turn is recorded as an observation
with its ``turn``, and a live trace of the turn goes out through the tracer.

A turn that errors ends the session at that turn, the completed turns are kept, and the session's verdict is
``not_evaluable`` with reason ``turn_errored``. A session that finishes is judged once by the two session
judges, on its own turns, and the verdict is written once. The judges are MLflow's text through
make_judge on the route and uncalibrated: they sit in no measure. The per-turn goal check ends a
session early, so the script's length is a maximum.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from genie_one_eval import ask
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.persona_ask import Route, labelled
from genie_one_eval.scorers.ai import GraderError, Verdict, knowledge_retention_verdict
from genie_one_eval.scorers.prompts import KNOWLEDGE_RETENTION_V1, SESSION_JUDGE_PROMPTS
from genie_one_eval.simulate.trace import NullTracer, target_name
from genie_one_eval.tracing.session import load_session

TURN_ERRORED = "turn_errored"  # the verdict's reason when a turn errored
USER_MODEL_ERRORED = "user_model_errored"  # the verdict's reason when the user model gave no message
NO_TRACE = "no_trace"  # the verdict's reason when no turn trace was written, so there is nothing to judge
ENDED_GOAL = "goal"
ENDED_MAX_TURNS = "max_turns"
GRADER_KIND = "ai"


@dataclass(frozen=True)
class Scenario:
    """One scripted conversation: the question it belongs to, the persona that asks it, the goal the user works toward,
    the opening question, and the most turns it may run (the goal check can end it sooner)."""

    question_id: str
    persona: str
    goal: str
    opening: str
    max_turns: int = 3

    def __post_init__(self) -> None:
        if not isinstance(self.max_turns, int) or self.max_turns < 1:
            raise ValueError("max_turns: a scripted conversation runs at least one turn")


@dataclass(frozen=True)
class SessionSpec:
    """One session to run: its scenario, the route its persona asks through (its asking group's target), and its 1-based repeat."""

    scenario: Scenario
    route: Route
    repeat: int


@dataclass
class SessionResult:
    """What a session did: its ID, its turns' observations in order, why it ended (``goal``, ``max_turns``,
    ``turn_errored`` or ``user_model_errored``), and the verdict scores written for it."""

    session_id: str
    scenario: Scenario
    repeat: int
    turns: list[Observation] = field(default_factory=list)
    ended: str = ENDED_MAX_TURNS
    verdict: list[Score] = field(default_factory=list)


class UserModel(Protocol):
    def next_message(self, scenario: Scenario, history: list[dict], *, run_id: str) -> str: ...


class GoalCheck(Protocol):
    def reached(self, scenario: Scenario, history: list[dict], *, run_id: str) -> bool: ...


class SessionJudge(Protocol):
    """scorers.ai.SessionJudge's shape: the verdict of one session judge on the session's traces."""

    def ask(self, prompt, traces, *, run_id: str) -> Verdict: ...


def _verdict_scores(*, run_id: str, scenario: Scenario, repeat: int, reason: str | None,
                    judge: SessionJudge, trace_ids: list[str]) -> list[Score]:
    """The two session judges' rows for one session: all not_evaluable with ``reason`` when the session
    didn't finish (no judge runs); not_evaluable with no_trace when no turn trace was written; else each judge runs on
    the session's turn traces, uncalibrated. KnowledgeRetention is judged on the conversation up to each turn and
    aggregated worst case (scorers.ai.knowledge_retention_verdict), as MLflow's KnowledgeRetention is."""
    scores = []
    for prompt in SESSION_JUDGE_PROMPTS:
        base = dict(run_id=run_id, question_id=scenario.question_id, repeat=repeat, check_id=prompt.id,
                    grader_kind=GRADER_KIND, grader_ref=prompt.ref, persona=scenario.persona)
        if reason is not None:
            scores.append(Score(**base, outcome="not_evaluable", reason=reason))
            continue
        if not trace_ids:
            scores.append(Score(**base, outcome="not_evaluable", reason=NO_TRACE))
            continue
        try:
            traces = load_session(trace_ids)
            if prompt.id == KNOWLEDGE_RETENTION_V1.id:
                per_turn = [judge.ask(prompt, traces[: k + 1], run_id=run_id) for k in range(len(traces))]
                verdict = knowledge_retention_verdict(per_turn)
            else:
                verdict = judge.ask(prompt, traces, run_id=run_id)
        except GraderError as exc:
            scores.append(Score(**base, outcome="not_evaluable", reason=exc.reason))
        except Exception:  # noqa: BLE001 -- a judge that fails is not evaluable; its class never reaches the record
            scores.append(Score(**base, outcome="not_evaluable", reason="grader_error"))
        else:
            answer = "pass" if verdict.passed else "fail"  # JUDGE-1: the verdict is the outcome
            scores.append(Score(**base, outcome=judged_outcome(base["check_id"], verdict=answer),
                                evidence={"verdict": answer, "prompt": prompt.ref}))
    return scores


def ask_turns(messages: list[str], *, route: Route, run_id: str, identity: str, question_id: str, repeat: int,
              store, now: datetime, first_turn: int = 1, session_id: str | None = None) -> list[Observation]:
    """Fixed turns in one new Genie One conversation, through ``ask.ask_question`` on ``route``: the first opens the
    conversation and every later one continues it, each recorded with its turn (``first_turn`` on) and the one session
    ID. The turns asked, in order: a turn that errors is the last one (its observation kept); a turn the target raises
    on ends the turns with nothing recorded for it. No model writes a turn and nothing is judged (a
    memory scenario's setup and its probe; run_session is the scripted conversation's own loop)."""
    sid = session_id or uuid.uuid4().hex
    conversation_id: str | None = None
    asked: list[Observation] = []
    for offset, message in enumerate(messages):
        try:
            obs = ask.ask_question(message, run_id=run_id, identity=identity, question_id=question_id, repeat=repeat,
                                   route=route, store=store, now=now, conversation_id=conversation_id,
                                   turn=first_turn + offset, session_id=sid)
        except Exception:  # noqa: BLE001 -- the target raised: the turns end here, its class never recorded
            break
        asked.append(obs)
        if obs.status == "error":
            break
        conversation_id = conversation_id or obs.conversation_id
    return asked


@dataclass
class SessionTurns:
    """A session's child half: its scenario, repeat, ID and the target it was asked through, each
    turn's message and observation in order, and why it ended. It holds no trace and no verdict: ``finish_session``
    writes both, on the app's side of a group run."""

    scenario: Scenario
    repeat: int
    session_id: str
    target: str
    messages: list[str] = field(default_factory=list)
    turns: list[Observation] = field(default_factory=list)
    ended: str = ENDED_MAX_TURNS


def _raised_turn(exc: BaseException, spec: SessionSpec, *, run_id: str, identity: str, store, now: datetime, turn: int,
                 session_id: str) -> Observation:
    """The observation of a turn the target raised on: an error with the same allow-listed
    code as a question the child couldn't ask, its words fixed, never the exception's message. The turn's persona, its
    group and its place in the session are set as they are for any turn, so the record reads like the others."""
    obs = ask.failed_ask(exc, run_id=run_id, question_id=spec.scenario.question_id, repeat=spec.repeat, identity=identity,
                     now=now)
    obs = labelled(obs, spec.route.persona, spec.route.run_as).model_copy(update={"turn": turn, "session_id": session_id})
    store.upsert_observation(obs, created_at=now)
    return obs


def run_turns(spec: SessionSpec, *, run_id: str, identity: str, store, now: datetime, user_model: UserModel,
              goal_check: GoalCheck, session_id: str | None = None) -> SessionTurns:
    """The session's turn loop, turn by turn through ``spec.route``: each turn asked through ``ask.ask_question``, which
    records its observation to ``store``, and the conversation continued after turn 1. No trace is written and no judge
    runs (that is ``finish_session``). The user model writes every turn after the first, which is the scenario's
    opening. A user model that gives no message ends the session with ``user_model_errored``; a turn the target raises
    on ends it with ``turn_errored``; a goal check that fails counts as not reached, so the script runs on."""
    scenario = spec.scenario
    # resolved before any ask: the trace records the target that was used
    turns = SessionTurns(scenario=scenario, repeat=spec.repeat, session_id=session_id or uuid.uuid4().hex,
                         target=target_name(spec.route.target))
    history: list[dict] = []
    conversation_id: str | None = None
    for turn in range(1, scenario.max_turns + 1):
        if turn == 1:
            message = scenario.opening
        else:
            try:
                message = user_model.next_message(scenario, list(history), run_id=run_id)
            except Exception:  # noqa: BLE001 -- a failed model call ends the session; its class is never recorded
                turns.ended = USER_MODEL_ERRORED
                break
        try:
            obs = ask.ask_question(message, run_id=run_id, identity=identity, question_id=scenario.question_id,
                                   repeat=spec.repeat, route=spec.route, store=store, now=now,
                                   conversation_id=conversation_id, turn=turn, session_id=turns.session_id)
        except Exception as exc:  # noqa: BLE001 -- the target raised: this turn's error is its observation, and the session ends
            obs = _raised_turn(exc, spec, run_id=run_id, identity=identity, store=store, now=now, turn=turn,
                               session_id=turns.session_id)
            turns.messages.append(message)
            turns.turns.append(obs)
            turns.ended = TURN_ERRORED
            break
        turns.messages.append(message)
        turns.turns.append(obs)
        if obs.status == "error":
            turns.ended = TURN_ERRORED
            break
        conversation_id = conversation_id or obs.conversation_id
        history.append({"role": "user", "content": message})
        history.append({"role": "assistant", "content": obs.final_answer or ""})
        try:
            done = goal_check.reached(scenario, list(history), run_id=run_id)
        except Exception:  # noqa: BLE001 -- a goal check that fails: not reached, the script runs on
            done = False
        if done:
            turns.ended = ENDED_GOAL
            break
    return turns


def finish_session(turns: SessionTurns, *, run_id: str, judge: SessionJudge, store, tracer=None) -> SessionResult:
    """The session's parent half: each turn's live trace (``tracer.turn``, see simulate.trace), then the verdict written
    once from the two session judges on the session's own turn traces. The observations were recorded when the turns
    were asked. ``tracer`` None writes no trace, so the verdict is not evaluable (no_trace)."""
    tracer = tracer if tracer is not None else NullTracer()
    scenario = turns.scenario
    trace_ids: list[str] = []  # the turns' live traces, in order: the session judges read them
    for turn, (message, obs) in enumerate(zip(turns.messages, turns.turns), start=1):
        trace_id = tracer.turn(run_id=run_id, session_id=turns.session_id, turn=turn, persona=scenario.persona,
                               question_id=scenario.question_id, target=turns.target, message=message,
                               answer=(obs.final_answer or "") if obs.status != "error" else "")
        if trace_id is not None:
            trace_ids.append(trace_id)
    reason = turns.ended if turns.ended in (TURN_ERRORED, USER_MODEL_ERRORED) else None
    verdict = _verdict_scores(run_id=run_id, scenario=scenario, repeat=turns.repeat, reason=reason,
                              judge=judge, trace_ids=trace_ids)
    store.upsert_scores(verdict)  # written once, at the session's end
    return SessionResult(session_id=turns.session_id, scenario=scenario, repeat=turns.repeat,
                         turns=list(turns.turns), ended=turns.ended, verdict=verdict)


def run_session(spec: SessionSpec, *, run_id: str, identity: str, store, now: datetime, user_model: UserModel,
                goal_check: GoalCheck, judge: SessionJudge, tracer=None,
                session_id: str | None = None) -> SessionResult:
    """Run one session turn by turn through ``spec.route``, record each turn, then write its verdict once: the turn loop
    (run_turns) and the session's parent half (finish_session), in one call.

    ``tracer`` takes each turn's live trace (``turn``, see simulate.trace); None writes none."""
    turns = run_turns(spec, run_id=run_id, identity=identity, store=store, now=now, user_model=user_model,
                      goal_check=goal_check, session_id=session_id)
    return finish_session(turns, run_id=run_id, judge=judge, store=store, tracer=tracer)
