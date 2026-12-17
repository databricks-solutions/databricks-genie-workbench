"""A conversation's replay (replay only): its turns asked verbatim, in order, in one Genie One
conversation through the scripted-conversation driver (``session.run_session``). The one replay path for both item
kinds: an authored conversation and a generated follow_up (package/benchmark.yaml §5 1.45). No user model writes a
turn and no goal check ends it early, so every turn is asked and every turn's ground truth applies. Each turn writes
its observation (the turn key) and its live trace, and the session judges run once on the conversation (diagnosis 1.12).
Grading each turn on its own ground truth is ``scorers.conversation``'s.
"""

from __future__ import annotations

from datetime import datetime
from typing import Sequence

from genie_one_eval.persona_ask import Route
from genie_one_eval.simulate.session import (Scenario, SessionJudge, SessionResult, SessionSpec, SessionTurns,
                                             finish_session, run_turns)


class _ScriptedTurns:
    """The driver's user model for a replay: turn k is the conversation's k-th question, verbatim. No model call."""

    def __init__(self, questions: Sequence[str]):
        self.questions = list(questions)

    def next_message(self, scenario: Scenario, history: list[dict], *, run_id: str) -> str:
        asked = sum(1 for m in history if m["role"] == "user")
        return self.questions[asked]


class _NeverReached:
    """No goal check: a replay runs every turn (explore mode, the goal check's, isn't run)."""

    def reached(self, scenario: Scenario, history: list[dict], *, run_id: str) -> bool:
        return False


def replay_turns(questions: Sequence[str], *, question_id: str, route: Route, run_id: str, identity: str, store,
                 now: datetime, repeat: int = 1, goal: str = "", session_id: str | None = None) -> SessionTurns:
    """The child half: one session's turns asked in order on ``route``, in one Genie One conversation, each
    observation recorded to ``store``. No trace and no judge: ``finish_session`` does those on the submitter's side."""
    if len(questions) < 2:
        raise ValueError("questions: a conversation has at least two turns")
    scenario = Scenario(question_id=question_id, persona=route.persona, goal=goal, opening=questions[0],
                        max_turns=len(questions))
    return run_turns(SessionSpec(scenario, route, repeat), run_id=run_id, identity=identity, store=store, now=now,
                     user_model=_ScriptedTurns(questions), goal_check=_NeverReached(), session_id=session_id)


def replay(questions: Sequence[str], *, question_id: str, route: Route, run_id: str, identity: str, store,
           now: datetime, judge: SessionJudge, tracer=None, repeat: int = 1, goal: str = "") -> SessionResult:
    """One session of the conversation: its questions in order on ``route`` (one role), one Genie One conversation,
    then its traces and verdict (replay_turns, then finish_session)."""
    turns = replay_turns(questions, question_id=question_id, route=route, run_id=run_id, identity=identity, store=store,
                         now=now, repeat=repeat, goal=goal)
    return finish_session(turns, run_id=run_id, judge=judge, store=store, tracer=tracer)
