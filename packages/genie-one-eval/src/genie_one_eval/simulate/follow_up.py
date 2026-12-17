"""A follow_up item's run (benchmark 1.43, 1.45): a follow_up is a conversation of
origin generated, so it runs through the one replay path, ``simulate.replay``; this name stays for its
callers. Grading each turn against its own key is ``scorers.conversation``'s, through ``scorers.follow_up``.
"""

from __future__ import annotations

from datetime import datetime
from typing import Sequence

from genie_one_eval.persona_ask import Route
from genie_one_eval.simulate.replay import replay
from genie_one_eval.simulate.session import SessionJudge, SessionResult


def run_follow_up(questions: Sequence[str], *, question_id: str, route: Route, run_id: str, identity: str, store,
                  now: datetime, judge: SessionJudge, tracer=None, repeat: int = 1) -> SessionResult:
    """The follow_up's session: its questions in order on ``route`` (one role), one conversation (``replay``)."""
    if len(questions) < 2:
        raise ValueError("questions: a follow_up has at least two turns")
    return replay(questions, question_id=question_id, route=route, run_id=run_id, identity=identity, store=store,
                  now=now, judge=judge, tracer=tracer, repeat=repeat)
