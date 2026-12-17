"""WI-M3-05 and WI-M3-21.6 at 5.2: who each question is recorded as asking, failing closed.

A question's persona is resolved before it is asked. ``base`` is the run's own asking group with no persona.
A persona asks as its own asking group, through the asking run the group path submits (``group_ask.group_for``). When
a persona can't be asked, the ask is recorded as an error with code ``persona_unavailable`` and no target is
called. Nothing falls back to another identity for a persona. Every failure is recorded by its class only:
no message, no token.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from genie_one_eval.contracts.observation import Observation, ObservationError

BASE = "base"  # the run's base questions, with no persona
PERSONA_UNAVAILABLE = "persona_unavailable"  # observation 1.16 error code; grading reads it as not_evaluable


@dataclass(frozen=True)
class PersonaRow:
    """One registered persona's role group, and whether an admin confirmed the group evaluation-only (uc 1.39)."""

    role_group: str
    evaluation_only_confirmed: bool


@dataclass(frozen=True)
class Route:
    """Who asks one question's repeat. ``target`` is None when the persona is unavailable: nothing is asked."""

    persona: str
    run_as: str | None
    target: object | None
    unavailable: bool = False
    reason: str | None = None  # why it's unavailable, when known; never a message


def unavailable(*, run_id: str, question_id: str, repeat: int, identity: str, persona: str, run_as: str | None,
                now: datetime, reason: str | None = None) -> Observation:
    """The recorded ask of a persona whose group can't be used: an error with code ``persona_unavailable``
    (observation 1.16). Nothing was sent, so polls is 0. ``reason`` is a fixed code (never a message), when known."""
    return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity, status="error",
                       error=ObservationError(code=PERSONA_UNAVAILABLE, message=reason or "persona unavailable",
                                              retryable=False),
                       asked_at=now, error_at=now, polls=0, persona=persona, run_as=run_as)


def labelled(obs: Observation, persona: str, run_as: str | None) -> Observation:
    """The observation with who asked it: ``base`` and no role, or the persona and its role group."""
    return obs.model_copy(update={"persona": persona, "run_as": run_as})
