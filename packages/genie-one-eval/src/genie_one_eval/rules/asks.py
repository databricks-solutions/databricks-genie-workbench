"""What one ask is, for a run's ask tally (problem A; the a dev run read "all 2 repeats errored" for a set holding
only a conversation item, because the tally read plain asks alone).

- A plain ask is one unit: its own observation.
- A conversation's repeat is one unit: its turns (turn 1 or more) of one (question, repeat, persona), judged together.
  It errored only when no turn answered, so a turn that answered counts the repeat as asked.

A follow-up turn (observation 1.35) is asked with its conversation's ID. When its ask's result names another
conversation, or none, Genie One answered it outside the conversation: it isn't a follow-up, and ``continued`` records
it as error ``conversation_not_continued`` with its answer kept. Grading reads that not_evaluable (errored_reason); the
repeat still counts as asked when an earlier turn answered.

Publish's tally and the progress counts (backend store ``ask_counts``, the same grouping in SQL) both use this one
definition. A unit's key is (question_id, repeat, persona or base)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from genie_one_eval.contracts.observation import (CONVERSATION_NOT_CONTINUED, CONVERSATION_NOT_CONTINUED_WORDS,
                                                  ObservationError)

ERRORED = "error"
UnitKey = tuple[str, int, str]


def ask_units(plain: Iterable[Any], turns: Iterable[Any]) -> dict[UnitKey, list[Any]]:
    """The run's asks, grouped: each plain observation, and each conversation repeat's turns, by their key."""
    units: dict[UnitKey, list[Any]] = {}
    for obs in [*plain, *turns]:
        units.setdefault((obs.question_id, obs.repeat, obs.persona or "base"), []).append(obs)
    return units


def unit_errored(unit: Sequence[Any]) -> bool:
    """A unit errored when none of its observations answered (every turn errored, or the one plain ask did)."""
    return all(obs.status == ERRORED for obs in unit)


def tally(units: Mapping[UnitKey, Sequence[Any]]) -> tuple[int, int]:
    """(asks answered, asks errored) over the units."""
    errored = sum(unit_errored(unit) for unit in units.values())
    return len(units) - errored, errored


def continued(sent_conversation_id: str | None, obs):
    """The turn's observation, its continuity checked. A turn sent no conversation (turn 1, a plain ask) or one
    that already errored is returned as it is. A follow-up whose observation names a different conversation than it was
    sent, or none, is error ``conversation_not_continued``: not retryable, fixed words (never an ID), its answer, its
    evidence and the conversation it landed in kept."""
    if sent_conversation_id is None or obs.status == ERRORED or obs.conversation_id == sent_conversation_id:
        return obs
    return obs.model_copy(update={
        "status": ERRORED,
        "error": ObservationError(code=CONVERSATION_NOT_CONTINUED, message=CONVERSATION_NOT_CONTINUED_WORDS,
                                  retryable=False),
        "error_at": obs.completed_at or obs.asked_at})
