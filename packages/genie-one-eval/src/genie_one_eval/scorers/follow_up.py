"""A follow_up's per-turn grading (benchmark 1.43, 1.45): a follow_up is a
conversation of origin generated, so each turn is mapped onto a conversation turn by the one mapping
(question_set ``turn_from_route``: its golden route's SQL as its key, its accepted sources as its expected sources) and
graded by the cascade a single question gets, the turn's key as its reference result.

The rows are returned by turn here, for a routed follow_up at generate; a run grades a follow_up as every conversation
is graded, ``scorers.conversation``, and stores the turn rows on the turn's scores key (uc scores.turn, ADR-113 SC-2).
"""

from __future__ import annotations

from typing import Sequence

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import turn_from_route
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.exact import ReferenceResult


def _reference(key) -> ReferenceResult | None:
    if key is None:
        return None
    return ReferenceResult(columns=[c.model_dump() for c in key.columns], rows=[list(r) for r in key.rows_sample])


def grade_turns(routed, questions: Sequence[str], observations: Sequence[Observation], *,
                question_id: str) -> dict[int, list[Score]]:
    """By turn, the rows of each asked turn against its own key; a turn that wasn't asked has none."""
    by_turn = {o.turn: o for o in observations if o.turn}
    out: dict[int, list[Score]] = {}
    for turn, text in zip(routed.turns, questions):
        obs = by_turn.get(turn.turn)
        if obs is None:
            continue
        as_answer = obs.model_copy(update={"turn": None, "session_id": None, "repeat": 1})
        question = turn_from_route(turn.turn, text, turn.route).as_question(question_id)
        out[turn.turn] = grade_question(question, [as_answer], _reference(turn.key))
    return out
