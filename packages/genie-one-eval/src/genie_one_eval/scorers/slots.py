"""The step slots (design §6.3 to §6.5, package/diagnosis.yaml check_ids).

One slot per check, in the contract's ``check_ids`` order, which runs each AI
check after the exact check it depends on. A slot with no ``run`` isn't built
yet: it writes ``not_evaluable`` with reason ``not_built`` on every repeat and on
repeat 0 (repeat 0 only, for checks that apply to the question as a whole), never
pass or fail. A work item fills a slot by giving it a ``run`` (``scorers/__init__.py``
binds the built ones). A ``run`` returns the per-repeat rows (repeat >= 1); the cascade
combines repeats once, over every check, so a disagreement anywhere marks the question.
A ``repeat_0`` slot's ``run`` returns its repeat-0 row instead (``consistency``).

``recommendation`` has no slot here: publish writes it, only as ``not_evaluable`` /
``leakage``, when the firewall drops a proposal.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Literal

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import SlotContext

NOT_BUILT = "not_built"
SlotRun = Callable[[Question, list[Observation], SlotContext], list[Score]]


@dataclass(frozen=True)
class Slot:
    check_id: str
    tier: Literal["exact", "decision", "ai"]
    repeat_0: bool = False  # written only on repeat 0
    run: SlotRun | None = None


M2_SLOTS: tuple[Slot, ...] = (
    Slot("facts_match", "exact"),
    Slot("correctness", "ai"),
    Slot("defined_term_cited", "exact"),
    Slot("context_sufficiency", "ai"),
    Slot("groundedness", "ai"),
    Slot("reference_wrong", "ai"),
    Slot("freshness", "exact"),
    Slot("definition_agreement", "decision"),
    Slot("consistency", "exact", repeat_0=True),
    Slot("source_exists", "exact"),
    Slot("route_match", "exact"),
    Slot("earlier_conversation", "exact"),  # a flag: step and measure null (diagnosis 1.5)
)


# The checks (diagnosis 1.7): slots of their own, so the list stays the contract's. They run after
# the slots, in contract order (route_match is an slot above). A check on a curated question or a non-routing
# key writes its own not_evaluable reason, or no row at all (relay_match).
M3_SLOTS: tuple[Slot, ...] = (
    Slot("scope_match", "exact"),  # diagnosis 1.19: no_scope on a run with no scope
    Slot("source_certified", "exact"),
    Slot("deprecated_cited", "exact"),
    Slot("relay_match", "exact"),
    Slot("right_tool", "exact"),  # diagnosis 1.13: a question's expected tools; no row for any other question
    # diagnosis 1.16: an out_of_scope or ambiguous item's own check; no row for any other question
    Slot("data_unavailable", "exact"),
    Slot("intent_clarify", "ai"),
)
ALL_SLOTS: tuple[Slot, ...] = (*M2_SLOTS, *M3_SLOTS)


def not_built(slot: Slot, question_id: str, observations: list[Observation]) -> list[Score]:
    """The rows of a slot that isn't built: each repeat seen, then the repeat-0 verdict."""
    if not observations:
        return []
    run_id = observations[0].run_id
    repeats = [] if slot.repeat_0 else sorted({o.repeat for o in observations})
    return [
        Score(
            run_id=run_id,
            question_id=question_id,
            repeat=repeat,
            check_id=slot.check_id,
            outcome="not_evaluable",
            reason=NOT_BUILT,
            grader_kind=slot.tier,
            grader_ref=f"slot.{slot.check_id}@0",
        )
        for repeat in [*repeats, 0]
    ]


def run_slots(
    question: Question,
    observations: list[Observation],
    slots: tuple[Slot, ...] = ALL_SLOTS,
    ctx: SlotContext | None = None,
) -> list[Score]:
    """Every slot's rows for one question, slot by slot in order: a built slot's per-repeat
    rows, an unbuilt slot's ``not_built`` rows (repeat 0 included)."""
    if not observations:
        return []
    ctx = ctx or SlotContext(run_id=observations[0].run_id)
    scores: list[Score] = []
    for slot in slots:
        if slot.run is None:
            scores += not_built(slot, question.id, observations)
        else:
            # A repeat-0 slot's row is its verdict; every other slot's repeat 0 is the cascade's.
            scores += [s for s in slot.run(question, observations, ctx) if s.repeat > 0 or slot.repeat_0]
    return scores
