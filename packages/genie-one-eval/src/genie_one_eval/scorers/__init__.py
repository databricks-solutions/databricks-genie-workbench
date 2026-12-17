"""The grading cascade (design §6.3): the M1 exact checks, then the M2 step slots.

A built M2 check is bound to its slot in ``BUILT`` by ``check_id``; the rest stay
``not_built``. Repeats are combined once, over the M1 checks and every built slot,
so a disagreement on any check marks the question inconsistent.
"""

from __future__ import annotations

from dataclasses import replace

from genie_one_eval.attribution.combine import CONSISTENCY, combine, consistency, consistency_verdict
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import NOT_RECORDED
from genie_one_eval.contracts.question_set import Question, for_persona
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.earlier_conversation import EARLIER_CONVERSATION, earlier_conversation
from genie_one_eval.scorers.exact import CHECK_ID as ROWS_MATCH
from genie_one_eval.scorers.exact import REFERENCE_KEPT_ROWS, ReferenceResult, row_match
from genie_one_eval.scorers.exists import source_exists
from genie_one_eval.scorers.facts import correctness, facts_match
from genie_one_eval.scorers.persona import persona_rows
from genie_one_eval.scorers.freshness import definition_agreement, freshness
from genie_one_eval.scorers.reference_wrong import key_verdicts, reference_wrong, relay_run
from genie_one_eval.scorers.right_tool import right_tool_run
from genie_one_eval.scorers.rubric import rubric_scores
from genie_one_eval.scorers.scope_match import scope_match
from genie_one_eval.scorers.slots import ALL_SLOTS, Slot, SlotRun, run_slots
from genie_one_eval.scorers.special import data_unavailable_run, intent_clarify_run
from genie_one_eval.scorers.sources import (
    citation_match,
    context_sufficiency,
    defined_term_cited,
    deprecated_cited_run,
    groundedness,
    route_match,
    source_certified_run,
)

# check_id -> the function that fills its slot. A work item adds its line here.
BUILT: dict[str, SlotRun] = {
    "facts_match": facts_match,  # WI-M2-05
    "correctness": correctness,  # WI-M2-05
    "defined_term_cited": defined_term_cited,  # WI-M2-06
    "context_sufficiency": context_sufficiency,  # WI-M2-06
    "groundedness": groundedness,  # WI-M2-06
    "reference_wrong": reference_wrong,  # WI-M2-07
    "freshness": freshness,  # WI-M2-08
    "definition_agreement": definition_agreement,  # WI-M2-08
    "consistency": consistency,  # WI-M2-08: repeat 0 only, written by combine over every check
    "source_exists": source_exists,  # WI-M2-18
    "route_match": route_match,  # WI-M3G-12: a generated item's route; a curated question's stays not_built
    EARLIER_CONVERSATION: earlier_conversation,  # WI-M2-30: a flag, kept out of inconsistency (combine.FLAG_CHECKS)
    "scope_match": scope_match,  # lane Q26j (ADR-116 option C): the answer's agents and sources against the scope
    "source_certified": source_certified_run,  # WI-M3G-12: the cited assets' certification (ctx.tags)
    "deprecated_cited": deprecated_cited_run,  # WI-M3G-12: a deprecated cited asset (ctx.tags)
    "relay_match": relay_run,  # WI-M3G-13: a routing key's relay (no row for any other key)
    "right_tool": right_tool_run,  # TL1: a question's expected tools (no row for a question without them)
    "data_unavailable": data_unavailable_run,  # WI-M3G-07.1: an out_of_scope item (expect no_data) only
    "intent_clarify": intent_clarify_run,  # WI-M3G-07.2: an ambiguous item (expect clarify) only, the intent judge
}


def active_slots(built: dict[str, SlotRun] | None = None) -> tuple[Slot, ...]:
    """The M2 and M3-G slots in design order, each with its ``run`` when it's built."""
    built = BUILT if built is None else built
    return tuple(replace(s, run=built.get(s.check_id)) for s in ALL_SLOTS)


def m1_scores(question: Question, observations: list[Observation], reference: ReferenceResult | None,
              ctx: SlotContext | None = None) -> list[Score]:
    """The M1 exact checks' per-repeat rows."""
    metadata = ctx.metadata if ctx else None
    agent_tables = ctx.agent_tables if ctx else None  # CS-1 (diagnosis 1.29): the run's record, None when no scope
    rows: list[Score] = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        rows.append(row_match(obs, question, reference))
        rows.append(citation_match(obs, question, metadata, agent_tables))
    return rows


def grade_exact(question: Question, observations: list[Observation], reference: ReferenceResult | None) -> list[Score]:
    """The M1 checks with their repeat-0 verdicts (M1's cascade, kept for its callers)."""
    per_repeat = m1_scores(question, observations, reference)
    return per_repeat + combine(per_repeat, observations)


def grade_by_persona(
    question: Question,
    observations: list[Observation],
    reference: ReferenceResult | None,
    ctx: SlotContext | None = None,
    slots: tuple[Slot, ...] | None = None,
) -> list[Score]:
    """grade_question once per persona (uc 1.41, AC-WI-M3-21.6): each persona's observations are graded as their own
    group, so combined verdicts never mix a persona's repeats with the base's, and every row carries its persona. A
    null persona (a row from before 5.2) is base's."""
    groups: dict[str, list[Observation]] = {}
    for o in observations:
        groups.setdefault(o.persona or "base", []).append(o)
    out: list[Score] = []
    for persona, group in groups.items():
        # F-105 (question_set 1.21): a persona's own expected answer, facts and sources, where it has any.
        rows = grade_question(for_persona(question, persona), group, reference, ctx, slots)
        out += [row.model_copy(update={"persona": persona}) for row in rows]
        # WI-M3-23 (L5): the persona's expectation is derived from its group's access (ctx.persona_access, benchmark 1.68)
        # and judged by the one rule in scorers/persona.py
        access = (ctx.persona_access or {}).get(persona) if ctx is not None else None
        # PX2 (benchmark 1.72): a persona with no record reads the start's run-level code, else not_recorded
        unrecorded = (ctx.persona_access_reason if ctx is not None else None) or NOT_RECORDED
        out += [row.model_copy(update={"persona": persona})
                for row in persona_rows(question, persona, group, rows, access=access, unrecorded=unrecorded)]
    return out


def grade_question(
    question: Question,
    observations: list[Observation],
    reference: ReferenceResult | None,
    ctx: SlotContext | None = None,
    slots: tuple[Slot, ...] | None = None,
) -> list[Score]:
    """Every row for one question: the M1 checks per repeat, the M2 slots in design order,
    then the repeat-0 verdicts of every check that ran."""
    if not observations:
        return []
    ctx = ctx or SlotContext(run_id=observations[0].run_id)
    slots = active_slots() if slots is None else slots
    per_repeat = m1_scores(question, observations, reference, ctx)
    slot_rows = run_slots(question, observations, slots, ctx)
    built = {s.check_id for s in slots if s.run is not None}  # unbuilt slots carry their own repeat 0
    # The rubric judges (WI-M3G-13): one per item of the scope, none when the context carries no items.
    rubric_rows = rubric_scores(question, observations, list(ctx.rubric_items), ctx) if ctx.rubric_items else []
    evaluated = per_repeat + [s for s in slot_rows if s.check_id in built and s.repeat > 0] + rubric_rows
    if CONSISTENCY in built:
        # The slot compared the observations; the verdict also reads every check's repeats.
        verdict = consistency_verdict(evaluated, observations)
        slot_rows = [verdict if (s.check_id, s.repeat) == (CONSISTENCY, 0) else s for s in slot_rows]
    return per_repeat + slot_rows + rubric_rows + _with_reference(combine(evaluated, observations), reference)


def _with_reference(verdicts: list[Score], reference: ReferenceResult | None) -> list[Score]:
    """uc 1.21: the rows_match verdict keeps the result its repeats were compared with, for the
    Question panel's Expected box. Only the repeat-0 row: a repeat's evidence is the
    reference-wrong judge's input, which this leaves as it was."""
    if reference is None or reference.error is not None or not reference.columns:
        return verdicts
    kept = {"columns": [str(c.get("name") or "") for c in reference.columns],
            "row_count": len(reference.rows), "rows": reference.rows[:REFERENCE_KEPT_ROWS]}
    return [v.model_copy(update={"evidence": {**v.evidence, "reference": kept}})
            if (v.check_id, v.repeat) == (ROWS_MATCH, 0) else v for v in verdicts]


__all__ = [
    "BUILT",
    "ReferenceResult",
    "active_slots",
    "citation_match",
    "combine",
    "grade_exact",
    "grade_question",
    "key_verdicts",
    "row_match",
]
