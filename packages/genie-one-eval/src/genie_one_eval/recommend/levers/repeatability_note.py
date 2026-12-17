"""The repeatability note (ADR-120 step 5; recommendation 1.12, lever ``repeatability_note``): a note for the agent's
author when a question's answer changes across its repeats with nothing changed (diagnosis ``ambiguous_repeatable``,
diagnosis 1.22; FX-1 answer 2: the agent's author, unless the reference SQL admits two answers).

It is a template and never AI-drafted (the drafted levers are comment, page and domain). It names the cause and the
choices for the author. It carries no question text, no SQL and no rows, and the app changes nothing: it doesn't rerun
the question or touch the agent.
"""

from __future__ import annotations

from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext

LEVER = "repeatability_note"
ACTION = "review_repeatability"
REVIEW = (("review", "The agent's author reads the note and decides which answer is intended; the app changes nothing "
                     "and reruns nothing."),)


def build(members: Sequence[Diagnosis], ctx: LeverContext) -> Artifact:
    """The note for one target's ambiguous repeats (``members`` share the target and the category)."""
    first = members[0]
    questions = len({d.question_id for d in members})
    subject = f"agent {first.asset_ref.partition(':')[2]}" if (first.asset_ref or "").startswith("agent:") \
        else "the agent"
    noun = "question" if questions == 1 else "questions"
    content = (
        "# Repeatability: an answer that changed with nothing changed\n\n"
        f"The answer to {questions} {noun} changed across its repeats, with nothing changed in {subject} or its sources. "
        "The question, or a source it reads, may admit more than one answer.\n\n"
        "Decide which answer is intended:\n\n"
        "- If the agent should answer one way, sharpen its instructions for this kind of question.\n"
        "- If the question admits two answers, have its author clarify or split it.\n\n"
        "The app changes nothing and reruns nothing.\n"
    )
    identifiers = tuple(x for x in (first.asset_ref.partition(":")[2] if first.asset_ref else None,) if x)
    return Artifact(lever=LEVER, action=ACTION, content=content, identifiers=identifiers, prerequisites=REVIEW)


def valid(text: str) -> bool:
    """Whether a text is a note at all (non-empty); the lever is never drafted, so only the template reaches it."""
    return bool(text.strip())
