"""Rubric judges (package/diagnosis.yaml 1.7 ``rubric:<rubric_id>``, package/scope.yaml rubric_items).

Each plain-language rubric item of a scope (the plan's and the user's) becomes one judge: it reads the item's text,
the question and the answer, and answers yes or no. Its check is ``rubric:<rubric_id>``, where ``rubric_id`` is
``r-`` and the first 12 hex digits of the SHA-256 of the item's text (a reader matches by the ``rubric:`` prefix).
Every rubric score is ``uncalibrated``, in no measure, and stays out of every percentage until it is calibrated
(``scorers/calibration.py``).

The judge is asked through the same grader the other AI checks use (``Grader.grade``); this module never builds a
model call of its own.
"""

from __future__ import annotations

import hashlib

from genie_one_eval.contracts.observation import errored_reason
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.scorers.ai import NO_LLM_ENDPOINT, GraderError
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.prompts import GraderPrompt

RUBRIC_CHECK = "rubric"
REPEAT_ERROR = "repeat_error"
RUBRIC_ID_HEX_DIGITS = 12

# One judge's instructions for every rubric item: the item's own text is a field, so the prompt holds no item.
# A make_judge instruction: ``{{ inputs }}`` is where the structured fields go.
RUBRIC_JUDGE = GraderPrompt(
    "rubric",
    1,
    "You check whether an answer meets one rubric item.\n"
    "You get the item's text, the question, and the answer.\n"
    "The fields: {{ inputs }}\n"
    "Answer yes when the answer meets the item, and no when it doesn't. Don't use outside knowledge.\n"
    "Answer yes or no, with one sentence naming what decided it.",
)


def rubric_id(item: str) -> str:
    """``r-`` and the first 12 hex digits of the SHA-256 of the item's text, as written (diagnosis 1.7)."""
    return "r-" + hashlib.sha256(item.encode()).hexdigest()[:RUBRIC_ID_HEX_DIGITS]


def rubric_check_id(item: str) -> str:
    return f"rubric:{rubric_id(item)}"


def rubric_items_of(items: list[str]) -> list[str]:
    """The scope's items, each judged once, in their order: an item repeated is one judge."""
    return list(dict.fromkeys(items))


def _score(question: Question, obs, item: str, outcome: str, reason: str | None = None, **evidence) -> Score:
    return Score(
        run_id=obs.run_id,
        question_id=obs.question_id,
        repeat=obs.repeat,
        check_id=rubric_check_id(item),
        outcome=outcome,
        reason=reason,
        grader_kind="ai",
        grader_ref=RUBRIC_JUDGE.ref,
        evidence={"rubric_id": rubric_id(item), "rubric_item": item, **evidence},  # diagnosis 1.10
    )


def rubric_score(question: Question, obs, item: str, ctx: SlotContext) -> Score:
    """One rubric item's judge on one repeat: ``uncalibrated`` with the verdict, or not evaluable with the reason."""
    if obs.status == "error":
        return _score(question, obs, item, "not_evaluable", errored_reason(obs))
    if not ctx.llm_endpoint or ctx.grader is None:
        return _score(question, obs, item, "not_evaluable", NO_LLM_ENDPOINT)
    fields = {"rubric_item": item, "question": question.question, "answer": obs.final_answer or ""}
    try:
        verdict = ctx.grader.grade(RUBRIC_JUDGE, fields, run_id=ctx.run_id,
                                   at=(obs.question_id, obs.repeat, persona_key(obs.persona)),
                                   check=rubric_check_id(item))
    except GraderError as exc:
        return _score(question, obs, item, "not_evaluable", exc.reason, error=str(exc)[:200], prompt=RUBRIC_JUDGE.ref)
    answer = "pass" if verdict.passed else "fail"  # JUDGE-1: the verdict is the outcome
    return _score(question, obs, item, judged_outcome(rubric_check_id(item), verdict=answer), verdict=answer,
                  rationale=verdict.rationale[:1000], prompt=RUBRIC_JUDGE.ref, prompt_hash=RUBRIC_JUDGE.sha256)


def rubric_scores(question: Question, observations, items: list[str], ctx: SlotContext) -> list[Score]:
    """Every rubric item's judge on every repeat, items in the scope's order, repeats in ascending order."""
    ordered = sorted(observations, key=lambda o: o.repeat)
    return [rubric_score(question, obs, item, ctx) for item in rubric_items_of(items) for obs in ordered]
