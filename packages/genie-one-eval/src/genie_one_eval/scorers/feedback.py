"""The cascade's scorers for ``mlflow.genai.evaluate``: Feedback built from the Delta scores
(MLflow practices §5, AC-WI-M2-24.2 to .4).

Grading stays Delta-first. The cascade (``scorers.grade_question``) computes every ``scores`` row
before evaluate runs; each scorer here only turns the row for its check on a trace's repeat into
a Feedback, so a Feedback and its row agree by construction.

Which rows get a Feedback (the mapping the parity test covers, both ways):
- a per-repeat row (repeat >= 1), on the trace of that repeat's observation;
- not a repeat-0 row: it combines every repeat, and no one trace stands for it;
- not a row whose check a later tier deferred to an earlier tier that decided (``DEFERRED``): its
  scorer returns no verdict, as the cascade skips it.
A scorer that finds no mapped row for its check on a trace returns None (no verdict). Two rows for
one check on one repeat, a trace from another run, or a row whose version or prompt can't be read
raise, so MLflow records a scorer error and the row is counted missing, never guessed.

An AI check the first pass asked a judge for (``asked``) isn't copied: its scorer calls
``judged(key)``, the judge's Feedback for that repeat (``scorers/judges.py``).
"""

from __future__ import annotations

import re
from typing import Callable, Collection

import mlflow.genai
from mlflow.entities import AssessmentSource, Feedback

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.exact import CHECK_ID as ROWS_MATCH
from genie_one_eval.scorers.facts import CHECK_ID as FACTS_MATCH
from genie_one_eval.scorers.facts import EXPECTED_VALUE_MISSING
from genie_one_eval.scorers.prompts import PICK_PROMPTS, PROMPTS, GraderPrompt
from genie_one_eval.scorers.reference_wrong import CHECK_ID as REFERENCE_WRONG
from genie_one_eval.scorers.reference_wrong import ROWS_MATCHED
from genie_one_eval.scorers.rubric import RUBRIC_JUDGE
from genie_one_eval.scorers.slots import ALL_SLOTS
from genie_one_eval.scorers.special import INTENT_CLARIFY  # diagnosis 1.16: the intent judge's prompt

# The cascade's order: the exact checks, then the and slots in design order.
CHECK_ORDER: tuple[str, ...] = ("rows_match", "citation_match", *(s.check_id for s in ALL_SLOTS))
# grader_kind -> Feedback source (practices §5): code for exact and decision scorers, judge for AI.
SOURCE: dict[str, str] = {"exact": "CODE", "decision": "CODE", "ai": "LLM_JUDGE"}
# A later-tier check -> (the earlier check, the outcome it decided with, the reason the later row
# records). Only this exact pair on the same repeat defers; anything else gets its Feedback.
DEFERRED: dict[str, tuple[str, str, str]] = {
    "correctness": (FACTS_MATCH, "fail", EXPECTED_VALUE_MISSING),
    REFERENCE_WRONG: (ROWS_MATCH, "pass", ROWS_MATCHED),
}
EVALUATION_KEY = conventions.EVALUATION_ID  # marks one evaluate call's Feedback apart from a re-run's
_VERSION = re.compile(r"^[^@\s]+@([0-9]+)$")
_PROMPTS: dict[str, GraderPrompt] = {p.ref: p for p in (*PROMPTS, *PICK_PROMPTS, RUBRIC_JUDGE)}
_PROMPTS[INTENT_CLARIFY.ref] = INTENT_CLARIFY  # diagnosis 1.16: the intent judge's rows


class FeedbackError(Exception):
    """A row can't be turned into its one Feedback."""


def row_key(row: Score) -> tuple[str, str, str, str]:
    """(question_id, repeat, check_id, persona): the repeat as the trace's ``g1e.repeat`` tag writes it. The persona is the
    asker's: each persona's repeat is its own trace, so its rows never share a Feedback with another asker's."""
    return row.question_id, str(row.repeat), row.check_id, persona_key(row.persona)


def deferred(row: Score, scores: list[Score]) -> bool:
    """True when a later tier recorded that the earlier tier decided: the row is the deferring
    reason, and the earlier check's one row on that repeat (of that persona) has the deciding outcome."""
    rule = DEFERRED.get(row.check_id)
    if rule is None or row.outcome != "not_evaluable" or row.reason != rule[2]:
        return False
    earlier = [s for s in scores if (s.question_id, s.repeat, s.check_id, persona_key(s.persona))
               == (row.question_id, row.repeat, rule[0], persona_key(row.persona))]
    return len(earlier) == 1 and earlier[0].outcome == rule[1]


def feedback_rows(scores: list[Score]) -> list[Score]:
    """The rows that map to a Feedback, in their order (the module docstring's mapping)."""
    return [s for s in scores if s.repeat >= 1 and not deferred(s, scores)]


def scorer_version(row: Score) -> str:
    """The version in ``grader_ref`` (``exact.rows_match@1`` -> ``1``); raises when there is none."""
    m = _VERSION.match(row.grader_ref or "")
    if not m:
        raise FeedbackError(f"{row.check_id}: no scorer version in its grader_ref")
    return m.group(1)


def feedback_for(row: Score, evaluation_id: str, grader_model: str | None = None) -> Feedback:
    """The row's Feedback: name the check, value the outcome, the source, and the metadata the
    conventions list (package/mlflow_conventions.yaml assessments.feedback), every key ``g1e.``:
    the check, the scorer version, the evaluate call, the row's reason (null for a pass), and for a
    judge its prompt, the prompt's hash and the grader model."""
    source = SOURCE.get(row.grader_kind)
    if source is None:
        raise FeedbackError(f"{row.check_id}: grader_kind {row.grader_kind} has no Feedback source")
    metadata = {conventions.CHECK_ID: row.check_id, conventions.SCORER_VERSION: scorer_version(row),
                EVALUATION_KEY: evaluation_id, conventions.REASON: None if row.outcome == "pass" else row.reason}
    if source == "LLM_JUDGE":
        prompt = _PROMPTS.get(row.grader_ref or "")
        if prompt is None:
            raise FeedbackError(f"{row.check_id}: grader_ref names no grader prompt")
        metadata |= {conventions.PROMPT: prompt.ref, conventions.PROMPT_HASH: prompt.sha256,
                     conventions.GRADER_MODEL: grader_model or ""}
    if row.probability is not None:
        metadata[conventions.PROBABILITY] = str(row.probability)
    judged = row.evidence.get("rationale") if source == "LLM_JUDGE" else None
    rationale = judged if isinstance(judged, str) and judged else (
        f"{row.check_id} {row.outcome}" + (f": {row.reason}" if row.reason else ""))
    return Feedback(name=row.check_id, value=row.outcome, rationale=rationale,
                    source=AssessmentSource(source_type=source, source_id=row.grader_ref), metadata=metadata)


def check_ids(scores: list[Score]) -> list[str]:
    """The checks with a mapped row, in cascade order; a check the order doesn't know goes last."""
    present = list(dict.fromkeys(s.check_id for s in feedback_rows(scores)))
    return [c for c in CHECK_ORDER if c in present] + [c for c in present if c not in CHECK_ORDER]


def prompts_used(scores: list[Score]) -> dict[str, str]:
    """``g1e.prompts``: each grader prompt the mapped rows used, prompt_id -> <prompt_id>@<version>."""
    used = {}
    for row in feedback_rows(scores):
        prompt = _PROMPTS.get(row.grader_ref or "") if row.grader_kind == "ai" else None
        if prompt is not None:
            used[prompt.id] = prompt.ref
    return dict(sorted(used.items()))


def cascade_scorers(scores: list[Score], *, run_id: str, evaluation_id: str, grader_model: str | None = None,
                    asked: Collection[tuple[str, int, str]] = (), judged: Callable | None = None) -> list:
    """One scorer per check, in cascade order, each reading its row for the trace's repeat; a repeat in ``asked``
    (question_id, repeat, check_id) is judged by ``judged`` instead."""
    index: dict[tuple[str, str, str, str], list[Score]] = {}
    for row in feedback_rows(scores):
        index.setdefault(row_key(row), []).append(row)
    asked = frozenset(asked) if judged is not None else frozenset()

    def make(check_id: str):
        def score(trace):
            tags = trace.info.tags or {}
            if tags.get(conventions.RUN_ID) != run_id:
                raise FeedbackError("the trace isn't this run's")
            question_id, repeat = tags.get(conventions.QUESTION_ID), tags.get(conventions.REPEAT)
            persona = persona_key(tags.get(conventions.PERSONA))  # The asker whose repeat this trace is
            if asked and isinstance(repeat, str) and repeat.isdigit() and (question_id, int(repeat), check_id, persona) in asked:
                return judged((question_id, int(repeat), check_id, persona))
            rows = index.get((question_id, repeat, check_id, persona), [])
            if not rows:
                return None  # no mapped row: deferred to an earlier tier, or no such check here
            if len(rows) != 1:
                raise FeedbackError(f"{check_id}: more than one row on one repeat")
            return feedback_for(rows[0], evaluation_id, grader_model)

        return mlflow.genai.scorer(score, name=check_id)

    return [make(c) for c in check_ids(scores)]
