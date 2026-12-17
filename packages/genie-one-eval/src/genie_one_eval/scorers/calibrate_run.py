"""Grade's calibration step (uc 1.34 calibrations): one row per AI judge on a graded run.

The pure arithmetic is scorers/calibration.py. This builds the calibration items from the run's observations and
references, asks the judge about each planted wrong answer (through ``judge_planted``, so the caller's judge and its
call accounting are used, and tests pass a fake), and returns the rows grade writes. Only the correctness judge has
a value-level check, so it is the only judge with a row.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Any

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers import calibration as cal
from genie_one_eval.scorers.exact import ReferenceResult

# judge_planted(planted item, the fields the correctness judge is given) -> the judge's pass on that planted answer.
PlantedJudge = Callable[[cal.Item, dict[str, Any]], bool]


def _key_rows(reference: ReferenceResult | None) -> list[list[Any]]:
    if reference is None or reference.error is not None or reference.no_access:
        return []
    return [list(r) for r in reference.rows]


def _result_rows(observation: Observation) -> list[list[Any]]:
    return [list(row) for result in observation.result for row in result.rows_sample]


def calibration_items(questions: Iterable[Question], references: Mapping[str, ReferenceResult | None],
                      observations: Iterable[Observation]) -> tuple[list[cal.Item], dict[str, Question]]:
    """One item per (question, repeat) of the run, keyed ``<question_id>@<repeat>`` as items_from_run reads them, and
    the question each item came from (the planted answer is asked with that question's text and facts)."""
    by_id = {q.id: q for q in questions}
    items: list[cal.Item] = []
    question_of: dict[str, Question] = {}
    for obs in observations:
        question = by_id.get(obs.question_id)
        if question is None or obs.repeat < 1:
            continue  # repeat 0 is the combined verdict, never an answer a judge was asked about
        item_id = f"{obs.question_id}@{obs.repeat}"
        items.append(cal.Item(item_id=item_id, key_strength=question.key_strength,
                              key_rows=_key_rows(references.get(question.id)), answer=obs.final_answer,
                              result_rows=_result_rows(obs), judge_pass=None))
        question_of[item_id] = question
    return items, question_of


def calibrate_run(*, run_id: str, scope_id: str | None, scope_version: int | None, questions: Iterable[Question],
                  references: Mapping[str, ReferenceResult | None], observations: Iterable[Observation],
                  scores: Iterable[Score], judge_planted: PlantedJudge, now: datetime) -> list[dict]:
    """The calibration rows of one graded run (uc 1.34). Each planted wrong answer of a Certified-or-Defined item is
    judged once, and the judge's pass on it is one more pair. A judge with no row is not calibrated by this."""
    items, question_of = calibration_items(questions, references, observations)
    judged = cal.items_from_run(items, list(scores))
    planted_verdicts: dict[str, bool] = {}
    for item in judged:
        wrong = cal.planted(item)  # items_from_run keeps only calibration strengths (the rule's one home)
        if wrong is None:
            continue
        question = question_of[item.item_id]
        fields = {"question": question.question, "answer": wrong.answer or "",
                  "expected_facts": list(question.expected_facts)}
        planted_verdicts[wrong.item_id] = bool(judge_planted(wrong, fields))
    result = cal.calibrate_judge(cal.CORRECTNESS, scope_id or "curated", judged, planted_verdicts=planted_verdicts)
    return [_row(run_id, scope_id, scope_version, status=result.status, reason=result.reason, pairs=result.pairs,
                 planted=len(planted_verdicts), kappa=result.kappa, now=now)]


def failed_rows(*, run_id: str, scope_id: str | None, scope_version: int | None, now: datetime) -> list[dict]:
    """uc 1.34, benchmark 1.33: the rows a calibration that couldn't be computed writes: each calibrated judge
    uncalibrated with reason calibration_failed, so no earlier reading of this run stands (rows are upserted)."""
    return [_row(run_id, scope_id, scope_version, status=cal.UNCALIBRATED, reason=cal.CALIBRATION_FAILED, pairs=0,
                 planted=0, kappa=None, now=now)]


def _row(run_id, scope_id, scope_version, *, status, reason, pairs, planted, kappa, now) -> dict:
    return {
        "run_id": run_id, "judge": cal.CORRECTNESS, "scope_id": scope_id, "scope_version": scope_version,
        "status": status, "reason": reason, "pairs": pairs, "planted": planted, "kappa": kappa, "computed_at": now,
    }
