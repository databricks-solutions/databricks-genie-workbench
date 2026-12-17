"""ADR-112 phase 2a: the correctness judge reads expected_response (mlflow_conventions judges.correctness, 1.32).

A Chat question saved Right keeps Genie One's answer as its expected answer, usually with no facts. The judge takes
MLflow's built-in Correctness inputs (expected_facts and/or expected_response), so such a question gets a verdict; one
with neither stays not_evaluable with no call; a question with facts is judged exactly as before. The answer counts by the
one rule (rules/answer.py): checked by correctness, its verdict counting (JUDGE-1)."""

from __future__ import annotations

import json

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.datasets.mlflow_uc import authored_record, question_from_record
from genie_one_eval.pipeline import _question_from_row
from genie_one_eval.rules.answer import answer_check, answer_status, answer_verdict
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.facts import correctness
from genie_one_eval.scorers.prompts import CORRECTNESS

from .test_wi_m2_05_facts_and_headlines import _ctx, _obs

ANSWER = "Net revenue last quarter was 3.9 million dollars."


def _q(expected_answer=None, facts=()):
    return Question(id="q1", question="What was net revenue last quarter?", expected_answer=expected_answer,
                    expected_facts=list(facts))


def test_an_item_with_only_an_expected_response_gets_a_correctness_verdict():
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "the answer states the expected one"))
    (score,) = correctness(_q(expected_answer=ANSWER), [_obs("Revenue was $3.9M last quarter.")], _ctx(grader))
    assert (score.outcome, score.evidence["verdict"]) == ("pass", "pass")  # JUDGE-1
    ((ref, fields, _),) = grader.calls
    assert ref == CORRECTNESS.ref
    assert fields == {"question": "What was net revenue last quarter?", "answer": "Revenue was $3.9M last quarter.",
                      "expected_response": ANSWER}


def test_an_item_with_neither_facts_nor_an_expected_response_stays_not_evaluable_with_no_call():
    grader = FakeGrader()
    (score,) = correctness(_q(), [_obs("Revenue was $3.9M.")], _ctx(grader))
    assert score.outcome == "not_evaluable"
    assert grader.calls == []


def test_an_item_with_facts_is_judged_as_before_and_its_expected_response_rides_along():
    facts = ["net revenue last quarter was 3.9 million"]
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "ok"))
    correctness(_q(facts=facts), [_obs(ANSWER)], _ctx(grader))
    (_, only_facts, _), = grader.calls
    assert only_facts == {"question": "What was net revenue last quarter?", "answer": ANSWER, "expected_facts": facts}
    missing = correctness(_q(expected_answer=ANSWER, facts=facts), [_obs("Revenue fell.")], _ctx(grader))
    assert missing[0].outcome == "not_evaluable" and len(grader.calls) == 1  # a missing value still makes no call
    correctness(_q(expected_answer=ANSWER, facts=facts), [_obs(ANSWER)], _ctx(grader))
    assert grader.calls[-1][1]["expected_response"] == ANSWER


def test_the_expected_response_reaches_the_runs_question_from_the_record():
    record = authored_record(_q(expected_answer=ANSWER), origin="chat")
    question, _ = question_from_record(record, "target")
    row = {"question_id": question.id, "question": question.question, "persona": None,
           "expectations_json": json.dumps(question.expectations())}
    assert _question_from_row(row).expected_answer == ANSWER


def test_the_one_rule_checks_an_expected_response_by_correctness():
    # Lane B8 (amends CD2g): the expected answer is human ground truth, so the judge's verdict counts directly.
    expectations = {"expected_answer": ANSWER, "expected_facts": []}
    check = answer_check(expectations)
    assert check == "correctness"
    assert answer_status(expectations, trusted=False) == "checked"
    rows = [{"check_id": "correctness", "outcome": "uncalibrated", "reason": None, "evidence": {"verdict": "fail"}}]
    assert answer_verdict(check, rows, trusted=False) == "fail"
    assert answer_check({"expected_facts": ["revenue was 3.9 million"], "expected_answer": ANSWER}) == "facts_match"
    assert answer_check({"expected_answer": "  "}) is None
