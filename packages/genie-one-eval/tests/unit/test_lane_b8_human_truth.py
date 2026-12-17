"""Human ground truth decides, and calibration is ours, once.

- Expected facts and an expected answer are human ground truth (only a person writes them; generate writes neither):
  the correctness judge's verdict on them counts directly, with no calibration gate, and the answer reads checked.
- A generated item's machine key (reference SQL from its golden route) is graded by rows_match, as before.

The seeds are engine-real rows (a facts_match row and a correctness row with its verdict in the evidence, as
scorers/ai.py writes it). Synthetic data only."""

import json

import pytest

from genie_one_eval.rules.answer import CHECKED, answer_check, answer_status, answer_verdict

RUN = "11111111-2222-4333-8444-555555555555"


def _row(check_id, outcome, reason=None, evidence=None):
    return {"run_id": RUN, "question_id": "q", "repeat": 0, "check_id": check_id, "outcome": outcome, "reason": reason,
            "evidence_json": None if evidence is None else json.dumps(evidence)}


FACTS = {"reference_sql": None, "expected_facts": ["net revenue was 3.9 million"]}
ANSWER = {"reference_sql": None, "expected_facts": [], "expected_answer": "Net revenue was 3.9 million dollars."}
KEY = {"reference_sql": "SELECT SUM(net_revenue) FROM main.finance.revenue", "expected_facts": []}


@pytest.mark.parametrize(("rows", "verdict"), [
    ([_row("facts_match", "not_evaluable", "values_found"), _row("correctness", "uncalibrated", None, {"verdict": "pass"})], "pass"),
    ([_row("facts_match", "not_evaluable", "values_found"), _row("correctness", "uncalibrated", None, {"verdict": "fail"})], "fail"),
    ([_row("facts_match", "fail", "expected_value_missing")], "fail"),
])
def test_a_judge_verdict_on_human_facts_counts_without_calibration(rows, verdict):
    assert answer_verdict(answer_check(FACTS), rows, trusted=False) == verdict


@pytest.mark.parametrize("verdict", ["pass", "fail"])
def test_a_judge_verdict_on_a_human_expected_answer_counts_without_calibration(verdict):
    rows = [_row("correctness", "uncalibrated", None, {"verdict": verdict})]
    assert answer_verdict(answer_check(ANSWER), rows, trusted=False) == verdict


@pytest.mark.parametrize("expectations", [FACTS, ANSWER, KEY])
def test_a_question_with_ground_truth_reads_checked_without_calibration(expectations):
    assert answer_status(expectations, trusted=False) == CHECKED


def test_a_machine_key_is_graded_by_rows_match_whatever_the_judge_says():
    rows = [_row("rows_match", "fail"), _row("correctness", "pass", None, {"verdict": "pass"})]
    assert answer_verdict(answer_check(KEY), rows, trusted=False) == "fail"
