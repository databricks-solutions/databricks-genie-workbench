"""Lane N, the human's CD2f and CD2g: the answer rule, one place, and the calibration it depends on.

- reference SQL -> rows_match, unchanged (CD2f).
- confirmed facts, no SQL: a facts_match fail is wrong; facts_match values_found hands the
  verdict to the Correctness judge's pass or fail (the evidence's verdict). Counted only when the run's Correctness
  judge is trusted (judge_trusted: calibrated, >= 30 pairs, kappa >= the bar); untrusted, it's in no figure.
- neither -> not checked, in no figure.

The seeds are engine-real: a facts_match fail, or a not_evaluable with reason values_found, and a correctness row whose
outcome is uncalibrated with its verdict in the evidence (scorers/ai.py's shape). Synthetic data only.
"""

import pytest

from genie_one_eval.contracts.benchmark import CALIBRATION_BAR, CALIBRATION_MIN_PAIRS
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import FACTS_MATCH, ROWS_MATCH, answer_check, answer_verdict, judge_trusted

RUN = "11111111-2222-4333-8444-555555555555"
TRUSTED = {"status": "calibrated", "pairs": CALIBRATION_MIN_PAIRS, "kappa": float(CALIBRATION_BAR)}
UNTRUSTED = {"status": "uncalibrated", "pairs": CALIBRATION_MIN_PAIRS, "kappa": 0.2, "reason": "below_bar"}


def _row(question_id, check_id, outcome, reason=None, evidence=None):
    return {"run_id": RUN, "question_id": question_id, "repeat": 0, "check_id": check_id, "outcome": outcome,
            "reason": reason, "evidence_json": None if evidence is None else __import__("json").dumps(evidence)}


def _facts_fail(question_id):
    return _row(question_id, "facts_match", "fail", "expected_value_missing")


def _values_found(question_id):
    return _row(question_id, "facts_match", "not_evaluable", "values_found")


def _judge(question_id, verdict):
    return _row(question_id, "correctness", "uncalibrated", None, {"verdict": verdict})


def _accuracy(rows, checks, question_ids, *, trusted):
    (measure,) = [m for m in compute_measures(rows, diagnoses=[], question_ids=question_ids, answer_checks=checks,
                                              judge_trusted=trusted) if m["id"] == "answer_accuracy"]
    return measure["evaluable"], measure["failed_question_ids"]


# --- the rule's check ------------------------------------------------------------------------------------


@pytest.mark.parametrize(("expectations", "check"), [
    ({"reference_sql": "SELECT 1", "expected_facts": []}, ROWS_MATCH),
    ({"reference_sql": None, "expected_facts": ['net revenue was "EMEA"']}, FACTS_MATCH),
    ({"reference_sql": "SELECT 1", "expected_facts": ["net revenue was 3.9 million"]}, ROWS_MATCH),
    ({"reference_sql": "   ", "expected_facts": ["  "]}, None),
    ({}, None),
])
def test_the_check_is_one_per_question(expectations, check):
    assert answer_check(expectations) == check


# --- the trust rule (CD2g): the existing bar and minimum, read from the calibrations row ----------------


@pytest.mark.parametrize(("row", "trusted"), [
    (TRUSTED, True),
    ({**TRUSTED, "pairs": CALIBRATION_MIN_PAIRS - 1}, False),
    ({**TRUSTED, "kappa": float(CALIBRATION_BAR) - 0.01}, False),
    ({**TRUSTED, "status": "uncalibrated"}, False),
    ({**TRUSTED, "kappa": None}, False),
    (None, False),
])
def test_a_judge_is_trusted_only_when_calibrated_with_enough_pairs_at_the_bar(row, trusted):
    assert judge_trusted(row) is trusted


# --- one verdict per question, by the chain -------------------------------------------------------------


def test_reference_sql_is_graded_by_rows_match_alone_whatever_the_judge_says():
    rows = [_row("q", "rows_match", "pass"), _facts_fail("q"), _judge("q", "fail")]
    assert answer_verdict(ROWS_MATCH, rows, trusted=True) == "pass"
    assert answer_verdict(ROWS_MATCH, rows, trusted=False) == "pass"


def test_a_facts_fail_is_wrong_once_the_judge_is_trusted():
    assert answer_verdict(FACTS_MATCH, [_facts_fail("q")], trusted=True) == "fail"


def test_values_found_hands_the_verdict_to_the_judge_when_trusted():
    assert answer_verdict(FACTS_MATCH, [_values_found("q"), _judge("q", "pass")], trusted=True) == "pass"
    assert answer_verdict(FACTS_MATCH, [_values_found("q"), _judge("q", "fail")], trusted=True) == "fail"


def test_values_found_without_a_judge_verdict_counts_in_no_figure():
    assert answer_verdict(FACTS_MATCH, [_values_found("q")], trusted=True) is None


def test_a_no_values_outcome_is_not_handed_to_the_judge():
    no_values = _row("q", "facts_match", "not_evaluable", "no_expected_values")
    for trusted in (True, False):
        assert answer_verdict(FACTS_MATCH, [no_values, _judge("q", "pass")], trusted=trusted) is None
        assert answer_verdict(FACTS_MATCH, [no_values, _judge("q", "fail")], trusted=trusted) is None
        assert answer_verdict(FACTS_MATCH, [no_values], trusted=trusted) is None
        assert _accuracy([no_values, _judge("q", "pass")], {"q": FACTS_MATCH}, ["q"], trusted=trusted) == (0, [])
        assert _accuracy([no_values, _judge("q", "fail")], {"q": FACTS_MATCH}, ["q"], trusted=trusted) == (0, [])
        assert _accuracy([no_values], {"q": FACTS_MATCH}, ["q"], trusted=trusted) == (0, [])


def test_a_question_with_neither_is_not_checked():
    assert answer_verdict(None, [_judge("q", "pass")], trusted=True) is None


# --- the engine's measure reads the same chain -----------------------------------------------------------


def test_a_calibrated_facts_question_counts_in_accuracy():
    rows = [_facts_fail("chat-1"), _values_found("chat-2"), _judge("chat-2", "pass")]
    assert _accuracy(rows, {"chat-1": FACTS_MATCH, "chat-2": FACTS_MATCH}, ["chat-1", "chat-2"], trusted=True) == (
        2, ["chat-1"])


def test_an_uncalibrated_judge_on_human_facts_still_counts_in_accuracy():
    """human ground truth decides; no calibration gate."""
    rows = [_facts_fail("chat-1"), _values_found("chat-2"), _judge("chat-2", "pass")]
    assert _accuracy(rows, {"chat-1": FACTS_MATCH, "chat-2": FACTS_MATCH}, ["chat-1", "chat-2"], trusted=False) == (
        2, ["chat-1"])


def test_a_facts_fail_is_wrong_when_calibrated_and_a_sql_question_is_never_counted_twice():
    rows = [_row("q", "rows_match", "pass"), _facts_fail("q")]
    assert _accuracy(rows, {"q": ROWS_MATCH}, ["q"], trusted=True) == (1, [])


def test_a_question_with_neither_counts_in_no_figure():
    rows = [_row("bare", "citation_match", "fail"), _values_found("bare"), _judge("bare", "fail")]
    assert _accuracy(rows, {"bare": None}, ["bare"], trusted=True) == (0, [])


# --- diagnosis 1.32: the route is a requirement --------------------------------------------------------------------


@pytest.mark.parametrize("reason", ["route_differs", "off_route"])
@pytest.mark.parametrize(("check", "content"), [
    (ROWS_MATCH, [_row("q", "rows_match", "pass")]),
    (FACTS_MATCH, [_values_found("q"), _judge("q", "pass")]),
    ("correctness", [_judge("q", "pass")]),
])
def test_a_right_answer_by_the_wrong_route_is_wrong(check, content, reason):
    route = _row("q", "route_match", "fail", reason)
    assert answer_verdict(check, content, trusted=True) == "pass"
    assert answer_verdict(check, [*content, route], trusted=True) == "fail"
    assert answer_verdict(check, [*content, _row("q", "route_match", "pass")], trusted=True) == "pass"
    assert answer_verdict(check, [*content, _row("q", "route_match", "not_evaluable", "not_built")],
                          trusted=True) == "pass"


def test_a_route_miss_never_makes_an_unchecked_question_count():
    assert answer_verdict(None, [_row("q", "route_match", "fail", "route_differs")], trusted=True) is None
