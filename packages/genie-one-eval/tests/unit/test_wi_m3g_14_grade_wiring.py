"""The correctness judge's calibration is read from a graded run. Each governed, trusted or
certified item's per-repeat correctness verdict is paired with the value-level check, and each item's planted wrong
answer is asked of the judge too, so a judge that says yes to everything fails the bar.

Synthetic data only. Verdicts are given, never asked: no test calls a model."""

from __future__ import annotations

import pytest

from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.calibration import (
    BELOW_BAR, CALIBRATED, FEWER_PAIRS, UNCALIBRATED, Item, Pair, calibrate, calibrate_judge, items_from_run, planted,
)

RUN = "77777777-4444-4555-8666-777777777777"


def _item(qid: str, key_strength: str = "governed") -> Item:
    """One graded item: its key's reference rows and its answer and result rows (value 1000 + the number)."""
    value = 1000 + int(qid[-3:])
    return Item(item_id=f"{qid}@1", key_strength=key_strength, key_rows=[[value]], answer=f"Net was ${value}.",
                result_rows=[[str(value)]], judge_pass=None)


def _verdict(qid: str, judge: bool, repeat: int = 1) -> Score:
    return Score(run_id=RUN, question_id=qid, repeat=repeat, check_id="correctness", outcome="uncalibrated",
                 grader_kind="ai", evidence={"verdict": "pass" if judge else "fail"})


def _run(n: int, judge: bool, key_strength: str = "governed"):
    items = [_item(f"g-{k:03d}", key_strength) for k in range(1, n + 1)]
    scores = [_verdict(f"g-{k:03d}", judge) for k in range(1, n + 1)]
    return items, scores


def test_wi_m3g_14_items_are_the_calibrated_strengths_with_a_repeat_verdict_only():
    items = [_item("g-001"), _item("g-002", "trusted"), _item("g-003", "certified"), _item("g-004", "inferred"),
             _item("g-005")]
    scores = [_verdict("g-001", True), _verdict("g-002", False), _verdict("g-003", True),
              _verdict("g-004", True), _verdict("g-005", True, repeat=0)]  # repeat 0 is the combined verdict
    got = items_from_run(items, scores)
    assert [(i.item_id, i.judge_pass) for i in got] == [("g-001@1", True), ("g-002@1", False), ("g-003@1", True)]


def test_wi_m3g_14_a_planted_wrong_answer_is_the_key_plus_one_stated_and_returned():
    wrong = planted(_item("g-007"))
    assert wrong is not None and wrong.item_id == "g-007@1#planted"
    assert wrong.answer == "The answer is 1008." and wrong.result_rows == [[1008]]


def test_wi_m3g_14_a_judge_that_says_yes_to_everything_fails_the_bar():
    items, scores = _run(15, judge=True)
    items = items_from_run(items, scores)
    planted_yes = {f"{i.item_id}#planted": True for i in items if planted(i) is not None}
    result = calibrate_judge("correctness", "scope-a", items, planted_verdicts=planted_yes)
    assert result.pairs == 30
    assert (result.status, result.reason, result.kappa) == (UNCALIBRATED, BELOW_BAR, 0.0)


def test_wi_m3g_14_a_judge_that_agrees_with_the_value_check_on_items_and_planted_answers_is_calibrated():
    items, scores = _run(15, judge=True)
    items = items_from_run(items, scores)
    planted_no = {f"{i.item_id}#planted": False for i in items if planted(i) is not None}
    result = calibrate_judge("correctness", "scope-a", items, planted_verdicts=planted_no)
    assert result.pairs == 30
    assert (result.status, result.reason, result.kappa) == (CALIBRATED, None, 1.0)


def test_wi_m3g_14_a_missing_planted_verdict_is_refused_never_a_guess():
    items, scores = _run(15, judge=True)
    items = items_from_run(items, scores)
    with pytest.raises(ValueError):
        calibrate_judge("correctness", "scope-a", items, planted_verdicts={})


def test_wi_m3g_14_fewer_than_thirty_pairs_stays_uncalibrated_with_the_reason():
    items, scores = _run(3, judge=True)
    items = items_from_run(items, scores)
    planted_no = {f"{i.item_id}#planted": False for i in items if planted(i) is not None}
    result = calibrate_judge("correctness", "scope-a", items, planted_verdicts=planted_no)
    assert (result.status, result.reason) == (UNCALIBRATED, FEWER_PAIRS)


def test_wi_m3g_14_a_later_run_below_the_bar_returns_the_judge_to_uncalibrated():
    pairs = [Pair(f"a{n}", True, True) for n in range(20)]
    pairs += [Pair(f"b{n}", True, False) for n in range(10)]
    pairs += [Pair(f"c{n}", False, True) for n in range(10)]
    assert calibrate("correctness", "scope-a", pairs).status == UNCALIBRATED
