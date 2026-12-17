"""Correctness judges calibrated against value-level exact checks (package/benchmark.yaml 1.24
calibration_strengths).

Synthetic data only. Kappa is hand-computed here (Cohen's kappa on pass/fail pairs, judge against value check)."""

from fractions import Fraction

from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.calibration import (
    CALIBRATION_BAR, MIN_PAIRS, Item, Pair, calibrate, items_pairs, kappa, judge_verdict_of, planted, value_check,
)

RUN = "77777777-4444-4555-8666-777777777777"


def _pairs(a, b, c, d):
    """a: judge yes, value yes; b: judge yes, value no; c: judge no, value yes; d: both no."""
    out = []
    for kind, n in (("a", a), ("b", b), ("c", c), ("d", d)):
        judge, value = {"a": (True, True), "b": (True, False), "c": (False, True), "d": (False, False)}[kind]
        out += [Pair(f"{kind}{i}", judge, value) for i in range(n)]
    return out


def _item(i, judge_pass=True, key=None, answer=None, result=None, key_strength="governed"):
    value = 1000 + i
    return Item(item_id=f"g-{i:04d}", key_strength=key_strength,
                key_rows=key if key is not None else [[value]],
                answer=answer if answer is not None else f"Net revenue was ${value}.",
                result_rows=result if result is not None else [[str(value)]], judge_pass=judge_pass)


# --- AC-WI-M3G-14.1: value-level pairs, Cohen's kappa per judge ---------------------------------


def test_wi_m3g_14_a_value_check_passes_when_every_key_value_is_in_the_answer_or_result_shape_ignored():
    assert value_check([["3900000.00"]], "Net revenue was $3.9M last quarter.", []) is True
    assert value_check([[1, "EMEA"]], "EMEA sales were 1 unit.", []) is True
    assert value_check([[1, "EMEA"]], "The table holds the answer.", [["1", "EMEA"]]) is True


def test_wi_m3g_14_a_value_check_fails_when_a_key_value_is_missing():
    assert value_check([[1, "EMEA"]], "Sales were 1 unit.", []) is False
    assert value_check([["3900000.00"]], "Net revenue was $4.1M.", []) is False


def test_wi_m3g_14_a_key_with_no_values_is_not_decidable_by_the_value_check():
    assert value_check([[None]], "anything", []) is None
    assert value_check([], "anything", []) is None


def test_wi_m3g_14_the_pairs_use_only_calibrated_strengths_with_a_correctness_verdict():
    items = [_item(1), _item(2, key_strength="corroborated"), _item(3, judge_pass=None), _item(4, key_strength="routing")]
    pairs = items_pairs(items)
    assert [p.item_id for p in pairs] == ["g-0001"]


def test_wi_m3g_14_cohens_kappa_of_perfect_agreement_is_1():
    assert kappa(_pairs(15, 0, 0, 15)) == Fraction(1)


def test_wi_m3g_14_cohens_kappa_at_chance_is_0():
    # judge yes on half, value yes on half, agreeing exactly as often as chance: po = pe = 1/2.
    assert kappa(_pairs(10, 10, 10, 10)) == Fraction(0)


def test_wi_m3g_14_cohens_kappa_with_one_planted_wrong_answer_missed_is_hand_computed():
    # 15 agreed yes, 14 agreed no, one planted answer the judge said yes to: po = 29/30, pe = 1/2, kappa = 14/15.
    assert kappa(_pairs(15, 1, 0, 14)) == Fraction(14, 15)


def test_wi_m3g_14_a_calibrated_judge_has_30_or_more_pairs_and_kappa_at_least_0_7():
    pairs = _pairs(15, 0, 0, 15)
    result = calibrate("correctness", "finance", pairs)
    assert (result.status, result.reason, result.pairs) == ("calibrated", None, 30)
    assert result.kappa == 1.0


def test_wi_m3g_14_kappa_is_computed_per_judge_for_the_scope():
    result = calibrate("correctness", "finance", _pairs(15, 0, 0, 15))
    assert (result.judge, result.scope) == ("correctness", "finance")


def test_wi_m3g_14_the_same_pairs_give_the_same_kappa_on_every_run():
    first = calibrate("correctness", "finance", _pairs(17, 3, 3, 17))
    again = calibrate("correctness", "finance", _pairs(17, 3, 3, 17))
    assert first == again


# --- AC-WI-M3G-14.4: planted wrong answers, and a judge that says yes to everything -------------


def test_wi_m3g_14_a_planted_wrong_answer_keeps_the_key_and_states_perturbed_values():
    item = _item(7, key=[[1007, "EMEA"]], answer="Sales were 1007 for EMEA.", result=[["1007", "EMEA"]])
    wrong = planted(item)
    assert wrong is not None and wrong.item_id == "g-0007#planted"
    assert wrong.key_rows == item.key_rows  # the reference stays the key
    assert "1008" in wrong.answer and "1008" in str(wrong.result_rows)
    assert value_check(wrong.key_rows, wrong.answer, wrong.result_rows) is False


def test_wi_m3g_14_a_key_with_no_number_is_not_planted():
    assert planted(_item(7, key=[["EMEA"]], answer="EMEA", result=[["EMEA"]])) is None


def test_wi_m3g_14_planted_answers_are_included_in_the_pairs():
    from dataclasses import replace

    real = [_item(i) for i in range(20)]
    # the judge says yes to every planted answer: the miss is what the pair records
    wrong = [replace(planted(_item(100 + i)), judge_pass=True) for i in range(10)]
    pairs = items_pairs(real + wrong)
    assert len(pairs) == 30
    assert sum(1 for p in pairs if not p.value) == 10


def test_wi_m3g_14_a_judge_that_says_yes_to_every_item_fails_the_bar():
    pairs = _pairs(20, 10, 0, 0)  # 30 pairs; the judge says yes to all, 10 of them planted (value no)
    result = calibrate("correctness", "finance", pairs)
    assert kappa(pairs) == Fraction(0)
    assert (result.status, result.reason) == ("uncalibrated", "below_bar")


def test_wi_m3g_14_a_judge_that_says_yes_to_every_item_with_no_planted_wrong_answer_has_nothing_to_show():
    result = calibrate("correctness", "finance", _pairs(30, 0, 0, 0))
    assert (result.status, result.reason) == ("uncalibrated", "no_variation")


# --- AC-WI-M3G-14.2: the bar and the pair minimum -----------------------------------------------


def test_wi_m3g_14_kappa_exactly_at_the_bar_counts():
    assert CALIBRATION_BAR == Fraction(7, 10)
    pairs = _pairs(17, 3, 3, 17)  # po = 34/40, pe = 1/2: kappa = 7/10
    assert kappa(pairs) == Fraction(7, 10)
    assert calibrate("correctness", "finance", pairs).status == "calibrated"


def test_wi_m3g_14_kappa_below_the_bar_stays_uncalibrated_with_the_reason():
    result = calibrate("correctness", "finance", _pairs(16, 4, 4, 16))  # po = 32/40, pe = 1/2: kappa = 0.6
    assert (result.status, result.reason) == ("uncalibrated", "below_bar")
    assert result.kappa == 0.6


def test_wi_m3g_14_fewer_than_30_pairs_stays_uncalibrated_with_the_reason_even_when_kappa_is_perfect():
    assert MIN_PAIRS == 30
    result = calibrate("correctness", "finance", _pairs(14, 0, 0, 15))
    assert (result.status, result.reason, result.pairs) == ("uncalibrated", "fewer_than_30_pairs", 29)


# --- AC-WI-M3G-14.3: a later run whose kappa drops returns to uncalibrated ----------------------


def test_wi_m3g_14_a_later_run_below_the_bar_returns_the_judge_to_uncalibrated():
    first = calibrate("correctness", "finance", _pairs(15, 0, 0, 15))
    later = calibrate("correctness", "finance", _pairs(20, 10, 0, 0))
    assert first.status == "calibrated"
    assert (later.status, later.reason) == ("uncalibrated", "below_bar")


# --- the correctness verdict as the calibration reads it -----------------------------------------


def test_wi_m3g_14_only_a_judged_correctness_pass_or_fail_is_a_judge_verdict():
    # JUDGE-1: the judge's verdict is its outcome; an older run's uncalibrated row reads as its evidence's verdict.
    base = dict(run_id=RUN, question_id="g-0001", repeat=1, grader_kind="ai")
    assert judge_verdict_of(Score(check_id="correctness", outcome="pass", evidence={"verdict": "pass"}, **base)) is True
    assert judge_verdict_of(Score(check_id="correctness", outcome="fail", evidence={"verdict": "fail"}, **base)) is False
    assert judge_verdict_of(Score(check_id="correctness", outcome="uncalibrated", evidence={"verdict": "fail"},
                                  **base)) is False
    assert judge_verdict_of(Score(check_id="correctness", outcome="not_evaluable", reason="grader_error",
                                  **base)) is None
    assert judge_verdict_of(Score(check_id="facts_match", outcome="pass", **base)) is None
