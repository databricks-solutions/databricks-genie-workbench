"""Planted faults, run by path (see plantkit). One plant per decision that
would fail open: a routing key adjudicated, a relay mismatch passing, a key wrong pick missed, a rubric judge
mislabelled or asked another item's text, kappa's formula, the bar, the pair minimum, planted answers left out,
a value check that ignores a missing value, and a judge that says yes to everything."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

RW = "src/genie_one_eval/scorers/reference_wrong.py"
RB = "src/genie_one_eval/scorers/rubric.py"
CA = "src/genie_one_eval/scorers/calibration.py"
T13 = "tests/unit/test_wi_m3g_13_rubric_and_key_adjudication.py::test_wi_m3g_13_"
T14 = "tests/unit/test_wi_m3g_14_calibration.py::test_wi_m3g_14_"

PLANTS = [
    # --- F-089: routing keys ---------------------------------------------------------
    Plant("the adjudication runs on a routing key", RW,
          '    if question.key_strength == "routing":\n        return _score(obs, "not_evaluable", ROUTING_KEY)\n',
          "",
          T13 + "a_routing_key_never_runs_the_adjudication"),
    Plant("a routing key adjudicated as key wrong", RW,
          '    if question.key_strength is None or question.key_strength == "routing":\n        return None\n',
          '    if question.key_strength is None:\n        return None\n',
          T13 + "a_routing_key_is_never_keyed_key_wrong_even_if_a_pick_says_so"),
    Plant("a routing key's mismatch not a relay finding", RW,
          '        return _relay(obs, "fail", RELAY_MISMATCH, rows_match=rows.reason)\n',
          '        return _relay(obs, "pass", rows_match=rows.reason)\n',
          T13 + "a_routing_key_whose_rows_mismatch_is_a_relay_finding"),
    # --- F-089: key adjudication -----------------------------------------------------
    Plant("any pick counted as key wrong", RW,
          '    if score.evidence.get("pick") != KEY_WRONG_PICK:\n        return None\n',
          "",
          T13 + "any_other_pick_on_a_generated_item_is_not_key_wrong"),
    Plant("a hand-written item counted for key adjudication", RW,
          "    if question.key_strength is None or question.key_strength == \"routing\":\n",
          "    if False:\n",
          T13 + "a_key_adjudication_needs_a_generated_item_and_a_judged_pick"),
    # --- F-089: rubric judges --------------------------------------------------------
    Plant("a rubric id of 8 hex digits", RB,
          "RUBRIC_ID_HEX_DIGITS = 12", "RUBRIC_ID_HEX_DIGITS = 8",
          T13 + "rubric_id_is_r_plus_the_first_12_hex_of_the_sha256_of_the_item_text"),
    Plant("a rubric judge's outcome a pass whatever its verdict (JUDGE-1)", RB,
          "judged_outcome(rubric_check_id(item), verdict=answer)", '"pass"',
          T13 + "each_judge_is_asked_about_its_own_item_only"),
    Plant("a rubric judge's no recorded as a pass", RB,
          'answer = "pass" if verdict.passed else "fail"', 'answer = "pass"',
          T13 + "each_judge_is_asked_about_its_own_item_only"),
    Plant("a judge asked another item's text", RB,
          '    fields = {"rubric_item": item,', '    fields = {"rubric_item": "",',
          T13 + "each_judge_is_asked_about_its_own_item_only"),
    Plant("a repeated item judged twice", RB,
          "    return list(dict.fromkeys(items))", "    return list(items)",
          T13 + "a_repeated_item_is_one_judge"),
    # --- F-090: value-level pairs and kappa ------------------------------------------
    Plant("kappa computed without the observed agreement", CA,
          "    observed = Fraction(both + neither, n)", "    observed = Fraction(both, n)",
          T14 + "cohens_kappa_of_perfect_agreement_is_1"),
    Plant("a value check that passes with a key value missing", CA,
          '        if kind == "n" and text not in numbers:\n            return False\n',
          '        if kind == "n" and text not in numbers:\n            continue\n',
          T14 + "a_value_check_fails_when_a_key_value_is_missing"),
    Plant("a planted answer left out of the pairs", CA,
          "        if item.key_strength not in CALIBRATION_STRENGTHS or item.judge_pass is None:\n",
          "        if item.key_strength not in CALIBRATION_STRENGTHS or item.judge_pass is None "
          "or item.item_id.endswith(PLANTED_SUFFIX):\n",
          T14 + "planted_answers_are_included_in_the_pairs"),
    Plant("a planted wrong answer that keeps the key's values", CA,
          "    bumped = number + 1\n", "    bumped = number\n",
          T14 + "a_planted_wrong_answer_keeps_the_key_and_states_perturbed_values"),
    # --- F-090: the bar and the pair minimum -----------------------------------------
    Plant("kappa exactly at the bar not counted", CA,
          "    if k < bar:\n", "    if k <= bar:\n",
          T14 + "kappa_exactly_at_the_bar_counts"),
    Plant("the bar lowered to 0", CA,
          "    if k < bar:\n", "    if k < 0:\n",
          T14 + "a_judge_that_says_yes_to_every_item_fails_the_bar"),
    Plant("fewer than 30 pairs calibrated", CA,
          "    if len(pairs) < minimum:\n", "    if len(pairs) < 2:\n",
          T14 + "fewer_than_30_pairs_stays_uncalibrated_with_the_reason_even_when_kappa_is_perfect"),
    Plant("no variation calibrated", CA,
          "    if expected == 1:\n        return None\n", "    if expected == 1:\n        return Fraction(1)\n",
          T14 + "a_judge_that_says_yes_to_every_item_with_no_planted_wrong_answer_has_nothing_to_show"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
