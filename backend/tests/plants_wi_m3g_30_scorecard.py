"""Planted faults in the by-level scorecard, one at a time, in a
throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_30_scorecard.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after, each target run on its own with JUnit XML, and a
target caught only when it fails on an assertion. Each plant breaks the floor, the interval or the headline set;
every one must turn a named wi_m3g_15, wi_m3g_30 or wi_m3g_34 test red. The contamination exclusion is
planted here too; its run-start check's plants are in packages/genie-one-eval/tests/unit/plants_wi_m3g_30.py.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_scorecard.py"
T15 = "backend/tests/test_wi_m3g_15_level_scorecard.py"
T30 = "backend/tests/test_wi_m3g_30_evidence.py"
T34 = "backend/tests/test_wi_m3g_34_levels.py"
CONTROL = (T15, T30, T34)

FLOOR_HEADLINE = f"{T30}::test_wi_m3g_30_2_not_indicative_at_twenty_scored_headline_questions"
FLOORS_YAML = f"{T30}::test_wi_m3g_30_floors_are_the_benchmark_yaml_evidence"
TOO_FEW_AT_FIVE = f"{T30}::test_wi_m3g_30_3_held_out_under_five_is_too_few_and_never_a_percentage[5-False]"
WILSON_CASES = f"{T30}::test_wi_m3g_30_1_the_wilson_95_interval_hand_checked_cases"
INTERVAL_BESIDE = f"{T30}::test_wi_m3g_30_1_each_level_carries_its_interval_beside_its_accuracy"
EACH_LEVEL = f"{T15}::test_wi_m3g_15_1_each_level_has_its_counts_and_the_headline_is_certified_or_defined_only"
INFERRED_NEVER = f"{T15}::test_wi_m3g_15_1_an_inferred_or_hand_off_answer_never_moves_the_headline"
HEADLINE_OWN = f"{T34}::test_wi_m3g_34_3_the_headline_counts_certified_and_defined_and_inferred_is_its_own_figure"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # The headline floor, 20 starting value.
    ("30.2 floor: min_headline 21", S, "MIN_HEADLINE = 20", "MIN_HEADLINE = 21",
     (FLOOR_HEADLINE, FLOORS_YAML)),
    # The held-out floor, 5 starting value.
    ("30.3 floor: min_held_out 6", S, "MIN_HELD_OUT = 5", "MIN_HELD_OUT = 6",
     (TOO_FEW_AT_FIVE, FLOORS_YAML)),
    # The interval's centre is the raw proportion, not the Wilson centre.
    ("30.1 interval: centre is the raw proportion", S,
     "    centre = (p + z2 / (2 * n)) / denominator", "    centre = p",
     (WILSON_CASES, INTERVAL_BESIDE)),
    # A contaminated question is in no figure (no level, the headline, the held-out slice)
    ("30.4 contaminated question still scored", S,
     "    scored = [q for q in questions if q.question_id not in excluded]",
     "    scored = list(questions)",
     (f"{T30}::test_wi_m3g_30_4_a_contaminated_question_is_scored_in_no_figure",)),
    # The headline set, Certified and Defined only.
    ("34.7 headline set: inferred joins the headline", S,
     'HEADLINE_LEVELS: tuple[str, ...] = ("certified", "defined")',
     'HEADLINE_LEVELS: tuple[str, ...] = ("certified", "defined", "inferred")',
     (EACH_LEVEL, INFERRED_NEVER, HEADLINE_OWN)),
    ("34.7 headline set: defined leaves the headline", S,
     'HEADLINE_LEVELS: tuple[str, ...] = ("certified", "defined")',
     'HEADLINE_LEVELS: tuple[str, ...] = ("certified",)',
     (EACH_LEVEL, HEADLINE_OWN)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
