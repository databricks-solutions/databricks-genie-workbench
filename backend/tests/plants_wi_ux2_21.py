"""planted faults in the answer inventory's grades, one at a time, in a throwaway
copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_21.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after, each target run on its own with
JUnit XML, and a target caught only when it fails on an assertion. Each plant names the
decision it breaks: a line the answer didn't use graded matched, a snippet graded as a
source, and (JUDGE-1, replacing 21.6) an AI verdict said to be uncalibrated or an older run's not read.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "packages/genie-one-eval/src/genie_one_eval/inventory.py" # j ( the engine's one builder
T = "backend/tests/test_wi_ux2_21_inventory.py"
CONTROL = (T,)
MISSING = f"{T}::test_wi_ux2_21_a_missing_line_is_graded_missing_when_nothing_was_observed_for_it"
SNIPPET = f"{T}::test_wi_ux2_21_a_snippet_is_shown_as_returned_and_never_graded_as_a_source"
UNCALIBRATED = f"{T}::test_judge1_an_older_runs_uncalibrated_ai_verdict_is_graded_by_its_verdict_and_never_says_uncalibrated"

EVERY_CHECK = f"{T}::test_wi_ux2_21_every_check_score_of_a_repeat_lands_in_exactly_one_place"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("api 1.59: a check with no line of its own dropped from the rows", S,
     "    rows += [_overall_row(score) for score in scores if score.check_id not in placed]\n",
     '    rows += [_overall_row(score) for score in scores if score.check_id not in placed and score.check_id != "consistency"]\n',
     (EVERY_CHECK,)),
    ("AC-21.2: a line expected but not observed is graded matched", S,
     '    elif expected is not None:\n        grade = "missing"\n',
     '    elif expected is not None:\n        grade = "matched"\n',
     (MISSING,)),
    ("AC-21.4: a snippet graded as a source, not shown as returned", S,
     '    if kind == "snippet":\n',
     '    if kind == "snippet" and False:\n',
     (SNIPPET,)),
    ("JUDGE-1: an AI verdict still said to be uncalibrated", S,
     '    return (outcome if outcome in ("pass", "fail") else None), False\n',
     '    return (outcome if outcome in ("pass", "fail") else None), check.grader_kind == "ai"\n',
     (UNCALIBRATED,)),
    ("JUDGE-1: an older run's uncalibrated AI verdict not read as its verdict", S,
     '    return (outcome if outcome in ("pass", "fail") else None), False\n',
     '    return (outcome if outcome in ("pass", "fail") and check.grader_kind != "ai" else None), False\n',
     (UNCALIBRATED,)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
