"""C01's headline properties (core harness PR-JDG-01, MR-JDG-03, MR-JDG-04): planted faults, one at a time,
in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_18_headline_properties.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status), each target run
on its own with JUnit XML, and a target caught only when it fails on an assertion. Each plant breaks a rule
the generated runs must catch: a check that names Answer accuracy but isn't in it counted, an unknown shown
as 0, an uncalibrated verdict taken as decided, the questions never graded left out of the reasons, and what
changed read from one run's side only, or with its sign lost.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_results.py"
T = "backend/tests/test_wi_ux2_18_headline_properties.py"
ROWS_GONE = ("backend/tests/test_wi_ux2_18_api.py::"
             "test_wi_ux2_18_a_run_missing_scored_question_rows_keeps_its_breakdown_within_not_evaluable")
CONTROL = (T, ROWS_GONE)
NULL = f"{T}::test_wi_ux2_18_pr_jdg_01_the_headline_is_null_exactly_when_nothing_is_evaluable"
ADDED = f"{T}::test_wi_ux2_18_mr_jdg_03_adding_a_not_evaluable_question_changes_no_headline_count"
SWAP = f"{T}::test_wi_ux2_18_mr_jdg_04_swapping_run_and_baseline_swaps_improved_with_regressed"
VERDICT = "        verdict = answer_verdict(answer_check_of(rows[0]), rows, trusted=trusted_of(rows[0]))\n"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # CD2f: the answer rule selects the check before the headline receives any outcomes.
    ("facts_match counted for a reference-SQL question (ADR-030)", S, VERDICT,
     VERDICT + '        verdict = verdict or next((r["outcome"] for r in rows if r["check_id"] == "facts_match"), None)\n',
     (NULL, ADDED)),
    ("nothing evaluable shown as 0", S,
     "        value=right / evaluable if evaluable else None,\n",
     "        value=right / evaluable if evaluable else 0.0,\n",
     (NULL,)),
    ("an uncalibrated row check taken as decided", S, VERDICT,
     VERDICT + '        if any(r["check_id"] == "rows_match" and r["outcome"] == "uncalibrated" for r in rows):\n'
               '            verdict = "fail"\n',
     (NULL, ADDED)),
    ("the questions never graded left out of the reasons", S,
     ("    if not_evaluable > len(seen):\n        by_reason[NOT_GRADED] += not_evaluable - len(seen)\n"
      "    consistency_evaluable, consistent, _ = coverage(\n"),
     "    consistency_evaluable, consistent, _ = coverage(\n",
     (NULL,)),
    ("regressed read from the run's side only", S,
     '    regressed = [q for q in both if (other.verdicts[q], run.verdicts[q]) == ("pass", "fail")]',
     '    regressed = [q for q in both if run.verdicts[q] == "fail"]',
     (SWAP,)),
    ("new taken as the questions either run lacks", S,
     '        "new_ids": sorted(mine_ids - their_ids),',
     '        "new_ids": sorted(mine_ids ^ their_ids),',
     (SWAP,)),
    ("the change in points without its sign", S,
     "        delta_pts=_points(len(improved) - len(regressed), len(both)))",
     "        delta_pts=_points(abs(len(improved) - len(regressed)), len(both)))",
     (SWAP,)),
    ("total from the question rows alone, scored questions without one left out (G-JDG-27)", S,
     "    total = max(total or 0, evaluable + len(scored - set(verdicts)))\n", "    total = max(total or 0, evaluable)\n",
     (ROWS_GONE,)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
