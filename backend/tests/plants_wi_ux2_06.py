"""planted faults in the question route's recorded results, one at a time,
in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_06.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the decision it breaks, most of them failing open:
a result the grader wouldn't read as present shown anyway (a sample that isn't all of its
rows, a row narrower than its columns, no columns, no rows_hash), a boolean read as a row
count, a column with no name, every sampled row sent, and a cut result not said to be cut.
The parity with the grader's own check is tests/contract/g1e/test_wi_ux2_06_result_parity.py.
From api 1.24 also the reference result grade kept ( item 2): one of the wrong
shape shown, every kept row sent, a cut one not said to be cut, and a blank query given. From api
1.25 (G-JDG-26): a kept result shown with no columns, on a reference-failure verdict or from a
repeat row, or hidden on a verdict whose reference ran.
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
T = "backend/tests/test_wi_ux2_06_api.py"
CONTROL = (T,)
MALFORMED = f"{T}::test_wi_ux2_06_a_malformed_result_is_skipped_and_the_rest_shown"
WRONG_SHAPE = f"{T}::test_wi_ux2_06_a_kept_result_of_the_wrong_shape_is_no_result"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("AC-06.4: a sample that isn't all of its rows is shown", S,
     "    return (len(rows) == min(row_count, RESULT_SAMPLE_ROWS)\n",
     "    return (True\n",
     (MALFORMED,)),
    ("AC-06.4: a row narrower than its columns is shown", S,
     "and all(isinstance(row, list) and len(row) == len(columns) for row in rows))",
     "and all(isinstance(row, list) for row in rows))",
     (MALFORMED,)),
    ("AC-06.4: a result with no columns is shown", S,
     "            and isinstance(columns, list) and columns\n",
     "            and isinstance(columns, list)\n",
     (MALFORMED,)),
    ("AC-06.4: a result with no rows_hash is shown", S,
     ' and isinstance(item.get("rows_hash"), str)\n',
     "\n",
     (MALFORMED,)),
    ("AC-06.4: a boolean read as a row count", S,
     "and isinstance(row_count, int) and not isinstance(row_count, bool) and row_count >= 0",
     "and isinstance(row_count, int) and row_count >= 0",
     (MALFORMED,)),
    ("AC-06.4: a column with no name is shown", S,
     'isinstance(c.get("name"), str) and c["name"] for c in columns)',
     'isinstance(c.get("name"), str) for c in columns)',
     (MALFORMED,)),
    ("AC-06.4: every sampled row is sent, not the panel's first", S,
     "        shown = rows[:QUERY_RESULT_ROWS]",
     "        shown = rows",
     (f"{T}::test_wi_ux2_06_a_long_result_shows_its_first_rows_and_says_it_was_cut",)),
    ("AC-06.4: a cut result isn't said to be cut", S,
     'rows=shown, rows_cut=item["row_count"] > len(shown)))',
     "rows=shown, rows_cut=False))",
     (f"{T}::test_wi_ux2_06_a_result_of_more_than_the_panel_shows_is_cut_and_one_within_is_not",)),
    # api 1.24: the reference result grade kept.
    ("api 1.24: a kept row narrower than its columns shown", S,
     "isinstance(rows, list) and all(isinstance(r, list) and len(r) == len(columns) for r in rows)",
     "isinstance(rows, list) and all(isinstance(r, list) for r in rows)",
     (WRONG_SHAPE,)),
    ("api 1.24: a kept column that isn't a name shown", S,
     "    if not (isinstance(columns, list) and columns and all(isinstance(c, str) for c in columns)\n",
     "    if not (isinstance(columns, list) and columns\n",
     (WRONG_SHAPE,)),
    # api 1.25.
    ("api 1.25: a kept result with no columns shown", S,
     "isinstance(columns, list) and columns and all(", "isinstance(columns, list) and all(",
     (WRONG_SHAPE,)),
    ("G-JDG-26: a kept result shown on a reference-failure verdict", S,
     '    if verdict is None or verdict.get("reason") in REFERENCE_UNUSABLE:',
     "    if verdict is None:",
     (f"{T}::test_wi_ux2_06_a_reference_failure_verdict_shows_no_comparison_whatever_was_kept",)),
    ("G-JDG-26: a reference that ran hidden on another verdict", S,
     'REFERENCE_UNUSABLE = frozenset({"reference_failed",',
     'REFERENCE_UNUSABLE = frozenset({"rows_differ", "projection_too_large", "reference_failed",',
     (f"{T}::test_wi_ux2_06_any_other_verdict_shows_what_grade_compared_with",)),
    ("P3-6: a result kept on a repeat row shown", S,
     "        reference=_reference_view(question, combined_rows),",
     '        reference=_reference_view(question, sorted(score_rows, key=lambda s: -int(s["repeat"]))),',
     (f"{T}::test_wi_ux2_06_a_result_kept_on_a_repeat_row_is_never_shown",)),
    ("api 1.24: a boolean or short kept count shown", S,
     "            and type(count) is int and count >= len(rows)):",
     "            and isinstance(count, int)):",
     (WRONG_SHAPE,)),
    ("api 1.24: every kept row sent", S,
     "    shown = rows[:QUERY_RESULT_ROWS]\n    return ReferenceResultView(",
     "    shown = rows\n    return ReferenceResultView(",
     (f"{T}::test_wi_ux2_06_a_kept_result_of_more_rows_than_shown_says_it_was_cut",)),
    ("api 1.24: a cut kept result not said to be cut", S,
     "rows=shown, rows_cut=count > len(shown))",
     "rows=shown, rows_cut=False)",
     (f"{T}::test_wi_ux2_06_a_kept_result_of_more_rows_than_shown_says_it_was_cut",)),
    ("api 1.24: a blank reference query given as the question's", S,
     "    if not isinstance(sql, str) or not sql.strip():\n        return None\n    verdict =",
     "    if not isinstance(sql, str):\n        return None\n    verdict =",
     (f"{T}::test_wi_ux2_06_a_question_with_no_reference_query_has_no_reference",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
