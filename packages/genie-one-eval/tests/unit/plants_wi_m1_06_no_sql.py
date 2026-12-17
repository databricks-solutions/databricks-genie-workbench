"""Diagnosis 1.8's no_sql rule: planted faults, run by path
(see plantkit).

Each plant breaks one part of the rule: an answer with no SQL where the reference has rows fails, a hand-off
whose rows are unknown stays not evaluable, the reference is decided first, a no_sql fail places no step-4
category, and reference_wrong makes no judge call on it."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

M1 = "tests/unit/test_wi_m1_06_exact_checks.py::"
M7 = "tests/unit/test_wi_m2_07_reference_wrong.py::"
M9 = "tests/unit/test_wi_m2_09_rules.py::"
X = "src/genie_one_eval/scorers/exact.py"
RW = "src/genie_one_eval/scorers/reference_wrong.py"
REVIEW = "src/genie_one_eval/rules/review.py"
NO_SQL_FAIL = "        return _score(obs, \"fail\", \"no_sql\", **reference_size)\n"
UNREAD = "        if handoff_reason:\n            return _score(obs, \"not_evaluable\", handoff_reason, **reference_size)\n"
FAILS = M1 + "test_wi_m1_06_no_sql_from_answer_or_handoff_fails_where_the_reference_has_rows"
WORDS = M1 + "test_wi_m1_06_an_answer_in_words_with_no_hand_off_fails_no_sql_where_the_reference_has_rows"

PLANTS = [
    Plant("no SQL where the reference has rows left not evaluable", X, NO_SQL_FAIL,
          "        return _score(obs, \"not_evaluable\", \"no_sql\", **reference_size)\n",
          WORDS + "[q02]"),
    Plant("a hand-off whose rows are unknown fails no_sql", X, UNREAD, "",
          M1 + "test_wi_m1_06_a_hand_off_whose_rows_are_unknown_stays_not_evaluable"),
    Plant("no SQL decided before the reference", X,
          "    if not question.reference_sql:\n",
          "    if not items:\n        return _score(obs, \"fail\", \"no_sql\")\n    if not question.reference_sql:\n",
          M1 + "test_wi_m1_06_with_no_sql_the_reference_decides_first"),
    Plant("a no_sql fail listed as an answer row comparison", REVIEW,
          "ROWS_FAIL_REASONS = (\"column_count\", \"row_count\", \"rows_differ\")\n",
          "ROWS_FAIL_REASONS = (\"column_count\", \"row_count\", \"rows_differ\", \"no_sql\")\n",
          M9 + "test_wi_m2_09_the_listed_rows_reasons_are_the_row_checks_fail_reasons"),
    Plant("reference_wrong judges a no_sql fail", RW,
          "    if rows.reason == \"no_sql\":\n",
          "    if rows.reason == \"no_sql\" and False:\n",
          M7 + "test_wi_m2_07_a_no_sql_fail_has_no_answer_rows_to_judge_and_makes_no_grader_call"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
