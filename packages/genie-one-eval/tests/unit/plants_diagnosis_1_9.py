"""DIAGNOSIS-1.9's planted faults (rows_match's handoff_no_sql and no_sql_reference_empty): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m1_06_exact_checks.py::"
EXACT = "src/genie_one_eval/scorers/exact.py"
READ = T + "test_wi_m1_06_no_sql_from_answer_or_handoff_fails_where_the_reference_has_rows"
EMPTY = T + "test_wi_m1_06_no_sql_where_the_reference_returns_no_rows_is_not_evaluable"

PLANTS = [
    Plant("a read hand-off with no SQL fails no_sql again", EXACT,
          "            return _score(obs, \"not_evaluable\", HANDOFF_NO_SQL, **reference_size)\n", "            pass\n", READ),
    Plant("an empty reference fails no_sql again", EXACT,
          "        if not reference.rows:\n", "        if False:\n", EMPTY),
    Plant("an empty reference decides before the hand-off", EXACT,
          "        if obs.handoff is not None:  # a matched", "        if obs.handoff is not None and reference.rows:  # a matched",
          EMPTY),
    Plant("a hand-off reason other than unread read as no SQL", EXACT,
          "        if handoff_reason:\n            return _score(obs, \"not_evaluable\", handoff_reason, **reference_size)\n        if obs.handoff",
          "        if obs.handoff", T + "test_wi_m1_06_a_matched_hand_off_with_no_message_read_stays_unread"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
