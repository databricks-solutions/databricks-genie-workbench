"""uc 1.21's planted faults in the engine (the Expected box): run by path (see plantkit).

Each breaks a decision about what the rows_match verdict keeps: every row the reference returned
kept, not its first 50; the count of the kept rows given as the reference's; a reference that
failed or couldn't be read kept anyway; and the result kept on a check that isn't rows_match.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_ux2_06_reference.py::"
S = "src/genie_one_eval/scorers/__init__.py"

PLANTS = [
    Plant("every reference row kept", S,
          '"rows": reference.rows[:REFERENCE_KEPT_ROWS]}', '"rows": reference.rows}',
          T + "test_wi_ux2_06_a_long_reference_keeps_its_first_rows_and_its_full_count"),
    Plant("the kept rows' count given as the reference's", S,
          '"row_count": len(reference.rows),', '"row_count": len(reference.rows[:REFERENCE_KEPT_ROWS]),',
          T + "test_wi_ux2_06_a_long_reference_keeps_its_first_rows_and_its_full_count"),
    Plant("a reference that failed kept", S,
          "    if reference is None or reference.error is not None or not reference.columns:\n",
          "    if reference is None:\n",
          T + "test_wi_ux2_06_a_reference_that_did_not_run_keeps_nothing"),
    Plant("kept on every check's verdict", S,
          "            if (v.check_id, v.repeat) == (ROWS_MATCH, 0) else v for v in verdicts]",
          "            for v in verdicts]",
          T + "test_wi_ux2_06_no_repeat_row_carries_it_so_the_judge_input_is_unchanged"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
