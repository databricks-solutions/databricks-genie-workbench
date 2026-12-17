"""Imported sets on the plan's planted faults (AC-WI-UX2-13.5's plan half; package/scope.yaml 1.10): the plan's sets
never copied into the version's summary, a plan with neither set copied as an empty pair, or a plan without them
stored with a null field. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_ux2_13_plan_imported.py::"
GE = "src/genie_one_eval/jobs/generate_entry.py"
SC = "src/genie_one_eval/contracts/scope.py"

PLANTS = [
    Plant("the plan's imported sets never copied", GE,
          'if (sets := _imported_sets(run.plan)) is not None else {}),', "if False else {}),",
          T + "test_wi_ux2_13_generate_copies_the_plans_imported_sets_into_the_versions_summary"),
    Plant("a plan with neither set copied as an empty pair", GE,
          "if sets is None or (sets.target is None and sets.must_never_break is None):", "if sets is None:",
          T + "test_wi_ux2_13_a_plan_with_neither_set_writes_a_summary_without_them"),
    Plant("a plan without imported sets stored with a null field", SC,
          "Field(default=None, exclude_if=lambda sets: sets is None)", "Field(default=None)",
          T + "test_wi_ux2_13_a_plan_saved_without_imported_sets_reads_as_none_and_is_stored_as_before"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
