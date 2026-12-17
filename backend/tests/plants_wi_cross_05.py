"""Cross-asset wiring's backend planted fault ( item 2): the plan read drops the join evidence's inputs, so every
cross cell forecasts Inferred. One plant, run on its own with its target failing on an assertion. Not a test module.

    .venv/bin/python -I backend/tests/plants_wi_cross_05.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's (see plants_wi_m3g_17.py).
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_scopes.py"
T = "backend/tests/test_wi_cross_05_plan_joins.py"
TR = "backend/tests/test_wi_cross_05_review_card.py"
CONTROL = (T, TR)

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # the plan read's default plan is made without the join evidence's inputs ( restated; scope 1.26)
    ("the plan read drops the join inputs from the default plan", S,
     "created_at=_text(_now()),\n                              joins=joins)",
     "created_at=_text(_now()))",
     (f"{T}::test_wi_cross_05_2_the_plan_read_forecasts_a_cross_cell_from_the_join_inputs",)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
