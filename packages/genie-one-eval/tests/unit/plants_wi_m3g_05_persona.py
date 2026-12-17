"""WI-M3G-05, restated by L5 (the human's persona model): planted faults on the retired
persona cell. The planner must not name a persona route again, and it must read a plan saved under the cell as stale.
Run by path (see plantkit):

    uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_m3g_05_persona.py --scratch <new dir>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_05_persona_cell.py::"
PLAN = "src/genie_one_eval/generate/plan.py"

PLANTS = [
    # A persona route type named again by the planner: a persona cell could be planned and routed (AC-WI-M3G-05.4 retired).
    Plant("the planner names the persona route again", PLAN,
          'ROUTE_TYPES = ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up", "out_of_scope",',
          'ROUTE_TYPES = ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up", "persona", "out_of_scope",',
          T + "test_wi_m3g_05_4_the_persona_route_type_is_not_a_planned_route"),
    # The planner version stays at 5: a plan saved under the persona cell is never read as stale.
    Plant("the planner version not raised past the persona cell", PLAN,
          "PLANNER_VERSION = 9", "PLANNER_VERSION = 6",
          T + "test_wi_m3g_05_4_the_planner_version_moves_past_the_persona_cell"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
