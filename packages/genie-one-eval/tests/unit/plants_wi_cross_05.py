"""Cross-asset wiring's planted faults (generate routes, phrases, qualifies and stores a cross cell; an owner's
join edge is join evidence; a cross cell's cell_id hashes its cross object). Each plant is one text change to one source
file, and its named test must fail on an assertion. Run by path (see plantkit):

    uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_cross_05.py --scratch <new path>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

W = "tests/unit/test_wi_cross_05_wiring.py::"
GEN = "src/genie_one_eval/jobs/generate_entry.py"
JOIN = "src/genie_one_eval/generate/join_evidence.py"
PLAN = "src/genie_one_eval/generate/plan.py"

PLANTS = [
    # a cross cell is routed through route_cross, never excluded as a kind not built
    Plant("a cross cell routed as KindNotBuilt despite the wiring", GEN,
          "BUILT_KINDS = kinds.BUILT_KINDS",
          "BUILT_KINDS = (*BUILT_ROUTE_TYPES, AGENT_ROUTE_TYPE, FOLLOW_UP_ROUTE_TYPE)",
          W + "test_wi_cross_05_1_a_cross_cell_is_routed_through_route_cross_not_kind_not_built"),
    # an owner's join edge between the two source tables backs the join: join evidence, Defined
    Plant("an owner join edge ignored", JOIN,
          "        if _edge_backs(inputs, a, b, column):",
          "        if False and _edge_backs(inputs, a, b, column):",
          W + "test_wi_cross_05_3_an_owner_join_edge_between_the_source_tables_is_join_evidence"),
    # a cross cell's cell_id hashes its second view: two cross cells over one first view differ
    Plant("cross left out of cell_id", PLAN,
          '    if cell.get("cross") is not None:',
          "    if False:",
          W + "test_wi_cross_05_4_two_cross_cells_over_one_first_view_get_different_ids"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
