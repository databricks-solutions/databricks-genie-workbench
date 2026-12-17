"""F-162's AC-WI-M3b-05.3 planted faults: the map graph's cap (map/graph.py cap_assets, CAP_NODES 2000). Each breaks one
rule and the named test must fail on its own assertion. Run by path (see plantkit):

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_m3b_05_cap.py --scratch DIR
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

C = "tests/unit/test_wi_m3b_05_cap.py::"
G = "src/genie_one_eval/map/graph.py"

PLANTS = [
    # The order: path and expected nodes first, then by citation count, then by name.
    Plant("the ordering drops path nodes first", G,
          '    ranked = sorted(nodes, key=lambda n: (n["id"] not in first, -citations.get(n["id"], 0), n["label"], n["id"]))',
          '    ranked = sorted(nodes, key=lambda n: (False, -citations.get(n["id"], 0), n["label"], n["id"]))',
          C + "test_wi_m3b_05_path_and_expected_nodes_survive_even_with_low_citation_counts"),
    # truncated is set on the level that was cut.
    Plant("truncated never set", G,
          '            [e for e in edges if e["src"] in kept and e["dst"] in kept], True, total)',
          '            [e for e in edges if e["src"] in kept and e["dst"] in kept], False, total)',
          C + "test_wi_m3b_05_over_the_cap_the_assets_are_cut_to_the_cap_and_truncated"),
    # Exactly the cap is not over it.
    Plant("off by one at 2,000 (truncates at the cap)", G,
          "    if total <= CAP_NODES:", "    if total < CAP_NODES:",
          C + "test_wi_m3b_05_at_the_cap_and_below_nothing_is_truncated"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, sys.argv[1:]))
