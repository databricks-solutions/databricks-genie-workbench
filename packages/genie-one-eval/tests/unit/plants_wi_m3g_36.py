"""F-150's planted faults (decision 6 option A): an owner's curated statement over a metric
view is read at resolve and used by routing, and a statement whose key differs is refused, never stored. Each plant
breaks one rule and the named test must fail on its own assertion. Run by path (see plantkit):

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_m3g_36.py --scratch DIR
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

W = "tests/unit/test_wi_m3g_36_curated_route.py::"
ROUTE = "src/genie_one_eval/generate/route.py"

PLANTS = [
    # Plant 1: a curated statement whose key differs is stored (the CuratedMismatch refusal is removed).
    Plant("a curated statement stored with a different key", ROUTE,
          '        if not _agree(ckey, key):  # the statement\'s key isn\'t the MEASURE() key: never stored\n'
          '            raise _Stop("CuratedMismatch")',
          '        if False:\n            raise _Stop("CuratedMismatch")',
          W + "test_wi_m3g_36_1_a_curated_statement_whose_key_differs_is_curated_mismatch_and_never_stored"),
    # Plant 2: a curated statement that is read but not used (routing ignores the matching statement).
    Plant("a curated statement read but not used", ROUTE,
          "        if not matching:\n",
          "        if True:\n",
          W + "test_wi_m3g_36_1_a_matching_curated_statement_over_the_view_is_its_proof_and_keys_the_item"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, sys.argv[1:]))
