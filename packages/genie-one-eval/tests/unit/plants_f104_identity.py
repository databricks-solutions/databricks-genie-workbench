"""F-104 row 3.5 (uc 1.33; the human's access decision 3): planted faults for the evaluation identity's snapshot
(eval_identity_snapshot.record), run by path (see plantkit). Generate no longer records a snapshot (AU-4
decision 2: it asks as its asking group), so what's planted here is the snapshot's own rule: a listing that failed
or was cut is kept incomplete, with no asset rows.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_f104_identity_snapshot.py::"
SNAP = "src/genie_one_eval/eval_identity_snapshot.py"

PLANTS = [
    # A failed listing is written as complete: the snapshot would be read as the identity's whole view.
    Plant("a failed listing written as complete", SNAP,
          "    complete = failure is None\n",
          "    complete = True\n",
          T + "test_a_failed_list_writes_an_incomplete_snapshot_with_its_class_only"),
    # An incomplete listing's assets are written anyway: a partial view is kept as the identity's view.
    Plant("an incomplete listing's assets written", SNAP,
          "              for (kind, ref), title in listed.items()] if complete else []\n",
          "              for (kind, ref), title in listed.items()]\n",
          T + "test_a_failed_list_writes_an_incomplete_snapshot_with_its_class_only"),
]


if __name__ == "__main__":
    sys.exit(run(PLANTS))
