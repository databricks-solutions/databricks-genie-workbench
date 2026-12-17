"""F-130's planted fault in the engine: run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_ux2_18_cancel_sticky.py::"
W = "src/genie_one_eval/store/writer.py"

PLANTS = [
    # A cancelled run must stay cancelled when the task the cancel stopped writes its status.
    Plant("a status write lands on a cancelled run", W,
          "        live = \" AND `status` <> 'cancelled'\" if \"status\" in fields else \"\"\n",
          "        live = \"\"\n",
          T + "test_wi_ux2_18_a_status_write_leaves_a_cancelled_run_cancelled"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
