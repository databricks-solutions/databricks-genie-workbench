"""WI-M3-25 planted faults: a drafted label counted as confirmed; a label confirmed by its drafter's own model
counted; the drafter refused as its own confirmer removed. Each must turn a wi_m3_25 test red. Run by path (see
plantkit):

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3_25.py [--scratch DIR]
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m3_25_labels.py::"
LABELS = "src/genie_one_eval/scorers/labels.py"

PLANTS = [
    Plant("a drafted label counted as confirmed", LABELS,
          "return (label.confirmed_by == CONFIRMED_BY and bool(label.reviewer)",
          "return (True or label.confirmed_by == CONFIRMED_BY and bool(label.reviewer)",
          T + "test_wi_m3_25_4_a_drafted_label_is_never_counted_as_confirmed"),
    Plant("a label confirmed by its drafter's own model counted", LABELS,
          "and label.reviewer not in (label.model, DRAFTED_BY))",
          "and label.reviewer not in (DRAFTED_BY,))",
          T + "test_wi_m3_25_4_a_label_confirmed_by_its_drafters_own_model_is_not_counted"),
    Plant("the drafter may confirm its own label", LABELS,
          "if reviewer in (label.model, DRAFTED_BY):",
          "if False:",
          T + "test_wi_m3_25_3_the_drafter_model_cannot_confirm_its_own_label"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
