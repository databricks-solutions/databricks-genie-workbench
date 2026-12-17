"""F-139's planted faults (AC-WI-M3G-32.1 to 32.4): an aggregate over a joined dataset kept, a MEASURE() field taken as
a definition, and an unreadable body read as no definitions without its skip entry. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m3g_32_dashboard_semantics.py::"
DS = "src/genie_one_eval/generate/dashboard_semantics.py"

PLANTS = [
    Plant("an aggregate over a joined dataset is kept, read from its first table", DS,
          '            return None, "joined_dataset"', '            return tables[0].lower(), None',
          T + "test_wi_m3g_32_2_a_field_on_a_joined_dataset_is_skipped_with_its_reason"),
    Plant("a MEASURE() field classified as an aggregate definition", DS,
          '        return "function_not_allowed"\n    if not _has_aggregate(tokens):',
          '        return "measure"\n    if not _has_aggregate(tokens):',
          T + "test_wi_m3g_32_1_the_measure_guard_is_its_own_layer_before_table_lint"),
    Plant("an unreadable body read as no definitions without its skip entry", DS,
          '"skipped": [{"kind": "dashboard", "id": "", "reason": "dashboard_unreadable"}]}',
          '"skipped": []}',
          T + "test_wi_m3g_32_4_a_body_outside_the_shape_is_one_unreadable_entry"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
