"""F-138's planted faults (review C P2-1): a snippet whose name isn't a field name, or
is the table's own COUNT(*), read as a measure definition. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m3g_31_agent_semantics.py::"
AS = "src/genie_one_eval/generate/agent_semantics.py"
GUARD = "if not is_field_name(name) or name.casefold() == COUNT_ALL.casefold():"

PLANTS = [
    Plant("a snippet name no field name can carry is written as a measure", AS, GUARD, "if False:",
          "-k test_wi_m3g_31_1_a_snippet_whose_name_isnt_a_field_name"),
    Plant("a snippet named COUNT(*) outranks the table's own", AS,
          "or name.casefold() == COUNT_ALL.casefold():", ":",
          "-k test_wi_m3g_31_1_a_snippet_whose_name_isnt_a_field_name"),
    Plant("a valid alias ignored for a name that isn't a field name", AS,
          'name = alias if is_field_name(alias) else entry["id"]', 'name = entry["id"]',
          "-k test_wi_m3g_31_1_a_valid_alias_names_a_snippet"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
