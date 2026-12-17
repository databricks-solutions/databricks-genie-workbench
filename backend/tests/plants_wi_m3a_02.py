"""(a-02) planted faults in the Prompt Registry grant row, one at a time, in a throwaway copy
(``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3a_02.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant breaks (api 1.20) by failing open: the checklist shows
the row ok while the registry refuses the app service principal every call.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

G = "backend/services/genie_one_eval_grants.py"
T_G = "backend/tests/test_wi_m2_35_grants.py"
CONTROL = (T_G, "backend/tests/test_wi_m1_17_genie_one_eval_grants.py")

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("AC-02.4: ALL_PRIVILEGES counted as MANAGE", G,
     "(every and p not in _NOT_IN_ALL_PRIVILEGES)",
     "every",
     (f"{T_G}::test_wi_m3a_02_all_privileges_isnt_manage",)),
    ("AC-02.4: MANAGE left out of what ALL_PRIVILEGES doesn't include", G,
     'frozenset({"MANAGE", "EXTERNAL_USE_SCHEMA",',
     'frozenset({"EXTERNAL_USE_SCHEMA",',
     (f"{T_G}::test_wi_m3a_02_all_privileges_isnt_manage",)),
    ("AC-02.4: the probe doesn't ask for MANAGE", G,
     '_probe_schema_privileges(("CREATE_FUNCTION", "EXECUTE", "MANAGE"))',
     '_probe_schema_privileges(("CREATE_FUNCTION", "EXECUTE"))',
     (f"{T_G}::test_wi_m3a_02_each_prompt_registry_privilege_is_needed",)),
    ("AC-02.4: the probe doesn't ask for CREATE_FUNCTION", G,
     '_probe_schema_privileges(("CREATE_FUNCTION", "EXECUTE", "MANAGE"))',
     '_probe_schema_privileges(("EXECUTE", "MANAGE"))',
     (f"{T_G}::test_wi_m3a_02_each_prompt_registry_privilege_is_needed",)),
    ("AC-02.4: the probe doesn't ask for EXECUTE", G,
     '_probe_schema_privileges(("CREATE_FUNCTION", "EXECUTE", "MANAGE"))',
     '_probe_schema_privileges(("CREATE_FUNCTION", "MANAGE"))',
     (f"{T_G}::test_wi_m3a_02_each_prompt_registry_privilege_is_needed",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
