"""row 3.5 (uc 1.33, api 1.68) planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_f104_identity.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after, each target run on its own with JUnit XML, and a
target caught only when it fails on an assertion. The decisions planted here: an incomplete snapshot read as the
identity's view; the picker's dashboards listed with the caller's token; no complete snapshot listing dashboards
as none instead of unlisted; a missing Genie Agent read as readable.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_scopes.py"
TR = "backend/tests/test_wi_f104_identity_reads.py"
CONTROL = (TR, "backend/tests/test_wi_m3g_19_reads.py", "backend/tests/test_g1e_w3_read_speed.py")

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("F104: an incomplete snapshot read as the identity's view", S,
     "WHERE principal = :principal AND complete = true ORDER BY recorded_at DESC LIMIT 1",
     "WHERE principal = :principal ORDER BY recorded_at DESC LIMIT 1",
     (f"{TR}::test_wi_f104_an_incomplete_newer_snapshot_is_never_the_identitys_view",)),
    ("F104: the picker's dashboards listed with the caller's token", S,
     "lambda: _snapshot_dashboards(settings, needle, limit)))",
     "lambda: _user_assets(bounded_read_client(_user_client()), \"dashboard\", needle, limit)))",
     (f"{TR}::test_wi_f104_dashboards_are_listed_from_the_snapshot_with_its_age_and_never_with_the_callers_token",)),
    ("F104: no complete snapshot lists dashboards as none, not as unlisted", S,
     "        raise NoCompleteSnapshot()\n",
     "        return []\n",
     (f"{TR}::test_wi_f104_without_a_complete_snapshot_no_dashboard_is_listed_and_the_kind_is_unlisted",)),
    ("F104: a missing Genie Agent read as readable", S,
     '    return ("readable" if ("genie_agent", ref) in view.assets else "missing"), view.recorded_at',
     '    return "readable", view.recorded_at',
     (f"{TR}::test_wi_f104_a_missing_agent_is_read_as_missing_never_as_readable",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
