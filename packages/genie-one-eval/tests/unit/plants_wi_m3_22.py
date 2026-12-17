"""Planted faults in the scope-ownership rules, run by path (see plantkit). Each breaks
one rule of ADR-039 and the named wi_m3_22 test must fail on its own assertion. A route that skips
the rule has no route to plant in yet (the view routes are not wired; see the lane report)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

OWN = "src/genie_one_eval/scope_ownership.py"
T = "tests/unit/test_wi_m3_22_scope_owners.py::"

PLANTS = [
    Plant("an owner read cached between views", OWN,
          'def owners_at_view(read: Callable[[], OwnerInputs]) -> ScopeOwners:\n'
          '    """The owners for one view, read now. Every call reads again; nothing is kept between views."""\n'
          "    inputs = read()\n",
          'def owners_at_view(read: Callable[[], OwnerInputs], _memo: dict = {}) -> ScopeOwners:\n'
          '    """The owners for one view, read now. Every call reads again; nothing is kept between views."""\n'
          '    inputs = _memo.setdefault("inputs", read())\n',
          T + "test_wi_m3_22_9_nothing_is_cached_each_view_reads_the_list_again"),
    Plant("a failed read check shows the answer", OWN,
          '            log.warning("owner read check failed: %s", "timeout" if isinstance(exc, TimeoutError) else "error")\n'
          "            readable = False\n",
          '            log.warning("owner read check failed: %s", "timeout" if isinstance(exc, TimeoutError) else "error")\n'
          "            readable = True\n",
          T + "test_wi_m3_22_4_a_read_check_that_errors_or_times_out_redacts_and_logs_no_asset_name"),
    Plant("an owner denied the unredacted scope", OWN,
          "    return any(_matches(p, viewer) for p in owners.principals)",
          "    return False",
          T + "test_wi_m3_22_1_a_viewer_in_an_owner_group_sees_the_scope_unredacted"),
    Plant("a group member not matched by group", OWN,
          "    if principal.kind == \"group\":\n        return principal.name in groups\n",
          "    if principal.kind == \"group\":\n        return False\n",
          T + "test_wi_m3_22_1_a_viewer_in_an_owner_group_sees_the_scope_unredacted"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
