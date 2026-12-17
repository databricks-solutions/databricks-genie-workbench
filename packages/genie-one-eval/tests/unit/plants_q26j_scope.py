"""planted faults (ADR-116 option C; package/diagnosis 1.19): run by path (see plantkit).
The L3-15 plant is the first: with scope_match's cause gone, the question handed to an out-of-scope agent is unplaced
again (no_rule), as it was before this lane."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_q26j_scope_match.py::"
R = "tests/unit/test_q26j_recommend_scope.py::"
RULES = "src/genie_one_eval/attribution/rules.py"
SCOPE = "src/genie_one_eval/scorers/scope_match.py"
INVENTORY = "src/genie_one_eval/inventory.py"
OWNERS = "src/genie_one_eval/recommend/owners.py"

PLANTS = [
    Plant("L3-15: an out-of-scope hand-off names no cause (unplaced, as before)", RULES,
          "            if s.check_id == SCOPE_CHECK:\n                found = _scope(f, s) if s.outcome == \"fail\" else None",
          "            if s.check_id == SCOPE_CHECK:\n                found = None",
          T + "test_q26j_l3_15_an_out_of_scope_hand_off_on_a_wrong_answer_is_the_cause_on_the_scopes_domain"),
    Plant("scope_match makes a miss on its own (option B, not C)", RULES,
          "    if findings and scoped:", "    if scoped:",
          T + "test_q26j_an_out_of_scope_hand_off_on_a_right_answer_is_a_finding_never_a_miss"),
    Plant("wrong_agent ahead of the out-of-scope hand-off", RULES,
          'STEP_3_ORDER = ("out_of_scope_agent", "wrong_agent")', 'STEP_3_ORDER = ("wrong_agent", "out_of_scope_agent")',
          T + "test_q26j_out_of_scope_agent_comes_ahead_of_wrong_agent_which_stays_secondary"),
    Plant("1.17's guard not widened to a scope_match fail", RULES,
          '                    for rows in asked for check in ("route_match", SCOPE_CHECK))',
          '                    for rows in asked for check in ("route_match",))',
          T + "test_q26j_the_1_17_guard_widens_to_a_scope_match_fail"),
    Plant("the out-of-scope agent's subject is the question", RULES,
          '        return Finding(3, OUT_OF_SCOPE_AGENT, s.check_id, s.repeat, "exact", domain or agent,',
          '        return Finding(3, OUT_OF_SCOPE_AGENT, s.check_id, s.repeat, "exact", f"question:{f.question.id}",',
          T + "test_q26j_l3_15_an_out_of_scope_hand_off_on_a_wrong_answer_is_the_cause_on_the_scopes_domain"),
    Plant("no scope read as a fail", SCOPE,
          '    if scope is None:\n        return score("not_evaluable", NO_SCOPE)',
          '    if scope is None:\n        return score("fail", OUT_OF_SCOPE_AGENT)',
          T + "test_q26j_scope_match_with_no_scope_is_not_evaluable_never_a_fail"),
    Plant("an out-of-scope table read as an out-of-scope agent", SCOPE,
          '    reason = OUT_OF_SCOPE_AGENT if any(x["kind"] == "agent" for x in out) else OUT_OF_SCOPE_SOURCE',
          "    reason = OUT_OF_SCOPE_AGENT",
          T + "test_q26j_scope_match_fails_out_of_scope_source_for_a_table_outside_the_scope"),
    Plant("a cited agent is never an inventory line", INVENTORY,
          '"dashboard": "page", "agent": "agent"}', '"dashboard": "page"}',
          T + "test_q26j_scope_match_fails_out_of_scope_agent_for_a_hand_off_outside_the_scope"),
    Plant("a domain's technical owner ahead of its business owner (PP-1)", OWNERS,
          "        for ids in (business, technical):", "        for ids in (technical, business):",
          R + "test_q26j_a_domains_fix_goes_to_its_business_owner_first"),
    Plant("a domain with no owner set guessed as its curators (PP-1)", OWNERS,
          "        raise _NoOwner(NO_DOMAIN_OWNER)", "        return self._curators(tag_key, none=NO_DOMAIN_OWNER)",
          R + "test_q26j_with_neither_set_the_fix_says_so_never_a_guess"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
