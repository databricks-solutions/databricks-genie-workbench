"""DIAGNOSIS-1.7's planted faults (the engine mirrors of package/diagnosis.yaml 1.7): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

RULES_T = "tests/unit/test_wi_m2_09_rules.py::"
CARD_T = "tests/unit/test_wi_m2_11_scorecard.py::"
ROUTE_T = "tests/unit/test_wi_m3g_12_route_source.py::"
RULES = "src/genie_one_eval/attribution/rules.py"
CARD = "src/genie_one_eval/report/scorecard.py"
SOURCES = "src/genie_one_eval/scorers/sources.py"
ANSWER = "src/genie_one_eval/rules/answer.py"
ANSWER_T = "tests/unit/test_wi_n_answer_rule.py::"
NO_MISS = RULES_T + "test_wi_m2_09_a_check_that_makes_no_miss_never_places_a_diagnosis"

PLANTS = [
    # The route and source-authority checks
    Plant("a missing path read as a pass (WI-M3G-12)", SOURCES,
          '    if obs.path is None:\n        return score("not_evaluable", PATH_UNREAD)',
          '    if obs.path is None:\n        return score("pass")',
          ROUTE_T + "test_wi_m3g_12_route_match_missing_path_is_not_evaluable_never_a_pass"),
    Plant("any accepted source counts as reached, whatever the path shows (WI-M3G-12)", SOURCES,
          "    if any(key is not None and key in reached for key in (_accepted(a) for a in route.accepted_sources)):",
          "    if any(key is not None for key in (_accepted(a) for a in route.accepted_sources)):",
          ROUTE_T + "test_wi_m3g_12_route_match_off_route_when_the_answer_reached_another_source"),
    Plant("no citation read as a route pass (WI-M3G-12)", SOURCES,
          '    if not any(e.kind == "citation" for e in obs.path):\n        return score("not_evaluable", NO_CITATIONS)',
          '    if not any(e.kind == "citation" for e in obs.path):\n        return score("pass")',
          ROUTE_T + "test_wi_m3g_12_route_match_with_no_citation_in_the_path_is_not_evaluable_no_citations"),
    # diagnosis 1.11: a hand-off to another agent is route_differs, not a pass
    Plant("route_differs never written for a curated agent route (diagnosis 1.11)", SOURCES,
          '        return score("fail", ROUTE_DIFFERS, route_differs={"handed_to": handed_to,',
          '        return score("not_evaluable", "no_agent_reached", route_differs={"handed_to": handed_to,',
          ROUTE_T + "test_wi_m3g_12_1_curated_agent_route_fails_route_differs_on_a_hand_off_to_another_agent"),
    Plant("an unreadable certification tag read as not certified (WI-M3G-12)", SOURCES,
          '    if "unknown" in statuses:\n        return score("not_evaluable", CERTIFICATION_UNKNOWN)',
          '    if False:\n        return score("not_evaluable", CERTIFICATION_UNKNOWN)',
          ROUTE_T + "test_wi_m3g_12_source_certified_unknown_tags_are_not_evaluable_never_a_fail"),
    Plant("source_certified with no citation not evaluable (WI-M3G-12)", SOURCES,
          '    if not obs.citations:\n        return score("not_evaluable", NO_CITATIONS)\n    cited = _cited_assets(obs)\n',
          '    cited = _cited_assets(obs)\n',
          ROUTE_T + "test_wi_m3g_12_no_citations_makes_all_three_checks_not_evaluable"),
    Plant("a deprecated cited asset not failing (WI-M3G-12)", SOURCES,
          "    if deprecated:\n",
          "    if False:\n",
          ROUTE_T + "test_wi_m3g_12_deprecated_cited_fails_and_is_stale_context_for_the_source_owner"),
    Plant("deprecated_cited holds no step, so no stale context (WI-M3G-12)", RULES,
          '    "deprecated_cited": 2,  # 1.7: a fail places stale_context for the asset\'s owner\n',
          "",
          ROUTE_T + "test_wi_m3g_12_deprecated_cited_fails_and_is_stale_context_for_the_source_owner"),
    Plant("a deprecated asset's kind guessed when unshown (WI-M3G-12)", RULES,
          '    return Finding(2, "stale_context", s.check_id, s.repeat, "exact", _resolved(kind, ref, f.metadata),\n'
          '                   f"The cited asset {ref} is deprecated.")',
          '    return Finding(2, "stale_context", s.check_id, s.repeat, "exact", f"table:{ref}",\n'
          '                   f"The cited asset {ref} is deprecated.")',
          ROUTE_T + "test_wi_m3g_12_deprecated_asset_whose_kind_cant_be_shown_gets_no_asset_ref"),
    # diagnosis 1.7's makes_miss and step tables

    # diagnosis 1.32 retired 1.7's "off_route makes a miss" plants: the route is a requirement now. These guard it.
    Plant("off_route a finding only again (diagnosis 1.32)", RULES,
          '    if s.check_id == "consistency" and s.reason in INCONSISTENCY_ONLY:\n        return []',
          '    if s.check_id == "consistency" and s.reason in INCONSISTENCY_ONLY:\n        return []\n'
          '    if (s.check_id, s.reason) == ("route_match", OFF_ROUTE):\n        return []',
          ROUTE_T + "test_diagnosis_1_32_off_route_but_right_is_a_miss_with_no_rule"),
    Plant("the answer verdict ignores a failed route (diagnosis 1.32)", ANSWER,
          '    if check in (ROWS_MATCH, FACTS_MATCH, CORRECTNESS) and route is not None and route["outcome"] == "fail":',
          '    if False:',
          ANSWER_T + "test_a_right_answer_by_the_wrong_route_is_wrong"),
    Plant("reaching no agent is not evaluable again (diagnosis 1.32)", SOURCES,
          '    return score("fail", ROUTE_DIFFERS, route_differs={"handed_to": [], "expected": [f"genie_agent:{expected_ref}"],',
          '    return score("not_evaluable", "no_agent_reached", route_differs={"handed_to": [], "expected": [f"genie_agent:{expected_ref}"],',
          ROUTE_T + "test_diagnosis_1_32_reaching_no_agent_fails_route_differs_naming_what_was_reached_instead"),
    # FD-15 handles certification before the ordinary exact-step table. Break its actual miss guard.
    Plant("source_certified makes a finding on its own", RULES,
          "    if findings and authority:", "    if authority:",
          "tests/unit/test_fd15_uncertified_source.py::test_fd15_it_places_only_on_a_question_another_check_made_a_miss"),
    Plant("relay_match makes a finding", RULES,
          '    "route_match": 3,\n', '    "route_match": 3,\n    "relay_match": 3,\n', NO_MISS),
    Plant("a 1.7 step left out of STEPS", RULES,
          ' "relay_match": 3, "scope_match": 3}', ' "scope_match": 3}',  # Scope_match after it
          RULES_T + "test_wi_m2_09_the_steps_are_the_contracts"),
    Plant("a 1.7 check left out of the scorecard's table", CARD,
          '    "rubric:<rubric_id>": ("ai", None, True),\n', "",
          CARD_T + "test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml"),
    Plant("a 1.7 check given a measure", CARD,
          '    "relay_match": ("exact", None, True),', '    "relay_match": ("exact", "source_quality", True),',
          CARD_T + "test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
