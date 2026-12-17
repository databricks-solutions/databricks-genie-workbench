"""S8 planted faults (the human's D1 shaped and D5; scope 1.33 and benchmark 1.36): each plant must turn its
named test red on an assertion. Four plants, one per charter item: an agent pickable again (the create and save
refusal), the reverse reach dropped, an unconfirmed table-found agent keyed Defined, and the level computed in a second
place. Run by path, into a new scratch directory (see plantkit):

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_s8_source_reach.py --scratch DIR
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

SCOPES_SERVICE = "../../backend/services/genie_one_eval_scopes.py"  # the backend's create and save refusal
SCOPE = "src/genie_one_eval/generate/scope.py"
LEVELS = "src/genie_one_eval/generate/levels.py"
PLAN_FILE = "src/genie_one_eval/generate/plan.py"
ROUTE_FILE = "src/genie_one_eval/generate/route.py"
ROUTE = "src/genie_one_eval/generate/route.py"
REFUSAL = "../../backend/tests/test_wi_m3g_16_kind_not_pickable.py::"
REACH = "tests/unit/test_wi_m3g_22_reverse_reach.py::"
SOURCE = "tests/unit/test_wi_m3g_34_source_levels.py::"

PLANTS = [
    # A Genie Agent or dashboard is never picked again: the save path accepts it.
    Plant("an agent pickable again: the create and save refusal removed", SCOPES_SERVICE,
          "        if entry.kind in NOT_PICKABLE_KINDS:",
          "        if False:",
          REFUSAL + "test_wi_m3g_16_6_a_new_definition_naming_an_agent_or_dashboard_is_refused_naming_the_entry"),
    # The reverse reach is dropped: an agent that reads a scope table is not found.
    Plant("the reverse reach dropped", SCOPE,
          "if aref in data_found]",
          "if False]",
          REACH + "test_wi_m3g_22_11_a_catalog_finds_the_agent_that_reads_one_of_its_tables"),
    # An unconfirmed table-found agent keyed Defined, not Inferred.
    Plant("an unconfirmed table-found agent keyed Defined", LEVELS,
          '    return "defined" if confirmed else "inferred"',
          '    return "defined"',
          SOURCE + "test_wi_m3g_34_9_a_source_levels_by_its_standing_and_confirmation"),
    # The level computed in a second place (route.py) instead of levels.route_level alone.
    Plant("the level computed in a second place (route.py)", ROUTE,
          '            level = levels.curated_level(certification, c.ref.split("/", 1)[0], standings or {},',
          '            level = "defined" if standings else levels.curated_level(certification, c.ref.split("/", 1)[0], standings or {},',
          SOURCE + "test_wi_m3g_34_9_a_route_keys_a_found_from_table_agents_curated_statement_by_its_standing"),
    # AC-WI-M3G-34.10 (the charter's item 2): a confirmed found-from-table agent is still Inferred.
    Plant("a confirmed found-from-table agent still Inferred", LEVELS,
          "    return route_level(\"curated_sql\", certification, standing=standing, confirmed=confirmed)",
          "    return route_level(\"curated_sql\", certification, standing=standing, confirmed=False)",
          SOURCE + "test_wi_m3g_34_10_a_found_from_table_source_confirmed_by_a_second_source_is_defined"),
    # AC-WI-M3G-34.10 (the charter's item 3): the plan and the route disagree (the plan drops the owner's standing).
    Plant("the plan and the route disagree: the plan drops the owner", PLAN_FILE,
          '        return levels.curated_level(cert, curated_owner, standings, confirmed=confirmed), "owner_definition"\n'
          '    if route_type == "table_sql" and levels.table_built',
          '        return levels.curated_level(cert, None, standings, confirmed=confirmed), "owner_definition"\n'
          '    if route_type == "table_sql" and levels.table_built',
          SOURCE + "test_wi_m3g_34_10_the_plan_forecasts_a_curated_key_by_the_same_level_as_the_route"),
    # scope 1.33: a dashboard that reads a scope table is not found.
    Plant("a dashboard that reads a scope table not found", SCOPE,
          "found_here = [tref for tref in read.tables if tref in data_found]",
          "found_here = [tref for tref in read.tables if False]",
          REACH + "test_wi_m3g_22_12_a_dashboard_that_reads_a_scope_table_is_found_as_a_route_and_definition_source"),
    # AC-WI-M3G-34.11 (the lead's gap 2): the production plan drops the standing; the plan and the route disagree.
    Plant("production plan drops the standing", ROUTE_FILE,
          '"standings": levels.source_standings(resolution),',
          '"standings": {},',
          SOURCE + "test_wi_m3g_34_11_the_production_plan_and_route_key_a_found_agents_statement_the_same_way"),
    # A stored agent entry is removed on save, never refused. The plant stops the removal,
    # so the save refuses it (kind_not_pickable).
    Plant("a stored agent entry refused on save", SCOPES_SERVICE,
          "    body, notices = _strip_route_entries(body, current, settings)",
          "    notices = []",
          "../../backend/tests/test_wi_m3g_16_kind_not_pickable.py::test_wi_m3g_16_d6_a_stored_agent_entry_is_removed_on_save_and_said_to_be_found",
          expect="ScopeRefused"),
    # An explicit agent keyed Defined unconfirmed (as if picking it raised its standing).
    Plant("an explicit agent keyed Defined unconfirmed", LEVELS,
          '_VIA_STANDING = {"domain": "domain", "found_from_table": "found_from_table", "explicit": "explicit"}',
          '_VIA_STANDING = {"domain": "domain", "found_from_table": "found_from_table", "explicit": "domain"}',
          SOURCE + "test_wi_m3g_34_12_a_directly_named_agent_is_defined_only_when_confirmed_never_by_being_picked"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("backend",), root_on_path=True))
