"""AC-WI-M3G-26.2 wired's planted faults (benchmark 1.22, scope 1.17): a table cell whose measure has an owner's
definition is built by ``table_sql()`` with no model call and keyed Defined; the plan forecasts the same rule; the job
reads the merged records only when one is built. Each plant must turn a test red. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_26_table_route.py::test_wi_m3g_26_"
LEVELS = "src/genie_one_eval/generate/levels.py"
ROUTE = "src/genie_one_eval/generate/route.py"
PLAN = "src/genie_one_eval/generate/plan.py"
ENTRY = "src/genie_one_eval/jobs/generate_entry.py"

PLANTS = [
    # the rule
    Plant("COUNT(*) from the table's columns read as an owner's definition", LEVELS,
          'OWNER_DEFINITIONS = ("genie_snippet", "metric_view", "dashboard_field")',
          'OWNER_DEFINITIONS = ("genie_snippet", "metric_view", "dashboard_field", "table_columns")',
          T + "the_owners_definitions_are_the_definition_kinds_less_the_tables_columns"),
    Plant("a table whose certification is unread or deprecated built", LEVELS,
          "    if not owner_defined(certification) or semantics is None or",
          "    if semantics is None or",
          T + "a_table_cell_is_built_only_from_an_owners_definition_over_a_read_certification"),
    Plant("a metric view's record built as a table's", LEVELS,
          ' or semantics.kind != "table" or measure is None:', " or measure is None:",
          T + "a_table_cell_is_built_only_from_an_owners_definition_over_a_read_certification"),
    Plant("any listed measure built, whatever its source", LEVELS,
          "    return source is not None and source.kind in OWNER_DEFINITIONS",
          "    return source is not None",
          T + "count_star_and_a_lookup_have_no_owners_definition_and_corroborate"),
    Plant("a built table certified over a certified table", LEVELS,
          '    return "certified" if kind == "metric_view" and certification == "certified" else "defined"',
          '    return "certified" if kind in ("metric_view", "table_sql") and certification == "certified" '
          'else "defined"',
          T + "a_built_tables_level_is_defined_whatever_its_certification"),
    # the route
    Plant("the table builder skipped for the writers", ROUTE,
          "    if levels.table_built(sem, cell.measure, certification):  # the measure's",
          "    if False:  # the measure's",
          T + "a_table_cell_with_an_owners_definition_is_built_with_no_model_call_and_is_defined"),
    Plant("a missing record corroborated in its place", ROUTE,
          '            raise _Stop("DefinitionUnread")',
          "            return _corroborate(cell, sem, own, group_by, filters, execute, writers, common, certification)",
          T + "a_record_the_route_doesnt_hold_excludes_the_cell_and_never_corroborates"),
    Plant("a record unlike the plan's semantics built", ROUTE,
          "record.asset_ref == ref and as_asset_semantics(record) == sem",
          "record.asset_ref == ref",
          T + "a_record_unlike_the_plans_semantics_excludes_the_cell"),
    Plant("a builder refusal corroborated", ROUTE,
          "            raise _Stop(_class_name(exc)) from None\n        _reads(sql, {ref}, ref)\n"
          "        key = _run(execute, sql, run_as)\n"
          '        return _outcome(cell.cell_id, _route("table_sql",',
          "            return _corroborate(cell, sem, own, group_by, filters, execute, writers, common, certification)\n"
          "        _reads(sql, {ref}, ref)\n        key = _run(execute, sql, run_as)\n"
          '        return _outcome(cell.cell_id, _route("table_sql",',
          T + "a_builder_refusal_excludes_the_cell_with_its_class_and_runs_nothing"),
    Plant("a built table's route written curated_sql", ROUTE,
          '_route("table_sql", cell, own, sql,', '_route("curated_sql", cell, own, sql,',
          T + "a_table_cell_with_an_owners_definition_is_built_with_no_model_call_and_is_defined",
          expect="GoldenRoute"),
    Plant("a built table keyed inferred", ROUTE,
          '                        levels.route_level("table_sql", certification), None)',
          '                        "inferred", None)',
          T + "a_table_cell_with_an_owners_definition_is_built_with_no_model_call_and_is_defined"),
    Plant("the curated statement passed over for a built table", ROUTE,
          "    if owner:  # a table cell",
          "    if owner and not levels.table_built(sem, cell.measure, certification):  # a table cell",
          T + "a_curated_statement_over_the_table_is_still_read_first"),
    # the plan
    Plant("a table forecast defined by its certification alone", PLAN,
          '    if route_type == "table_sql" and levels.table_built(sem, measure, cert):',
          '    if route_type == "table_sql" and levels.owner_defined(cert):',
          T + "the_plans_forecast_is_the_level_routing_builds"),
    Plant("a built table forecast inferred", PLAN,
          '        return levels.route_level("table_sql", cert), "owner_definition"\n',
          '        return "inferred", "owner_definition"\n',
          T + "the_plans_forecast_is_the_level_routing_builds"),
    # the job
    Plant("the records never read", ENTRY,
          '    if not any(c.target_count >= 1 and c.route_type == "table_sql" and levels.table_built(',
          '    if True or not any(c.target_count >= 1 and c.route_type == "table_sql" and levels.table_built(',
          T + "the_job_reads_table_records_only_for_a_cell_the_builder_builds"),
    Plant("the records read for every run", ENTRY,
          "        return {}\n    tables = read_table_semantics(sp_client, resolution)",
          "        pass\n    tables = read_table_semantics(sp_client, resolution)",
          T + "the_job_reads_table_records_only_for_a_cell_the_builder_builds"),
    Plant("a record left unmerged with the agents' definitions", ENTRY,
          "    return {t.asset_ref: merge_table(t, agents, dashboards) for t in tables}",
          "    return {t.asset_ref: t for t in tables}",
          T + "the_jobs_records_hold_each_agents_definitions_merged_as_the_plan_read_them"),
    Plant("the route given no records", ENTRY,
          "certification=certification, tables=run.tables,", "certification=certification, tables={},",
          T + "the_route_phase_gives_each_cell_the_records_the_job_read"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
