"""F-141 steps b and d's planted faults (benchmark.yaml 1.19 and 1.20): a key's level from its
route kind and its asset's certification, never a strength word, and from step d the level written itself.
Each plant must turn a test red. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

L = "tests/unit/test_wi_m3g_34_levels.py::"
R = "tests/unit/test_wi_m3g_34_route.py::"
W = "tests/unit/test_wi_m3g_36_curated_route.py::"
P = "tests/unit/test_wi_m3g_04_plan.py::"
ET = "tests/unit/test_wi_m3g_04_estimate_time.py::"
RS = "tests/unit/test_wi_m3g_02_resolve.py::"
LEVELS = "src/genie_one_eval/generate/levels.py"
ROUTE = "src/genie_one_eval/generate/route.py"
PLAN = "src/genie_one_eval/generate/plan.py"
SCOPE = "src/genie_one_eval/generate/scope.py"
BENCH = "src/genie_one_eval/contracts/benchmark.py"
STORE = "src/genie_one_eval/generate/store.py"
MATRIX = L + "test_wi_m3g_34_a_keys_level_is_its_route_kind_and_certification"

PLANTS = [
    # 34.1 and 34.6: the level is the route kind's and the certification's.
    Plant("an uncertified view's key certified", LEVELS,
          '    return "certified" if kind == "metric_view" and certification == "certified" else "defined"',
          '    return "certified" if kind == "metric_view" else "defined"', MATRIX),
    Plant("an owner's curated key certified", LEVELS,
          '    return "certified" if kind == "metric_view" and certification == "certified" else "defined"',
          '    return "certified" if certification == "certified" else "defined"', MATRIX),
    Plant("a corroborated key kept when the writers disagreed", LEVELS,
          '        return "inferred" if agreed else None', '        return "inferred"', MATRIX),
    Plant("a route builds its own level", ROUTE,
          '            return _outcome(cell.cell_id, route, key, level, None)',
          '            return _outcome(cell.cell_id, route, key, "certified", None)',
          R + "test_wi_m3g_34_an_agents_benchmark_sql_over_a_table_runs_as_written_and_is_defined"),
    # 34.2: unknown or deprecated certification never keys by the owner's definition, and a deprecated one is flagged.
    Plant("an unread certification read as the owner's", LEVELS,
          'OWNER_DEFINED = ("certified", "none")', 'OWNER_DEFINED = ("certified", "none", "unknown")',
          R + "test_wi_m3g_34_a_view_whose_certification_is_unread_or_deprecated_is_corroborated"),
    Plant("a deprecated asset read as the owner's", LEVELS,
          'OWNER_DEFINED = ("certified", "none")', 'OWNER_DEFINED = ("certified", "none", "deprecated")',
          R + "test_wi_m3g_34_a_tables_curated_sql_never_keys_an_unread_or_deprecated_table"),
    Plant("an unread certification given an owner's level", LEVELS,
          '    if kind not in ("metric_view", "curated_sql", "table_sql") or not owner_defined(certification):',
          '    if kind not in ("metric_view", "curated_sql", "table_sql"):',
          L + "test_wi_m3g_34_an_asset_whose_certification_is_unread_or_deprecated_is_never_built_or_curated"),
    Plant("a deprecated asset's route not flagged", LEVELS,
          '    return ["deprecated_asset"] if kind == "corroborated_sql" and certification == "deprecated" else []',
          "    return []", L + "test_wi_m3g_34_a_deprecated_assets_corroborated_route_is_flagged"),
    Plant("the flag left off the route", ROUTE,
          '    common = {**common, "flags": levels.route_flags("corroborated_sql", certification)}',
          '    common = {**common, "flags": []}',
          R + "test_wi_m3g_34_a_view_whose_certification_is_unread_or_deprecated_is_corroborated"),
    Plant("a certification off the contract guessed as none", LEVELS,
          "    if certification not in CERTIFICATIONS:\n        raise ValueError(",
          "    if False:\n        raise ValueError(",
          L + "test_wi_m3g_34_an_unknown_certification_is_refused_not_guessed"),
    # Term 2: routing never reads the forecast word.
    Plant("a view built only when forecast governed", ROUTE,
          '    if owner and cell.route_type == "metric_view":',
          '    if owner and cell.route_type == "metric_view" and cell.forecast_strength == "governed":',
          R + "test_wi_m3g_34_routing_never_reads_the_forecast_word"),
    Plant("a table's curated statement taken only when forecast trusted", ROUTE,
          "    if owner:  # a table cell", '    if owner and cell.forecast_strength == "trusted":  # a table cell',
          R + "test_wi_m3g_34_a_tables_curated_sql_is_chosen_whatever_the_cells_forecast_word"),
    # Term 4, step d (benchmark 1.20): the level is written itself, never an old word; 34.4 a stored word never
    # re-graded.
    Plant("a certified view's key written as its old word", ROUTE,
          '                        levels.route_level("metric_view", certification), None)',
          '                        {"certified": "governed"}.get(levels.route_level("metric_view", certification),'
          ' "defined"), None)',
          R + "test_wi_m3g_34_a_metric_view_whose_certification_was_read_is_built_by_measure_sql",
          expect="RouteOutcome"),
    Plant("an outcome lets an old word through", ROUTE,
          "key_strength not in WRITTEN_STRENGTHS:",
          'key_strength not in (*WRITTEN_STRENGTHS, "governed", "trusted", "corroborated"):',
          R + "test_wi_m3g_34_an_outcome_never_holds_an_old_word"),
    Plant("an excluded cell carries its forecast's old word", ROUTE,
          "    return _outcome(cell.cell_id, None, None, levels.written(cell.forecast_strength),\n"
          '                    f"route_error:{route_error_reason(exc)}")',
          "    return _outcome(cell.cell_id, None, None, cell.forecast_strength,\n"
          '                    f"route_error:{route_error_reason(exc)}")',
          R + "test_wi_m3g_34_an_excluded_cell_carries_its_forecasts_level_never_an_old_word",
          expect="RouteOutcome"),
    Plant("a stored word written as itself", LEVELS,
          "    return stored_level(strength) or strength",
          "    return strength if strength in LEVEL_OF_STRENGTH else stored_level(strength)",
          L + "test_wi_m3g_34_from_step_d_a_word_is_written_as_its_level_never_an_old_word"),
    Plant("an uncertified view forecast inferred", PLAN,
          '        return levels.part_forecast(cert)\n',
          '        return levels.part_forecast(cert) if cert == "certified" else ("inferred", "uncertified_metric_view")\n',
          P + "test_wi_m3g_04_default_plan_grid"),
    Plant("a table's owner statement forecast certified", PLAN,
          '        return levels.curated_level(cert, curated_owner, standings, confirmed=confirmed), "owner_definition"\n    return "inferred", "no_owner_definition"',
          '        return "certified", "owner_definition"\n    return "inferred", "no_owner_definition"',
          P + "test_wi_m3g_04_default_plan_grid"),
    Plant("a defined forecast counted as corroborated", PLAN,
          'Known(2 * c["target_count"] if levels.stored_level(forecast) == "inferred" else 0))',
          'Known(2 * c["target_count"] if levels.stored_level(forecast) in ("inferred", "defined") else 0))',
          ET + "test_wi_m3g_04_a_metric_view_cell_counts_corroboration_only_when_its_forecast_reads_as_inferred"),
    Plant("a new plan's corroboration uncounted", PLAN,
          'Known(2 * c["target_count"] if levels.stored_level(forecast) == "inferred" else 0))',
          'Known(2 * c["target_count"] if forecast == "corroborated" else 0))',
          ET + "test_wi_m3g_04_a_metric_view_cell_counts_corroboration_only_when_its_forecast_reads_as_inferred"),
    Plant("readiness counts a defined forecast as governed or trusted", SCOPE,
          '"forecast_governed_or_trusted_share": share(("certified",)),',
          '"forecast_governed_or_trusted_share": share(("certified", "defined")),',
          RS + "test_wi_m3g_02_readiness_counts_and_share"),
    Plant("readiness reads only the old words", SCOPE,
          'if levels.stored_level(c["forecast_strength"]) in wanted)',
          'if levels.stored_level(c["forecast_strength"]) in wanted\n'
          '                and c["forecast_strength"] not in ("certified", "defined", "inferred"))',
          RS + "test_wi_m3g_02_readiness_counts_and_share"),
    Plant("a stored word off the contract read as no level", LEVELS,
          "    if strength not in LEVEL_OF_STRENGTH:\n        raise ValueError(",
          "    if strength not in LEVEL_OF_STRENGTH:\n        return None\n        raise ValueError(",
          L + "test_wi_m3g_34_a_stored_word_off_the_contract_is_refused"),
    Plant("a stored trusted key re-graded on read", BENCH,
          'LEVEL_OF_STRENGTH = {"governed": "certified", "trusted": "certified",',
          'LEVEL_OF_STRENGTH = {"governed": "certified", "trusted": "defined",',
          L + "test_wi_m3g_34_a_stored_word_reads_as_its_level_never_re_graded"),
    Plant("a carried item re-graded", STORE,
          '    out = [p.model_copy(update={"benchmark_version": version, "scope_version": scope_version, "retired_reason": retire.get(',
          '    out = [p.model_copy(update={"benchmark_version": version, "scope_version": scope_version, "key_strength": {"governed": "certified"}.get('
          'p.key_strength, p.key_strength), "retired_reason": retire.get(',
          L + "test_wi_m3g_34_a_carried_item_keeps_its_stored_row_never_re_graded"),
    # An owner's statement over a metric view is its proof: a differing key is refused,
    # a read statement is used, and a matching one is certified over a certified view.
    Plant("a curated statement whose key differs stored", ROUTE,
          '        if not _agree(ckey, key):  # the statement\'s key isn\'t the MEASURE() key: never stored\n'
          '            raise _Stop("CuratedMismatch")',
          '        if False:\n            raise _Stop("CuratedMismatch")',
          W + "test_wi_m3g_36_1_a_curated_statement_whose_key_differs_is_curated_mismatch_and_never_stored"),
    Plant("a curated statement read but not used", ROUTE,
          "        if not matching:\n",
          "        if True:\n",
          W + "test_wi_m3g_36_1_a_matching_curated_statement_over_the_view_is_its_proof_and_keys_the_item"),
    Plant("a curated proof over a certified view not certified", ROUTE,
          '        return _outcome(cell.cell_id, route, ckey, levels.route_level("curated_sql", certification, proven=True), None)',
          '        return _outcome(cell.cell_id, route, ckey, levels.route_level("curated_sql", certification), None)',
          W + "test_wi_m3g_36_1_a_matching_curated_statement_over_the_view_is_its_proof_and_keys_the_item"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
