"""WI-M3G-10, the production phases: planted faults, run by path (see plantkit). One plant per fail-open
decision of the lead's D1 to D8 ("Plants"): the scope
row read, the plan's versions, the rejected patterns, the kinds routed, the executor's identity, the seed gate, a
refused phrasing, the values bound, an unread asset, and the item ID's meaning."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

E = "src/genie_one_eval/jobs/generate_entry.py"
V = "src/genie_one_eval/generate/values.py"  # the shared low-cardinality reader (generate and the backend's plan)
ID ="src/genie_one_eval/generate/identity.py"
T = "tests/unit/test_wi_m3g_10_phases.py::test_wi_m3g_10_"

PLANTS = [
    # Resolve reads exactly the approved row
    Plant("a missing scope row read as a resolution", E,
          "        if not rows:\n            raise ScopeRowMissing(",
          "        if not rows and False:\n            raise ScopeRowMissing(",
          T + "a_missing_scope_row_fails_resolve_closed"),
    Plant("a second row at one version read as the scope", E,
          "        if len(rows) != 1:\n", "        if len(rows) > 2:\n",
          T + "a_select_the_table_cant_hold_still_fails_resolve_closed"),
    Plant("a column of another scope version accepted", E,
          '            raise ScopeRowInvalid("scopes: a column of another scope version")\n', "            pass\n",
          T + "a_scope_row_off_its_contract_fails_resolve_closed"),
    # Plan is the run's plan, validated and costed at the shared repeats
    Plant("another plan version accepted", E,
          '            raise ScopeRowInvalid("scopes.plan_json: not the run\'s plan version")\n', "            pass\n",
          T + "a_plan_not_the_runs_fails_plan_closed"),
    Plant("a saved plan not validated", E,
          '        validate_plan(doc, resolution, semantics)\n', "",
          T + "a_plan_not_the_runs_fails_plan_closed"),
    Plant("the plan costed at its own repeats", E,
          'run.definition.model_dump(mode="json"), repeats=REPEATS,', 'run.definition.model_dump(mode="json"), repeats=1,',
          T + "plan_is_the_rows_plan_costed_at_the_shared_repeats"),
    # A rejected pattern is never routed, nor kept after routing; the ledger is read whole or not at all
    Plant("a predicted rejected pattern routed", E,
          "            if concepts.is_rejected(predicted_pattern_id(cell, certification), rejected):\n",
          "            if False:\n",
          T + "a_rejected_pattern_is_never_routed"),
    Plant("a routed rejected pattern kept", E,
          "                elif concepts.is_rejected(actual, rejected):\n", "                elif False:\n",
          T + "a_routed_cell_whose_pattern_was_rejected_is_dropped"),
    Plant("a failed ledger read read as no rejections", E,
          "        rejected = run.rejected = generate_store.rejected_patterns(run.store, p.scope_id)\n",
          "        rejected = run.rejected = frozenset()\n",
          T + "the_rejected_patterns_are_read_once_and_a_failed_read_fails_route"),
    Plant("a route with no pattern_id kept", E,
          "                if actual is None:\n", "                if actual is None and False:\n",
          T + "a_route_whose_pattern_cant_be_named_is_dropped"),
    # Only the built kinds are routed, as app_sp, in the scope's timezone
    Plant("a kind with no builder sent to route_cell", E,
          "            if cell.route_type not in BUILT_KINDS:  # FD-13: counted once as not_built, never routed, never a route error\n",
          '            if cell.route_type == "":  # FD-13: counted once as not_built, never routed, never a route error\n',
          T + "a_reader_without_the_planned_builder_never_routes_the_cell"),
    Plant("routes pinned to another timezone", E,
          "as_of=None,\n                                timezone=timezone_name, certification=",
          'as_of=None,\n                                timezone="UTC", certification=',
          T + "route_routes_built_kinds_as_app_sp_in_the_scopes_timezone"),
    # F-141 step b: routing reads each cell's certification as the resolution holds it, and one it can't find is unknown
    Plant("every cell routed as over a certified asset", E,
          "timezone=timezone_name, certification=certification, tables=run.tables,",
          'timezone=timezone_name, certification="certified", tables=run.tables,',
          T + "route_reads_each_cells_certification_from_the_resolution"),
    Plant("a certification the job can't find read as none", E,
          'certification = certifications.get(cell.asset_ref, "unknown")',
          'certification = certifications.get(cell.asset_ref, "none")',
          T + "a_cell_over_an_asset_the_resolution_doesnt_hold_reads_as_unknown"),
    Plant("the prediction reads the forecast word", E,
          '    built = cell.route_type == "metric_view" and levels.owner_defined(certification)',
          '    built = cell.route_type == "metric_view" and cell.forecast_strength == "governed"',
          T + "route_reads_each_cells_certification_from_the_resolution"),
    # The executor runs as app_sp only
    Plant("another identity executed as the service principal", E,
          "        if run_as != RUN_AS:\n            raise PermissionError(\"run_as: the generate job runs as app_sp only\")\n"
          "        return key_from_result(",
          "        if run_as is None:\n            raise PermissionError(\"run_as: the generate job runs as app_sp only\")\n"
          "        return key_from_result(",
          T + "the_executor_refuses_any_identity_but_app_sp_before_a_statement"),
    # A seed passes the phrase gate; a refused question drops its cell
    Plant("a seed shipped without the phrase gate", E,
          '            question = gate_question(json.dumps({"question": seed.question}), route, key=key)\n',
          "            question = seed.question\n",
          T + "a_seed_the_phrase_gate_refuses_drops_its_cell"),
    Plant("a refused phrasing's route kept as routed", E,
          "                    outcome = excluded(cell, exc)\n", "                    pass\n",
          T + "a_phrase_failure_drops_the_cell_as_an_excluded_route"),
    # Values only up to the bound; an unread or off-type asset is in neither map
    Plant("a dimension above the bound sent to the round trip", V,
          "            if len(vals) <= LOW_CARDINALITY and", "            if len(vals) <= LOW_CARDINALITY + 1 and",
          T + "a_dimension_reaches_the_round_trip_only_up_to_50_values"),
    # batch 5 review P2-3: a failed or partial values read is undecidable, never a dimension quietly missing
    # (scope 1.29: the shared per-asset reader, read_asset_values, so a failed read leaves the whole asset out)
    Plant("a failed values read omitting only its dimension", V,
          "        raise ValuesUnread from exc\n", "        return {}\n",
          T + "a_failed_values_read_leaves_the_asset_out"),
    Plant("a partial values read taken as whole", V,
          "    if len(rows) != key.row_count or any(len(r) != 2 for r in rows):\n        raise ValuesUnread\n",
          "    if any(len(r) != 2 for r in rows):\n        raise ValuesUnread\n",
          T + "a_partial_or_unquotable_values_read_leaves_the_asset_out"),
    Plant("an unquotable dimension omitted", V,
          "    if sql is None:\n        raise ValuesUnread\n", "    if sql is None:\n        return {}\n",
          T + "a_partial_or_unquotable_values_read_leaves_the_asset_out"),
    Plant("an unread values read kept as a partial asset", E,
          "        except ValuesUnread:\n            return None  # benchmark.yaml §4",
          "        except ValuesUnread:\n            values = {}  # benchmark.yaml §4",
          T + "a_failed_values_read_leaves_the_asset_out"),
    # batch 5 review P3-5, AC-WI-M3G-26.5: a table reads values only for the dimensions its semantics name
    Plant("a table's string columns read as dimensions", E,
          "dimensions = [d for d in candidate_dimensions(semantics[ref]) if d in names] if use else []",
          "dimensions = ([d for d in candidate_dimensions(semantics[ref]) if d in names] if use\n"
          '                      else [col["name"] for col in columns if col["type_text"].strip().upper() == "STRING"])',
          T + "a_table_reads_no_values_until_table_semantics_name_its_dimensions"),
    Plant("an unread asset sent as empty metadata", E,
          "        except Exception:  # noqa: BLE001 - unread: no metadata and no context for the asset\n"
          "            return None\n",
          "        except Exception:  # noqa: BLE001 - unread: no metadata and no context for the asset\n"
          '            return {"name": ref, "columns": [], "values": {}}, ""\n',
          T + "a_failed_metadata_read_leaves_the_asset_out"),
    Plant("a column with no name sent as metadata", E,
          'isinstance(col["name"], str) and isinstance(col["type_text"], str) for col in columns)',
          'isinstance(col["type_text"], str) for col in columns)',
          T + "metadata_off_its_type_leaves_the_asset_out[name-missing]"),
    # the item ID holds the route's meaning only (benchmark.yaml §5)
    Plant("as_of hashed into the item ID", ID,
          '        "run_as": route.run_as,\n    }\n',
          '        "run_as": route.run_as,\n        "as_of": str(route.as_of),\n    }\n',
          T + "item_id_holds_the_routes_meaning_only"),
    # benchmark 1.4 §5: an eq or in filter's values sorted, a between's kept in order
    Plant("an in filter's values hashed in stored order", ID,
          '    return list(f.values) if f.op == "between" else sorted(f.values)\n', "    return list(f.values)\n",
          T + "item_id_holds_the_routes_meaning_only"),
    Plant("a between's bounds sorted", ID,
          '    return list(f.values) if f.op == "between" else sorted(f.values)\n', "    return sorted(f.values)\n",
          T + "item_id_holds_the_routes_meaning_only"),
]

# The run-time stop at the model-call cap
C = "tests/unit/test_wi_m3g_35_model_call_cap.py::test_wi_m3g_35_"
AI = "src/genie_one_eval/scorers/ai.py"
PLANTS += [
    Plant("a stop one call late: the call past the cap sent", AI,
          "            if self.limit is not None and self._sent_total >= self.limit:\n",
          "            if self.limit is not None and self._sent_total > self.limit:\n",
          C + "the_call_past_the_cap_is_never_sent"),
    Plant("a stop that drops the qualified items", E,
          "            run.qualified = list(stop.partial)  #", "            run.qualified = []  #",
          C + "a_cap_during_qualify_stores_what_qualified_and_ends_partial"),
]

# WI-M3G-36 (decision 6): generate routes with the statements resolve stored, never with none
PLANTS += [
    Plant("generate routes with no curated statements despite the stored ones", E,
          "curated=sources_of(run.resolution.curated),", "curated=(),",
          "tests/unit/test_wi_m3g_10_phases.py::test_wi_m3g_36_route_hands_the_stored_curated_statements_to_route_cell_and_none_when_absent"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
