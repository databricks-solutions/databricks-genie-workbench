"""F-077's planted faults (lane resolve's FAIL CLOSED rules and R-07): run by path (see
plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_04_plan.py::"
ET = "tests/unit/test_wi_m3g_04_estimate_time.py::"
BR2 = "tests/unit/test_br2_brief_steer.py::"
PLAN = "src/genie_one_eval/generate/plan.py"
PR = "src/genie_one_eval/generate/ported/pagerank.py"

PLANTS = [
    # A grain's implied time dimension is grouped (G-BEN-01, review m3g-scope-semantics r1 P1-1).
    Plant("a grain's implied time dimension not counted as grouped", PLAN,
          "    implied = _implied_time(cell, (semantics or {}).get(ref))\n", "    implied = []\n",
          T + "test_wi_m3g_04_g_ben_01_a_grain_groups_by_the_only_time_dimension_so_filtering_it_is_never_planned"),
    Plant("the planner checks cells without their semantics", PLAN,
          "        if filtered_and_grouped(c, sem):", "        if filtered_and_grouped(c):",
          T + "test_wi_m3g_04_g_ben_01_every_planned_cell_is_one_the_builder_accepts"),
    # A brief naming an asset outside the scope is refused, naming it.
    Plant("brief text naming an outside asset sent to the model", PLAN,
          "    if outside:  # refused before any call\n", "    if False:  # refused before any call\n",
          T + "test_wi_m3g_04_brief_outside_scope_refused"),
    Plant("a model cell on an outside asset accepted", PLAN,
          "    if isinstance(name, str) and ref not in ok:  # checked first",
          "    if False:  # checked first",
          T + "test_wi_m3g_04_brief_outside_scope_refused"),
    Plant("no_metadata_access assets counted as in scope", PLAN,
          'return {a["ref"]: a for a in resolution["assets"] if a["status"] == "ok"}',
          'return {a["ref"]: a for a in resolution["assets"]}',
          T + "test_wi_m3g_04_brief_outside_scope_refused"),
    Plant("a saved cell outside the ok assets accepted", PLAN,
          '        if c["asset_ref"] not in ok:\n            raise refused(ASSET_OUTSIDE_SCOPE',
          '        if False:\n            raise refused(ASSET_OUTSIDE_SCOPE',
          T + "test_wi_m3g_04_never_plans_no_metadata_access"),
    # The model's answer is an allow-list. Lane BR2 (scope 1.59): a key outside its fields is not read, so the plants
    # are on what is read: a target names a current cell, and no answer cell is a cross cell.
    Plant("a target naming a cell the plan doesn't hold accepted", PLAN,
          "        if not isinstance(cid, str) or cid not in base_ids:", "        if not isinstance(cid, str):",
          BR2 + "test_br2_each_refused_shape_names_its_rule"),
    Plant("an answer cell's cross object passed over unread", PLAN,
          '("cross" in raw or _word(raw.get("route_type")) == "cross_asset")',
          '(_word(raw.get("route_type")) == "cross_asset")',
          BR2 + "test_br2_each_refused_shape_names_its_rule"),
    Plant("a brief makes more than one repair call", PLAN,
          "BRIEF_REPAIRS = 1  #", "BRIEF_REPAIRS = 2  #",
          BR2 + "test_br2_each_refused_shape_names_its_rule"),
    Plant("a measure the semantics lack accepted", PLAN,
          "(isinstance(m, str) and m in measures)", "isinstance(m, str)",
          T + "test_wi_m3g_04_brief_answer_shape_fails_closed"),
    Plant("gateway error text kept in the refusal", PLAN,
          "            raise refused(BRIEF_CALL_FAILED) from None",
          "            raise refused(BRIEF_CALL_FAILED, str(__import__('sys').exc_info()[1])) from None",
          T + "test_wi_m3g_04_brief_answer_shape_fails_closed"),
    # No cell groups by a dimension it filters on.
    Plant("a filtered-and-grouped cell emitted", PLAN,
          "        if filtered_and_grouped(c, sem):\n            dropped.append",
          "        if False:\n            dropped.append",
          T + "test_wi_m3g_04_filtered_dimension_never_grouped"),
    Plant("the saved-plan validator lets a filtered-and-grouped cell through", PLAN,
          "        if filtered_and_grouped(c, by_ref):\n            raise refused(FILTERED_DIMENSION_GROUPED",
          "        if False:\n            raise refused(FILTERED_DIMENSION_GROUPED",
          T + "test_wi_m3g_04_filtered_dimension_never_grouped"),
    # A plan over the cost cap is refused before generation.
    Plant("over the cap, generate still called", PLAN,
          '    if est["over_cap"] is not False:', "    if False:",
          T + "test_wi_m3g_04_over_cost_cap_refused_before_generation"),
    Plant("asks at the cap read as over it", PLAN,
          'asks > cap["asks"]', 'asks >= cap["asks"]',
          T + "test_wi_m3g_04_over_cost_cap_refused_before_generation"),
    # Seeds fill cells first, never dropped; strengths never above what the assets allow.
    Plant("seeds phrased as if generated", PLAN,
          'max(0, c["target_count"] - len(c["seeds"]))', 'c["target_count"]',
          T + "test_wi_m3g_04_seeds_fill_cells_first"),
    # Review r1 P1 (dimensions): (asset, field) identities, never spellings.
    Plant("dimensions compared as spellings", PLAN,
          "    return bool(_dimension_keys([f[\"dimension\"] for f in cell[\"filters\"]], ref)\n"
          "                & _dimension_keys([*cell[\"group_by\"], *implied], ref))",
          "    return bool({f[\"dimension\"] for f in cell[\"filters\"]} & {*cell[\"group_by\"], *implied})",
          T + "test_wi_m3g_04_dimension_identity_not_spelling"),
    Plant("a field's case taken as a different field", PLAN,
          "    return asset, field.casefold()", "    return asset, field",
          T + "test_wi_m3g_04_dimension_identity_not_spelling"),
    Plant("a display name refused as a dimension (scope-semantics r1 P2-1)", PLAN,
          "    if asset is None or not is_field_name(field):",
          "    if asset is None or not re.fullmatch(r\"[A-Za-z_][A-Za-z0-9_]*\", field):",
          T + "test_wi_m3g_04_a_display_name_dimension_is_one_key_as_q09_allows"),
    Plant("a display name's case folded only for ASCII", PLAN,
          "    return asset, field.casefold()", "    return asset, field.lower()",
          T + "test_wi_m3g_04_a_display_name_dimension_is_one_key_as_q09_allows"),
    Plant("a control character let into a dimension name", PLAN,
          "    if asset is None or not is_field_name(field):", "    if asset is None or not field:",
          T + "test_wi_m3g_04_a_display_name_dimension_is_one_key_as_q09_allows"),
    Plant("back-quotes taken as part of a name", PLAN,
          '    parts = [p.strip().strip("`").strip() for p in name.split(".")]',
          '    parts = [p.strip() for p in name.split(".")]',
          T + "test_wi_m3g_04_dimension_identity_not_spelling"),
    Plant("another asset's region taken as the cell's own", PLAN,
          '        return fields[0] if key[0] == ref else f"{key[0]}.{fields[0]}"', "        return fields[0]",
          T + "test_wi_m3g_04_dimension_identity_not_spelling"),
    # Review r1 P1 (seeds): the cell's complete identity, never a loose first match.
    Plant("a seed matched on asset, shape and route only", PLAN,
          "        matches = by_identity.get(ident, [])",
          '        matches = [c for c in cells if (c["asset_ref"], c["shape"], c["route_type"]) == ident[:3]][:1]',
          T + "test_wi_m3g_04_seed_matches_the_full_identity_only"),
    Plant("an underspecified seed filled with defaults", PLAN,
          '        if not all(k in seed for k in SEED_IDENTITY):\n            unplaced.append((seed, "underspecified"))\n'
          "            continue\n",
          '        seed = {**dict.fromkeys(SEED_IDENTITY), "group_by": [], "filters": [], **seed}\n',
          T + "test_wi_m3g_04_seed_matches_the_full_identity_only"),
    Plant("a seed's filters left out of its identity", PLAN,
          "frozenset(groups), frozenset(keyed), c[\"time_grain\"])", "frozenset(groups), frozenset(), c[\"time_grain\"])",
          T + "test_wi_m3g_04_seed_matches_the_full_identity_only"),
    Plant("a stale cell_id saved", PLAN,
          '        if c["cell_id"] != cell_id(c):  # scope 1.3', "        if False:  # scope 1.3",
          T + "test_wi_m3g_04_saved_plan_cell_id_refused_with_a_contracted_code"),
    Plant("a repeated cell_id saved", PLAN,
          '        if c["cell_id"] in seen:\n            raise refused(CELL_ID_INVALID',
          "        if False:\n            raise refused(CELL_ID_INVALID",
          T + "test_wi_m3g_04_saved_plan_cell_id_refused_with_a_contracted_code"),
    # Review r1 P1 (costs): a seed replaces phrasing only.
    Plant("seeded items skip the quality judge", PLAN,
          '    judged = sum(c["target_count"] for c in others)\n', "    judged = phrased\n",
          T + "test_wi_m3g_04_seeds_fill_cells_first"),
    Plant("seeded items skip corroboration", PLAN,
          'Known(2 * c["target_count"] if levels.stored_level(forecast) == "inferred" else 0))',
          'Known(2 * max(0, c["target_count"] - len(c["seeds"])) if levels.stored_level(forecast) == "inferred" else 0))',
          T + "test_wi_m3g_04_seeds_fill_cells_first"),
    Plant("seeded items skip the round trip", PLAN,
          '    keyed = sum(c["target_count"] for c',
          '    keyed = sum(max(0, c["target_count"] - len(c["seeds"])) for c',
          T + "test_wi_m3g_04_seeds_fill_cells_first"),
    # scope.yaml 1.13: the repair line bounds qualify's worst case, so the cap holds.
    Plant("the repair pass uncounted", PLAN,
          '        "repair": MAX_REPAIRS * (2 * judged + keyed),', '        "repair": 0,',
          T + "test_wi_m3g_04_the_repair_bound_holds_on_qualifys_worst_case"),
    Plant("a repaired item's quality re-check uncounted", PLAN,
          "MAX_REPAIRS * (2 * judged + keyed)", "MAX_REPAIRS * (judged + keyed)",
          T + "test_wi_m3g_04_the_repair_bound_holds_on_qualifys_worst_case"),
    Plant("a repaired item's round trip again uncounted", PLAN,
          "MAX_REPAIRS * (2 * judged + keyed)", "MAX_REPAIRS * (2 * judged)",
          T + "test_wi_m3g_04_the_repair_bound_holds_on_qualifys_worst_case"),
    Plant("a hand-off question counted as repaired", PLAN,
          "MAX_REPAIRS * (2 * judged + keyed)", "MAX_REPAIRS * (2 * questions + keyed)",
          ET + "test_wi_m3g_04_a_handoff_cell_counts_its_one_fallback_call_and_no_round_trip_or_quality"),
    # scope.yaml 1.17: a table cell forecast defined is built with no model call (benchmark 1.22).
    Plant("every table cell counted as corroborating again", PLAN,
          '"corroboration": _corroboration(cells, ok, by_ref),',
          '"corroboration": _corroboration(cells, ok, by_ref) + sum(c["target_count"] for c in cells\n'
          '                                 if c["route_type"] == "table_sql"),',
          ET + "test_wi_m3g_04_a_table_cell_counts_corroboration_only_when_forecast_inferred"),
    Plant("a seed with no cell dropped silently", PLAN,
          '            unplaced.append((seed, "no_matching_cell" if not matches else "ambiguous_cell"))\n            continue',
          "            continue",
          T + "test_wi_m3g_04_seeds_fill_cells_first"),
    Plant("unknown or deprecated certification forecast above inferred", PLAN,
          '    if not levels.owner_defined(cert):\n        return "inferred", "deprecated_asset" if cert == "deprecated" else "certification_unknown"\n',
          '    if not levels.owner_defined(cert):\n'
          '        return "certified", "deprecated_asset" if cert == "deprecated" else "certification_unknown"\n',
          T + "test_wi_m3g_04_default_plan_grid"),
    Plant("PageRank that didn't converge still used", PR,
          "            return nxt\n        rank = nxt\n    return None", "            return nxt\n        rank = nxt\n    return rank",
          T + "test_wi_m3g_04_pagerank_table"),
    # A view with two time dimensions has a time cell for each, never one the builder can't place.
    Plant("a view with two time dimensions given one unnamed time cell", PLAN,
          "if len(times) > 1 else ([None] if times else [])", "if False else ([None] if times else [])",
          T + "test_wi_m3g_04_adr055_each_time_dimension_of_a_view_with_two_has_its_own_time_cell"),
    # scope.yaml 1.11: a hand-off cell's calls, and the estimate's minutes.
    Plant("a hand-off cell's fallback call uncounted", PLAN,
          '"phrasing": phrased + sum(1 for c in handoff if c["target_count"] >= 1),', '"phrasing": phrased,',
          ET + "test_wi_m3g_04_a_seeded_handoff_cell_still_counts_its_fallback_call"),
    Plant("a hand-off cell's routing item counted as round-tripped", PLAN,
          'for c in others if c["route_type"] not in ("out_of_scope", "ambiguous"))\n',
          'for c in cells if c["route_type"] not in ("out_of_scope", "ambiguous"))\n',
          ET + "test_wi_m3g_04_a_handoff_cell_counts_its_one_fallback_call_and_no_round_trip_or_quality"),
    Plant("a run that didn't finish read as history", PLAN,
          'if row.get("status") not in finished or', 'if row.get("status") == "running" or',
          ET + "test_wi_m3g_04_a_generate_run_that_didnt_finish_or_cant_be_read_is_never_history"),
    # scope.yaml 1.12: a partial generate run is finished history; a partial evaluation run isn't.
    Plant("a partial generate run left out of the pace", PLAN,
          'GENERATE_FINISHED = ("succeeded", "partial")', 'GENERATE_FINISHED = ("succeeded",)',
          ET + "test_wi_m3g_04_a_partial_generate_run_ran_every_phase_so_its_pace_counts"),
    Plant("a partial evaluation run read as history", PLAN,
          'RUN_FINISHED = ("succeeded",)', 'RUN_FINISHED = ("succeeded", "partial")',
          ET + "test_wi_m3g_04_a_run_that_didnt_finish_or_cant_be_read_is_never_history"),
    # scope.yaml 1.15: the median run's pace, so a repair's moved finish never sets it (the 135-minute check).
    Plant("the pace totals over runs again", PLAN,
          "    return statistics.median(s / n for _, s, n in newest) if newest else None",
          "    return sum(s for _, s, _ in newest) / sum(n for _, _, n in newest) if newest else None",
          ET + "test_wi_m3g_04_a_run_whose_finish_a_repair_moved_never_sets_the_pace"),
    Plant("the pace is the mean run's", PLAN,
          "    return statistics.median(s / n for _, s, n in newest) if newest else None",
          "    return statistics.mean(s / n for _, s, n in newest) if newest else None",
          ET + "test_wi_m3g_04_a_run_whose_finish_a_repair_moved_never_sets_the_pace"),
    Plant("every finished run read, not the newest", PLAN,
          "reverse=True)[:PACE_RUNS]", "reverse=True)",
          ET + "test_wi_m3g_04_the_pace_reads_only_the_newest_finished_runs"),
    Plant("the minutes rounded down", PLAN,
          "math.ceil(seconds_each * count / 60)", "math.floor(seconds_each * count / 60)",
          ET + "test_wi_m3g_04_estimated_minutes_scale_each_pace_to_this_plan"),

    # Review A P2-1 and P2-2: a saved plan is validated against the live semantics; its forecast is recomputed.
    Plant("a saved implicit-grain cell's filter not checked against the implied time dimension", PLAN,
          "        if filtered_and_grouped(c, by_ref):", "        if filtered_and_grouped(c, {}):",
          T + "test_wi_m3g_04_a_saved_grain_cell_filtering_its_implied_time_dimension_is_refused"),
    Plant("a saved forecast trusted by the estimate", PLAN,
          '        forecast = _strength(asset, c["route_type"], (), by_ref.get(c["asset_ref"]), c["measure"])',
          '        forecast = c["forecast_strength"]',
          T + "test_wi_m3g_04_the_estimate_recomputes_the_forecast_and_never_trusts_a_saved_one"),
    Plant("an unread table cell counted as no corroboration, not refused", PLAN,
          '            parts.append(Unknown("semantics_missing"))', '            parts.append(Known(0))',
          T + "test_wi_m3g_04_an_estimate_with_an_unread_table_cell_is_refused_never_stated"),
    # Round 2 re-review P1 (scope 1.21): only resolve relabels; a planner refuses an unread ok asset, naming it
    Plant("a planner plans without an unread ok asset, unseen", PLAN,
          "    ok = _ok_assets(resolution)\n    sem = _planned_semantics(resolution, semantics)\n    weights = _weights(ok, edges)\n",
          "    resolution = without_unread(resolution, semantics)\n    ok = _ok_assets(resolution)\n"
          "    sem = _semantics(semantics)\n    weights = _weights(ok, edges)\n",
          T + "test_wi_m3g_04_a_planner_given_an_ok_asset_that_reads_nothing_refuses_naming_it"),
    # scope.yaml 1.22: the head's share is two thirds of the total, rounded; the tail takes the rest.
    Plant("the head's share of the default plan is a half, not two thirds", PLAN,
          "    share = math.floor(total * HEAD_SHARE + 0.5) if tail else total\n",
          "    share = math.floor(total * 0.5 + 0.5) if tail else total\n",
          T + "test_wi_m3g_04_the_head_share_is_two_thirds_rounded_half_up_where_the_tail_does_not_absorb_it"),
    # The tail's one question each goes in score order, from the highest-scored tail asset.
    Plant("the tail skips its highest-scored asset", PLAN,
          "    given = tail[: total - share]\n",
          "    given = tail[1 : total - share + 1]\n",
          T + "test_wi_m3g_04_head_and_tail_split_on_twenty_assets_at_total_30"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
