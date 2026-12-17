"""F-136's planted faults: a version that reuses every concept, a target above one, and a held-out set that
doesn't rotate; and (scope 1.29) a values read that reads date columns, loses its one-statement shape, ignores its
budget or its parallel cap, or reads a failed asset as no values. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_29_benchmark_coverage.py::"
PLAN = "src/genie_one_eval/generate/plan.py"
STORE = "src/genie_one_eval/generate/store.py"
VALUES = "src/genie_one_eval/generate/values.py"
V = "tests/unit/test_wi_m3g_29_values_read.py::"
ENTRY = "src/genie_one_eval/jobs/generate_entry.py"
Q = "tests/unit/test_wi_m3g_29_qualify_values.py::"
SCOPES = "../../backend/services/genie_one_eval_scopes.py"
B = "../../backend/tests/test_wi_m3g_29_values_read.py::"

PLANTS = [
    # Unused concepts come first; this one ignores what earlier versions used.
    Plant("a version reuses every concept despite unused candidates", PLAN,
          "        return (key is not None and key in used, lookup,\n",
          "        return (False, lookup,\n",
          T + "test_wi_m3g_29_2_the_next_version_prefers_unused_concepts_keeps_the_allocation_and_is_seeded"),
    # An asset's lookups picked with its measures, in the seed's order alone.
    Plant("a lookup picked ahead of the asset's measures", PLAN,
          "        return (key is not None and key in used, lookup,\n",
          "        return (key is not None and key in used, False,\n",
          T + "test_wi_m3g_29_m24h_an_asset_with_measures_is_asked_about_them_before_any_lookup"),
    # A default cell targets one question, what the phraser writes.
    Plant("a default cell's target above one", PLAN,
          '        picked.extend({**c, "target_count": 1} for c in pools[ref][: counts.get(ref, 0)])\n',
          '        picked.extend({**c, "target_count": 2} for c in pools[ref][: counts.get(ref, 0)])\n',
          T + "test_wi_m3g_29_3_a_default_cell_targets_at_most_one_question_and_the_total_spreads_over_cells"),
    # Half of the previous held-out items are released each version; this one releases none.
    Plant("a held-out set that doesn't rotate", STORE,
          "    keep = [p.item_id for p in prev_held[: len(prev_held) // 2] if p.item_id in still_live]\n",
          "    keep = [p.item_id for p in prev_held if p.item_id in still_live]\n",
          T + "test_wi_m3g_29_5_the_held_out_slice_rotates_by_seed_and_released_items_never_return"),
    # The date skip; this one reads every plain dimension, whatever its type.
    Plant("a date, timestamp or numeric column read for values", VALUES,
          "            if f.name not in times and isinstance(f.type, str) and f.type.strip().upper() == _STRING]\n",
          "            if f.name not in times]\n",
          V + "test_wi_m3g_29_one_statement_per_asset_holds_every_string_dimension_and_no_date_column"),
    # The one-statement shape: per-dimension parts joined by UNION ALL, each null-free and capped at 51.
    Plant("the per-dimension parts deduplicated by UNION", VALUES,
          '    sql = " UNION ALL ".join(parts)\n', '    sql = " UNION ".join(parts)\n',
          V + "test_wi_m3g_29_one_statement_per_asset_holds_every_string_dimension_and_no_date_column"),
    Plant("a null counted against a dimension's cap", VALUES,
          'inner = f"SELECT {q} FROM {view} WHERE {q} IS NOT NULL GROUP BY {q}',
          'inner = f"SELECT {q} FROM {view} GROUP BY {q}',
          V + "test_wi_m3g_29_one_statement_per_asset_holds_every_string_dimension_and_no_date_column"),
    Plant("a part capped at the cap, so a dimension over it reads as under", VALUES,
          "LIMIT {LOW_CARDINALITY + 1}", "LIMIT {LOW_CARDINALITY}",
          V + "test_wi_m3g_29_one_statement_per_asset_holds_every_string_dimension_and_no_date_column"),
    # AC-WI-M3G-29.6, 29.7: the budget; these ones keep reading, or keep what came back late.
    Plant("the values read with no budget", VALUES,
          "    deadline = None if budget_s is None else start + budget_s\n", "    deadline = None\n",
          V + "test_wi_m3g_29_assets_are_read_in_parallel_and_a_slow_one_times_out_within_the_budget"),
    Plant("an asset read after the budget kept", VALUES,
          "        if deadline is not None and finished > deadline:\n", "        if False:\n",
          V + "test_wi_m3g_29_assets_are_read_in_parallel_and_a_slow_one_times_out_within_the_budget"),
    Plant("the values read unbounded in parallel", VALUES,
          "    executor = (pool or _thread_pool)(min(parallel, len(todo)))\n",
          "    executor = (pool or _thread_pool)(len(todo))\n",
          V + "test_wi_m3g_29_assets_are_read_in_parallel_and_a_slow_one_times_out_within_the_budget"),
    # A failed read is read_failed, never values.
    Plant("a failed asset read as no values", VALUES,
          "        elif got is None:\n            out.unread[ref] = READ_FAILED\n",
          "        elif got is None:\n            out.values[ref] = {}\n",
          V + "test_wi_m3g_29_a_failed_asset_is_read_failed_and_the_others_are_read"),
    # Qualify reads through the shared reader and gets every row, as the app service principal only.
    Plant("qualify's values read through a Key capped at 200 rows", ENTRY,
          "        return ValuesExecutor(run.store.executor)\n",
          "        return RouteExecutor(run.store.executor, self.now)\n",
          Q + "test_wi_m3g_29_qualify_reads_every_row_of_an_asset_with_five_string_dimensions_of_51"),
    Plant("qualify's values read as another identity", ENTRY,
          "        if run_as != RUN_AS:\n            raise PermissionError(\"run_as: the generate job runs as app_sp only\")\n"
          "        result = self.executor.execute(sql)\n",
          "        if run_as is None:\n            raise PermissionError(\"run_as: the generate job runs as app_sp only\")\n"
          "        result = self.executor.execute(sql)\n",
          Q + "test_wi_m3g_29_qualify_values_executor_refuses_an_incomplete_result_and_any_identity_but_app_sp"),
    Plant("qualify's incomplete values result taken as whole", ENTRY,
          "        if result.incomplete is not None or not isinstance(result.rows, list) \\\n",
          "        if not isinstance(result.rows, list) \\\n",
          Q + "test_wi_m3g_29_qualify_values_executor_refuses_an_incomplete_result_and_any_identity_but_app_sp"),
    # AC-WI-M3G-29.6, 29.7 at the backend: the cache per scope version; a read asset is kept, an unread one never is.
    Plant("a read asset not kept for its scope version", SCOPES,
          "        out[ref] = _VALUE_READS.read(key(ref), lambda found=found: (found, True))\n",
          "        out[ref] = _VALUE_READS.read(key(ref), lambda found=found: (found, False))\n",
          B + "test_wi_m3g_29_a_repeat_read_of_the_version_makes_no_second_statement_but_rereads_an_unread_asset"),
    Plant("an unread asset kept as no values", SCOPES,
          "    for ref, found in read.values.items():\n",
          "    for ref, found in {**read.values, **{r: {} for r in read.unread}}.items():\n",
          B + "test_wi_m3g_29_a_repeat_read_of_the_version_makes_no_second_statement_but_rereads_an_unread_asset"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("backend",), root_on_path=True))  # the cache plants are the backend's
