"""Planted faults in the generate job's entry point and its completer, run by path (see
plantkit). Each breaks one W-05 fail-closed rule or failure-mode row of lanes/store/requirements.md (R-04 to
R-07), and the named test must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

E = "src/genie_one_eval/jobs/generate_entry.py"
A = "src/genie_one_eval/scorers/ai.py"
T = "tests/unit/test_wi_m3g_10_entry.py::"
PARAMS = T + "test_wi_m3g_10_parameters_outside_the_contract_stop_before_any_read"
ROW = T + "test_wi_m3g_10_a_row_that_isnt_this_runs_is_refused"
PHASE = T + "test_wi_m3g_10_a_phase_failure_ends_failed_with_the_phase_and_class_only"
ROUND = T + "test_wi_m3g_10_a_missing_or_same_family_round_trip_model_fails_qualify"

PLANTS = [
    # R-04: parameters outside generate_job stop the run before any read
    Plant("an unknown key accepted", E, '            raise GenerateParamsError(f"{key}: unknown key")', "            pass",
          PARAMS),
    Plant("patterns not checked", E, "        if pattern is not None and not pattern.fullmatch(values[key]):",
          "        if False:", PARAMS),
    Plant("a pattern matched as a prefix (a trailing newline passes)", E,
          "        if pattern is not None and not pattern.fullmatch(values[key]):",
          "        if pattern is not None and not pattern.match(values[key]):", PARAMS),
    # round_trip_endpoint: empty or the phraser's family fails qualify, never skipped
    Plant("a same-family round trip allowed", E,
          "                       and model_family(other) is not None and model_family(llm) != model_family(other))",
          "                       and model_family(other) is not None)", ROUND),
    Plant("an unknown family taken as different", E,
          "    families_differ = (bool(llm) and bool(other) and model_family(llm) is not None\n"
          "                       and model_family(other) is not None and model_family(llm) != model_family(other))",
          "    families_differ = (bool(llm) and bool(other) and model_family(llm) != model_family(other))", ROUND),
    Plant("a missing round trip skipped, not failed", E,
          '    if run.completers.round_trip is None:\n        raise GenerateFailed("qualify", "round_trip_model_missing")',
          '    if False:\n        raise GenerateFailed("qualify", "round_trip_model_missing")', ROUND),
    Plant("no llm endpoint: phrase run anyway", E, '    if run.completers.phrase is None:\n        raise GenerateFailed("phrase"',
          '    if False:\n        raise GenerateFailed("phrase"', T + "test_wi_m3g_10_no_llm_endpoint_fails_phrase"),
    # R-06: a phase's failure never leaves the run running; the phase, a code and an allow-listed class only
    Plant("a phase failure leaves the run running", E,
          "            refusal = f\" {exc.refusal}\" if isinstance(exc, StoreError) else \"\"\n            return _finish(",
          "            refusal = f\" {exc.refusal}\" if isinstance(exc, StoreError) else \"\"\n            return 1\n"
          "            return _finish(", PHASE),
    Plant("a phase failure keeps its message", E, 'error=f"{phase}: phase_error {error_class(exc)}{refusal}")',
          'error=f"{phase}: phase_error {exc}")', PHASE),
    Plant("the class not named", E, "    return next((name for cls, name in ERROR_CLASSES if isinstance(exc, cls)), OTHER_ERROR)",
          "    return OTHER_ERROR", PHASE),
    Plant("a named failure not stopping the run", E,
          "        except GenerateFailed as exc:\n            failed_phase, reason = exc.args\n"
          '            return _finish(store, params, run, "failed", now, error=f"{failed_phase}: {reason}")',
          "        except GenerateFailed as exc:\n            continue", PHASE),
    Plant("the cost cap not enforced", E, "    if run.estimate.over_cap:", "    if False:",
          T + "test_wi_m3g_10_over_the_cost_cap_is_refused_before_any_model_call"),
    Plant("a run losing cells reported succeeded", E,
          '    status = "partial" if _machinery_lost(run) else "succeeded"', '    status = "succeeded"',
          T + "test_wi_m3g_10_the_summary_is_a_generate_summary_of_the_run"),
    # benchmark.yaml 1.5: the summary counts one reason per item, but partial reads them all
    Plant("partial read from the first reason only", E,
          "    reasons += [r for q in run.qualified or [] if q.qualification.state == \"excluded\" for r in q.qualification.reasons]",
          "    reasons += [q.qualification.reasons[0] for q in run.qualified or [] if q.qualification.state == \"excluded\"]",
          T + "test_wi_m3g_10_an_undecidable_second_reason_still_makes_the_run_partial"),
    Plant("an excluded item counted once per reason", E, "            excluded[q.qualification.reasons[0]] += 1",
          "            excluded.update(q.qualification.reasons)",
          T + "test_wi_m3g_10_the_summary_counts_each_planned_item_once"),
    Plant("the one-per-cell shortfall not counted", E, "            excluded[ONE_PER_CELL] += target - 1", "            pass",
          T + "test_wi_m3g_10_the_summary_counts_each_planned_item_once"),
    Plant("a route exclusion counted once per cell", E, "            excluded[outcome.excluded] += target",
          "            excluded[outcome.excluded] += 1", T + "test_wi_m3g_10_the_summary_counts_each_planned_item_once"),
    Plant("route outcomes for cells the plan lacks kept", E,
          "    if not {o.cell_id for o in routes} <= {c.cell_id for c in run.plan.cells}:", "    if False:",
          T + "test_wi_m3g_10_the_route_step_keeps_only_outcomes_for_the_plans_cells"),
    Plant("a rejected pattern counted as a lost cell", E,
          '(r.startswith("route_error:") and r != "route_error:PatternRejected")', 'r.startswith("route_error:")',
          T + "test_wi_m3g_10_a_rejected_pattern_alone_leaves_the_run_succeeded"),
    Plant("an unbuilt kind not counted as a lost cell", E,
          ' or r == kinds.NOT_BUILT\n', '\n',
          T + "test_wi_m3g_10_a_rejected_pattern_alone_leaves_the_run_succeeded"),
    # benchmark.yaml §7, the lead's Q-W5-01 ruling: every built item reaches the store
    Plant("excluded items kept out of benchmark_items", E,
          "             for q in run.qualified]  # every built item, excluded ones too (benchmark.yaml §7)",
          '             for q in run.qualified if q.qualification.state != "excluded"]',
          T + "test_wi_m3g_10_every_item_reaches_the_store_and_only_runnable_ones_the_dataset"),
    # R-05: generate_runs
    Plant("a cancel not noticed", E, '            if read_row(store, params.generate_run_id)["status"] != "running":',
          "            if False:", T + "test_wi_m3g_10_status_and_phase_move_like_a_runs"),
    # R4 to R8 and the schema guard
    Plant("a required key checked after the defaults", E,
          "        if not isinstance(params.get(key), str) or not params[key].strip():",
          "        if not isinstance({**DEFAULTS, **params}.get(key), str) or not {**DEFAULTS, **params}[key].strip():",
          PARAMS),
    Plant("unknown widgets dropped", E, "    return dict(values)",
          "    return {k: v for k, v in values.items() if k in (*REQUIRED, *OPTIONAL)}",
          T + "test_wi_m3g_10_the_widget_path_checks_every_widget_as_given"),
    Plant("an uncontracted code raised", E, '    if not run.plan.cells:\n        raise GenerateFailed("plan", "no_cells")',
          '    if not run.plan.cells:\n        raise GenerateFailed("plan", "empty_plan")',
          T + "test_wi_m3g_10_every_code_the_entry_point_raises_is_contracted"),
    Plant("the assigned version published on its own", E,
          "        return run.version if generate_store.latest_version(store, params.scope_id) == run.version else None",
          "        return run.version", T + "test_wi_m3g_10_a_store_step_that_wrote_nothing_publishes_no_version"),
    Plant("a row write not conditional on a live row", E,
          '           f"WHERE `generate_run_id` = :generate_run_id AND `status` IN ({live})")',
          '           f"WHERE `generate_run_id` = :generate_run_id")',
          T + "test_wi_m3g_10_a_cancel_during_the_store_step_is_never_overwritten"),
    Plant("the version lookup outside the boundary", E,
          '        try:\n            if phase == "store" and run.version is None:',
          '        if phase == "store" and run.version is None:\n'
          "            run.version = generate_store.latest_version(store, params.scope_id) + 1\n"
          '        try:\n            if phase == "store" and run.version is None:',
          T + "test_wi_m3g_10_a_failed_version_lookup_ends_the_run_failed",
          expect=r"StoreError: benchmark_items: read failed"),  # it escapes the run: the row stays running
    Plant("the job's statements not guarded", E,
          "        guarded = SchemaGuard(sql.StatementExecutionExecutor(workspace_client, params.warehouse_id), params.catalog,\n"
          "                              params.schema)",
          "        guarded = sql.StatementExecutionExecutor(workspace_client, params.warehouse_id)",
          T + "test_wi_m3g_10_the_job_runs_every_statement_through_the_schema_guard"),
    Plant("a finished run run again", E, '    if row["status"] not in LIVE:', "    if False:", ROW),
    Plant("another run's row accepted", E,
          '    if (row["scope_id"], row["scope_version"], row["plan_version"]) != (',
          '    if False and (row["scope_id"], row["scope_version"], row["plan_version"]) != (', ROW),
    # R-07: the completer
    Plant("a completer failure returns empty text", A, '            raise error from None\n        self.calls.close(call, answered=True)',
          '            return ""\n        self.calls.close(call, answered=True)', T + "test_wi_m3g_10_completer_errors_carry_a_code_only"),
    Plant("a completer counted under another kind", A,
          "read=_generate_reply, calls=self.calls, kind=self.kind, scope=self.scope,",
          'read=_generate_reply, calls=self.calls, kind="ai", scope=self.scope,',
          T + "test_wi_m3g_10_the_completer_counts_every_attempt_with_the_sdks_retries_off"),
    Plant("an empty reply accepted", A,
          '    if not isinstance(text, str) or not text.strip():\n        raise _NoText()',
          "    if False:\n        raise _NoText()", T + "test_wi_m3g_10_the_completer_counts_every_attempt_with_the_sdks_retries_off"),
    Plant("quality judged by the round-trip model, not llm_endpoint (F-128)", E,
          '    quality = GenerateJudge(Judge(workspace_client, llm, prompts, calls=calls, kind="generate_quality", scope=scope),\n',
          '    quality = GenerateJudge(Judge(workspace_client, other, prompts, calls=calls, kind="generate_quality", scope=scope),\n',
          T + "test_wi_m3g_10_completer_slots_follow_the_families"),
    Plant("quality's judge calls not counted as quality's (F-128)", E,
          'kind="generate_quality", scope=scope),\n', 'kind="generate_repair", scope=scope),\n',
          T + "test_wi_m3g_10_completer_slots_follow_the_families"),
    # Batch 1 review P3-2 and P2-2.
    Plant("only a cancelled row stops the run", E,
          '            if read_row(store, params.generate_run_id)["status"] != "running":',
          '            if read_row(store, params.generate_run_id)["status"] == "cancelled":',
          T + "test_wi_m3g_10_a_row_another_instance_finished_stops_the_run_at_the_next_phase"),
    Plant("over_target items counted as qualified", E,
          " and q.candidate.item_id not in over]", "]",
          T + "test_wi_m3g_10_qualified_items_beyond_the_target_are_stored_over_target"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
