"""planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_19.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the AC-.x of it breaks, each
one a decision that would fail open: access, the caller's token, the row before run_now, the
job keys, the cost cap before any write, the holdout filter, upstream messages and the
refusal-to-status mapping; (batch 4 review P1-2, api 1.17) the round-trip endpoint check
and the per-scope start lock; (batch 5 review P1-1) Jobs deciding whether a
live row's run still holds the scope; and (batch 6, api 1.18) the time-zone refusal.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_scopes.py"
R = "backend/routers/genie_one_eval.py"
A = "backend/services/genie_one_eval_access.py"  # the gate and its route class (chat-lead-g)
TS = "backend/tests/test_wi_m3g_19_scopes.py"
TP = "backend/tests/test_wi_m3g_19_resolve_and_plan.py"
TG = "backend/tests/test_wi_m3g_19_generate.py"
TR = "backend/tests/test_wi_m3g_19_reads.py"
TL = "backend/tests/test_wi_m3g_19_lock.py"
TA = "backend/tests/test_wi_ux2_11_access_retry.py"
J = "backend/services/genie_one_eval_jobs.py"
TK = "backend/tests/test_wi_ux2_11_generate_run_link.py"
TC = "backend/tests/test_wi_ux2_11_internal_catalogs.py"
TD = "backend/tests/test_wi_s7_d3_materialization_tables.py"
TN = "backend/tests/test_wi_m3g_16_kind_not_pickable.py"  # D6's notices (api 1.84a)
CONTROL = (TS, TP, TG, TR, TL, "backend/tests/test_wi_m3g_01_route_stubs.py",
           "backend/tests/test_wi_m3_20_route_stubs_and_models.py",
           "backend/tests/test_wi_m3_21_personas_transport.py", TA, TD, TN)

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # AC-19.5: access first, on every filled route; AC-19.1: caps are an admin's.
    ("AC-19.5: the route class doesn't check access (the body is read first)", A,
     "                await run_in_threadpool(require_eval_access, request)\n",
     "",
     (f"{TR}::test_wi_m3g_19_outside_the_group_is_403_on_every_route",)),
    ("AC-19.1: a member may change the caps (the admin check skipped)", S,
     "    if is_admin:\n        return\n    asset_cap = ",
     "    return\n    asset_cap = ",
     (f"{TS}::test_wi_m3g_19_a_cost_cap_other_than_the_default_is_an_admins",)),
    ("AC-19.1: every caller taken for an admin on a save", R,
     ('    admin\'s (403)."""\n    settings = _scope_settings()\n'
      "    is_admin = await run_in_threadpool(is_workspace_admin, request)\n"),
     '    admin\'s (403)."""\n    settings = _scope_settings()\n    is_admin = True\n',
     (f"{TS}::test_wi_m3g_19_a_cost_cap_other_than_the_default_is_an_admins",)),
    ("AC-19.1: a cap change refused with the wrong status", R,
     "        raise HTTPException(status_code=403, detail=CAP_ADMIN_ONLY_DETAIL) from None",
     "        raise HTTPException(status_code=422, detail=CAP_ADMIN_ONLY_DETAIL) from None",
     (f"{TS}::test_wi_m3g_19_a_cost_cap_other_than_the_default_is_an_admins",)),
    # AC-19.2, AC-19.5: agents with the caller's token, never the SP's (dashboards are found from the
    # identity snapshot, so they no longer go through the caller's token; the agent rules hold).
    # Retargeted (the anchors were stale): since S8 (the reverse reach) resolve reads agents through its one
    # user reader, so the plant hands that reader the service principal's client.
    ("AC-19.2: resolve reads agents as the service principal", S,
     "reach = _cached_reach(SdkUserReader(user), ",
     "reach = _cached_reach(SdkUserReader(sp), ",
     (f"{TP}::test_wi_m3g_19_resolve_reads_agents_and_dashboards_as_the_caller_and_data_as_the_sp",)),
    ("AC-19.5: the picker lists Genie Agents as the service principal", S,
     "        return _user_assets(bounded_read_client(_user_client()), k, needle, limit)\n",
     "        return _user_assets(bounded_read_client(get_service_principal_client()), k, needle, limit)\n",
     (f"{TR}::test_wi_m3g_19_agents_are_listed_with_the_callers_token_and_dashboards_from_the_snapshot",)),
    # Rewritten: the data kinds (catalogs, schemas, tables, views, metric views, domains) never need the
    # caller's token, so a picker with no token still lists them; only the Genie Agents group needs it.
    ("AC-19.5 (D1): a missing user token fails the data kinds' listing", S,
     '    user_kinds = [k for k in ("genie_agent",) if k in kinds]  # Genie Agents: the caller\'s token\n',
     '    user_kinds = [k for k in ("genie_agent",) if k in kinds]  # Genie Agents: the caller\'s token\n    _user_client()\n',
     (f"{TR}::test_wi_m3g_19_the_picker_with_no_user_token_lists_the_data_kinds_and_names_the_rest",)),
    # AC-19.6 (api 1.18): a scope with no time zone is refused before anything else.
    ("AC-19.6: a scope with no time zone started", S,
     '    if not row.definition.get("user_timezone"):\n',
     "    if False:\n",
     (f"{TG}::test_wi_m3g_19_a_scope_with_no_timezone_is_422_user_timezone_missing_with_no_row",
      f"{TG}::test_wi_m3g_19_the_timezone_is_checked_before_the_cost_cap_and_the_configuration")),
    # AC-19.4: the cost cap and the job before any write; the row before run_now.
    ("AC-26.7: an unread table not listed on resolve", S,
     "    resolution = without_unread(resolution, semantics)  # AC-WI-M3G-26.7: an unread table is listed, the rest plans",
     "    pass",
     ("backend/tests/test_wi_m3g_26_plan_wiring.py::test_wi_m3g_26_a_table_whose_read_fails_after_resolve_is_unread_and_the_rest_plans",)),
    ("AC-19.4: the cost-cap gate bypassed", S,
     ("        return start_generation(row.plan, row.definition, row.resolution, repeats=REPEATS, generate=start,"
      "\n                                semantics=semantics)"),
     "        return start(row.plan, None)",
     (f"{TG}::test_wi_m3g_19_over_the_cost_cap_is_409_over_cost_cap_with_no_row_and_no_run",)),
    ("AC-19.4: an unset job ID not refused", S,
     ("        if settings.generate_job_id is None:\n"
      '            raise ScopeRefused(409, "generate_not_configured", NOT_CONFIGURED_DETAIL)\n'
      "        if not _models_configured("),
     "        if not _models_configured(",
     (f"{TG}::test_wi_m3g_19_no_generate_job_is_409_generate_not_configured_with_no_row",)),
    ("AC-19.4: a job declaring other parameters started anyway", S,
     "        if _declared(ws, settings.generate_job_id) != set(GENERATE_JOB_KEYS):",
     "        if False:",
     (f"{TG}::test_wi_m3g_19_a_job_that_declares_other_parameters_is_409_with_no_row",)),
    ("AC-19.4: no row written before run_now", S,
     "    _insert_generate_row(settings, {\n",
     "    0 and _insert_generate_row(settings, {\n",
     (f"{TG}::test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys",)),
    ("AC-19.4: the row written running, not queued", S,
     '"status": "queued", "triggered_by": caller,',
     '"status": "running", "triggered_by": caller,',
     (f"{TG}::test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys",)),
    ("AC-19.4: run_now without the run's idempotency token", S,
     "job_id=settings.generate_job_id, idempotency_token=generate_run_id,",
     "job_id=settings.generate_job_id,",
     (f"{TG}::test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys",)),
    # Batch 4 review P1-2, api 1.17: the round-trip endpoint check (generate_not_configured).
    ("P1-2: the model endpoint check skipped", S,
     '        if not _models_configured(generate_parameters(settings, "", row)):',
     "        if False:",
     (f"{TL}::test_wi_m3g_19_a_round_trip_endpoint_unset_unknown_or_same_family_is_409_not_configured",)),
    ("P1-2: a round-trip endpoint of no known family accepted", S,
     "            and round_trip is not None and phraser != round_trip)",
     "            and phraser != round_trip)",
     (f"{TL}::test_wi_m3g_19_a_round_trip_endpoint_unset_unknown_or_same_family_is_409_not_configured",)),
    ("P1-2: a phraser endpoint of no known family accepted", S,
     ' and phraser is not None\n            and round_trip is not None',
     "\n            and round_trip is not None",
     (f"{TL}::test_wi_m3g_19_a_round_trip_endpoint_unset_unknown_or_same_family_is_409_not_configured",)),
    ("P1-2: a round-trip endpoint of the phraser's family accepted", S,
     "and round_trip is not None and phraser != round_trip)",
     "and round_trip is not None and True)",
     (f"{TL}::test_wi_m3g_19_a_round_trip_endpoint_unset_unknown_or_same_family_is_409_not_configured",)),
    # Batch 4 review P1-2, api 1.17: the per-scope start lock (generate_running).
    ("P1-2: no lock read before the insert", S,
     "        if _held(settings, ws, row.scope_id):\n",
     "        if False:\n",
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row",
      f"{TL}::test_wi_m3g_19_a_second_start_after_the_first_is_refused")),
    ("P1-2: no read-back after the insert", S,
     "        collided = _held(settings, ws, row.scope_id, own=generate_run_id)",
     "        collided = False",
     (f"{TL}::test_wi_m3g_19_a_race_cancels_the_own_row_and_never_calls_run_now",)),
    ("P1-2: a race refused but run_now still called", S,
     '        raise _running_refusal(settings, ws, row.scope_id, own=generate_run_id)\n    parameters = ',  # Its words
     "        pass\n    parameters = ",
     (f"{TL}::test_wi_m3g_19_a_race_cancels_the_own_row_and_never_calls_run_now",)),
    ("P1-2: a race's own row left queued (a phantom run)", S,
     ("    if collided:\n        _cancel_own(settings, generate_run_id)\n"),
     "    if collided:\n",
     (f"{TL}::test_wi_m3g_19_a_race_cancels_the_own_row_and_never_calls_run_now",)),
    ("P1-2: a failed read-back goes on to run_now", S,
     "    except Exception:\n        _cancel_own(settings, generate_run_id)\n        raise\n",
     "    except Exception:\n        collided = False\n",
     (f"{TL}::test_wi_m3g_19_a_failed_read_back_cancels_the_own_row_and_is_502",)),
    ("P1-2: a queued row doesn't hold the scope", S,
     "\"WHERE scope_id = :scope_id AND status IN ('queued', 'running')\",",
     "\"WHERE scope_id = :scope_id AND status IN ('running')\",",
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row",
      f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_under_15_minutes_old_blocks")),
    ("P1-2: a running row doesn't hold the scope", S,
     "\"WHERE scope_id = :scope_id AND status IN ('queued', 'running')\",",
     "\"WHERE scope_id = :scope_id AND status IN ('queued')\",",
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row",
      f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_under_15_minutes_old_blocks")),
    ("P1-2: a failed get_run taken for an ended job", S,
     "        return _past_ceiling(raw, now)\n",
     "        return True\n",
     (f"{TL}::test_wi_m3g_19_a_failed_get_run_blocks_and_logs_no_run_id",
      f"{TL}::test_wi_m3g_19_a_failed_get_run_under_72_hours_blocks")),
# Batch 5 review P1-1, P2-2: Jobs decides whether a live row's run still holds.
    ("P1-1: Jobs' no-such-run taken for a live run (a purged run blocks until the ceiling)", S,
     "    except ResourceDoesNotExist:\n",
     "    except NotImplementedError:\n",
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_run_jobs_doesnt_have_is_stale",
      f"{TL}::test_wi_m3g_19_jobs_runs_get_reply_for_a_missing_run_is_stale")),
    ("P1-1 re-review: any failed get_run taken for no such run", S,
     "    except ResourceDoesNotExist:\n",
     "    except Exception:\n",
     (f"{TL}::test_wi_m3g_19_a_failed_get_run_under_72_hours_blocks",)),
    ("P1-1: the ceiling ignored", S,
     "STALE_CEILING_SECONDS = 72 * 60 * 60",
     "STALE_CEILING_SECONDS = 10 ** 12",
     (f"{TL}::test_wi_m3g_19_a_failed_get_run_past_72_hours_is_stale",
      f"{TL}::test_wi_m3g_19_a_failed_active_run_lookup_past_72_hours_is_stale")),
    ("P1-1 re-review: the ceiling at Jobs' 48-hour queue, short of a queued run's life", S,
     "STALE_CEILING_SECONDS = 72 * 60 * 60",
     "STALE_CEILING_SECONDS = 48 * 60 * 60",
     (f"{TL}::test_wi_m3g_19_a_failed_get_run_under_72_hours_blocks",
      f"{TL}::test_wi_m3g_19_a_failed_active_run_lookup_under_72_hours_blocks_and_logs_no_id")),
    ("P2-2: an active Jobs run carrying the row's ID ignored", S,
     "        if not named or generate_run_id in named:\n",
     "        if not named:\n",
     (f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_that_jobs_still_runs_blocks_at_any_age",
      f"{TL}::test_wi_m3g_19_an_unrecorded_start_still_queued_in_jobs_after_15_minutes_blocks")),
    ("P2-2: an active Jobs run of another generate run matched", S,
     "        if not named or generate_run_id in named:\n",
     "        if True:\n",
     (f"{TL}::test_wi_m3g_19_an_active_job_run_of_another_generate_run_doesnt_hold",)),
    ("P2-2: the row's ID matched under any parameter", S,
     '                 if getattr(p, "name", None) == "generate_run_id"]\n',
     "                 ]\n",
     (f"{TL}::test_wi_m3g_19_an_active_job_run_of_another_generate_run_doesnt_hold",)),
    ("P2-2: an active run listed without a generate_run_id ruled out", S,
     "        if not named or generate_run_id in named:\n",
     "        if generate_run_id in named:\n",
     (f"{TL}::test_wi_m3g_19_an_active_job_run_listed_without_a_generate_run_id_holds",)),
    ("P2-2: list_runs not limited to active runs", S,
     "ws.jobs.list_runs(job_id=job_id, active_only=True)",
     "ws.jobs.list_runs(job_id=job_id)",
     (f"{TL}::test_wi_m3g_19_an_unrecorded_start_still_queued_in_jobs_after_15_minutes_blocks",)),
    ("P2-2: list_runs over every job, not the generate job", S,
     "ws.jobs.list_runs(job_id=job_id, active_only=True)",
     "ws.jobs.list_runs(active_only=True)",
     (f"{TL}::test_wi_m3g_19_an_unrecorded_start_still_queued_in_jobs_after_15_minutes_blocks",)),
    ("P2-1: a failed active-run lookup taken as stale while young", S,
     "            return age > STALE_CEILING_SECONDS\n",
     "            return True\n",
     (f"{TL}::test_wi_m3g_19_a_failed_active_run_lookup_under_72_hours_blocks_and_logs_no_id",)),
    ("P2-1: a missing generate job ID taken for no active run", S,
     '        raise LookupError("generate_job_id")\n',
     "        return False\n",
     (f"{TL}::test_wi_m3g_19_no_generate_job_id_counts_as_a_failed_lookup",)),
    ("P2-1: a young unrecorded start looked up in Jobs", S,
     "        if age is None or age <= UNRECORDED_START_STALE_SECONDS:\n",
     "        if age is None:\n",
     (f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_under_15_minutes_old_blocks",)),
    ("P1-2: a job run with no state taken for an ended one", S,
     '    return str(getattr(life, "value", life) or "") in TERMINAL_LIFE_CYCLES',
     '    return str(getattr(life, "value", life) or "TERMINATED") in TERMINAL_LIFE_CYCLES',
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row",)),
    ("P1-2: a running job taken for an ended one", S,
     'TERMINAL_LIFE_CYCLES = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR"})',
     'TERMINAL_LIFE_CYCLES = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR", "RUNNING"})',
     (f"{TL}::test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row",)),
    ("P1-2: a row with no job run always stale past 15 minutes", S,
     '            return not _in_active_runs(ws, job_id, raw["generate_run_id"])\n',
     "            return True\n",
     (f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_that_jobs_still_runs_blocks_at_any_age",)),
    ("P1-2: an unreadable started_at taken for stale", S,
     "        if age is None or age <= UNRECORDED_START_STALE_SECONDS:\n            return False\n",
     ("        if age is None:\n            return True\n        if age <= UNRECORDED_START_STALE_SECONDS:\n"
      "            return False\n"),
     (f"{TL}::test_wi_m3g_19_a_live_row_with_an_unreadable_started_at_blocks",)),
    ("P1-2: the unrecorded-start window shortened", S,
     "UNRECORDED_START_STALE_SECONDS = 15 * 60",
     "UNRECORDED_START_STALE_SECONDS = 60",
     (f"{TL}::test_wi_m3g_19_a_live_row_with_no_job_run_under_15_minutes_old_blocks",)),
    ("Containment: another run's job state logged with its row", S,
     ('        logger.warning("Genie One Eval scopes: a live generate run\'s job state unread (%s)",\n'
      "                       error_class(exc))"),
     ('        logger.warning("Genie One Eval scopes: a live generate run\'s job state unread (%s)",\n'
      "                       (raw, exc))"),
     (f"{TL}::test_wi_m3g_19_a_failed_get_run_blocks_and_logs_no_run_id",)),
    ("Containment: a failed active-run lookup logged with its row", S,
     ('            logger.warning("Genie One Eval scopes: the generate job\'s active runs unread (%s)",\n'
      "                           error_class(exc))"),
     ('            logger.warning("Genie One Eval scopes: the generate job\'s active runs unread (%s)",\n'
      "                           (raw, exc))"),
     (f"{TL}::test_wi_m3g_19_a_failed_active_run_lookup_under_72_hours_blocks_and_logs_no_id",)),
    ("Containment: a failed cancel logged with its message", S,
     ('        logger.warning("Genie One Eval scopes: a refused start\'s row not cancelled (%s)",\n'
      "                       error_class(exc))"),
     ('        logger.warning("Genie One Eval scopes: a refused start\'s row not cancelled (%s)",\n'
      "                       exc)"),
     (f"{TL}::test_wi_m3g_19_a_failed_cancel_still_refuses",)),
    # AC-19.4: exactly the generate_job keys.
    ("AC-19.4: a key run_generate doesn't take sent", S,
     "        **HOLDOUT_DEFAULTS,\n    }",
     '        **HOLDOUT_DEFAULTS,\n        "triggered_by": generate_run_id,\n    }',
     (f"{TG}::test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys",
      f"{TG}::test_wi_m3g_19_the_keys_are_package_job_params_generate_job_and_run_generates")),
    ("AC-19.4: the plan version sent as the scope version", S,
     '        "scope_version": str(row.version),',
     '        "scope_version": str(row.plan["plan_version"]),',
     (f"{TG}::test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys",)),
    # AC-19.4: a failed run_now.
    ("AC-19.4: a failed run_now reported as started", S,
     "        raise GenerateStartFailed(cls) from None",
     "        return GenerateStarted(generate_run_id=generate_run_id, job_run_id=0)",
     (f"{TG}::test_wi_m3g_19_a_failed_run_now_marks_the_row_failed_with_its_class_and_is_502",)),
    ("AC-19.4: a failed run_now's row not marked with its class", S,
     '{"error": f"start: {cls}", "finished_at": _now()})',
     '{"error": "start", "finished_at": _now()})',
     (f"{TG}::test_wi_m3g_19_a_failed_run_now_marks_the_row_failed_with_its_class_and_is_502",)),
    ("AC-19.4: run_now's message recorded instead of its class", S,
     "        cls = error_class(exc)\n        try:\n            _live_update(",
     "        cls = str(exc)\n        try:\n            _live_update(",
     (f"{TG}::test_wi_m3g_19_a_run_now_failure_outside_the_allow_list_is_start_other",)),
    # AC-19.5: the holdout filter.
    ("AC-19.5: ?holdout ignored", S,
     '        where += " AND holdout = :holdout"',
     '        where += ""',
     (f"{TR}::test_wi_m3g_19_holdout_false_leaves_the_held_out_items_out",)),
    ("AC-19.5: ?holdout=false keeps only the held-out items", S,
     '        params["holdout"] = holdout',
     '        params["holdout"] = not holdout',
     (f"{TR}::test_wi_m3g_19_holdout_false_leaves_the_held_out_items_out",)),
    # Upstream messages never reach a reply or a log.
    ("Containment: an upstream message in the 502", R,
     "        raise _scope_upstream(what, scopes.error_class(exc)) from None",
     "        raise _scope_upstream(what, str(exc)) from None",
     (f"{TR}::test_wi_m3g_19_a_failed_user_listing_is_502_without_its_message",)),
    ("Containment: an unreadable tag table logged with its message", S,
     '        logger.warning("Genie One Eval scopes: table tags unreadable (%s)", error_class(exc))',
     '        logger.warning("Genie One Eval scopes: table tags unreadable (%s)", exc)',
     (f"{TR}::test_wi_m3g_19_unreadable_tags_give_no_domains_and_the_rest_still_lists",)),
    ("Containment: brief_invalid passes the model's text on", S,
     "        detail = _brief_part(detail)\n",
     "        pass\n",
     (f"{TP}::test_wi_m3g_19_an_unusable_brief_answer_is_422_brief_invalid_without_model_text",)),
    ("Containment: a ref the model's answer named passed on unchecked", S,
     '    elif detail and not all(_NAME.fullmatch(p) for p in detail.split(", ")):',
     "    elif False:",
     (f"{TP}::test_wi_m3g_19_an_unusable_brief_answer_is_422_brief_invalid_without_model_text",)),
    ("Containment: an entry point outside the boundary", S,
     "@_contained\ndef list_items(",
     "def list_items(",
     (f"{TR}::test_wi_m3g_19_every_filled_route_and_entry_point_is_contained",)),
    # Refusals and their statuses.
    ("Status: an unknown scope, run or version answers 502", R,
     "    except scopes.ScopeNotFound:\n        raise _not_found() from None",
     '    except scopes.ScopeNotFound:\n        raise _scope_upstream(what, "missing") from None',
     (f"{TP}::test_wi_m3g_19_resolving_an_unknown_scope_is_404",
      f"{TR}::test_wi_m3g_19_an_unknown_run_or_another_scopes_run_is_404",
      f"{TR}::test_wi_m3g_19_items_of_an_unknown_version_or_scope_are_404")),
    ("Status: over the cost cap as 422", S,
     '        raise ScopeRefused(409, "over_cost_cap", OVER_CAP_DETAIL, asks=est["asks"],',
     '        raise ScopeRefused(422, "over_cost_cap", OVER_CAP_DETAIL, asks=est["asks"],',
     (f"{TG}::test_wi_m3g_19_over_the_cost_cap_is_409_over_cost_cap_with_no_row_and_no_run",)),
    ("Status: semantics_missing as 422", S,
     '    "semantics_missing": (409, "asset"),',
     '    "semantics_missing": (422, "asset"),',
     ("backend/tests/test_wi_m3g_26_plan_wiring.py::test_wi_m3g_26_a_saved_plan_with_a_cell_on_a_table_read_unreadable_at_save_is_refused_naming_it",)),
    ("Status: scope_empty as a plain validation error", S,
     '        if exc.problem.startswith("scope_empty"):',
     "        if False:",
     (f"{TS}::test_wi_m3g_19_a_definition_with_no_domain_and_no_asset_is_422_scope_empty",)),
    ("Status: a lost create race as 502, not scope_exists", S,
     "    except WriteConflict:\n        raise exists from None",
     "    except WriteConflict:\n        raise",
     (f"{TS}::test_wi_m3g_19_a_concurrent_create_that_lost_is_409_scope_exists",)),
    # AC-19.1, AC-19.3: a save writes the next version and updates no row.
    ("AC-19.1: the insert guard dropped (a taken version written over)", S,
     'f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE {guard})",',
     '"WHERE 1 = 1",',
     (f"{TS}::test_wi_m3g_19_a_save_whose_version_was_taken_is_502_and_adds_no_row",
      f"{TS}::test_wi_m3g_19_a_concurrent_create_that_lost_is_409_scope_exists")),
    ("AC-19.1: a save rewrites the latest version", S,
     "    version = current.version + 1\n    definition = _definition(scope_id, version, body,",
     "    version = current.version\n    definition = _definition(scope_id, version, body,",
     (f"{TS}::test_wi_m3g_19_saving_again_writes_version_2_and_updates_no_row",)),
    ("AC-19.3: every plan saved as plan_version 1", S,
     "    plan_version = max(_plan_rows(settings, scope_id), default=0) + 1",
     "    plan_version = 1",
     (f"{TP}::test_wi_m3g_19_saving_a_plan_writes_the_next_plan_version_on_a_new_row",)),
# Finding A1: a transient grants read (a throttle, a timeout) is retried; without the retry it is cant_tell.
    ("A1: a throttled grants read is cant_tell without a retry", S,
     "            if base is None or not _transient(exc):\n",
     "            if True:\n",
     (f"{TA}::test_a_read_throttled_twice_then_answered_is_readable",)),
    # Smoke P8 (api 1.56): a generate run links the generate job's run, never the eval job's.
    ("P8: a generate run linked on the eval job", J,
     "    return run_page_url(settings.generate_job_id, job_run_id)",
     "    return run_page_url(settings.job_id, job_run_id)",
     (f"{TK}::test_starting_generation_links_the_generate_jobs_run",
      f"{TK}::test_a_stored_generate_run_reads_back_with_its_link")),
    ("P8: a stored generate run read without its link", S,
     '            job_run_url=jobs.generate_run_url(settings, raw["job_run_id"]))',
     "            job_run_url=None)",
     (f"{TK}::test_a_stored_generate_run_reads_back_with_its_link",)),
# Smoke C1: internal catalogs never listed.
    ("C1: the catalog list shows internal catalogs", S,
     "catalogs WHERE {not_internal_catalog('catalog_name')}\"",
     "catalogs WHERE 1 = 1\"",
     (f"{TC}::test_the_catalog_list_leaves_out_internal_catalogs",)),
    ("C1: the asset search reaches internal catalogs", S,
     "        f\" AND {not_internal_catalog('table_catalog')} AND {not_materialization('table_name')}\"\n        f\"{schema_clause}\"",
     "        f\" AND {not_materialization('table_name')}\"\n        f\"{schema_clause}\"",
     (f"{TC}::test_data_assets_leave_out_internal_catalogs",)),
    # D3 (scope.yaml 1.30): a materialization table is never listed, searched, counted or resolved.
    ("D3: the asset list and search list a materialization table (the Python filter off)", S,
     "        if kind in kinds and not is_materialization(ref):  # scope 1.30 (D3): the Python twin of the SQL predicate\n"
     "            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r[\"table_name\"]))\n"
     "    return out\n\n\n_INTERNAL_CATALOG_PREFIX",
     "        if kind in kinds:\n"
     "            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r[\"table_name\"]))\n"
     "    return out\n\n\n_INTERNAL_CATALOG_PREFIX",
     (f"{TD}::test_d3_the_asset_list_and_search_leave_out_materialization_tables",)),
    # D6 (api 1.84a): a notice names the agent or dashboard by its display name, never by the ref (its ID).
    ("a notice carries the ref (D6: the space_id in the notice, not the name)", S,
     "        label = _entry_label(entry, *names)\n",
     "        label = entry.ref\n",
     (f"{TN}::test_wi_m3g_16_d6_a_notice_names_the_agent_and_dashboard_and_never_carries_their_ids",)),
    # D6 (api 1.84a): a dashboard is named only from the caller's own listing, never from the identity snapshot.
    ("a notice names a dashboard from the snapshot", S,
     '            found = {o.ref: o.name for o in _user_assets(bounded_read_client(_user_client()), kind, None, 10 ** 6)}\n',
     '            found = {o.ref: o.name for o in (_snapshot_dashboards(None, None, 10 ** 6) if kind == "dashboard"'
     ' else _user_assets(bounded_read_client(_user_client()), kind, None, 10 ** 6))}\n',
     (f"{TN}::test_wi_m3g_16_d6_a_dashboard_in_the_snapshot_but_not_readable_by_the_caller_is_never_named",)),
    ("D3: a domain's tables list a materialization table (the Python filter off)", S,
     "        if kind in kinds and not is_materialization(ref):  # scope 1.30 (D3): the Python twin of the SQL predicate\n"
     "            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r[\"table_name\"]))\n"
     "    return out\n\n\ndef _entity_tagged",
     "        if kind in kinds:\n"
     "            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r[\"table_name\"]))\n"
     "    return out\n\n\ndef _entity_tagged",
     (f"{TD}::test_d3_a_domains_tables_leave_out_materialization_tables",)),
    ("D3: a schema's child counts count a materialization table (the SQL predicate off)", S,
     "               f\"AND {not_materialization('table_name')} \"\n",
     "",
     (f"{TD}::test_d3_a_schemas_child_counts_leave_out_materialization_tables",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
