"""planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_18.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the it breaks, each one a decision that would
fail open: two runs compared that asked as different or unknown identities, or aren't both
ready or of one set; an unknown shown as a number; a change counted over a question one run
couldn't grade; a route stage shown ok with nothing observed; a partial or unfinished run
made the baseline; and a cancel that writes over a run that finished, or before the job is.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_results.py"
ST = "backend/services/genie_one_eval_store.py"
R = "backend/routers/genie_one_eval.py"
T = "backend/tests/test_wi_ux2_18_api.py"
CONTROL = (T, "backend/tests/test_wi_m2_13_genie_one_eval_m2_routes.py",
           "backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py")

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # AC-18.2: only runs that asked as one known identity compare.
    ("AC-18.2: an unknown identity compared", S,
     "    if mine is None or theirs is None:\n",
     "    if False:\n",
     (f"{T}::test_wi_ux2_18_runs_that_asked_as_different_identities_are_not_compared",)),
    ("AC-18.2: two pinned principals compared", S,
     "    if mine != theirs:\n        return _not_comparable(other.run_id, \"other_identity\")",
     "    if False:\n        return _not_comparable(other.run_id, \"other_identity\")",
     (f"{T}::test_wi_ux2_18_runs_that_asked_as_different_identities_are_not_compared",)),
    ("AC-18.2: an unpinned eval_sp run given a principal", S,
     '    if kind in ("eval_sp", "group") and isinstance(principal, str) and principal.strip():',
     ('    if kind == "eval_sp":\n        return ("eval_sp", str(principal or "").strip().lower())\n'
      '    if kind == "group" and isinstance(principal, str) and principal.strip():'),
     (f"{T}::test_wi_ux2_18_runs_that_asked_as_different_identities_are_not_compared",)),
    # AC-18.4: a pair compares only when both are ready and of one set.
    ("AC-18.4: a run that isn't ready compared", S,
     '    if run.row["status"] not in READY_STATUSES or other.row["status"] not in READY_STATUSES:',
     "    if False:",
     (f"{T}::test_wi_ux2_18_changes_with_another_run_and_the_refusals",)),
    ("AC-18.4: runs of two sets compared", S,
     "    if run.key is None or run.key != other.key:",
     "    if run.key is None:",
     (f"{T}::test_wi_ux2_18_changes_with_another_run_and_the_refusals",)),
    ("AC-18.4: a run compared with itself through ?with", R,
     "    if with_ is not None and with_.lower() == run_id.lower():",
     "    if False:",
     (f"{T}::test_wi_ux2_18_changes_with_another_run_and_the_refusals",)),
    # AC-18.4: counted over the questions evaluable in both.
    ("AC-18.4: evaluable in both counted over every shared question", S,
     "        shared_questions=len(shared), evaluable_in_both=len(both),",
     "        shared_questions=len(shared), evaluable_in_both=len(shared),",
     (f"{T}::test_wi_ux2_18_what_changed_counts_over_the_questions_evaluable_in_both",
      f"{T}::test_wi_ux2_18_delta_is_null_when_nothing_is_evaluable_in_both")),
    ("AC-18.4: nothing evaluable in both shown as a 0-point change", S,
     "    if not of:\n        return None\n",
     "    if not of:\n        return 0.0\n",
     (f"{T}::test_wi_ux2_18_delta_is_null_when_nothing_is_evaluable_in_both",)),
    # AC-18.3: unknown is null with the reason, never 0.
    ("AC-18.3: nothing evaluable shown as 0 right", S,
     ("        right=right if evaluable else None, evaluable=evaluable, total=total,\n"
      "        value=right / evaluable if evaluable else None,\n"),
     ("        right=right, evaluable=evaluable, total=total,\n"
      "        value=right / evaluable if evaluable else None,\n"),
     (f"{T}::test_wi_ux2_18_nothing_evaluable_is_null_with_the_reason_never_0",)),
    ("AC-18.3: nothing evaluable shown as 0 accuracy", S,
     "        value=right / evaluable if evaluable else None,\n",
     "        value=right / evaluable if evaluable else 0.0,\n",
     (f"{T}::test_wi_ux2_18_nothing_evaluable_is_null_with_the_reason_never_0",)),
    ("AC-18.3: a question with no grade left out of not evaluable's reasons", S,
     ("    if not_evaluable > len(seen):\n        by_reason[NOT_GRADED] += not_evaluable - len(seen)\n"
      "    consistency_evaluable, consistent, _ = coverage(\n"),
     ("    if False:\n        by_reason[NOT_GRADED] += not_evaluable - len(seen)\n"
      "    consistency_evaluable, consistent, _ = coverage(\n"),
     (f"{T}::test_wi_ux2_18_headline_counts_right_evaluable_and_not_evaluable_by_reason",
      f"{T}::test_wi_ux2_18_nothing_evaluable_is_null_with_the_reason_never_0")),
    ("AC-18.3: a running run given a headline", S,
     "    if status not in READY_STATUSES:\n        return None\n    own = ",
     "    own = ",
     (f"{T}::test_wi_ux2_18_headline_is_null_until_the_run_is_ready",)),
    ("AC-18.6: no consistency evaluable shown as 0 consistent", S,
     "        consistent=consistent if consistency_evaluable else None,",
     "        consistent=consistent,",
     (f"{T}::test_wi_ux2_18_nothing_evaluable_is_null_with_the_reason_never_0",)),
    # AC-18.5: a stage with no observed event is unknown, never ok.
    ("AC-18.5: every stage starts ok", S,
     '    status = dict.fromkeys(ROUTE_STAGES, "unknown")',
     '    status = dict.fromkeys(ROUTE_STAGES, "ok")',
     (f"{T}::test_wi_ux2_18_a_stage_with_no_observed_event_is_unknown_never_ok",)),
    ("AC-18.5: a failed ask shown as the question asked", S,
     '    if view.status in ("completed", "incomplete"):\n        status["question"] = "ok"',
     '    if True:\n        status["question"] = "ok"',
     (f"{T}::test_wi_ux2_18_a_stage_with_no_observed_event_is_unknown_never_ok",)),
    ("AC-18.5: routed not applicable when the hand-off couldn't be read", S,
     '    elif "handoff" not in kinds and path and "answer" in kinds and view.handoff is None and not view.path_reasons:',
     '    elif "handoff" not in kinds and path and "answer" in kinds and view.handoff is None:',
     (f"{T}::test_wi_ux2_18_routed_is_not_applicable_when_genie_one_answered_itself",)),
    ("AC-18.5: the diagnosis's stage not marked a miss", S,
     '    if step in STEP_STAGES and answer != "pass":',
     "    if False:",
     (f"{T}::test_wi_ux2_18_the_diagnosis_step_marks_its_stage_a_miss",)),
    # AC-18.1: only a succeeded run is the default; only a finished run can be set.
    ("AC-18.1: a partial run made the default baseline", ST,
     "        \"WHERE r.status = 'succeeded' AND r.scope IS NOT NULL \"",
     "        \"WHERE r.status IN ('succeeded', 'partial') AND r.scope IS NOT NULL \"",
     (f"{T}::test_wi_ux2_18_a_partial_run_is_never_the_default",
      f"{T}::test_wi_ux2_18_first_succeeded_run_is_the_baseline_read_never_written")),
    ("AC-18.1: an unfinished run set as the baseline", S,
     "    if row[\"status\"] not in READY_STATUSES:\n        raise BaselineRefused(NOT_FINISHED_FOR_BASELINE)",
     "    if False:\n        raise BaselineRefused(NOT_FINISHED_FOR_BASELINE)",
     (f"{T}::test_wi_ux2_18_baseline_refuses_a_run_that_did_not_finish_and_writes_nothing",)),
    ("AC-18.1: the oldest baseline someone set wins", ST,
     '"(PARTITION BY question_set_key, set_kind ORDER BY set_at DESC, run_id DESC) AS n "',
     '"(PARTITION BY question_set_key, set_kind ORDER BY set_at, run_id) AS n "',
     (f"{T}::test_wi_ux2_18_setting_a_baseline_appends_a_row_and_the_newest_wins",
      f"{T}::test_wi_ux2_18_a_tie_on_set_at_goes_to_the_larger_run_id")),
    ("AC-18.1 (review P2-1): the newest succeeded run made the default", ST,
     '"(PARTITION BY scope, kind ORDER BY started_at, run_id) AS n FROM ("',
     '"(PARTITION BY scope, kind ORDER BY started_at DESC, run_id DESC) AS n FROM ("',
     (f"{T}::test_wi_ux2_18_first_succeeded_run_is_the_baseline_read_never_written",
      f"{T}::test_wi_ux2_18_a_repair_that_moves_finished_at_keeps_the_first_run_the_baseline")),
    ("AC-18.1: the later of two scope forms made the default", S,
     '        if key not in first or (started, row["run_id"]) < first[key]:',
     '        if key not in first or (started, row["run_id"]) > first[key]:',
     (f"{T}::test_wi_ux2_18_the_scope_forms_of_one_key_are_one_set",)),
    # AC-18.7: a finished run is refused, and the row is never written over or written first.
    ("AC-18.7: a finished run's job cancelled", R,
     '    if row["status"] not in ("queued", "running"):\n        raise HTTPException(status_code=409, detail=CANCEL_FINISHED_DETAIL)',
     '    if False:\n        raise HTTPException(status_code=409, detail=CANCEL_FINISHED_DETAIL)',
     (f"{T}::test_wi_ux2_18_cancel_refuses_a_finished_run_and_touches_nothing",)),
    ("AC-18.7: the cancel writes over a run that finished first", ST,
     "        \"AND status IN ('queued', 'running', 'failed')\",",
     "        \"\",",
     (f"{T}::test_wi_ux2_18_a_run_that_finished_first_keeps_its_status",)),
    ("AC-18.7 (review P1-1): the stopped task's failure write kept over the cancel", ST,
     "        \"AND status IN ('queued', 'running', 'failed')\",",
     "        \"AND status IN ('queued', 'running')\",",
     (f"{T}::test_wi_ux2_18_the_stopped_tasks_failure_write_landing_first_still_reads_cancelled",)),
    ("AC-18.7: the re-read not checked", R,
     '    if after is None or after["status"] != "cancelled":',
     "    if False:",
     (f"{T}::test_wi_ux2_18_a_run_that_finished_first_keeps_its_status",)),
    ("AC-18.7: the row marked cancelled before the job is", R,
     ("        await asyncio.to_thread(jobs.cancel_run, row[\"job_run_id\"])\n"
      "        await asyncio.to_thread(store.mark_run_cancelled, settings, run_id,\n"
      "                                f\"cancel: {_triggered_by(request)}\")\n"),
     ("        await asyncio.to_thread(store.mark_run_cancelled, settings, run_id,\n"
      "                                f\"cancel: {_triggered_by(request)}\")\n"
      "        await asyncio.to_thread(jobs.cancel_run, row[\"job_run_id\"])\n"),
     (f"{T}::test_wi_ux2_18_a_failed_jobs_call_is_502_and_changes_nothing",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
