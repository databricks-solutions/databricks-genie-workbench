"""planted faults in the backend, one at a time, in a throwaway copy
(``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_19.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the it breaks, each one a decision that would
fail open: a retest started with a required grant missing or read from the cache, for a fix
that isn't applied, with no comparable run before it,
on another identity, version or dataset, without its must-never-break set or its folder, or
while another run is going; a fix's question the before run didn't ask; a retest taken for a
set's run (a before run, a baseline, a set kind, a dataset's count), or a run whose config
isn't an object taken as none; a fix from a retest or must-never-break run refused for some
other reason; a fix shown waiting once applied; and, as the fix's state, a verdict older than
the newest application, a retest started before it (its verdict or retesting), the
newest-written verdict over the newest-started retest's, or one whose retest run is gone;
and (api 1.24) a verdict over a newer retest still going, or one hidden by an older.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

F = "backend/services/genie_one_eval_fixes.py"
S = "backend/services/genie_one_eval_results.py"
ST = "backend/services/genie_one_eval_store.py"
R = "backend/routers/genie_one_eval.py"
T = "backend/tests/test_wi_ux2_19_api.py"
CONTROL = (T, "backend/tests/test_wi_ux2_18_api.py")
START_CHECK = "    checklist = await asyncio.to_thread(grants.start_checklist, settings)"
MISSING = START_CHECK + "\n    missing = grants.missing_required(checklist)\n"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # AC-19.1: when the proposal's run isn't finished, fall back to the set's last finished run of its kind.
    ("AC-19.1: a retest taken as a fix's before run", ST,
     '        f"AND {_not_retest()} AND {_one_kind(settings, kind)} "\n        "ORDER BY finished_at DESC',
     '        f"AND {_one_kind(settings, kind)} "\n        "ORDER BY finished_at DESC',
     (f"{T}::test_wi_ux2_19_a_retest_is_never_a_before_run",)),
    ("AC-19.1: a run of the other kind taken as the before run", ST,
     '        f"AND {_not_retest()} AND {_one_kind(settings, kind)} "\n        "ORDER BY finished_at DESC',
     '        f"AND {_not_retest()} "\n        "ORDER BY finished_at DESC',
     (f"{T}::test_wi_ux2_19_applied_names_the_last_finished_run_of_the_set_and_appends[fallback]",)),
    # AC-19.2: every refusal comes before any row or job.
    ("AC-19.2: a fix not marked applied retested", F,
     "    if any(i not in applications or not results.same_proposal(recs[i], applications[i]) for i in ids):",
     "    if False:",
     (f"{T}::test_wi_ux2_19_retest_refusals_start_nothing",)),
    ("AC-19.2: a retest started with a required grant missing", R,
     MISSING + "    if missing or",
     MISSING + "    if False and missing or",
     (f"{T}::test_wi_ux2_19_retest_checks_grants_fresh_and_a_missing_one_is_409",)),
    ("AC-19.2: a retest that reads the cached grants", R,
     START_CHECK,
     "    checklist = await asyncio.to_thread(grants.check_grants, settings, refresh=False)",
     (f"{T}::test_wi_ux2_19_retest_checks_grants_fresh_and_a_missing_one_is_409",)),
    # The preflight and the conditional insert both refuse with RUN_GOING. Only the insert sees this rival.
    ("AC-19.2: a retest started while another run is going", ST,
     "WHERE going.eval_identity = :claim_identity AND going.status IN ('queued', 'running')",
     "WHERE going.eval_identity = :claim_identity AND FALSE",
     (f"{T}::test_wi_ux2_19_retest_refuses_a_rival_that_arrives_at_the_write",)),
    ("AC-19.2: a fix with no before run retested", F,
     "        if before is None:\n            raise FixRefused(409, NO_BEFORE_RUN)",
     "        if before is None and False:\n            raise FixRefused(409, NO_BEFORE_RUN)",
     (f"{T}::test_wi_ux2_19_retest_of_a_fix_applied_before_any_finished_run_is_409",)),
    ("AC-19.2: a before run that pinned no dataset retested", F,
     "        if p is None:\n            raise FixRefused(409, NOT_PINNED)",
     "        if False:\n            raise FixRefused(409, NOT_PINNED)",
     (f"{T}::test_wi_ux2_19_retest_needs_a_pinned_dataset_and_the_same_identity",)),
    ("AC-19.2: a retest asking as another identity than its before run", F,
     '    if first["eval_identity"] != eval_identity or results.identity_key(first) is None:',
     "    if False:",
     (f"{T}::test_wi_ux2_19_retest_needs_a_pinned_dataset_and_the_same_identity",)),
    ("AC-19.2: befores of two versions in one retest", F,
     "    if len(shapes) != 1:\n",
     "    if False:\n",
     (f"{T}::test_wi_ux2_19_batch_retest_over_befores_of_other_versions_is_409",)),
    ("AC-19.2: a must-never-break run's target dataset paired", F,
     '        if dataset is None or dataset.kind != "must_never_break":',
     "        if dataset is None:",
     (f"{T}::test_wi_ux2_19_retest_with_a_guard_run_that_pinned_no_dataset_is_409",)),
    ("AC-19.2: a retest started with no experiment folder", R,
     '    if "experiment_folder" not in probe:\n        raise HTTPException(status_code=409, detail=fixes.NO_FOLDER)\n    if going:',
     "    if False:\n        raise HTTPException(status_code=409, detail=fixes.NO_FOLDER)\n    if going:",
     (f"{T}::test_wi_ux2_19_retest_needs_the_experiment_folder",)),
    ("AC-19.2: the before run's repeats not kept", R,
     '        repeats=int(before["repeats"]), declared=declared, clear_history=True)',
     "        repeats=2, declared=declared, clear_history=True)",
     (f"{T}::test_wi_ux2_19_retest_is_one_run_with_the_before_runs_dataset_repeats_and_the_guard",)),
    ("AC-19.2: a retest that keeps history", R,
     '        repeats=int(before["repeats"]), declared=declared, clear_history=True)',
     '        repeats=int(before["repeats"]), declared=declared, clear_history=False)',
     (f"{T}::test_wi_ux2_19_retest_is_one_run_with_the_before_runs_dataset_repeats_and_the_guard",)),
    # AC-19.7: a fix's questions are the before run's target questions, and at least one.
    ("AC-19.7: a fix with no questions retested", F,
     "        if not (isinstance(raw, list) and raw and all(isinstance(q, str) for q in raw)):",
     "        if not (isinstance(raw, list) and all(isinstance(q, str) for q in raw)):",
     (f"{T}::test_wi_ux2_19_retest_planner_refuses_an_empty_effect_even_after_application",)),
    ("AC-19.7: a question the before run didn't ask retested", F,
     "        if any(q not in asked[before_id] for q in question_ids):",
     "        if False:",
     (f"{T}::test_wi_ux2_19_retest_of_a_fix_with_no_or_unasked_questions_is_422",)),
    # A retest is no set's run.
    ("uc 1.20: a retest given a set kind", S,
     "    if not kinds or retest:\n",
     "    if not kinds:\n",
     (f"{T}::test_wi_ux2_19_a_retest_has_no_set_kind_names_its_fixes_and_is_never_a_baseline",)),
    ("uc 1.20: a retest made the baseline", S,
     "    if is_retest(row):\n        raise BaselineRefused(RETEST_FOR_BASELINE)",
     "    if False:\n        raise BaselineRefused(RETEST_FOR_BASELINE)",
     (f"{T}::test_wi_ux2_19_a_retest_has_no_set_kind_names_its_fixes_and_is_never_a_baseline",)),
    ("uc 1.20: a retest counted among a dataset's runs", ST,
     ("                \"OR get_json_object(config_json, '$.dataset_ref') IS NOT NULL) \"\n"
      "                \"AND get_json_object(config_json, '$.retest') IS NULL\")\n"),
     "                \"OR get_json_object(config_json, '$.dataset_ref') IS NOT NULL)\")\n",
     (f"{T}::test_wi_ux2_19_question_sets_count_no_retest",)),
    # AC-19.5: one state per fix.
    ("AC-19.5: an applied fix still counted waiting", ST,
     '        if row["recommendation_id"] not in applied:',
     "        if True:",
     (f"{T}::test_wi_ux2_19_fixes_waiting_counts_only_fixes_never_applied",)),
    ("AC-19.5: a verdict older than the newest application shown", S,
     ("        if (verification is not None and verification.verified_at > applied.applied_at\n"
      "                and _after(verdict_started, applied.applied_at)\n"),
     "        if (verification is not None\n",
     (f"{T}::test_wi_ux2_19_a_verdict_before_the_newest_application_does_not_count",)),
    ("AC-19.5: a retest started before the newest application gives its verdict", S,
     "                and _after(verdict_started, applied.applied_at)\n",
     "",
     (f"{T}::test_wi_ux2_19_a_retest_started_before_the_newest_application_never_speaks_for_it",)),
    ("AC-19.5: a retest started before the newest application shown retesting", S,
     '            state = "retesting" if _after(newest_going, applied.applied_at) else "applied"',
     '            state = "retesting" if rec.recommendation_id in going else "applied"',
     (f"{T}::test_wi_ux2_19_a_retest_started_before_the_newest_application_never_speaks_for_it",)),
    ("api 1.24: a verdict shown over a retest still going that started after it", S,
     "                and not _after(newest_going, verdict_started)):",
     "                and True):",
     (f"{T}::test_wi_ux2_19_a_retest_going_that_started_after_the_verdicts_makes_it_retesting",)),
    ("api 1.24: any retest going hides the verdict, whenever it started", S,
     "                and not _after(newest_going, verdict_started)):",
     "                and newest_going is None):",
     (f"{T}::test_wi_ux2_19_a_retest_going_that_started_before_the_verdicts_does_not_hide_it",
      f"{T}::test_wi_ux2_19_the_verdicts_own_retest_still_running_keeps_its_verdict")),
    ("AC-19.5: the newest-written verdict taken over the newest-started retest's", ST,
     '"ORDER BY r.started_at DESC NULLS LAST, v.verified_at DESC, v.retest_run_id DESC) AS n "',
     '"ORDER BY v.verified_at DESC, v.retest_run_id DESC) AS n "',
     (f"{T}::test_wi_ux2_19_the_verdict_is_the_newest_started_retests_not_the_newest_written",)),
    ("AC-19.5: a verdict whose retest run is gone counted", S,
     "    return started is not None and started > applied_at",
     "    return started is None or started > applied_at",
     (f"{T}::test_wi_ux2_19_a_verdict_whose_retest_run_is_gone_does_not_count",)),
    ("uc 1.20: a run whose config isn't an object taken as no retest", ST,
     "            f\"AND substr(ltrim({column}), 1, 1) = '{{' \"\n",
     "",
     (f"{T}::test_wi_ux2_19_a_run_whose_config_isnt_an_object_is_never_a_before_run",)),
    ("AC-19.2: a fix from a retest run refused as some other refusal", F,
     '        if key is None or key[1] != "target":\n            raise FixRefused(409, NOT_FROM_TARGET)',
     '        if key is not None and key[1] != "target":\n            raise FixRefused(409, NOT_FROM_TARGET)',
     (f"{T}::test_wi_ux2_19_retest_of_a_fix_from_a_run_that_isnt_of_a_target_set_says_so",)),
    ("AC-19.2: a fix from a must-never-break run refused as some other refusal", F,
     '        if key is None or key[1] != "target":\n            raise FixRefused(409, NOT_FROM_TARGET)',
     "        if key is None:\n            raise FixRefused(409, NOT_FROM_TARGET)",
     (f"{T}::test_wi_ux2_19_retest_of_a_fix_from_a_run_that_isnt_of_a_target_set_says_so",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
