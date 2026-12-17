"""WI-M3G-12, WI-M3G-13 and WI-M3G-14 grading wiring: planted faults, run by path (see plantkit).

One plant per wiring that would fail open: a check bound but never run, a check run without its tags, a refused tag
read taken as no tags, a rubric judge counted in a measure, rubric judges sharing one request, a routing-key relay
row on a governed item, the planted answers of the calibration left out, a missing planted verdict guessed, and a
repeat-0 verdict paired as a judge's answer."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

INIT = "src/genie_one_eval/scorers/__init__.py"
SLOTS = "src/genie_one_eval/scorers/slots.py"
SOURCES = "src/genie_one_eval/scorers/sources.py"
CONTEXT = "src/genie_one_eval/scorers/context.py"
REFERENCE_WRONG = "src/genie_one_eval/scorers/reference_wrong.py"
JUDGES = "src/genie_one_eval/scorers/judges.py"
CALIBRATION = "src/genie_one_eval/scorers/calibration.py"
FEEDBACK = "src/genie_one_eval/scorers/feedback.py"
SCORECARD = "src/genie_one_eval/report/scorecard.py"
PIPELINE = "src/genie_one_eval/pipeline.py"
PW = "tests/unit/test_wi_m3g_12_14_pipeline_wiring.py::"
T12 = "tests/unit/test_wi_m3g_12_grade_wiring.py::test_wi_m3g_12_"
TS = "tests/unit/test_wi_m3g_12_tag_scope.py::test_wi_m3g_12_"
T13 = "tests/unit/test_wi_m3g_13_grade_wiring.py::test_wi_m3g_13_"
T14 = "tests/unit/test_wi_m3g_14_grade_wiring.py::test_wi_m3g_14_"

PLANTS = [
    # --- F-088: the route and source checks run in the cascade (AC-WI-M3G-12.1 to 12.3) -----------------------
    Plant("route_match not bound in BUILT", INIT,
          '    "route_match": route_match,  # WI-M3G-12: a generated item\'s route; a curated question\'s stays not_built\n',
          "",
          T12 + "a_path_to_the_accepted_source_passes_route_match_in_the_cascade"),
    Plant("source_certified bound but not in the slot model", SLOTS,
          '    Slot("source_certified", "exact"),\n', "",
          T12 + "a_certified_cited_asset_passes_source_certified_in_the_cascade"),
    Plant("deprecated_cited not bound in BUILT", INIT,
          '    "deprecated_cited": deprecated_cited_run,  # WI-M3G-12: a deprecated cited asset (ctx.tags)\n', "",
          T12 + "a_deprecated_cited_asset_fails_deprecated_cited_in_the_cascade"),
    Plant("unread tags taken as no tags (a pass or fail)", SOURCES,
          '    if tags is None:\n        return "unknown"\n', '    if tags is None:\n        return "none"\n',
          T12 + "no_tag_reader_in_the_context_is_certification_unknown"),
    Plant("a refused tag read taken as no tags", CONTEXT,
          "                raise self._error from exc\n", "                return {}\n",
          T12 + "table_tag_reader_reads_each_assets_tags_and_refusals_as_unreadable"),
    # --- F-089: relay_match and the rubric judges (AC-WI-M3G-13.1 to 13.3) -----------------------------------
    Plant("relay_match not bound in BUILT", INIT,
          '    "relay_match": relay_run,  # WI-M3G-13: a routing key\'s relay (no row for any other key)\n', "",
          T13 + "a_routing_key_gets_a_relay_row_and_no_reference_wrong_judge"),
    Plant("a relay row on a governed item", REFERENCE_WRONG,
          '    if question.key_strength != "routing":\n        return None\n', "",
          T13 + "a_governed_item_gets_no_relay_row"),
    Plant("the rubric judges left out of the cascade", INIT,
          "    rubric_rows = rubric_scores(question, observations, list(ctx.rubric_items), ctx) if ctx.rubric_items else []\n",
          "    rubric_rows = []\n",
          T13 + "rubric_items_of_the_context_run_as_one_judge_each"),
    Plant("rubric judges sharing one request", JUDGES,
          "        key = (at[0], int(at[1]), check or prompt.id, at[2])\n        request = Asked(",
          "        key = (at[0], int(at[1]), prompt.id, at[2])\n        request = Asked(",
          T13 + "each_rubric_item_is_its_own_request_on_the_evaluate_path"),
    Plant("a rubric judge counted in a measure", SCORECARD,
          '    "rubric:<rubric_id>": ("ai", None, True),', '    "rubric:<rubric_id>": ("ai", "source_quality", True),',
          T13 + "rubric_items_are_in_no_measure"),
    Plant("a rubric prompt missing from the feedback prompts", FEEDBACK,
          "_PROMPTS: dict[str, GraderPrompt] = {p.ref: p for p in (*PROMPTS, *PICK_PROMPTS, RUBRIC_JUDGE)}",
          "_PROMPTS: dict[str, GraderPrompt] = {p.ref: p for p in (*PROMPTS, *PICK_PROMPTS)}",
          T13 + "a_rubric_row_is_feedback_with_its_prompt_on_the_evaluate_path"),
    # --- F-090: calibration from the run -----------------------------------------
    Plant("planted answers left out of the pairs", CALIBRATION,
          "        pairs += items_pairs([replace(wrong, key_strength=item.key_strength, judge_pass=planted_verdicts[wrong.item_id])])\n",
          "        pass\n",
          T14 + "a_judge_that_says_yes_to_everything_fails_the_bar"),
    Plant("a missing planted verdict guessed", CALIBRATION,
          '            raise ValueError(f"no planted verdict for {wrong.item_id}")\n', "            continue\n",
          T14 + "a_missing_planted_verdict_is_refused_never_a_guess"),
    Plant("a verdict paired to another repeat's item", CALIBRATION,
          '        item = by_id.get(f"{score.question_id}@{score.repeat}")',
          '        item = by_id.get(f"{score.question_id}@1")',
          T14 + "items_are_the_calibrated_strengths_with_a_repeat_verdict_only"),
    # The run's own wiring (pipeline.py): the rubric pin resolved before any call, the tag reader handed to grading.
    Plant("the rubric judge's prompt left out of the runner's pins", PIPELINE,
          "RUNNER_PROMPTS = (*JUDGE_PROMPTS, DRAFT_TEXT, RUBRIC_JUDGE)", "RUNNER_PROMPTS = (*JUDGE_PROMPTS, DRAFT_TEXT)",
          PW + "test_wi_m3g_13_the_rubric_judges_prompt_is_a_runner_prompt"),
    Plant("grading never handed the run's tag reader", PIPELINE, "        tags=tags,\n", "",
          PW + "test_wi_m3g_12_grading_hands_the_runs_tag_reader_to_the_checks"),
    Plant("the run built with no tag reader", PIPELINE,
          "    services.tags = lambda assets: TableTagReader(services.store.executor, assets)\n", "",
          PW + "test_wi_m3g_12_the_run_reads_certification_tags_through_one_reader_scoped_to_its_cited_assets"),
    # --- WI-M3G-12 tag scope: the one read is the cited assets' tags, parameters, failures kept ----------
    Plant("the tag read's WHERE dropped (every table's tags)", CONTEXT,
          "FROM {TAG_TABLE} WHERE {' OR '.join(clauses)}\", params)", "FROM {TAG_TABLE}\", params)",
          TS + "the_read_is_filtered_to_the_cited_assets_with_parameters"),
    Plant("an uncited asset read", CONTEXT,
          '        triples = sorted({tuple(key.split(".")) for key in self._asked if key.count(".") == 2})\n',
          '        triples = sorted({tuple(key.split(".")) for key in self._asked | {"main.finance.orders_archive"} '
          'if key.count(".") == 2})\n',
          TS + "an_uncited_asset_is_never_in_the_read"),
    Plant("a lookup outside the read set answers no tags", CONTEXT,
          "        if key not in self._asked:\n", "        if False:\n",
          TS + "a_lookup_outside_the_read_set_raises_and_is_never_no_tags"),
]

# --- F-089: the saved plan's rubric rules reach grading, one path (benchmark 1.26, uc 1.27) -----------
GENERATE = "src/genie_one_eval/jobs/generate_entry.py"
T13R = "tests/unit/test_wi_m3g_13_rubric_path.py::test_wi_m3g_13_"
PLANTS += [
    Plant("generate drops the plan's rubric rules", GENERATE,
          '**({"rubric_items": items} if (items := _rubric_items(run.plan)) else {}),',
          '**({"rubric_items": items} if (items := []) else {}),',
          T13R + "generate_copies_the_plans_rubric_items_into_the_versions_summary"),
    Plant("prepare doesn't record the version's rubric rules", PIPELINE,
          "        context[RUBRIC_ITEMS] = rubric\n", "        pass\n",
          T13R + "a_benchmark_run_records_its_generate_runs_rubric_items"),
    Plant("grade doesn't pass the run's rubric rules", PIPELINE,
          "        rubric_items=_recorded_rubric_items(run_id, s),\n", "",
          T13R + "grade_hands_the_runs_rubric_items_to_every_answers_checks"),
]
TFP = "tests/unit/test_wi_m3g_12_first_grade_path.py::test_wi_m3g_12_"
PLANTS += [  # open item: the path is built before any check reads it
    Plant("grade's first pass builds no path, so route_match reads none on a first grade", PIPELINE,
          "        by_question[q.id] = [with_events(_rehashed(o, q, reference, s), s.lineage) for o in observations]\n",
          "        by_question[q.id] = [_rehashed(o, q, reference, s) for o in observations]\n",
          TFP + "route_match_reads_the_path_on_the_runs_first_grade"),
    Plant("the curated agent check rebuilds an unread path itself (a second home for the path)", SOURCES,
          "    path = obs.path\n    if path is None:\n        return score(\"not_evaluable\", PATH_UNREAD)\n",
          "    path = obs.path or []\n",
          "tests/unit/test_wi_m3g_12_route_source.py"),
]


if __name__ == "__main__":
    run(PLANTS, sys.argv[1:])
