"""F-132's planted faults (package/scope.yaml 1.6 readiness.scope_check): each Proposed
threshold moved or its comparison loosened; a cell with no target, or of a kind not built, forecast as a question,
and a hand-off cell called not built; a level counted at the wrong rung; the reasons out of the closed list's order
or one dropped; a refusal, no plan or no built question made to look plannable or 0; a pick the resolver couldn't
expand left uncounted, or one the user left out counted; an action dropped, misaddressed or its GRANT text lost. Run
by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m3g_25_scope_check.py::"
SC = "src/genie_one_eval/generate/scope_check.py"
LIMITS = "MIN_QUESTIONS, MIN_HELD_OUT, MIN_STRONG_SHARE = 25, 5, 0.6"

PLANTS = [
    # The thresholds and their comparisons.
    Plant("the question threshold moved", SC, LIMITS, LIMITS.replace("25, 5", "24, 5"),
          T + "test_wi_m3g_25_few_questions_and_a_small_holdout_at_their_thresholds"),
    Plant("the hold-out threshold moved", SC, LIMITS, LIMITS.replace("5, 0.6", "4, 0.6"),
          T + "test_wi_m3g_25_few_questions_and_a_small_holdout_at_their_thresholds"),
    Plant("the strong share threshold moved", SC, LIMITS, LIMITS.replace("0.6", "0.5"),
          T + "test_wi_m3g_25_the_strong_share_at_its_threshold"),
    Plant("exactly the question threshold is thin", SC,
          "if questions < MIN_QUESTIONS:", "if questions <= MIN_QUESTIONS:",
          T + "test_wi_m3g_25_few_questions_and_a_small_holdout_at_their_thresholds"),
    Plant("exactly the hold-out threshold is thin", SC,
          "if held_out < MIN_HELD_OUT:", "if held_out <= MIN_HELD_OUT:",
          T + "test_wi_m3g_25_few_questions_and_a_small_holdout_at_their_thresholds"),
    Plant("exactly the strong share threshold is thin", SC,
          "elif strong < MIN_STRONG_SHARE:", "elif strong <= MIN_STRONG_SHARE:",
          T + "test_wi_m3g_25_the_strong_share_at_its_threshold"),
    # The forecast.
    Plant("a cell with no target forecast as a question", SC,
          'c["target_count"] >= 1]', 'c["target_count"] >= 0]',
          T + "test_wi_m3g_25_the_forecast_counts_one_question_per_built_cell_with_a_target"),
    Plant("a cell of a kind not built forecast as a question", SC,
          'built = [c for c in planned if c["route_type"] in BUILT_KINDS]',
          "built = planned",
          T + "test_wi_m3g_25_the_forecast_counts_one_question_per_built_cell_with_a_target"),
    # Review C P1-3: a hand-off cell is built.
    Plant("a hand-off cell counted as a kind not built", SC,
          "in BUILT_KINDS]", "in BUILT_ROUTE_TYPES]",
          T + "test_wi_m3g_25_a_handoff_cell_is_a_built_question_with_no_level_and_never_a_kind_not_built"),
    Plant("corroborated counted as Certified", SC,
          'levels = [LEVEL_OF_STRENGTH.get(c["forecast_strength"]) for c in built]',
          'levels = [{**LEVEL_OF_STRENGTH, "corroborated": "certified"}.get(c["forecast_strength"]) for c in built]',
          T + "test_wi_m3g_25_each_level_is_its_share_of_the_forecast_questions"),
    # F-141 step c: the strengths read through benchmark.yaml §1b.
    Plant("a strength read as its own word, not through §1b", SC,
          'levels = [LEVEL_OF_STRENGTH.get(c["forecast_strength"]) for c in built]',
          'levels = [c["forecast_strength"] for c in built]',
          T + "test_wi_m3g_25_f141_a_plan_in_the_levels_forecasts_as_one_in_the_old_words_and_defined_counts_strong"),
    Plant("a defined asset asked to raise its level", SC,
          'STRONG_LEVELS = ("certified", "defined")', 'STRONG_LEVELS = ("certified",)',
          T + "test_wi_m3g_25_f141_a_plan_in_the_levels_forecasts_as_one_in_the_old_words_and_defined_counts_strong"),
    Plant("Inferred counted as strong", SC,
          'strong = forecast_share(cells)["value"]',
          "strong = certified + inferred if total else None",
          T + "test_wi_m3g_25_each_level_is_its_share_of_the_forecast_questions"),
    # scope 1.16 and 1.18: the strong share is readiness's, by target.
    Plant("the check's own strong share, one per cell", SC,
          'strong = forecast_share(cells)["value"]',
          "strong = sum(level in STRONG_LEVELS for level in levels) / questions if questions else None",
          T + "test_wi_m3g_25_the_strong_share_is_readiness_s_one_forecast_share_by_target"),
    Plant("a level's share counting cells, not their targets", SC,
          'sum(c["target_count"] for c, cell_level in zip(built, levels) if cell_level == level)',
          "sum(1 for c, cell_level in zip(built, levels) if cell_level == level)",
          T + "test_wi_m3g_25_the_strong_share_is_readiness_s_one_forecast_share_by_target"),
    # The reasons.
    Plant("the reasons out of the closed list's order", SC,
          "for code in REASONS if code in reasons]", "for code in reversed(REASONS) if code in reasons]",
          T + "test_wi_m3g_25_reasons_come_in_the_closed_lists_order"),
    Plant("no strong keys reported as a low share", SC,
          "elif strong == 0:", "elif strong < 0:",
          T + "test_wi_m3g_25_reasons_come_in_the_closed_lists_order"),
    Plant("cells of a kind not built never reported", SC,
          "        if not_built:\n", "        if False:\n",
          T + "test_wi_m3g_25_reasons_come_in_the_closed_lists_order"),
    Plant("an unread asset never counted", SC,
          "    if unread:\n", "    if False:\n",
          T + "test_wi_m3g_26_an_unread_asset_counts_under_assets_unread"),
    # Not plannable and unknown.
    Plant("a refusal made plannable", SC,
          "    if refusal in NOT_PLANNABLE:\n", "    if False:\n",
          T + "test_wi_m3g_25_a_refused_scope_is_not_plannable_with_its_code"),
    Plant("no plan made adequate", SC,
          '        forecast = unknown\n        reasons["forecast_unknown"] = (None, [])\n',
          "        forecast = unknown\n",
          T + "test_wi_m3g_25_no_plan_is_thin_with_forecast_unknown_never_adequate"),
    Plant("no built question read as a 0 share", SC,
          "if total else (lambda level: None)", "if total else (lambda level: 0.0)",
          T + "test_wi_m3g_25_a_plan_with_no_built_question_has_unknown_shares_not_zero"),
    # The actions.
    Plant("widening the scope never asked", SC,
          'widen = [_action("widen_scope", "question_set_author")]', "widen = []",
          T + "test_wi_m3g_25_too_few_questions_asks_to_widen_the_scope_and_every_action_is_closed"),
    Plant("a defined table still asked for a measure definition", SC,
          "if not _defined(semantics.get(ref)):", "if True:",
          T + "test_wi_m3g_25_a_defined_table_and_an_uncertified_view_get_what_raises_their_level"),
    Plant("COUNT(*) taken as a measure definition", SC,
          "any(m.name != COUNT_STAR for m in sem.measures)", "bool(sem.measures)",
          T + "test_wi_m3g_25_a_table_with_no_measure_definition_gets_add_measure_definition_naming_it"),
    Plant("an uncertified metric view never asked to be certified", SC,
          '            out.append(_action("certify_metric_view", "curator", ref, questions=raised(ref, "certified"),\n'
          '                               raises_to="certified"))\n', "            pass\n",
          T + "test_wi_m3g_25_a_defined_table_and_an_uncertified_view_get_what_raises_their_level"),
    Plant("request access addressed to the platform admin", SC,
          '_action("request_access", "source_owner", a["ref"], _grant(a["ref"], app_id=app_id))',
          '_action("request_access", "platform_admin", a["ref"], _grant(a["ref"], app_id=app_id))',
          T + "test_wi_m3g_26_an_unread_asset_counts_under_assets_unread"),
    Plant("request access without its GRANT text", SC,
          '_action("request_access", "source_owner", a["ref"], _grant(a["ref"], app_id=app_id))',
          '_action("request_access", "source_owner", a["ref"], None)',
          T + "test_wi_m3g_26_an_unread_asset_counts_under_assets_unread"),
    # Review C P1-2: what the resolver couldn't expand.
    Plant("a pick the resolver couldn't expand never counted", SC,
          'for e in resolution.get("excluded") or []:', "for e in []:",
          T + "test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready"),
    Plant("an asset the user left out counted as unread", SC,
          'if e["reason"] in UNREAD_EXCLUSIONS:', "if True:",
          T + "test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready"),
    Plant("a domain whose tags can't be read never counted", SC,
          '"no_metadata_access", "tags_unreadable", "no_visible_tagged_assets")',
          '"no_metadata_access", "no_visible_tagged_assets")',
          T + "test_wi_m3g_25_a_domain_with_no_visible_tagged_asset_still_asks_for_access"),
    Plant("scope 1.20: a domain with no visible tagged asset never counted", SC,
          '"no_metadata_access", "tags_unreadable", "no_visible_tagged_assets")',
          '"no_metadata_access", "tags_unreadable")',
          T + "test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready"),
    Plant("an unreadable domain addressed to the source owner", SC,
          'owner = "platform_admin" if e["kind"] == "domain" else "source_owner"', 'owner = "source_owner"',
          T + "test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready"),
    Plant("an unreadable schema without its catalog's GRANT text", SC,
          '{"catalog": 1, "schema": 2}', '{"catalog": 1}',
          T + "test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready"),
    # Lane M24b (the human's CS-1 option A and CS-2 option (a)): curated SQL as an action.
    Plant("add_curated_sql never produced", SC,
          'if kind in ("metric_view", "table", "view") and ref not in curated_reads:', "if False:",
          T + "test_wi_m3g_25_add_curated_sql_names_its_owner_role_and_the_asset_ref_and_no_asset_text"),
    Plant("add_curated_sql asked for an asset a curated statement already reads", SC,
          "and ref not in curated_reads:", ":",
          T + "test_wi_m3g_25_an_asset_a_curated_statement_already_reads_gets_no_add_curated_sql"),
    Plant("add_curated_sql addressed to the curator", SC,
          '_action("add_curated_sql", "agent_author"', '_action("add_curated_sql", "curator"',
          T + "test_wi_m3g_25_add_curated_sql_names_its_owner_role_and_the_asset_ref_and_no_asset_text"),
    Plant("a statement the parser can't place read as covering every asset", SC,
          "continue\n    return read", "return set(assets_all := ['main.demo.orders'])\n    return read",
          T + "test_wi_m3g_25_a_curated_statement_the_parser_cant_place_is_never_read_as_covering_the_asset"),
    Plant("add_comment produced beside add_curated_sql", SC,
          'out.append(_action("add_curated_sql", "agent_author", ref, questions=raised(ref, "defined"),',
          'out.append(_action("add_comment", "curator", ref, raises_to="defined")); '
          'out.append(_action("add_curated_sql", "agent_author", ref, questions=raised(ref, "defined"),',
          T + "test_wi_m3g_25_add_comment_is_never_produced_whatever_the_reason"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
