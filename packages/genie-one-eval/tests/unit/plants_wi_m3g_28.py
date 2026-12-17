"""F-135's planted faults (mlflow_conventions 1.15 gateway_tags and token_usage, uc 1.24): a tag
dropped, a value off the contract's lists sent, the header built from something other than request_tags, a scope
never set; an unknown count written as 0 or as a partial sum, tokens lost on their way to cost_json, the span or the
report, a cost attribute set. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_28_gateway_tags.py::"
TK = "tests/unit/test_wi_m3g_28_tokens.py::"
COST = "src/genie_one_eval/report/cost.py"
MD = "src/genie_one_eval/report/markdown.py"
DRAFT = "src/genie_one_eval/tracing/draft.py"
REC = "src/genie_one_eval/recommend/__init__.py"
ZERO = '{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}'
AI = "src/genie_one_eval/scorers/ai.py"
PIPE = "src/genie_one_eval/pipeline.py"
GEN = "src/genie_one_eval/jobs/generate_entry.py"

PLANTS = [
    Plant("every call tagged purpose judge", AI,
          '"purpose": PURPOSE_OF_KIND.get(kind),', '"purpose": PURPOSE_OF_KIND.get(GRADER_CALL_KIND),',
          T + "test_wi_m3g_28_the_drafter_tags_evaluate_draft_and_its_prompt"),
    Plant("every call tagged job evaluate", AI,
          '"job": "generate" if kind.startswith("generate_") else "evaluate"', '"job": "evaluate"',
          T + "test_wi_m3g_28_each_generate_completer_tags_job_scope_purpose_and_prompt"),
    Plant("any scope text sent", AI,
          'SCOPE_KEY.fullmatch(str(tags["scope"])) is not None', "True",
          T + "test_wi_m3g_28_a_scope_that_isnt_a_scope_key_is_refused_before_sending"),
    Plant("a kind with no purpose sent", AI,
          'and tags.get("purpose") in GATEWAY_PURPOSES ', "",
          T + "test_wi_m3g_28_a_kind_with_no_purpose_is_refused"),
    Plant("the header built from its own application and component", AI,
          "rc.extra_headers, llm_route.request_tags(COMPONENT, run_id=run_id), kind=kind",
          'rc.extra_headers, {"application": "genie-workbench", "component": COMPONENT, "run_id": run_id}, kind=kind',
          T + "test_wi_m3g_28_the_header_starts_from_request_tags_output"),
    Plant("the judge's scope fixed at build", AI,
          "run_id=run_id, scope=self.scope, kind=self.kind)", "run_id=run_id, scope=None, kind=self.kind)",
          T + "test_wi_m3g_28_a_scope_set_after_the_build_is_the_one_sent"),
    Plant("the judge's kind ignored (the quality judge tagged as an evaluate judge)", AI,
          "run_id=run_id, scope=self.scope, kind=self.kind)", "run_id=run_id, scope=self.scope)",
          T + "test_wi_m3g_28_a_judge_is_built_with_the_tags_and_a_fresh_token"),
    Plant("the pipeline never tags its judge and drafter with the run's scope", PIPE,
          "            _tag_scope(services, run)\n", "",
          T + "test_wi_m3g_28_each_later_phase_tags_the_judge_and_drafter_with_the_runs_scope_key"),
    Plant("generate's completers built with no scope", GEN,
          "run_id=params.generate_run_id, sleep=sleep, scope=scope)", "run_id=params.generate_run_id, sleep=sleep)",
          T + "test_wi_m3g_28_generate_builds_every_completer_and_its_judge_with_the_scope_key"),
    # Tokens.
    Plant("no usage block recorded as 0", AI,
          "usage or TOKENS_UNKNOWN}", "usage or " + ZERO + "}",
          TK + "test_wi_m3g_28_no_usable_usage_block_is_unknown_never_0"),
    Plant("an unknown call dropped from a purpose's sum (a partial sum shown)", COST,
          "            out[purpose] = TOKENS_UNKNOWN\n", "            out[purpose] = have if have != TOKENS_UNKNOWN else value\n",
          TK + "test_wi_m3g_28_cost_json_sums_tokens_by_purpose_and_unknown_absorbs"),
    Plant("an attempt with no response leaves its purpose known", AI,
          "            calls.used(kind, None)\n            last = exc\n", "            last = exc\n",
          TK + "test_wi_m3g_28_an_attempt_with_no_response_makes_the_purpose_unknown"),
    Plant("a judge's call records no tokens", AI,
          "        self.calls.used(self.kind, None)  # make_judge", "        pass  # make_judge",
          TK + "test_wi_m3g_28_a_judges_tokens_are_always_unknown"),
    Plant("a stored cost with malformed tokens read as the contract's shape", COST,
          'if "tokens" in cost and not _tokens_shaped(cost["tokens"]):', "if False:",
          TK + "test_wi_m3g_28_a_stored_cost_with_malformed_tokens_isnt_the_contracts_shape"),
    Plant("a phase's tokens never reach cost_json", PIPE,
          "calls, window, tokens=tokens)", "calls, window)",
          TK + "test_wi_m3g_28_each_phase_and_publish_add_the_runs_tokens"),
    Plant("publish's tokens never reach cost_json", PIPE,
          "other_runs=s.store.eval_sp_runs, tokens=tokens)", "other_runs=s.store.eval_sp_runs)",
          TK + "test_wi_m3g_28_each_phase_and_publish_add_the_runs_tokens"),
    Plant("review B P1-3: the draft span takes the last attempt's usage", AI,
          "        self.usages.append(usage)\n", "        self.usages[:] = [usage]\n",
          TK + "test_wi_m3g_28_a_draft_whose_earlier_attempt_had_no_response_has_no_span_usage"),
    Plant("review B P1-3: an attempt's usage left out of the draft's sum", AI,
          "        return {k: sum(u[k] for u in self.usages) for k in TOKEN_KEYS}\n",
          "        return dict(self.usages[-1])\n",
          TK + "test_wi_m3g_28_a_drafts_span_usage_sums_every_attempt"),
    Plant("an unknown draft call's span says 0", DRAFT,
          "attributes={conventions.TOKEN_USAGE_ATTRIBUTE: usage} if usage else {},",
          "attributes={conventions.TOKEN_USAGE_ATTRIBUTE: usage or " + ZERO + "},",
          TK + "test_wi_m3g_28_unknown_usage_sets_no_attribute_never_0"),
    Plant("recommend never passes the drafter's usage to its trace", REC,
          "usage=drafter.usage)", "usage=None)",
          TK + "test_wi_m3g_28_recommend_passes_the_drafters_usage_to_its_trace"),
    Plant("the report leaves tokens out", MD,
          "             _tokens_line(cost),\n", "",
          TK + "test_wi_m3g_28_the_report_shows_tokens_by_purpose_beside_the_counts"),
    Plant("a cost attribute set on the draft span", DRAFT,
          "attributes={conventions.TOKEN_USAGE_ATTRIBUTE: usage} if usage else {},",
          'attributes={conventions.TOKEN_USAGE_ATTRIBUTE: usage, "mlflow.llm.cost": {}} if usage else {},',
          TK + "test_wi_m3g_28_no_cost_attribute_is_set_anywhere"),
    # review B P3-5: an unmapped call kind is refused by name, never recorded under its raw name
    Plant("an unmapped kind recorded under its raw name", AI,
          "    purpose = PURPOSE_OF_KIND.get(kind)\n", "    purpose = PURPOSE_OF_KIND.get(kind, kind)\n",
          TK + "test_wi_m3g_28_an_unmapped_kind_is_refused_and_never_its_raw_name_as_a_purpose"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
