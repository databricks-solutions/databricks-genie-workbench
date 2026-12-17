"""F-079 1.6b's planted faults (benchmark 1.18: a hand-off cell's question, where it came from, its routing item's
checks, and the job's identity and guard): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_05_handoff_question.py::"
AQ = "src/genie_one_eval/generate/agent_questions.py"
ROUTE = "src/genie_one_eval/generate/route.py"
GEN = "src/genie_one_eval/jobs/generate_entry.py"
QC = "src/genie_one_eval/generate/qualify_checks.py"
QF = "src/genie_one_eval/generate/qualify.py"
REP = "src/genie_one_eval/generate/ported/repair.py"
JOB_ASKS = T + "test_the_job_asks_a_handoff_cell_as_the_asking_group_with_the_agents_own_question"

PLANTS = [
    # The question: the agent's own first, samples before benchmarks, one usable line each.
    Plant("benchmark questions read before samples", AQ,
          '    return [*_usable(config.get("sample_questions"), "agent_sample"),\n'
          '            *_usable(benchmarks.get("questions"), "agent_benchmark")]',
          '    return [*_usable(benchmarks.get("questions"), "agent_benchmark"),\n'
          '            *_usable(config.get("sample_questions"), "agent_sample")]',
          T + "test_the_agents_first_sample_question_is_asked_and_no_model_is_called"),
    Plant("a multi-line question asked", AQ,
          ' and "\\n" not in question\n                and "\\r" not in question', "",
          T + "test_a_sample_that_isnt_one_usable_question_is_passed_over"),
    Plant("an over-long question asked", AQ,
          " and len(question) <= MAX_QUESTION", "",
          T + "test_a_sample_that_isnt_one_usable_question_is_passed_over"),
    Plant("a question ID off its shape kept", AQ,
          "        if (QUESTION_ID.fullmatch(question_id.strip()) and normalize(question)",
          "        if (normalize(question)",
          T + "test_wi_m3g_05_a_question_id_off_the_allowed_shape_is_passed_over"),
    Plant("a read error's message kept as the fallback", AQ,
          'fallback = f"read_error:{error_class(exc)}"', 'fallback = f"read_error:{exc}"',
          T + "test_a_space_the_app_service_principal_cant_read_falls_back_with_the_errors_class"),
    Plant("no title read as the evaluation identity", AQ,
          "    if text is None:\n        try:\n            text = _text(read_text(agent_id))",
          "    if False:\n        try:\n            text = _text(read_text(agent_id))",
          T + "test_a_space_the_app_service_principal_cant_read_falls_back_with_the_errors_class",
          expect="no_agent_text"),
    Plant("a written reply asked unparsed", AQ,
          "        return _question(raw)\n", "        return str(raw)\n",
          T + "test_an_agent_with_no_question_gets_one_model_written_question"),
    # The route: the source and fallback are checked before the ask.
    Plant("a model-written source with no fallback asked", ROUTE,
          '(fallback is not None) != (source == "model_written") or ', "",
          T + "test_a_source_off_the_contract_is_refused_before_any_ask"),
    # The job: the hand-off is asked as the run's asking group, only when no run asking as it is going.
    Plant("a hand-off asked with no asking group", GEN,
          "            raise NoEvalIdentity() from None\n",
          '            return AskingGroup(group_name="app", group_id="0", source="default")\n',
          T + "test_no_asking_group_excludes_handoff_cells_before_any_read_or_ask"),
    Plant("the agent asked as a group other than the run's", GEN,
          "        return GroupAgentAsker(run_id=run.params.generate_run_id, group=group, ctx=ctx, jobs=jobs,",
          '        return GroupAgentAsker(run_id=run.params.generate_run_id, group=AskingGroup("app", "0", "default"), '
          "ctx=ctx, jobs=jobs,",
          JOB_ASKS),
    Plant("the guard skipped", GEN,
          "            self._alone(run, group)\n", "",
          T + "test_a_running_run_asking_as_the_group_stops_the_ask"),
    Plant("a run past the guard window counted", GEN,
          "since=self.now() - timedelta(seconds=GUARD_WINDOW_S)", "since=self.now() - timedelta(days=3650)",
          T + "test_a_run_of_another_group_or_past_the_guard_window_doesnt"),
    Plant("runs that can't be read taken as none running", GEN,
          "the store's SQL or SDK errors\n            raise RunsUnread() from None",
          "the store's SQL or SDK errors\n            others = []",
          T + "test_runs_that_cant_be_read_stop_the_ask"),
    Plant("a model-written question kept as real", GEN,
          'origin, source = ("generated", None) if asked.source == "model_written" else ("real", asked.source_ref)',
          'origin, source = ("real", asked.source_ref)',
          T + "test_a_model_written_handoff_question_is_asked_and_kept_generated"),
    # Qualify: a routing item's agent SQL is never run, no model check is made, and it's never repaired.
    Plant("a routing item's checks run as a keyed item's", QC,
          '        elif c.key_strength == "routing":', "        elif False:",
          T + "test_a_routing_item_runs_non_empty_row_cap_duplicate_and_leaks_context_only"),
    Plant("a routing item sent to the model checks", QF,
          '        if c.key_strength == "routing" and c.key is not None:', "        if False:",
          T + "test_a_routing_item_runs_non_empty_row_cap_duplicate_and_leaks_context_only"),
    Plant("a routing item's held checks not held", REP,
          ', ("not_run", "routing_item"))', ")",
          "tests/unit/test_wi_m3g_08_gate_repair.py::test_wi_m3g_08_gate_holds_is_an_allow_list_with_no_default"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
