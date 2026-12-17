"""F-134's planted faults (mlflow_conventions 1.16 generate_trace). The call records: a partial or
zero sum for an unknown count, a failed call recorded answered, a call recorded outside a cell, a cell shared across
threads or left set after its block, a phase's calls made under no cell or the wrong one. The traces (PL-SHR-04): a
tag key off the contract, a key value or an excluded item's question in a span, an unknown count written as 0,
another cell's calls, a trace in an experiment that isn't the active one, a failure uncounted or logged with its
text, traces when the store wrote nothing, the count kept out of the summary, a carried item's unstored rebuild left
untraced (1.20 one_per). The reader: a row's trace by the reading version, a later version's duplicate
rebuild or later trace taken for it, an unchecked item_id in the filter, another job's traces. Run by path (see
plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_27_call_records.py::"
TT = "tests/unit/test_wi_m3g_27_traces.py::"
TR = "src/genie_one_eval/tracing/generate.py"
EXP = "src/genie_one_eval/tracing/experiment.py"
AI = "src/genie_one_eval/scorers/ai.py"
GEN = "src/genie_one_eval/jobs/generate_entry.py"
QUAL = "src/genie_one_eval/generate/qualify.py"

PLANTS = [
    # the record
    Plant("an attempt without usage summed as if it had none", AI,
          "usage = {k: sum(u[k] for u in call.usages) for k in TOKEN_KEYS} if whole else None\n",
          "usage = {k: sum(u[k] for u in call.usages if u) for k in TOKEN_KEYS} if any(call.usages) else None\n",
          T + "test_wi_m3g_27_a_retried_call_sums_its_tokens_only_when_every_attempt_had_them"),
    Plant("an unknown count recorded as 0", AI,
          "for u in call.usages) for k in TOKEN_KEYS} if whole else None\n",
          "for u in call.usages) for k in TOKEN_KEYS} if whole else {k: 0 for k in TOKEN_KEYS}\n",
          T + "test_wi_m3g_27_a_retried_call_sums_its_tokens_only_when_every_attempt_had_them"),
    Plant("a call that never answered recorded answered", AI,
          "        except Exception as exc:  # every attempt failed, or anything else: a code, never the text\n"
          "            self.calls.close(call)\n",
          "        except Exception as exc:  # every attempt failed, or anything else: a code, never the text\n"
          "            self.calls.close(call, answered=True)\n",
          T + "test_wi_m3g_27_a_call_that_never_answered_is_recorded_failed"),
    Plant("a failed call left unrecorded", AI,
          "        except Exception as exc:  # every attempt failed, or anything else: a code, never the text\n"
          "            self.calls.close(call)\n",
          "        except Exception as exc:  # every attempt failed, or anything else: a code, never the text\n",
          T + "test_wi_m3g_27_a_call_that_never_answered_is_recorded_failed"),
    Plant("a call outside a cell opened anyway", AI,
          "        if self.subject is None:\n            return None\n        call =",
          "        call =", T + "test_wi_m3g_27_no_call_is_recorded_outside_a_cell"),
    Plant("a judge call left unrecorded", AI,
          "        self.calls.close(call, answered=True)\n        return judge_verdict(",
          "        return judge_verdict(",
          T + "test_wi_m3g_27_a_quality_judge_call_is_recorded_with_its_tokens_unknown"),
    Plant("retries not counted against the record", AI,
          "            call.attempts += 1\n", "            call.attempts = 1\n",
          T + "test_wi_m3g_27_a_retried_call_sums_its_tokens_only_when_every_attempt_had_them"),
    # the cell
    Plant("the cell shared across threads", AI,
          "class _ThreadCall(threading.local):\n", "class _ThreadCall:\n",
          T + "test_wi_m3g_27_the_cell_is_the_threads_own"),
    Plant("the cell left set after its block", AI,
          "        finally:\n            self._local.subject = before\n",
          "        finally:\n            pass\n",
          T + "test_wi_m3g_27_the_cell_is_the_threads_own"),
    # the phases
    Plant("route's writers called under no cell", GEN,
          "            with run.calls.about(cell.cell_id):\n                if cell.route_type == AGENT_ROUTE_TYPE:",
          "            if True:\n                if cell.route_type == AGENT_ROUTE_TYPE:",
          T + "test_wi_m3g_27_routes_writers_are_called_under_the_cell_being_routed"),
    Plant("phrase called under no cell", GEN,
          "                        with run.calls.about(cell.cell_id):\n                            if outcome.route.kind == \"cross_asset\":\n",
          "                        if True:\n                            if outcome.route.kind == \"cross_asset\":\n",
          T + "test_wi_m3g_27_phrase_and_qualify_calls_are_made_under_the_candidates_cell"),
    Plant("qualify's calls made under no cell", GEN,
          "                       about=lambda cand: run.calls.about(cand.cell_id),\n", "",
          T + "test_wi_m3g_27_phrase_and_qualify_calls_are_made_under_the_candidates_cell"),
    Plant("qualify's calls all made under the first candidate's cell", GEN,
          "about=lambda cand: run.calls.about(cand.cell_id),",
          "about=lambda cand: run.calls.about(run.candidates[0].cell_id),",
          T + "test_wi_m3g_27_phrase_and_qualify_calls_are_made_under_the_candidates_cell"),
    Plant("the round trip called outside about", QUAL,
          "        with about(c):\n            by_id[\"round_trip\"] = _round_trip(c, metadata=metadata, execute=execute, "
          "phraser_model=phraser_model,\n                                              completer=round_trip, "
          "phraser_prompt=phraser_prompt)\n",
          "        by_id[\"round_trip\"] = _round_trip(c, metadata=metadata, execute=execute, "
          "phraser_model=phraser_model,\n                                          completer=round_trip, "
          "phraser_prompt=phraser_prompt)\n        with about(c):\n",
          T + "test_wi_m3g_27_phrase_and_qualify_calls_are_made_under_the_candidates_cell"),
    # the traces
    Plant("a tag key off the contract", TR,
          "        Key.QUALIFICATION: state,\n", "        Key.QUALIFICATION: state,\n        Key.PROMPT: \"\",\n",
          TT + "test_wi_m3g_27_a_kept_items_trace_follows_generate_trace"),
    Plant("a key value in the route_sql span", TR,
          'outputs={"row_count": c.key.row_count, "rows_hash": c.key.rows_hash}',
          'outputs={"row_count": c.key.row_count, "rows_hash": c.key.rows_hash, "sample": c.key.rows_sample}',
          TT + "test_wi_m3g_27_no_key_value_sql_or_sample_lands_in_a_trace"),
    Plant("an excluded item's question in its root span", TR,
          '"question": q.candidate.question if state in KEPT else None}', '"question": q.candidate.question}',
          TT + "test_wi_m3g_27_an_excluded_items_question_lands_nowhere"),
    Plant("an excluded item's first reason left off its tags", TR,
          '    if state == "excluded":\n        tags[Key.FIRST_REASON]', '    if False:\n        tags[Key.FIRST_REASON]',
          TT + "test_wi_m3g_27_an_excluded_items_question_lands_nowhere"),
    Plant("unknown tokens written as 0", TR,
          "    if r.usage is not None:  # 1.15 token_usage: unknown sets none, never 0\n"
          "        out[conventions.TOKEN_USAGE_ATTRIBUTE] = r.usage\n",
          "    out[conventions.TOKEN_USAGE_ATTRIBUTE] = r.usage or {k: 0 for k in conventions.TOKEN_KEYS}\n",
          TT + "test_wi_m3g_27_a_kept_items_trace_follows_generate_trace"),
    Plant("another cell's calls in the item's trace", TR,
          "by_cell.get(q.candidate.cell_id, ())", "records",
          TT + "test_wi_m3g_27_a_kept_items_trace_follows_generate_trace"),
    Plant("a call span ended at build time", TR,
          ', end_time_ns=r.ended_ns)', ')',
          TT + "test_wi_m3g_27_a_kept_items_trace_follows_generate_trace"),
    Plant("traces built in an experiment that isn't the active one", TR,
          "    if not experiment.is_active(experiment_id):\n", "    if not experiment_id:\n",
          TT + "test_wi_m3g_27_an_experiment_that_isnt_the_active_one_gets_no_trace"),
    Plant("any experiment taken as the active one", EXP,
          'os.environ.get("MLFLOW_EXPERIMENT_ID") == experiment_id', "True",
          TT + "test_wi_m3g_27_an_experiment_that_isnt_the_active_one_gets_no_trace"),
    Plant("a carried item's unstored rebuild left untraced", TR,
          "    for q in qualified:\n        try:\n",
          "    for q in qualified:\n        if q.qualification.reasons[:1] == [\"duplicate:duplicate_of\"]:\n"
          "            continue\n        try:\n",
          TT + "test_wi_m3g_27_a_carried_items_excluded_rebuild_has_its_trace"),
    Plant("the job traces only what its version stored", GEN,
          "benchmark_version=run.stored.version, qualified=qualified,",
          "benchmark_version=run.stored.version, qualified=[\n"
          "                                      q for q in qualified if q.qualification.reasons[:1] != [\"duplicate:duplicate_of\"]],",
          TT + "test_wi_m3g_27_a_second_version_traces_what_its_run_built_not_its_carried_rows"),
    # the reader
    Plant("a stored row's trace looked up by the reading version", TR,
          "and (v := _version(t)) is not None and v <= benchmark_version]",
          "and (v := _version(t)) is not None and v == benchmark_version]",
          TT + "test_wi_m3g_27_a_carried_row_finds_the_trace_of_the_run_that_built_it"),
    Plant("a later version's duplicate rebuild taken as the row's trace", TR,
          "built = [(v, t) for t in found if t.info.tags.get(conventions.FIRST_REASON) != DUPLICATE\n             and",
          "built = [(v, t) for t in found if True\n             and",
          TT + "test_wi_m3g_27_a_carried_row_finds_the_trace_of_the_run_that_built_it"),
    Plant("a later version's trace read for an earlier row", TR,
          "and (v := _version(t)) is not None and v <= benchmark_version]",
          "and (v := _version(t)) is not None]",
          TT + "test_wi_m3g_27_a_carried_row_finds_the_trace_of_the_run_that_built_it"),
    Plant("an item_id put in the filter unchecked", TR,
          "    if not FILTER_VALUE.fullmatch(item_id):\n        return None\n", "",
          TT + "test_wi_m3g_27_an_item_never_traced_or_a_refused_id_finds_no_trace"),
    Plant("the reader searches another job's traces", TR,
          "f\"tag.`{conventions.JOB}` = '{conventions.GENERATE_JOB}' AND \"",
          "f\"tag.`{conventions.JOB}` != 'evaluate' AND \"",
          TT + "test_wi_m3g_27_the_reader_searches_the_contracts_form"),
    Plant("a failed trace not counted", TR,
          "            unwritten += 1\n", "",
          TT + "test_wi_m3g_27_a_trace_that_fails_is_counted_and_logged_by_class_only"),
    Plant("a failed trace logged with its text", TR,
          'log.warning("generate trace unwritten: run %s: %s", generate_run_id, type(exc))',
          'log.warning("generate trace unwritten: run %s: %s", generate_run_id, exc)',
          TT + "test_wi_m3g_27_a_trace_that_fails_is_counted_and_logged_by_class_only"),
    # the job
    Plant("traces built when the store wrote nothing", GEN,
          "    if run.stored is not None:\n        run.traces_unwritten = _trace(run)\n",
          "    run.traces_unwritten = _trace(run)\n",
          TT + "test_wi_m3g_27_a_store_step_that_wrote_nothing_traces_nothing"),
    Plant("the unwritten count kept out of the summary", GEN,
          '{"traces_unwritten": run.traces_unwritten} if run.traces_unwritten else {}', "{}",
          TT + "test_wi_m3g_27_the_job_traces_each_stored_item_in_the_scopes_experiment"),
    Plant("traces given another experiment than the run's", GEN,
          "trace_items(experiment_id=run.experiment_id,", "trace_items(experiment_id=None,",
          TT + "test_wi_m3g_27_the_job_traces_each_stored_item_in_the_scopes_experiment"),
    # review B P3-3: the step runs on a thread, so a raise is caught there and every item counted unwritten
    Plant("a trace step that raises counted as written", GEN,
          "            result.append(len(qualified))\n", "            result.append(0)\n",
          TT + "test_wi_m3g_27_a_trace_step_that_raises_never_changes_the_run"),
    Plant("the status waits for a hung trace step", GEN, "    worker.join(TRACE_BOUND_S)\n", "    worker.join()\n",
          TT + "test_wi_m3g_27_a_trace_step_that_hangs_never_holds_the_status_write"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
