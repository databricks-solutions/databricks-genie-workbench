"""Planted faults in Genie One's own tool calls, run by path (see plantkit). Each breaks one
row of lanes/contracts/requirements-f101.md (R-01, R-02, upstream text), one AC, or one finding of review r1
(R1 to R5), and the named test must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

GJ = "src/genie_one_eval/tracing/gateway_join.py"
PATH = "src/genie_one_eval/map/path.py"
T = "tests/unit/test_wi_m3_08_tool_calls.py::"
S = "tests/unit/test_wi_m3_08_sdk_logging.py::"

PLANTS = [
    # Nothing while pending
    Plant("tool calls shown while the join is pending", GJ,
          '        if gateway.join_status == "pending":\n            return None, []',
          '        if False:\n            return None, []', T + "test_wi_m3_08_pending_join_shows_no_tool_calls_then_fills_in"),
    # AC-05 and R-01 error
    Plant("usage refused read as no calls", GJ,
          "        if self.rows_reason or (gateway.join_status == \"not_evaluable\" and gateway.reason == usage_denied):",
          "        if False:", T + "test_wi_m3_08_usage_unreadable_records_no_tool_calls_and_the_reason"),
    Plant("audit refused read as no calls", GJ, "        if self.audit_reason:\n            return None, [self.audit_reason]",
          "        if False:\n            return None, [self.audit_reason]",
          T + "test_wi_m3_08_audit_refused_records_no_calls_and_the_reason"),
    Plant("a failed read drops an earlier grade's calls", GJ,
          "            return obs.genie_one_tool_calls, [TOOL_CALLS_UNREAD]",
          "            return None, [TOOL_CALLS_UNREAD]", T + "test_wi_m3_08_tool_read_failure_keeps_earlier_calls"),
    # R-01 / R-02 partial
    Plant("an incomplete gateway row not marked unread", GJ,
          "        reasons = [TOOL_CALLS_UNREAD] if self.rows_incomplete else []", "        reasons = []",
          T + "test_wi_m3_08_incomplete_rows_are_never_tool_calls"),
    Plant("an incomplete audit row kept", GJ,
          '            if _blank_any(row, ("event_time", "mcp_server_name", "tool_name")) or t is None:',
          "            if t is None:", T + "test_wi_m3_08_incomplete_rows_are_never_tool_calls"),
    # Exact or nothing
    Plant("a gateway row attributed on its own", GJ,
          "        if candidates:\n            reasons.append(TOOL_CALLS_INGESTING)",
          "        if candidates:\n            calls += candidates", T + "test_wi_m3_08_a_gateway_row_alone_is_never_attributed"),
    Plant("a gateway row attributed on its own (overlapping runs)", GJ,
          "        if candidates:\n            reasons.append(TOOL_CALLS_INGESTING)",
          "        if candidates:\n            calls += candidates",
          T + "test_wi_m3_08_overlapping_runs_of_one_principal_never_both_claim_a_row"),
    Plant("another requester's row lends its values", GJ, 'row["requester"].strip().casefold() == identity', "True",
          T + "test_wi_m3_08_foreign_or_out_of_ask_rows_are_not_attributed"),
    Plant("our own MCP calls lend their values", GJ, 'and row["service_name"] != SERVICE_NAME', "and True",
          T + "test_wi_m3_08_foreign_or_out_of_ask_rows_are_not_attributed"),
    Plant("an audit row without the run marker kept", GJ,
          "if conv != obs.conversation_id or not _carries(row, tail):", "if conv != obs.conversation_id:",
          T + "test_wi_m3_08_overlapping_runs_of_one_principal_never_both_claim_a_row"),
    # The ask's own interval
    Plant("no recorded end read as the ask's start", GJ, "    end = obs.completed_at or obs.error_at",
          "    end = obs.completed_at or obs.asked_at", T + "test_wi_m3_08_the_ask_interval_comes_from_its_recorded_end"),
    Plant("error_at ignored", GJ, "    end = obs.completed_at or obs.error_at", "    end = obs.completed_at",
          T + "test_wi_m3_08_the_ask_interval_comes_from_its_recorded_end"),
    Plant("an audit row outside the ask kept", GJ, "            if not self._inside(t, interval):",
          "            if False:", T + "test_wi_m3_08_the_ask_interval_comes_from_its_recorded_end"),
    # R-02 duplicate
    Plant("a call seen in both sources not merged", GJ, "            match = _take(call, candidates)",
          "            match = None", T + "test_wi_m3_08_audit_rows_add_calls_and_dedupe_against_gateway"),
    Plant("dedupe not one to one", GJ, "    pool.remove(best)\n", "",
          T + "test_wi_m3_08_audit_rows_add_calls_and_dedupe_against_gateway"),
    # upstream text, and review r1 N1
    Plant("names not allow-listed", GJ,
          "    return value if isinstance(value, str) and pattern.fullmatch(value) else UNRECOGNISED",
          "    return value if isinstance(value, str) else UNRECOGNISED",
          T + "test_wi_m3_08_entries_hold_only_allow_listed_fields_and_values"),
    Plant("N1: match, not fullmatch (a trailing newline passes)", GJ,
          "    return value if isinstance(value, str) and pattern.fullmatch(value) else UNRECOGNISED",
          "    return value if isinstance(value, str) and pattern.match(value) else UNRECOGNISED",
          T + "test_wi_m3_08_entries_hold_only_allow_listed_fields_and_values"),
    Plant("an audit status stored as written", GJ, 'status=_AUDIT_STATUS.get(status, "unknown")',
          "status=_AUDIT_STATUS.get(status, status)", T + "test_wi_m3_08_entries_hold_only_allow_listed_fields_and_values"),
    # Through the real SDK
    Plant("R1: the read doesn't withhold the SDK's diagnostics", GJ, "        diagnostics.install()\n", "",
          S + "test_wi_m3_08_tool_reads_leak_nothing_through_the_real_sdk"),
    Plant("a gateway row logged", GJ, "        for row in self.rows or []:\n",
          "        for row in self.rows or []:\n            log.debug(\"tool row %s\", row)\n",
          S + "test_wi_m3_08_tool_reads_leak_nothing_through_the_real_sdk"),
    Plant("an audit row printed", GJ, "        for row in self.audit:\n", "        for row in self.audit:\n            print(row)\n",
          S + "test_wi_m3_08_tool_reads_leak_nothing_through_the_real_sdk"),
    # The exact projection
    Plant("R5: an unlisted, non-blacklisted column selected (request_headers)", GJ,
          "\"request_params['status'] AS status \"", "\"request_params['status'] AS status, request_headers \"",
          T + "test_wi_m3_08_reads_select_only_allow_listed_columns"),
    Plant("an extra column selected", GJ, '"SELECT event_time, requester, service_name, status_code',
          '"SELECT event_time, url, requester, service_name, status_code',
          T + "test_wi_m3_08_reads_select_only_allow_listed_columns"),
    Plant("a column's expression changed under its alias", GJ, '"SELECT event_time, user_agent, ',
          '"SELECT event_time, request_params[\'user_agent\'] AS user_agent, ',
          T + "test_wi_m3_08_reads_select_only_allow_listed_columns"),
    Plant("a scorer reads the tool calls", "src/genie_one_eval/report/scorecard.py",
          "from __future__ import annotations\n", "from __future__ import annotations\n\n_TOOLS = \"genie_one_tool_calls\"\n",
          T + "test_wi_m3_08_no_score_reads_tool_calls"),
    # The path
    Plant("tool calls labelled otherwise", PATH, 'TOOL_CALL_LABEL = "observed"', 'TOOL_CALL_LABEL = "tool"',
          T + "test_wi_m3_08_gateway_rows_become_tool_calls_and_observed_events_in_time_order"),
    Plant("R4: tool calls placed after the lineage, not merged by time", PATH,
          "    events += sorted((e for e in ordered if e[3] is not None), key=lambda e: e[3]) + [e for e in ordered if e[3] is None]",
          "    events += ordered", T + "test_wi_m3_08_tool_calls_merge_with_lineage_events_by_time"),
    Plant("R4 (the lead's plant): citations and the answer appended after the merge", PATH,
          "    events += sorted((e for e in ordered if e[3] is not None), key=lambda e: e[3]) + [e for e in ordered if e[3] is None]",
          "    events += sorted((e for e in ordered if e[3] is not None and e[0] in ('sql_table', 'tool_call')),"
          " key=lambda e: e[3]) + [e for e in ordered if e[3] is None]"
          " + [e for e in later if e[0] in ('citation', 'answer')]",
          T + "test_wi_m3_08_every_timed_event_is_in_time_order"),
    Plant("R4: a tie puts the tool call first", PATH, "    ordered = tables + later\n", "    ordered = later + tables\n",
          T + "test_wi_m3_08_tool_calls_merge_with_lineage_events_by_time"),
    Plant("timed calls not in time order", PATH,
          "    events += sorted((e for e in ordered if e[3] is not None), key=lambda e: e[3])",
          "    events += list((e for e in ordered if e[3] is not None))",
          T + "test_wi_m3_08_untimed_tool_call_sits_after_the_last_timed_event"),
    Plant("an untimed call at the very end", PATH, "        events[last + 1:last + 1] = untimed",
          "        events += untimed", T + "test_wi_m3_08_untimed_tool_call_sits_after_the_last_timed_event"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
