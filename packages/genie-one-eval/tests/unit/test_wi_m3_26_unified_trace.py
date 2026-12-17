"""The unified trace table as the primary source for an ask's turn, tool calls, SQL attempts and
hand-offs (observation 1.30, tracing/unified_trace.py). Fixtures: tests/fixtures/unified_trace/ (synthetic, F-006 rules).

Exact or nothing: the join is on the conversation ID (and, within a turn, the trace ID). The requester is corroboration
only. The trace wins for detail of an audit-established call and records any disagreement. Observation 1.32
 amends 1.9: a joined trace establishes genie_one_tool_calls (test_tt1_trace_first.py). Nothing from a span's prompt,
response, result, SQL text or hand-off question or agent is stored."""

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from genie_one_eval.contracts.observation import (
    Handoff,
    Observation,
    QueryItem,
    ToolCall,
    TraceRecord,
)
from genie_one_eval.scorers.right_tool import tools_verdict
from genie_one_eval.store.sql import SqlError, SqlResult
from genie_one_eval.tracing import unified_trace as ut
from genie_one_eval.tracing.unified_trace import (
    TABLE_REASON,
    TRACE_AUDIT_DISAGREE,
    TRACE_PAYLOAD_TRUNCATED,
    TRACE_SPAN_UNRECOGNISED,
    TRACE_TOOL_CALL_TRACE_ONLY,
    TRACE_TURN_AMBIGUOUS,
    FakeUnifiedTrace,
    UnifiedTrace,
    fill_trace,
)

FIXTURE = Path(__file__).resolve().parent.parent / "fixtures" / "unified_trace" / "ask_mcp_turn.json"
CONV = "00000000000000000000000000000071"
RESP = "00000000000000000000000000000072"
ASKED = datetime(2026, 12, 6, 10, 0, 0, tzinfo=UTC)
SQL_TEXT = "select origin, destination from demo_catalog.demo_commercial_gold.t100_segment"
TABLE = "synthetic_catalog.synthetic_schema.unified_trace"


def _fixture() -> dict:
    return json.loads(FIXTURE.read_text())


def _rows(spans: list[dict] | None = None) -> list[dict]:
    """The rows as the reader's SELECT returns them: the gateway's conversation ID the statement extracts from the
    arguments (get_json_object); these fixture spans carry no result, so none is extracted from one."""
    out = []
    for s in (_fixture()["spans"] if spans is None else spans):
        row = {**s}
        try:
            args = json.loads(s.get("arguments") or "null")
        except ValueError:
            args = None
        conv = args.get("conversation_id") if isinstance(args, dict) else None
        row["gateway_args_conversation"] = conv if isinstance(conv, str) else None
        row["gateway_result_conversation"] = None
        out.append(row)
    return out


class _Executor:
    """A SQL executor over fixture rows: the statement's columns are the aliases the reader selects."""

    def __init__(self, rows: list[dict], *, incomplete: str | None = None, error: Exception | None = None):
        self.rows, self.incomplete, self.error = rows, incomplete, error
        self.statements: list[tuple[str, list]] = []

    def execute(self, sql, params=()):
        self.statements.append((sql, list(params)))
        if self.error is not None:
            raise self.error
        keys = list(dict.fromkeys(k for r in self.rows for k in r))
        return SqlResult(columns=[{"name": k} for k in keys],
                         rows=[[r.get(k) for k in keys] for r in self.rows], incomplete=self.incomplete)


def _reader(rows: list[dict] | None = None, **kw) -> UnifiedTrace:
    return UnifiedTrace(_Executor(_rows() if rows is None else rows, **kw), TABLE)


def _obs(**kw) -> Observation:
    base = {
        "run_id": "run-1", "question_id": "q-1", "repeat": 1, "identity": "eval-sp", "conversation_id": CONV,
        "response_id": RESP, "status": "completed", "asked_at": ASKED,
        "completed_at": datetime(2026, 12, 6, 10, 0, 3, tzinfo=UTC), "polls": 3,
        "query_items": [QueryItem(item_id="item-1", sql=SQL_TEXT, source="mcp")],
        "handoff": Handoff(status="matched", agent_id="000000000000000000000000000000a5",
                           agent_conversation_id="00000000000000000000000000000051",
                           question_as_handed_off="Net revenue for 2026-Q3"),
    }
    base.update(kw)
    return Observation(**base)


def _one(reader, obs=None, identity="eval-sp") -> Observation:
    # the clock is pinned inside the delivery grace, so an absent turn reads pending, not "not in the table" (deterministic)
    return fill_trace([obs or _obs()], reader, eval_identity=identity, now=ASKED + timedelta(minutes=5))[0]


# --- off, and the table's refusals -------------------------------------------------------------


def test_wi_m3_26_off_when_no_reader_and_clears_a_stale_trace():
    plain = _obs()
    assert fill_trace([plain], None, eval_identity="eval-sp")[0].trace is None
    stale = _obs(trace=TraceRecord(join_status="joined"), path_reasons=["trace_audit_disagree", "lineage_unread"])
    off = fill_trace([stale], None, eval_identity="eval-sp")[0]
    assert off.trace is None
    assert off.path_reasons == ["lineage_unread"]  # only the trace's own reasons go


def test_wi_m3_26_refused_read_is_not_evaluable_with_its_grant_reason():
    out = fill_trace([_obs()], FakeUnifiedTrace(denied=True), eval_identity="eval-sp")[0]
    assert out.trace.join_status == "not_evaluable"
    assert out.trace.reason == "no_access:app_sp.trace_table.select" == TABLE_REASON
    assert TABLE_REASON in out.path_reasons
    assert out.status == "completed"  # nothing else on the observation changed


def test_wi_m3_26_a_failed_read_keeps_what_an_earlier_grade_found():
    earlier = _one(_reader())
    again = fill_trace([earlier], FakeUnifiedTrace(failing=True), eval_identity="eval-sp")[0]
    assert again == earlier


def test_wi_m3_26_an_executor_refusal_is_not_evaluable_and_a_timeout_is_unread():
    denied = _reader(error=SqlError("warehouse refused the caller", access_denied=True))
    assert _one(denied).trace.reason == TABLE_REASON
    timeout = _reader(error=SqlError("warehouse timed out"))
    kept = _obs(trace=TraceRecord(join_status="joined"))
    assert fill_trace([kept], timeout, eval_identity="eval-sp")[0].trace.join_status == "joined"


def test_wi_m3_26_an_incomplete_read_is_never_every_span():
    # A partial read is refused as unread: with no earlier grade's trace, the observation has none yet.
    out = _one(_reader(incomplete="chunks missing"))
    assert out.trace is None and out.path_reasons is None


def test_wi_m3_26_a_bad_table_name_is_refused_when_the_reader_is_built():
    with pytest.raises(ValueError):
        UnifiedTrace(_Executor([]), "not a table name")


# --- the turn record -------------------------------------------------------------------------------


def test_wi_m3_26_turn_record_joins_on_the_conversation_and_the_response_id():
    out = _one(_reader())
    t = out.trace
    assert t.join_status == "joined" and t.reason is None
    assert t.turn.status == "completed"
    assert t.turn.channel == "managed_mcp_server"
    assert t.turn.response_id == RESP and t.turn.response_id_matches is True
    assert t.turn.error_code is None and t.turn.citations == 1
    assert t.turn.duration_ms == 3000
    assert t.turn.requester_corroborates is True
    assert t.payload_truncated is False


def test_wi_m3_26_other_conversations_and_requesters_are_ignored():
    out = _one(_reader())
    # The decoy turn never joins. The engine's own gateway calls (genie_ask, genie_poll_response) are not Genie One's tool
    # calls (observation 1.33): what's left is the turn's own tool span, genie_get_query_result.
    assert [c.tool for c in out.trace.tool_calls] == ["genie_get_query_result"]
    assert out.trace.turn.response_id == RESP


def test_wi_m3_26_the_requester_corroborates_and_never_keys():
    other_identity = _one(_reader(), identity="someone-else-app")
    assert other_identity.trace.join_status == "joined"  # the same join: the requester isn't the key
    assert other_identity.trace.turn.requester_corroborates is False
    unknown = _one(_reader(), identity="")
    assert unknown.trace.turn.requester_corroborates is None


def test_wi_m3_26_no_root_yet_is_pending_never_no_tool_calls():
    """Observation 1.33 (review of lane L3): the engine's own gateway spans with no turn span stay pending, and never
    establish a call."""
    gateway_only = [r for r in _rows() if r["service_name"] == "system.ai.genie_one_mcp"]
    out = _one(_reader(gateway_only))
    assert out.trace.join_status == "pending" and out.trace.reason is None
    assert out.trace.tool_calls == [] and out.trace.turn is None
    assert out.path_reasons is None  # nothing said about a call the table hasn't delivered yet


def test_wi_m3_26_an_absent_turn_is_pending_inside_the_grace_and_not_in_the_table_after_it():
    gateway_only = [r for r in _rows() if r["service_name"] == "system.ai.genie_one_mcp"]
    early = fill_trace([_obs()], _reader(gateway_only), eval_identity="eval-sp", now=ASKED + timedelta(minutes=10))[0]
    assert early.trace.join_status == "pending"
    late = fill_trace([_obs()], _reader(gateway_only), eval_identity="eval-sp", now=ASKED + timedelta(hours=2))[0]
    assert late.trace.join_status == "not_evaluable" and late.trace.reason == "trace_turn_not_in_table"
    assert late.trace.tool_calls == []  # never read as a miss: no calls, and no verdict on any
    assert "trace_turn_not_in_table" in late.path_reasons


def _with_extra_tool_spans(count: int) -> list[dict]:
    rows = _rows()
    return rows + [dict(rows[4], span_id=f"{i:016x}") for i in range(1, count + 1)]  # rows[4]: a turn's tool span


# The fixture's turn has 4 execute_tool spans (two SQL attempts, one hand-off, one tool); every one counts toward the cap.
def test_wi_m3_26_a_turn_under_the_128_tool_span_cap_is_complete():
    out = _one(_reader(_with_extra_tool_spans(123)))  # 4 + 123 = 127 tool spans
    assert out.trace.payload_truncated is False and "trace_payload_truncated" not in (out.path_reasons or [])


def test_wi_m3_26_a_turn_at_the_128_tool_span_cap_is_partial_with_its_reason():
    out = _one(_reader(_with_extra_tool_spans(124)))  # 4 + 124 = 128 tool spans: the cap
    assert out.trace.join_status == "joined" and out.trace.payload_truncated is True
    assert TRACE_PAYLOAD_TRUNCATED in out.path_reasons


def test_wi_m3_26_several_turns_in_one_conversation_are_ambiguous_without_a_response_id():
    rows = _rows()
    second_root = dict(rows[0], trace_id="000000000000000000000000a0000002", span_id="b000000000000011",
                       response_id="00000000000000000000000000000077")
    out = _one(_reader(rows + [second_root]), obs=_obs(response_id=None))
    assert out.trace.join_status == "not_evaluable" and out.trace.reason == TRACE_TURN_AMBIGUOUS
    assert TRACE_TURN_AMBIGUOUS in out.path_reasons


def test_wi_m3_26_a_response_id_picks_its_own_turn():
    rows = _rows()
    second_root = dict(rows[0], trace_id="000000000000000000000000a0000002", span_id="b000000000000011",
                       response_id="00000000000000000000000000000077", genie_status="incomplete")
    out = _one(_reader(rows + [second_root]))
    assert out.trace.join_status == "joined" and out.trace.turn.status == "completed"  # the root that matches
    assert out.trace.turn.response_id_matches is True


# --- tool calls, SQL attempts, hand-offs -----------------------------------------------------------


def test_wi_m3_26_the_engines_own_gateway_calls_are_not_the_turns_tool_calls():
    """Observation 1.33 (review of lane L3): the gateway spans of the engine's own asks (GENIE_ONE_TOOLS) are the engine's
    calls to the Genie One MCP server, so the turn's calls are its own tool spans only."""
    calls = _one(_reader()).trace.tool_calls
    assert [(c.tool, c.kind) for c in calls] == [("genie_get_query_result", "tool")]
    assert [c.order for c in calls] == [1]
    assert calls[0].service is None  # a turn span doesn't name its server
    # observation 1.32: a joined trace establishes its calls; agreement is unknown while the audit is unread
    assert calls[0].established is True and calls[0].agrees_with_audit is None


def test_wi_m3_26_a_gateway_403_without_the_conversation_key_is_not_attributed():
    out = _one(_reader())
    assert all(c.status != "error" for c in out.trace.tool_calls)  # the 403 span carries no conversation key


def test_wi_m3_26_sql_attempts_keep_failed_ones_with_status_and_order():
    attempts = _one(_reader()).trace.sql_attempts
    assert [(a.order, a.status) for a in attempts] == [(1, "error"), (2, "ok")]
    assert attempts[0].query_item_id is None  # the failed attempt's SQL isn't the answer's query item
    assert attempts[1].query_item_id == "item-1"  # the same SQL, whitespace and case folded
    assert attempts[1].duration_ms == 900


def test_wi_m3_26_hand_off_spans_are_facts_that_match_the_observation():
    handoffs = _one(_reader()).trace.handoffs
    assert len(handoffs) == 1
    assert handoffs[0].status == "ok" and handoffs[0].agent_matches is True
    assert handoffs[0].question_matches is True and handoffs[0].duration_ms == 500


def test_wi_m3_26_a_missing_hand_off_span_is_no_claim_either_way():
    rows = [r for r in _rows() if r.get("tool_name") != "ask_genie_space"]
    out = _one(_reader(rows))
    assert out.trace.handoffs == []  # recorded as absent; the hand-off read still decides the hand-off itself


def test_wi_m3_26_an_unrecognised_span_is_refused_with_its_reason():
    rows = _rows() + [dict(_rows()[0], span_id="b0000000000000ff", parent_span_id="b000000000000001",
                           _is_root=False, name="invoke_agent Something", tool_name=None, arguments=None)]
    out = _one(_reader(rows))
    assert out.trace.join_status == "joined" and len(out.trace.tool_calls) == 1  # the rest stands (the turn's own span)
    assert TRACE_SPAN_UNRECOGNISED in out.path_reasons


def test_wi_m3_26_a_truncated_payload_is_partial_with_its_reason():
    rows = _rows()
    rows[0] = dict(rows[0], payload_truncated="true")
    out = _one(_reader(rows))
    assert out.trace.join_status == "joined" and out.trace.payload_truncated is True
    assert TRACE_PAYLOAD_TRUNCATED in out.path_reasons


def test_wi_m3_26_a_turn_with_gateway_spans_but_two_turns_gives_no_gateway_calls():
    rows = _rows()
    second_root = dict(rows[0], trace_id="000000000000000000000000a0000002", span_id="b000000000000011",
                       response_id="00000000000000000000000000000077")
    out = _one(_reader(rows + [second_root]))
    assert out.trace.turn is not None  # the matching turn is known
    # the turn's own tool span is still its. The engine's own gateway calls never count, so no two-turn ambiguity arises
    # from them (only another tool's gateway span could: observation 1.33)
    assert [c.tool for c in out.trace.tool_calls] == ["genie_get_query_result"]
    assert TRACE_TURN_AMBIGUOUS not in (out.path_reasons or [])


# --- the audit and the trace ----------------------------------------------------------------------


def _audit_ask(status="error", at=datetime(2026, 12, 6, 10, 0, 0, 500000, tzinfo=UTC)):
    return ToolCall(service="genie-one-mcp", tool="genie_ask", latency_ms=None, status=status, at=at, source="audit")


def test_wi_m3_26_an_audit_call_for_the_engines_own_ask_stays_the_audits():
    """Observation 1.33: the trace doesn't establish the engine's own genie_ask (not a Genie One tool call), so the audit's
    row stays the audit's, counted as an audit-only disagreement."""
    out = _one(_reader(), obs=_obs(genie_one_tool_calls=[_audit_ask(status="error")]))
    [call] = [c for c in out.genie_one_tool_calls if c.tool == "genie_ask"]
    assert call.source == "audit"
    t = out.trace
    assert t.disagreements.audit_only == 1
    assert TRACE_AUDIT_DISAGREE in out.path_reasons
    assert not [c for c in t.tool_calls if c.tool == "genie_ask"]


def test_wi_m3_26_a_call_the_audit_doesnt_show_is_established_by_the_trace_and_recorded():
    """Observation 1.32 amends 1.9: a joined trace establishes its calls, so a call the audit doesn't show enters
    genie_one_tool_calls (source trace) and right_tool reads it; the disagreement is still counted and reasoned."""
    out = _one(_reader(), obs=_obs(genie_one_tool_calls=[_audit_ask(status="ok")]))
    assert {c.tool: c.source for c in out.genie_one_tool_calls} == {"genie_ask": "audit",
                                                                    "genie_get_query_result": "trace"}
    not_in_audit = [c for c in out.trace.tool_calls if c.agrees_with_audit is False]
    assert {c.tool for c in not_in_audit} == {"genie_get_query_result"}
    assert all(c.established for c in out.trace.tool_calls)
    assert out.trace.disagreements.trace_only == 1
    assert TRACE_TOOL_CALL_TRACE_ONLY in out.path_reasons
    expected = [type("T", (), {"name": "genie_ask", "kind": "tool"})()]
    assert tools_verdict(expected, out.genie_one_tool_calls)[1] == "tool_not_expected"  # the trace's calls count


def test_wi_m3_26_an_audit_call_the_trace_doesnt_see_is_a_recorded_disagreement():
    rows = [r for r in _rows() if r.get("tool_name") != "genie_ask"]
    out = _one(_reader(rows), obs=_obs(genie_one_tool_calls=[_audit_ask(status="ok")]))
    assert out.trace.disagreements.audit_only == 1
    assert TRACE_AUDIT_DISAGREE in out.path_reasons
    assert out.genie_one_tool_calls[0].trace is None  # the audit's own entry stands, untouched


def test_wi_m3_26_while_the_audit_is_unread_the_trace_calls_are_shown_with_no_verdict_on_agreement():
    out = _one(_reader())  # genie_one_tool_calls None: the gateway join is pending or unread
    # observation 1.32: the joined trace's calls stand alone, the list never null
    assert out.genie_one_tool_calls is not None and all(c.source == "trace" for c in out.genie_one_tool_calls)
    assert all(c.agrees_with_audit is None for c in out.trace.tool_calls)
    assert out.trace.disagreements.trace_only == 0
    assert TRACE_TOOL_CALL_TRACE_ONLY not in (out.path_reasons or [])


# --- guards -------------------------------------------------------------------------------------


def test_wi_m3_26_nothing_from_a_span_text_is_stored_or_emitted():
    out = _one(_reader(), obs=_obs(genie_one_tool_calls=[_audit_ask(status="ok")]))
    stored = out.trace.model_dump_json() + json.dumps([c.model_dump(mode="json") for c in out.genie_one_tool_calls])
    for text in ("Which origin had", "A different synthetic", "A gateway call with no", "Net revenue for 2026-Q3",
                 "000000000000000000000000000000a5", "demo_catalog", "SELECT", "select origin", "synthetic-citation",
                 "synthetic-statement", "synthetic-message", "eval-sp", "someone-else"):
        assert text not in stored, text


def test_wi_m3_26_the_read_selects_allow_listed_columns_and_attributes_only():
    ex = _Executor(_rows())
    UnifiedTrace(ex, TABLE).spans([CONV], since=ASKED)
    sql = ex.statements[0][0]
    keys = {key for _, key in ut.ATTRIBUTES}
    for forbidden in ("mlflow.spanOutputs", "mlflow.spanInputs", "events", "links", "resource", "output"):
        assert forbidden not in sql, forbidden
    # the gateway result is read only inside get_json_object (the ID extraction), never selected as a column
    assert sql.count("gen_ai.tool.call.result") == sql.count('get_json_object(attributes:["gen_ai.tool.call.result"]')
    read_keys = set(re.findall(r'attributes:\["([^"]+)"\]', sql))  # the sandbox-confirmed form, one key per read
    # the gateway's result is read only as the input of the ID extraction (get_json_object)
    assert read_keys <= keys | {"gen_ai.conversation.id", "gen_ai.tool.call.result"}, read_keys - keys
    assert "time >= :since" in sql and "IN (:c0)" in sql  # the conversation filter is in the statement, not after it


def test_wi_m3_26_the_gateway_spans_are_narrowed_in_the_statement_and_checked_in_python():
    ex = _Executor(_rows())
    UnifiedTrace(ex, TABLE).spans([CONV], since=ASKED)
    sql, params = ex.statements[0]
    # The gateway's ID is extracted and compared exactly (was an instr substring test)
    assert 'get_json_object(attributes:["gen_ai.tool.call.arguments"]::STRING, \'$.conversation_id\') IN (:c0)' in sql
    assert 'attributes:["gen_ai.conversation.id"]::STRING IN (:c0)' in sql  # the turn side keys on the conversation
    assert ("c0", CONV) in [(p.name, p.value) for p in params]
    assert ("gateway", ut.GATEWAY_SERVICE) in [(p.name, p.value) for p in params]


def test_wi_m3_26_a_view_with_the_same_columns_reads_the_same_way():
    # G1E_TRACE_TABLE may name a filtered view: the statement names columns only, never *, so a view
    # that keeps them works unchanged, and only the object's name differs.
    table_ex, view_ex = _Executor(_rows()), _Executor(_rows())
    UnifiedTrace(table_ex, TABLE).spans([CONV], since=ASKED)
    UnifiedTrace(view_ex, "synthetic_catalog.synthetic_schema.g1e_turns").spans([CONV], since=ASKED)
    table_sql, view_sql = table_ex.statements[0][0], view_ex.statements[0][0]
    assert "*" not in table_sql and "*" not in view_sql
    assert "`synthetic_catalog`.`synthetic_schema`.`unified_trace`" in table_sql
    assert "`synthetic_catalog`.`synthetic_schema`.`g1e_turns`" in view_sql
    assert table_sql.replace("unified_trace", "OBJECT") == view_sql.replace("g1e_turns", "OBJECT")


def test_wi_m3_26_the_read_passes_the_read_only_guard():
    from genie_one_eval import sqlcheck

    ex = _Executor(_rows())
    UnifiedTrace(ex, TABLE).spans([CONV], since=ASKED)
    assert sqlcheck.is_read_only(ex.statements[0][0])


def test_wi_m3_26_the_join_is_exact_on_the_conversation_id(monkeypatch):
    seen = []

    class Recorder(FakeUnifiedTrace):
        def spans(self, conversation_ids, *, since):
            seen.append(sorted(conversation_ids))
            return super().spans(conversation_ids, since=since)

    fill_trace([_obs(), _obs(conversation_id="00000000000000000000000000000055")], Recorder([]), eval_identity="eval-sp")
    assert seen == [["00000000000000000000000000000055", CONV]]


def test_wi_m3_26_observation_1_30_round_trips_with_the_trace_record():
    out = _one(_reader(), obs=_obs(genie_one_tool_calls=[_audit_ask(status="ok")]))
    again = Observation.from_json(out.to_json())
    assert again == out
    assert again.trace.turn.source == "trace"
    assert {c.source for c in again.trace.tool_calls} == {"trace"}  # every entry names its source
    assert all(s.source == "trace" for s in again.trace.sql_attempts + again.trace.handoffs)


def test_wi_m3_26_an_observation_with_no_conversation_is_not_evaluable_and_says_why():
    out = _one(_reader(), obs=_obs(conversation_id=None))
    assert out.trace.join_status == "not_evaluable" and out.trace.reason == ut.NO_CONVERSATION
