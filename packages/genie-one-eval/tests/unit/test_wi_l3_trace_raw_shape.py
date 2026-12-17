"""The unified trace join on the trace table's real row shape (tracing/unified_trace.py).

The fixture tests/fixtures/unified_trace/raw_table_mcp_and_turn.json holds sanitized rows in the table's own shape: the
flag _is_root and the nanosecond times as the warehouse returns them (text), the status as a struct, attributes as the
VARIANT's JSON. The rows are projected to the reader's aliases here the way its SELECT does (attributes:["key"]::STRING,
and get_json_object for the conversation IDs the gateway spans carry), so the reader's own join runs on the real shape.

Facts behind them (sandbox, read-only): a gateway genie_ask names its conversation only in its result's
structuredContent; poll and get name it in their arguments; a turn's _is_root is '1' or '0'. The turn side keeps the
exact-or-nothing rule (the conversation ID, the response ID narrows it); the requester is corroboration only.
"""

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

from genie_one_eval.app_settings import TRACE_VIEW_TEMPLATE
from genie_one_eval.contracts.observation import Handoff, Observation, QueryItem
from genie_one_eval.store.sql import SqlResult
from genie_one_eval.tracing import unified_trace as ut
from genie_one_eval.tracing.unified_trace import UnifiedTrace, fill_trace, tool_call_source

FIXTURE = Path(__file__).resolve().parent.parent / "fixtures" / "unified_trace" / "raw_table_mcp_and_turn.json"
TABLE = "synthetic_catalog.synthetic_schema.unified_trace"
FIX = json.loads(FIXTURE.read_text())
TURN_CONV, TURN_RESP = FIX["turn"]["conversation_id"], FIX["turn"]["response_id"]
MCP_CONV, MCP_RESP = FIX["mcp"]["conversation_id"], FIX["mcp"]["response_id"]
OTHER_CONV = FIX["other"]["conversation_id"]
ASKED = datetime(2026, 12, 6, 10, 0, 0, tzinfo=UTC)
IDENTITY = "synthetic-group"
GATEWAY = "system.ai.genie_one_mcp"


def _span(span_id: str) -> dict:
    return next(s for s in FIX["spans"] if s["span_id"] == span_id)


def _variant_text(value):
    """attributes:["key"]::STRING: a string as it is, a number or boolean as its text, an object or array as JSON."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(value)


def _json_path(text, path):
    """get_json_object(text, '$.a.b') on the JSON text: the string at the path, else None."""
    try:
        node = json.loads(text) if isinstance(text, str) else None
    except ValueError:
        return None
    for key in path:
        node = node.get(key) if isinstance(node, dict) else None
    return node if isinstance(node, str) else None


def _alias_row(span: dict) -> dict:
    """One raw row as the reader's SELECT returns it: the table's columns, the allow-listed attributes as text, and the
    two gateway conversation IDs get_json_object extracts (never the result text itself)."""
    attrs = span.get("attributes") or {}
    row = {
        "service_name": span["service_name"], "trace_id": span["trace_id"], "span_id": span["span_id"],
        "parent_span_id": span["parent_span_id"], "_is_root": span["_is_root"], "name": span["name"],
        "kind": span["kind"], "status_code": span["status"]["code"],
        "start_time_unix_nano": span["start_time_unix_nano"], "end_time_unix_nano": span["end_time_unix_nano"],
    }
    for alias, key in ut.ATTRIBUTES:
        row[alias] = _variant_text(attrs.get(key))
    row["gateway_args_conversation"] = _json_path(attrs.get("gen_ai.tool.call.arguments"), ("conversation_id",))
    row["gateway_result_conversation"] = _json_path(attrs.get("gen_ai.tool.call.result"),
                                                    ("structuredContent", "conversation_id"))
    return row


class _Warehouse:
    """A SQL executor over the fixture's rows, returned as the statement's columns (the filters are the join's)."""

    def __init__(self, spans: list[dict]):
        self.rows = [_alias_row(s) for s in spans]
        self.statements: list[str] = []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        keys = list(self.rows[0].keys()) if self.rows else []
        return SqlResult(columns=[{"name": k} for k in keys], rows=[[r[k] for k in keys] for r in self.rows])


def _reader() -> UnifiedTrace:
    return UnifiedTrace(_Warehouse(FIX["spans"]), TABLE)


def _obs(conversation_id: str, response_id: str | None, **kw) -> Observation:
    base = {
        "run_id": "run-l3", "question_id": "q-l3", "repeat": 1, "identity": IDENTITY,
        "conversation_id": conversation_id, "response_id": response_id, "status": "completed", "asked_at": ASKED,
        "completed_at": ASKED + timedelta(seconds=5), "polls": 1,
    }
    return Observation(**{**base, **kw})


def test_l3_the_flag_is_read_as_the_text_the_table_holds():
    """_is_root arrives as '0' or '1' text: a child is not a root (bool('0') is true)."""
    child = ut._span(_alias_row(_span("b000000000000602")))
    root = ut._span(_alias_row(_span("b000000000000601")))
    assert child is not None and child.is_root is False
    assert root is not None and root.is_root is True


def test_l3_genie_ask_names_its_conversation_by_the_result_it_returned():
    """genie_ask's arguments carry only the question; its structuredContent carries the conversation the engine keeps."""
    span = ut._span(_alias_row(_span("b000000000000612")))
    assert span is not None and span.is_server
    assert span.gateway_conversation_id == MCP_CONV


def test_l3_poll_names_its_conversation_in_its_arguments():
    span = ut._span(_alias_row(_span("b000000000000613")))
    assert span is not None and span.gateway_conversation_id == MCP_CONV


def test_l3_a_conversation_quoted_in_a_question_is_not_the_span_of_that_conversation():
    """A genie_ask whose question quotes another conversation's ID, and whose result names a different one."""
    span = ut._span(_alias_row(_span("b000000000000615")))
    assert span is not None and span.gateway_conversation_id == OTHER_CONV
    assert span.gateway_conversation_id != MCP_CONV


def test_l3_the_engines_own_gateway_spans_never_join_or_establish_calls():
    """Observation 1.33 (review of lane L3): genie_ask, genie_poll_response and genie_get_query_result are the engine's
    own calls to the Genie One MCP server, not tools Genie One called. With no turn span the join stays pending inside
    the grace, and no trace call is established."""
    out = fill_trace([_obs(MCP_CONV, MCP_RESP)], _reader(), eval_identity=IDENTITY,
                     now=ASKED + timedelta(minutes=5))[0]
    assert out.trace is not None
    assert out.trace.join_status == "pending"
    assert out.trace.turn is None
    assert out.trace.tool_calls == []
    assert tool_call_source(out) != "trace"


def test_l3_after_the_grace_the_engines_own_spans_leave_the_turn_not_in_the_table():
    out = fill_trace([_obs(MCP_CONV, MCP_RESP)], _reader(), eval_identity=IDENTITY,
                     now=ASKED + timedelta(hours=2))[0]
    assert out.trace.join_status == "not_evaluable"
    assert out.trace.reason == "trace_turn_not_in_table"
    assert out.trace.tool_calls == []
    assert tool_call_source(out) != "trace"


def _extra_gateway_span(span_id: str, tool: str, args: dict, requester: str = "synthetic-group") -> dict:
    """A gateway SERVER span in the table's shape, as the fixture's genie_ask, with another tool and arguments."""
    row = json.loads(json.dumps(_span("b000000000000612")))
    row.update(span_id=span_id, trace_id="0" * 29 + span_id[-3:], name=f"execute_tool {tool}")
    row["attributes"].update({"gen_ai.tool.name": tool, "gen_ai.tool.call.arguments": json.dumps(args),
                              "gen_ai.tool.call.result": "{\"content\": [], \"isError\": false}",
                              "enduser.id": requester})
    return row


def test_l3_a_gateway_span_of_another_tool_is_a_call_the_turn_made_and_the_engines_own_are_not():
    """A gateway span whose tool isn't one of GENIE_ONE_TOOLS and whose requester isn't the evaluation identity is a call
    the turn made; a span of an engine tool naming the same conversation is not."""
    other = _extra_gateway_span("b000000000000617", "secedgar_company_search", {"conversation_id": TURN_CONV})
    engine_poll = _extra_gateway_span("b000000000000618", "genie_poll_response", {"conversation_id": TURN_CONV})
    mine = _extra_gateway_span("b000000000000619", "secedgar_company_search", {"conversation_id": TURN_CONV},
                               requester="someone-else")
    reader = UnifiedTrace(_Warehouse(FIX["spans"] + [other, engine_poll, mine]), TABLE)
    out = fill_trace([_obs(TURN_CONV, TURN_RESP, handoff=None)], reader, eval_identity="someone-else",
                     now=ASKED + timedelta(minutes=5))[0]
    assert out.trace.join_status == "joined" and out.trace.turn is not None
    gateway_calls = [c.tool for c in out.trace.tool_calls if c.kind == "mcp_server"]
    assert gateway_calls == ["secedgar_company_search"]  # the requester-matched span is excluded, the engine's poll too


def test_l3_one_definition_of_the_gateway_service_name():
    """The view's filter and the join read one constant (app_settings), which is the gateway path's last component."""
    from genie_one_eval import app_settings
    from genie_one_eval.targets.genie_one_mcp import GATEWAY_PATH

    assert app_settings.GATEWAY_SERVICE_NAME == GATEWAY_PATH.rsplit("/", 1)[-1]
    assert ut.GATEWAY_SERVICE == app_settings.GATEWAY_SERVICE_NAME


def test_l3_a_conversation_with_no_span_at_all_stays_pending_not_joined():
    """Nothing in the table for the conversation: pending (never read as no tool calls), within the delivery grace."""
    out = fill_trace([_obs("0" * 30 + "09", None)], _reader(), eval_identity=IDENTITY,
                     now=ASKED + timedelta(minutes=5))[0]
    assert out.trace is not None
    assert out.trace.join_status == "pending"
    assert out.trace.turn is None


def test_l3_the_turn_side_joins_on_the_raw_shape():
    """A Genie One turn: the root by its response ID, the SQL attempts (text arguments, the query matched to its item),
    the hand-off (agent and question from its arguments), and no tool calls (SQL and hand-offs are not tool calls)."""
    obs = _obs(TURN_CONV, TURN_RESP, query_items=[QueryItem(item_id="item-1", sql="SELECT synthetic_value FROM "
                                                                                    "synthetic_table", source="mcp")],
               handoff=Handoff(status="matched", agent_id="00000000000000000000000000000a05",
                               question_as_handed_off="Synthetic question one?"))
    out = fill_trace([obs], _reader(), eval_identity=IDENTITY, now=ASKED + timedelta(minutes=5))[0]
    record = out.trace
    assert record is not None and record.join_status == "joined"
    assert record.turn is not None and record.turn.response_id_matches is True
    assert record.turn.status == "completed"
    assert [a.status for a in record.sql_attempts] == ["error", "ok"]
    assert [a.query_item_id for a in record.sql_attempts] == [None, "item-1"]
    assert len(record.handoffs) == 1
    assert record.handoffs[0].agent_matches is True
    assert record.handoffs[0].question_matches is True
    assert record.tool_calls == []


def test_l3_the_reader_selects_the_id_out_of_the_result_never_the_result_text():
    """The result text is read only as the input of get_json_object (the ID it names), never as an output column."""
    sql = UnifiedTrace(_Warehouse(FIX["spans"]), TABLE)._sql(1)
    assert "$.structuredContent.conversation_id" in sql
    reads = re.findall(r"gen_ai\.tool\.call\.result", sql)
    inside = re.findall(r"get_json_object\(attributes:\[\"gen_ai\.tool\.call\.result\"\]::STRING, '\$\.structuredContent"
                        r"\.conversation_id'\)", sql)
    assert reads and len(reads) == len(inside), sql  # every read of the result is the input of the ID extraction


def test_l3_the_view_keeps_the_gateway_spans_that_name_an_engine_conversation():
    """The filtered view (the one template both installers and the app use) keeps the turns and, too, the gateway's
    call spans whose arguments or result name one of the engine's conversations."""
    assert "t.service_name IN ('data-rooms', 'Genie One')" in TRACE_VIEW_TEMPLATE
    assert f"'{GATEWAY}'" in TRACE_VIEW_TEMPLATE
    assert "$.conversation_id" in TRACE_VIEW_TEMPLATE
    assert "$.structuredContent.conversation_id" in TRACE_VIEW_TEMPLATE
    assert "observations" in TRACE_VIEW_TEMPLATE
