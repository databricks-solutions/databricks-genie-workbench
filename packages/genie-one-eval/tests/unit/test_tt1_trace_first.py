"""TT-1 ("primary path should be trace table always"; observation 1.32): when an observation's
trace join is joined, the trace's tool calls establish genie_one_tool_calls (source trace); a matching audit call
corroborates one (one entry, never two), an audit call no span shows is kept (source audit, audit_only); and the list
is never null. With the trace off, pending or not evaluable, 1.9's audit + gateway path stands unchanged. One rule,
unified_trace.tool_call_source, decides who establishes; tracing.build.tool_calls_state reads it. Synthetic data only
(tests/fixtures/unified_trace, the WI-M3-26 rig)."""

from datetime import UTC, datetime

from genie_one_eval.contracts.observation import ToolCall, TraceRecord
from genie_one_eval.scorers.right_tool import tools_verdict
from genie_one_eval.tracing import unified_trace as ut
from genie_one_eval.tracing.build import tool_calls_state
from genie_one_eval.tracing.gateway_join import TOOL_CALLS_INGESTING
from genie_one_eval.tracing.unified_trace import TRACE_AUDIT_DISAGREE, FakeUnifiedTrace, fill_trace

from .test_wi_m3_26_unified_trace import _audit_ask, _obs, _one, _reader, _rows


def test_tt1_a_joined_trace_establishes_the_calls_while_the_audit_is_pending():
    out = _one(_reader())  # genie_one_tool_calls None going in: the gateway join is pending
    assert out.trace.join_status == "joined"
    assert out.genie_one_tool_calls is not None  # never null once the trace is joined
    traced = sorted(c.tool for c in out.trace.tool_calls)
    assert sorted(c.tool for c in out.genie_one_tool_calls) == traced
    assert all(c.source == "trace" and c.trace is True for c in out.genie_one_tool_calls)
    assert [c.order for c in out.genie_one_tool_calls] == sorted(c.order for c in out.genie_one_tool_calls)
    assert all(c.established and c.agrees_with_audit is None for c in out.trace.tool_calls)
    assert ut.tool_call_source(out) == "trace"
    assert tool_calls_state(out) == "observed"


def test_tt1_the_engines_own_ask_is_not_a_trace_call_so_its_audit_row_is_kept_once():
    """Observation 1.33 (review of lane L3): genie_ask is the engine's own call to the Genie One MCP server, so the trace
    doesn't establish it. Its audit row stays one entry, the audit's; the turn's own tool span is the trace's."""
    out = _one(_reader(), obs=_obs(genie_one_tool_calls=[_audit_ask(status="error")]))
    asks = [c for c in out.genie_one_tool_calls if c.tool == "genie_ask"]
    assert len(asks) == 1 and asks[0].source == "audit"
    assert out.trace.disagreements.audit_only == 1
    assert TRACE_AUDIT_DISAGREE in out.path_reasons
    assert not [c for c in out.trace.tool_calls if c.tool == "genie_ask"]
    others = [c for c in out.trace.tool_calls if c.tool != "genie_ask"]
    assert others and all(c.established and c.agrees_with_audit is False for c in others)


def test_tt1_an_audit_call_no_span_shows_is_kept_as_the_audits():
    rows = [r for r in _rows() if r.get("tool_name") != "genie_ask"]
    out = _one(_reader(rows), obs=_obs(genie_one_tool_calls=[_audit_ask(status="ok")]))
    [ask] = [c for c in out.genie_one_tool_calls if c.tool == "genie_ask"]
    assert ask.source == "audit" and ask.trace is None
    assert out.trace.disagreements.audit_only == 1
    assert TRACE_AUDIT_DISAGREE in out.path_reasons


def test_tt1_a_pending_or_refused_trace_leaves_the_audit_path_as_it_was():
    audit = [_audit_ask(status="ok")]
    pending = fill_trace([_obs(genie_one_tool_calls=audit)], _reader([]), eval_identity="eval-sp",
                         now=datetime(2026, 12, 6, 10, 5, tzinfo=UTC))[0]
    assert pending.trace.join_status == "pending"
    assert pending.genie_one_tool_calls == audit and ut.tool_call_source(pending) == "audit"
    refused = fill_trace([_obs()], FakeUnifiedTrace(denied=True), eval_identity="eval-sp")[0]
    assert refused.genie_one_tool_calls is None and ut.tool_call_source(refused) is None
    assert tool_calls_state(refused) == "unknown"


def test_tt1_the_fallbacks_open_reads_dont_make_a_joined_traces_calls_partial():
    out = _one(_reader(), obs=_obs(path_reasons=[TOOL_CALLS_INGESTING]))
    assert TOOL_CALLS_INGESTING in out.path_reasons
    assert tool_calls_state(out) == "observed"
    truncated = out.model_copy(update={"trace": out.trace.model_copy(update={"payload_truncated": True})})
    assert tool_calls_state(truncated) == "partial"  # the trace's own truncation is what makes it partial


def test_tt1_without_a_trace_the_rule_is_the_audits_and_its_reasons_still_count():
    calls = [ToolCall(service="genie-one-mcp", tool="genie_ask", latency_ms=None, status="ok", source="audit")]
    obs = _obs(genie_one_tool_calls=calls, path_reasons=[TOOL_CALLS_INGESTING])
    assert ut.tool_call_source(obs) == "audit"
    assert tool_calls_state(obs) == "partial"
    off = obs.model_copy(update={"trace": TraceRecord(join_status="not_evaluable", reason="trace_turn_not_in_table")})
    assert ut.tool_call_source(off) == "audit"


def test_tt1_right_tool_reads_the_trace_established_calls():
    out = _one(_reader())
    expected = [type("T", (), {"name": c.tool, "kind": "tool"})() for c in out.genie_one_tool_calls]
    assert tools_verdict(expected, out.genie_one_tool_calls)[0] == "pass"  # every trace call counts as called
    servers = [type("T", (), {"name": "nothing_known", "kind": "mcp"})()]
    assert tools_verdict(servers, out.genie_one_tool_calls)[1] == "tool_not_called"  # a null service is no server
