"""WI-M3-08 (MF2 item 4): Genie One's tool calls on the ask trace (mlflow_conventions 1.29).

- Each tool Genie One called on its own (``genie_one_tool_calls``) is one TOOL span, named for the tool, with
  ``inputs.call.tool_name``, in the observation's order (``seq``) and at its recorded time.
- The tools Genie One can call sit on one CHAT_MODEL span as ``mlflow.chat.tools`` (targets/genie_one_mcp.py
  GENIE_ONE_TOOLS, the source of truth), so MLflow never asks the default model for them.
- Poll and SQL spans are CHAIN steps, never TOOL spans: MLflow's tool-call judges read every TOOL span as a tool.

The reads are MLflow's own (genai/utils/trace_utils.py), the way its built-in tool-call judges read a trace. The
SPK-06 fixtures are the recorded asks; the gateway-join fakes (test_wi_m3_08_tool_calls) make the calls."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from mlflow.genai.utils import trace_utils
from mlflow.genai.utils.trace_utils import extract_available_tools_from_trace, extract_tools_called_from_trace

from genie_one_eval.contracts.observation import ToolCall
from genie_one_eval.targets.genie_one_mcp import GENIE_ONE_TOOLS
from genie_one_eval.tracing.build import in_sync
from genie_one_eval.tracing.gateway_join import TOOL_CALL_OUTSIDE_ASK, TOOL_CALLS_INGESTING, TOOL_CALLS_UNREAD

from .test_wi_m2_23_trace_builder import RUN_ID, built, handoff_obs, local_mlflow, own_attributes, ns, recorded  # noqa: F401
from .test_wi_m3_08_tool_calls import _au, _fill, _gw, _obs, _tables

ASKED = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)  # handoff_obs(): asked 10:00:00, completed 10:00:38
RECORDED_TOOLS = Path(__file__).resolve().parents[1] / "fixtures" / "mcp" / "fail-bogus-poll.json"


def _call(tool: str, seconds: float | None, *, service: str = "system.ai.gmail", status: str = "ok",
          latency: int | None = None, source: str = "audit") -> ToolCall:
    at = None if seconds is None else ASKED + timedelta(seconds=seconds)
    return ToolCall(service=service, tool=tool, latency_ms=latency, status=status, at=at, source=source)


GMAIL = _call("gmail_search", 12, status="error", latency=120, source="gateway")
SLACK = _call("slack_search_public_and_private", 20, service="system.ai.slack", status="ok")
CALLS = [GMAIL, SLACK]


def with_calls(obs, calls):
    return obs.model_copy(update={"genie_one_tool_calls": None if calls is None else list(calls)})


def _root(trace):
    (root,) = [s for s in trace.data.spans if s.parent_id is None]
    return root


def _tool_spans(trace):
    return [s for s in trace.data.spans if s.span_type == "TOOL"]


def _declared(trace) -> list[str]:
    (turn,) = [s for s in trace.data.spans if s.span_type == "CHAT_MODEL"]
    declared = turn.get_attribute("mlflow.chat.tools")
    assert declared is not None, "the CHAT_MODEL span carries no mlflow.chat.tools"
    return [t["function"]["name"] for t in declared]


# --- one TOOL span per call, named for the tool, in order -------------------------------------------


def test_wi_m3_08_each_tool_call_is_a_tool_span_named_for_the_tool_in_order(local_mlflow):
    obs = with_calls(handoff_obs(), CALLS)
    _, trace = built(obs, local_mlflow)
    tools = sorted(_tool_spans(trace), key=lambda s: own_attributes(s)["seq"])
    assert [s.name for s in tools] == ["gmail_search", "slack_search_public_and_private"]
    assert [s.inputs for s in tools] == [
        {"call": {"tool_name": "gmail_search", "service": "system.ai.gmail"}},
        {"call": {"tool_name": "slack_search_public_and_private", "service": "system.ai.slack"}}]  # no arguments held
    assert [s.outputs for s in tools] == [{"status": "error", "latency_ms": 120}, {"status": "ok", "latency_ms": None}]
    assert [own_attributes(s) for s in tools] == [{"source": "gateway", "seq": 1}, {"source": "audit", "seq": 2}]
    assert all(s.parent_id == _root(trace).span_id for s in tools)
    assert [s.start_time_ns for s in tools] == [ns(c.at) for c in CALLS]


def test_wi_m3_08_mlflow_reads_the_observed_tools_in_order(local_mlflow):
    _, trace = built(with_calls(handoff_obs(), CALLS), local_mlflow)
    assert [c.name for c in extract_tools_called_from_trace(trace)] == ["gmail_search", "slack_search_public_and_private"]


def test_wi_m3_08_no_tool_calls_means_no_tool_spans(local_mlflow):
    for calls in (None, []):  # None: the join is pending or unreadable; []: none found
        _, trace = built(with_calls(handoff_obs(), calls), local_mlflow)
        assert _tool_spans(trace) == [], calls
        assert extract_tools_called_from_trace(trace) == []


# --- poll and SQL spans are steps, never tools --------------------------------------------------------


def test_wi_m3_08_poll_and_sql_spans_are_steps_not_tools(local_mlflow):
    for obs in recorded():
        _, trace = built(obs, local_mlflow)
        steps = [s for s in trace.data.spans if s.name.startswith(("poll.", "sql."))]
        assert steps, obs.question_id  # the fixtures carry polls or SQL, so the check is not vacuous
        assert {s.span_type for s in steps} == {"CHAIN"}, obs.question_id
        assert _tool_spans(trace) == [], obs.question_id
        assert extract_tools_called_from_trace(trace) == [], obs.question_id


# --- mlflow.chat.tools on one CHAT_MODEL span ---------------------------------------------------------


def test_wi_m3_08_the_tools_genie_one_can_call_sit_on_one_chat_model_span(local_mlflow, monkeypatch):
    for obs in recorded():
        _, trace = built(obs, local_mlflow)
        turns = [s for s in trace.data.spans if s.span_type == "CHAT_MODEL"]
        assert [s.name for s in turns] == ["genie_one.turn"], obs.question_id
        assert _declared(trace) == list(GENIE_ONE_TOOLS), obs.question_id

    def no_default_model(*args, **kwargs):
        raise AssertionError("the default model was asked for the tools")

    monkeypatch.setattr(trace_utils, "_try_extract_available_tools_with_llm", no_default_model)
    _, trace = built(handoff_obs(), local_mlflow)
    assert [t.function.name for t in extract_available_tools_from_trace(trace)] == list(GENIE_ONE_TOOLS)


def test_wi_m3_08_a_tool_called_outside_the_list_is_declared_too(local_mlflow):
    # A call names a tool the four don't list (an audit row can name any MCP tool): a called tool is available.
    # ``unrecognised`` is never declared, since no name is known for it.
    odd = _call("slack_read_thread", 15, service="system.ai.slack")
    unknown = _call("unrecognised", 16, service="unrecognised")
    _, trace = built(with_calls(handoff_obs(), [odd, unknown]), local_mlflow)
    assert _declared(trace) == [*GENIE_ONE_TOOLS, "slack_read_thread"]


def test_wi_m3_08_the_declared_tools_are_the_recorded_tools_list():
    doc = json.loads(RECORDED_TOOLS.read_text())
    listed = next(e for e in doc["exchanges"] if e["method"] == "tools/list")["response"]["result"]["tools"]
    assert list(GENIE_ONE_TOOLS) == [t["name"] for t in listed]


# --- order and presence are evidence ------------------------------------------------------------------


def test_wi_m3_08_tool_order_and_presence_are_evidence(local_mlflow):
    obs = with_calls(handoff_obs(), CALLS)
    q, trace = built(obs, local_mlflow)
    assert in_sync(trace, obs, q)
    assert not in_sync(trace, with_calls(obs, reversed(CALLS)), q)  # the same calls in another order
    assert not in_sync(trace, with_calls(obs, []), q)  # a trace holding calls the observation no longer has
    _, bare = built(with_calls(obs, []), local_mlflow)
    assert not in_sync(bare, obs, q)  # a trace without the calls the observation holds


# --- times: list order kept, held inside the ask ------------------------------------------------------


def test_wi_m3_08_tool_spans_keep_list_order_and_stay_inside_the_ask(local_mlflow):
    late = _call("t_late", 30)
    early = _call("t_early", 5)  # earlier than the span before it: held at 30 s, so the order holds
    outside = _call("t_outside", 900)  # after the ask ends: held at its end
    untimed = _call("t_untimed", None)  # no time: the ask's start, held after the span before it
    obs = with_calls(handoff_obs(), [late, early, outside, untimed])
    _, trace = built(obs, local_mlflow)
    tools = sorted(_tool_spans(trace), key=lambda s: own_attributes(s)["seq"])
    assert [s.name for s in tools] == ["t_late", "t_early", "t_outside", "t_untimed"]
    starts = [s.start_time_ns for s in tools]
    assert starts == sorted(starts)
    root = _root(trace)
    assert all(root.start_time_ns <= s <= root.end_time_ns for s in starts)
    assert starts[:2] == [ns(ASKED + timedelta(seconds=30))] * 2
    assert starts[2:] == [root.end_time_ns] * 2


# --- the join's own output, from the gateway-join fakes -----------------------------------------------


def test_wi_m3_08_calls_the_gateway_join_establishes_build_their_spans_in_order(local_mlflow):
    # The gateway-join fakes (test_wi_m3_08_tool_calls): one audit row per call establishes it, gateway rows give
    # latency and status. The observation's run is the one trace_run names, so the trace is built for it.
    o = _obs(run=RUN_ID)
    usage = [_gw(o, 20, tool="slack_search_public_and_private", latency="300"),
             _gw(o, 10, service="system.ai.gmail", tool="gmail_search", status="503")]
    audit = [_au(o, 21, tool="slack_search_public_and_private"), _au(o, 11, service="system.ai.gmail", tool="gmail_search")]
    (joined,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    assert [c.tool for c in joined.genie_one_tool_calls] == ["gmail_search", "slack_search_public_and_private"]
    _, trace = built(joined, local_mlflow)
    tools = sorted(_tool_spans(trace), key=lambda s: own_attributes(s)["seq"])
    assert [s.name for s in tools] == ["gmail_search", "slack_search_public_and_private"]
    assert [s.outputs for s in tools] == [{"status": c.status, "latency_ms": c.latency_ms} for c in joined.genie_one_tool_calls]
    assert [own_attributes(s)["source"] for s in tools] == [c.source for c in joined.genie_one_tool_calls]


# --- the turn says whether the tool spans are the calls made (contract 1.29) --------------------------


def _turn_outputs(trace) -> dict:
    (turn,) = [s for s in trace.data.spans if s.span_type == "CHAT_MODEL"]
    return turn.outputs


def test_wi_m3_08_the_turn_says_whether_the_tool_calls_are_observed(local_mlflow):
    base = handoff_obs()
    cases = {
        "observed": (with_calls(base, CALLS), "observed"),
        "observed: none": (with_calls(base, []), "observed"),  # an empty list is a read that found no call
        "unknown: pending": (with_calls(base, None), "unknown"),  # the join hasn't read it yet
        "partial: ingesting": (with_calls(base, CALLS).model_copy(update={"path_reasons": [TOOL_CALLS_INGESTING]}), "partial"),
        "partial: unread": (with_calls(base, CALLS).model_copy(update={"path_reasons": [TOOL_CALLS_UNREAD]}), "partial"),
        "observed: outside the ask": (with_calls(base, CALLS).model_copy(update={"path_reasons": [TOOL_CALL_OUTSIDE_ASK]}), "observed"),
    }
    for name, (obs, state) in cases.items():
        _, trace = built(obs, local_mlflow)
        assert _turn_outputs(trace)["tool_calls"] == state, name
        assert _turn_outputs(trace)["final_answer"] == obs.final_answer, name


def test_wi_m3_08_a_trace_graded_while_the_join_is_pending_is_not_in_sync_once_it_lands(local_mlflow):
    obs = with_calls(handoff_obs(), None)
    q, trace = built(obs, local_mlflow)
    assert in_sync(trace, obs, q)
    assert not in_sync(trace, with_calls(obs, []), q)  # read, and none found: another state, so rebuilt
    assert not in_sync(trace, with_calls(obs, CALLS), q)
