"""Genie One's own tool calls on the observation (observation 1.7 genie_one_tool_calls,
path kind tool_call). lanes/contracts/requirements-f101.md R-01 and R-02, and review r1 (R1 to R5).

Exact or nothing: only an audit ``mcpToolInvocation`` row with the ask's conversation and run marker
establishes a call. A gateway row (no run marker, P-02) is never attributed on its own; one matching an
established call gives it latency and status. The ask runs from asked_at to completed_at, else error_at.
Every value stored comes from an allow-list."""

import ast
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from genie_one_eval.contracts.observation import Observation, ObservationError, ToolCall
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.path import path_events, with_path
from genie_one_eval.store.sql import SqlResult
from genie_one_eval.targets.genie_one_mcp import user_agent
from genie_one_eval.tracing import gateway_join as gj
from genie_one_eval.tracing.gateway_join import (
    REASONS,
    SERVICE_NAME,
    TOOL_CALL_OUTSIDE_ASK,
    TOOL_CALL_STATUSES,
    TOOL_CALLS_INGESTING,
    TOOL_CALLS_UNREAD,
    TOOL_CALLS_WINDOW_UNKNOWN,
    UNRECOGNISED,
    AUDIT_TABLE,
    USAGE_TABLE,
    FakeSystemTables,
    SqlSystemTables,
    fill_gateway,
)

SRC = Path(__file__).resolve().parents[2] / "src" / "genie_one_eval"
RUN = "00000000-0000-4000-8000-000000000b01"
RUN_B = "00000000-0000-4000-8000-000000000b02"
EVAL = "00000000-0000-4000-8000-0000000000e1"
OTHER = "00000000-0000-4000-8000-0000000000e2"
T0 = datetime(2026, 11, 5, 12, 0, tzinfo=timezone.utc)
CANARY = "CANARY-7f3a"
QUESTION = Question(id="q1", question="What was net revenue last quarter?")


def _iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _obs(q="q1", minute=0, conv="000000000000000000000000000000c1", run=RUN, **kw):
    asked = T0 + timedelta(minutes=minute)
    fields = {"completed_at": asked + timedelta(seconds=40), "status": "completed", **kw}
    return Observation(run_id=run, question_id=q, repeat=1, identity=EVAL, conversation_id=conv,
                       asked_at=asked, polls=1, final_answer="**42**", **fields)


def _ours(obs):
    """What makes F-030's join `joined`: our own marked MCP call and the audit turn."""
    ua = user_agent(obs.run_id, obs.question_id, obs.repeat)
    usage = {"request_id": f"r-{obs.run_id[-3:]}-{obs.question_id}", "event_time": _iso(obs.asked_at + timedelta(seconds=1)),
             "requester": EVAL, "service_name": SERVICE_NAME, "user_agent": ua, "status_code": "200",
             "latency_ms": "90", "tool_name": "genie_ask", "json_rpc_method": "tools/call"}
    turn = {"event_time": _iso(obs.asked_at + timedelta(seconds=2)), "service_name": "genieChat",
            "action_name": "createGenieChatResponse", "conversation_id": obs.conversation_id, "user_agent": ua}
    return usage, turn


def _gw(obs, seconds, service="system.ai.slack", tool="slack_read_thread", status="200", latency="120",
        requester=EVAL):
    return {"event_time": _iso(obs.asked_at + timedelta(seconds=seconds)), "requester": requester,
            "service_name": service, "status_code": status, "latency_ms": latency, "tool_name": tool}


def _au(obs, seconds, service="system.ai.slack", tool="slack_read_thread", status="OK", marked=True, conv=None,
        marker_of=None):
    of = marker_of or obs
    ua = user_agent(of.run_id, of.question_id, of.repeat) if marked else "Genie/1.0"
    return {"event_time": _iso(obs.asked_at + timedelta(seconds=seconds)), "user_agent": ua,
            "conversation_id": conv or obs.conversation_id, "mcp_server_name": service, "tool_name": tool,
            "status": status}


def _tables(obs_list, tool_usage=(), tool_audit=(), **kw):
    usage, audit = zip(*(_ours(o) for o in obs_list))
    return FakeSystemTables(usage=list(usage), audit=list(audit), tool_usage=list(tool_usage),
                            tool_audit=list(tool_audit), **kw)


def _fill(obs_list, tables):
    return fill_gateway(obs_list, tables, eval_identity=EVAL)


def _reasons(obs):
    return obs.path_reasons or []


def _events(obs):
    return [(e.kind, e.ref, e.label) for e in with_path(obs, QUESTION).path]


# --- AC-01, AC-02 ---------------------------------------------------------------------------------
def test_wi_m3_08_gateway_rows_become_tool_calls_and_observed_events_in_time_order():
    o = _obs()
    usage = [_gw(o, 20, tool="slack_search_public_and_private", latency="300"),
             _gw(o, 10, service="system.ai.gmail", tool="gmail_search", status="503")]
    audit = [_au(o, 21, tool="slack_search_public_and_private"), _au(o, 11, service="system.ai.gmail", tool="gmail_search")]
    (out,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    assert out.gateway.join_status == "joined"
    assert [(c.service, c.tool, c.latency_ms, c.status, c.source) for c in out.genie_one_tool_calls] == [
        ("system.ai.gmail", "gmail_search", 120, "error", "gateway"),  # the gateway row gives latency and status
        ("system.ai.slack", "slack_search_public_and_private", 300, "ok", "gateway")]
    assert TOOL_CALLS_INGESTING not in _reasons(out)
    tool_events = [e for e in with_path(out, QUESTION).path if e.kind == "tool_call"]
    assert [(e.ref, e.label) for e in tool_events] == [("system.ai.gmail:gmail_search", "observed"),
                                                       ("system.ai.slack:slack_search_public_and_private", "observed")]
    kinds = [k for k, _, _ in _events(out)]
    assert kinds.index("tool_call") < kinds.index("answer")


def test_wi_m3_08_a_gateway_row_alone_is_never_attributed():
    # No run marker on a gateway row (P-02): without the ask's audit row it's nobody's, only "ingesting".
    o = _obs()
    (out,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10)]))
    assert out.genie_one_tool_calls == []
    assert TOOL_CALLS_INGESTING in _reasons(out)


def test_wi_m3_08_audit_rows_add_calls_and_dedupe_against_gateway():
    o = _obs()
    usage = [_gw(o, 10)]
    audit = [_au(o, 12), _au(o, 25, service="system.ai.gmail", tool="gmail_get_thread", status="DENIED_BY_USER")]
    (out,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    assert [(c.service, c.tool, c.status, c.source) for c in out.genie_one_tool_calls] == [
        ("system.ai.slack", "slack_read_thread", "ok", "gateway"),  # one call, seen in both
        ("system.ai.gmail", "gmail_get_thread", "denied", "audit")]  # its gateway row hasn't landed
    assert TOOL_CALLS_INGESTING in _reasons(out)
    assert [k for k, _, _ in _events(out)].count("tool_call") == 2
    # one to one: two audit rows of one tool are two calls, one gateway row backs only one of them
    (twice,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=[_au(o, 11), _au(o, 13)]))
    assert [c.source for c in twice.genie_one_tool_calls] == ["gateway", "audit"]


# --- AC-03 ----------------------------------------------------------------------------------------
def test_wi_m3_08_pending_join_shows_no_tool_calls_then_fills_in():
    o = _obs()
    usage, turn = _ours(o)
    early = FakeSystemTables(usage=[], audit=[turn], tool_usage=[], tool_audit=[_au(o, 12)])
    (first,) = _fill([o], early)
    assert first.gateway.join_status == "pending" and first.genie_one_tool_calls is None
    assert "tool_call" not in [k for k, _, _ in _events(first)]
    later = FakeSystemTables(usage=[usage], audit=[turn], tool_usage=[_gw(o, 10)], tool_audit=[_au(o, 12)])
    (second,) = _fill([first], later)
    assert second.gateway.join_status == "joined" and len(second.genie_one_tool_calls) == 1
    changed = {k for k in Observation.model_fields if getattr(first, k) != getattr(second, k)}
    assert changed == {"gateway", "genie_one_tool_calls"}  # nothing else on the observation
    assert "tool_call" in [k for k, _, _ in _events(second)]
    (empty,) = _fill([o], _tables([o]))
    assert empty.genie_one_tool_calls == []  # joined with no rows: an empty list, never null


# --- AC-04 and review r1 R4 ----------------------------------------------------------------------
def test_wi_m3_08_untimed_tool_call_sits_after_the_last_timed_event():
    o = _obs()
    calls = [ToolCall(service="system.ai.slack", tool="slack_read_thread", latency_ms=None, status="ok", at=None,
                      source="audit"),
             ToolCall(service="system.ai.gmail", tool="gmail_search", latency_ms=5, status="ok",
                      at=o.asked_at + timedelta(seconds=9), source="gateway"),
             ToolCall(service="system.ai.gmail", tool="gmail_read_message", latency_ms=5, status="ok",
                      at=o.asked_at + timedelta(seconds=5), source="gateway")]  # out of order on purpose
    errored = o.model_copy(update={"status": "error", "error": ObservationError(code="timeout", message="m",
                                                                                retryable=True)})
    for obs in (o, errored):
        path = with_path(obs.model_copy(update={"genie_one_tool_calls": calls}), QUESTION).path
        timed = [i for i, e in enumerate(path) if e.at is not None]
        untimed_call = next(i for i, e in enumerate(path) if e.kind == "tool_call" and e.at is None)
        assert untimed_call == max(timed) + 1  # right after the last timed event, before an untimed error
        assert [e.ref for e in path if e.kind == "tool_call" and e.at is not None] == [
            "system.ai.gmail:gmail_read_message", "system.ai.gmail:gmail_search"]
        assert all(e.label == "observed" for e in path if e.kind == "tool_call")
        assert [e.seq for e in path] == list(range(1, len(path) + 1))
    assert path[-1].kind == "error"


def test_wi_m3_08_tool_calls_merge_with_lineage_events_by_time():
    o = _obs()
    calls = [ToolCall(service="system.ai.slack", tool="slack_read_thread", latency_ms=1, status="ok",
                      at=o.asked_at + timedelta(seconds=t), source="gateway") for t in (5, 15)]
    lineage = [{"statement_id": "s1", "source_table_full_name": f"main.demo.t{t}",
                "event_time": _iso(o.asked_at + timedelta(seconds=t))} for t in (10, 15, 20)]
    lineage.append({"statement_id": "s1", "source_table_full_name": "main.demo.untimed", "event_time": None})
    path = path_events(o.model_copy(update={"genie_one_tool_calls": calls}), lineage)
    middle = [(e.kind, e.at) for e in path if e.kind in ("tool_call", "sql_table")]
    assert [k for k, _ in middle] == ["tool_call", "sql_table", "sql_table", "tool_call", "sql_table", "sql_table"]
    timed = [t for _, t in middle if t is not None]
    assert timed == sorted(timed) and middle[-1] == ("sql_table", None)  # a tie keeps the table first


def test_wi_m3_08_every_timed_event_is_in_time_order():
    # Review R4, the lead's ruling: lineage, tool calls, citations and the answer merge by time. A tool call
    # inside the upper skew (40 s + 1, the ask ending at 40 s) comes after the citations and the answer.
    o = _obs(citations=[{"kind": "page", "ref": "p1", "label": "Revenue page", "url": "https://workspace.example.com/p"}])
    usage = [_gw(o, 41), _gw(o, 3, service="system.ai.gmail", tool="gmail_search")]
    audit = [_au(o, 41), _au(o, 3, service="system.ai.gmail", tool="gmail_search")]
    (out,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    assert [c.at for c in out.genie_one_tool_calls] == [o.asked_at + timedelta(seconds=s) for s in (3, 41)]
    lineage = [{"statement_id": "s1", "source_table_full_name": "main.demo.t", "event_time": _iso(o.asked_at + timedelta(seconds=20))}]
    path = path_events(out, lineage)
    timed = [e.at for e in path if e.at is not None]
    assert timed == sorted(timed)  # non-decreasing across the whole path
    assert [e.kind for e in path if e.at is not None] == ["tool_call", "sql_table", "citation", "answer", "tool_call"]
    assert path[-1].kind == "tool_call" and path[-1].at == o.asked_at + timedelta(seconds=41)
    errored = out.model_copy(update={"status": "error", "error": ObservationError(code="timeout", message="m",
                                                                                retryable=True)})
    assert path_events(errored, lineage)[-1].kind == "error"  # the terminal error stays last


# --- AC-05 and R-01 ------------------------------------------------------------------------------
def test_wi_m3_08_usage_unreadable_records_no_tool_calls_and_the_reason():
    o = _obs()
    (out,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10)], tool_audit=[_au(o, 11)], denied={USAGE_TABLE}))
    assert out.genie_one_tool_calls is None
    assert REASONS[USAGE_TABLE] in _reasons(out)
    built = with_path(out, QUESTION)
    assert "tool_call" not in [e.kind for e in built.path] and REASONS[USAGE_TABLE] in (built.path_reasons or [])


def test_wi_m3_08_tool_read_failure_keeps_earlier_calls():
    o = _obs()
    (first,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10)], tool_audit=[_au(o, 11)]))
    assert len(first.genie_one_tool_calls) == 1
    for failing in ("tool_usage", "tool_audit"):
        (again,) = _fill([first], _tables([o], tool_failing={failing}))
        assert again.genie_one_tool_calls == first.genie_one_tool_calls and TOOL_CALLS_UNREAD in _reasons(again)
        (never,) = _fill([o], _tables([o], tool_failing={failing}))
        assert never.genie_one_tool_calls is None and TOOL_CALLS_UNREAD in _reasons(never)


@pytest.mark.parametrize("source, drop", [("gateway", "event_time"), ("gateway", "requester"),
                                           ("gateway", "service_name"), ("gateway", "tool_name"),
                                           ("audit", "event_time"), ("audit", "mcp_server_name"), ("audit", "tool_name"),
                                           ("audit", "conversation_id")])
def test_wi_m3_08_incomplete_rows_are_never_tool_calls(source, drop):
    # One malformed row per case: it's dropped (never shown with a default) and the read is marked unread.
    o = _obs()
    good_gw, good_au = _gw(o, 20, tool="slack_search_public_and_private"), _au(o, 21, tool="slack_search_public_and_private")
    if source == "gateway":
        bad = _gw(o, 10, service="system.ai.gmail", tool="gmail_search")
        bad[drop] = None
        tables = _tables([o], tool_usage=[bad, good_gw], tool_audit=[good_au, _au(o, 11, service="system.ai.gmail",
                                                                                      tool="gmail_search")])
        want = [("slack_search_public_and_private", "gateway"), ("gmail_search", "audit")]
    else:
        bad = _au(o, 30, service="system.ai.gmail", tool="gmail_search")
        bad[drop] = None
        tables = _tables([o], tool_usage=[good_gw], tool_audit=[good_au, bad])
        if drop == "conversation_id":  # the fake reads by conversation; the SQL can't return one without it
            tables.genie_one_tool_audit = lambda ids, since: [good_au, bad]
        want = [("slack_search_public_and_private", "gateway")]
    (out,) = _fill([o], tables)
    assert sorted((c.tool, c.source) for c in out.genie_one_tool_calls) == sorted(want)
    assert all(UNRECOGNISED not in (c.service, c.tool) for c in out.genie_one_tool_calls)
    assert TOOL_CALLS_UNREAD in _reasons(out)


def test_wi_m3_08_truncated_tool_read_records_nothing():
    o = _obs()
    usage, turn = _ours(o)
    ex = _Executor({"system.ai_gateway.usage WHERE invocation_metadata": SqlResult(
        [{"name": k} for k in _gw(o, 10)], [list(_gw(o, 10).values())], incomplete="truncated"),
        "system.ai_gateway.usage WHERE service_name": _result([usage]),
        "action_name = 'createGenieChatResponse'": _result([turn]),
        "action_name = 'mcpToolInvocation'": _result([_au(o, 11)])})
    (out,) = _fill([o], SqlSystemTables(ex))
    assert out.gateway.join_status == "joined"
    assert out.genie_one_tool_calls is None and TOOL_CALLS_UNREAD in _reasons(out)


# --- review r1 R2: never a markerless row across runs; R3: the ask's own interval ----------------
def test_wi_m3_08_overlapping_runs_of_one_principal_never_both_claim_a_row():
    a = _obs("q1", 0, run=RUN)
    b = _obs("q1", 0, conv="000000000000000000000000000000c2", run=RUN_B)  # another run, same identity, same time
    row = _gw(a, 10)
    claims = [len(_fill([o], _tables([o], tool_usage=[row]))[0].genie_one_tool_calls) for o in (a, b)]
    assert claims == [0, 0]  # each run's fill sees only its own observations: neither may claim it
    # exact audit evidence of run A's ask establishes it for A, and only A
    audit = [_au(a, 11)]
    got = [_fill([o], _tables([o], tool_usage=[row], tool_audit=audit))[0].genie_one_tool_calls for o in (a, b)]
    assert [len(g) for g in got] == [1, 0] and got[0][0].source == "gateway"
    # B's audit row carrying A's marker (a different run) is not B's either
    (b_out,) = _fill([b], _tables([b], tool_usage=[row], tool_audit=[_au(b, 11, marker_of=a)]))
    assert b_out.genie_one_tool_calls == []


def test_wi_m3_08_foreign_or_out_of_ask_rows_are_not_attributed():
    o = _obs()
    usage = [_gw(o, 10, requester=OTHER), _gw(o, 10, service=SERVICE_NAME, tool="genie_ask"), _gw(o, 300)]
    audit = [_au(o, 12, marked=False), _au(o, 14, conv="000000000000000000000000000000c9")]
    (out,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    assert out.genie_one_tool_calls == []
    # another requester's matching row never lends its latency to the ask's audited call
    (only_audit,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10, requester=OTHER, latency="999")],
                                       tool_audit=[_au(o, 11)]))
    assert [(c.source, c.latency_ms) for c in only_audit.genie_one_tool_calls] == [("audit", None)]
    # nor does our own MCP call, even under a matching name
    (ours,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10, service=SERVICE_NAME, tool="genie_ask", latency="999")],
                                 tool_audit=[_au(o, 11, service=SERVICE_NAME, tool="genie_ask")]))
    assert [(c.source, c.latency_ms) for c in ours.genie_one_tool_calls] == [("audit", None)]


def test_wi_m3_08_the_ask_interval_comes_from_its_recorded_end():
    asked = T0
    no_end = _obs(completed_at=None)
    (out,) = _fill([no_end], _tables([no_end], tool_usage=[_gw(no_end, 10)], tool_audit=[_au(no_end, 11)]))
    assert out.genie_one_tool_calls is None and TOOL_CALLS_WINDOW_UNKNOWN in _reasons(out)  # abstain
    errored = _obs(completed_at=None, status="error", error_at=asked + timedelta(seconds=120),
                   error=ObservationError(code="timeout", message="m", retryable=True))
    rows = dict(tool_usage=[_gw(errored, 100)], tool_audit=[_au(errored, 101)])
    (err_out,) = _fill([errored], _tables([errored], **rows))
    assert [c.source for c in err_out.genie_one_tool_calls or []] == ["gateway"]  # inside [asked_at, error_at]
    # an audit row of the ask, after its end: outside the ask, its own reason; a call whose gateway row
    # hasn't landed: delayed ingestion, another reason
    o = _obs()
    (late,) = _fill([o], _tables([o], tool_audit=[_au(o, 40 + gj.TOOL_SKEW_S + 1), _au(o, 20)]))
    assert [c.source for c in late.genie_one_tool_calls] == ["audit"]
    assert TOOL_CALL_OUTSIDE_ASK in _reasons(late) and TOOL_CALLS_INGESTING in _reasons(late)
    (before,) = _fill([o], _tables([o], tool_audit=[_au(o, -gj.TOOL_SKEW_S - 1)]))
    assert before.genie_one_tool_calls == [] and TOOL_CALL_OUTSIDE_ASK in _reasons(before)
    assert TOOL_CALLS_INGESTING not in _reasons(before)
    assert gj.ask_interval(errored) == (asked, asked + timedelta(seconds=120)) and gj.ask_interval(no_end) is None


def test_wi_m3_08_audit_refused_records_no_calls_and_the_reason():
    o = _obs()
    (out,) = _fill([o], _tables([o], tool_usage=[_gw(o, 10)], tool_audit=[_au(o, 11)], denied={AUDIT_TABLE}))
    assert out.genie_one_tool_calls is None and REASONS[AUDIT_TABLE] in _reasons(out)


# --- FAIL CLOSED: upstream text --------------------------------------------------------------------
def test_wi_m3_08_entries_hold_only_allow_listed_fields_and_values():
    o = _obs()
    audit = [_au(o, 10, service=f"{CANARY} drop", tool="x; rm"), _au(o, 20, service="system.ai.slack\n"),
             _au(o, 21, tool="slack_read_thread\n"), _au(o, 30, service="system.ai.gmail", tool="gmail_search",
                                                         status=f"{CANARY}"),
             _au(o, 32, service="system.ai.gmail", tool="gmail_read_message", status="ERROR"),
             _au(o, 34, service="system.ai.gmail", tool="gmail_get_thread", status="DENIED_AUTOMATICALLY"),
             _au(o, 36, service="system.ai.google_calendar", tool="calendar_event_list", status=f"{CANARY} MAYBE")]
    usage = [_gw(o, 31, service="system.ai.gmail", tool="gmail_search", status="teapot", latency="12ms")]
    (out,) = _fill([o], _tables([o], tool_usage=usage, tool_audit=audit))
    calls = out.genie_one_tool_calls
    # observation 1.30 adds order and trace: set only when a trace span matched an audit-established call
    assert set(ToolCall.model_fields) == {"service", "tool", "latency_ms", "status", "at", "source", "order", "trace"}
    assert [(c.service, c.tool) for c in calls[:3]] == [(UNRECOGNISED, UNRECOGNISED), (UNRECOGNISED, "slack_read_thread"),
                                                        ("system.ai.slack", UNRECOGNISED)]  # fullmatch: no newline
    assert [c.status for c in calls] == ["ok", "ok", "ok", "unknown", "error", "denied", "unknown"]
    assert (calls[3].source, calls[3].latency_ms) == ("gateway", None)
    assert set(TOOL_CALL_STATUSES) == {"ok", "error", "denied", "unknown"}
    assert CANARY not in out.to_json()


class _Executor:
    def __init__(self, answers, raises=None):
        self.answers, self.raises = answers, raises

    def execute(self, sql, params=()):
        if self.raises is not None:
            raise self.raises
        for key, result in self.answers.items():
            if key in sql:
                return result
        raise AssertionError(sql)


def _result(rows):
    keys = list(dict.fromkeys(k for r in rows for k in r)) or ["event_time"]
    return SqlResult([{"name": k} for k in keys], [[r.get(k) for k in keys] for r in rows])


def test_wi_m3_08_no_score_reads_tool_calls():
    # Only the contract, the join and the path builder name the field. tracing/build.py is
    # added by MF2 item 4 (contract 1.29): it writes each call as a TOOL span, which MLflow's right-tool judges
    # read. No scorer names the field: right_tool reads the spans, and only when the turn says they are observed.
    # diagnosis 1.13: scorers/right_tool.py's slot grades a question's expected tools from the
    # recorded calls, the same calls its trace's TOOL spans are built from, and only when they are observed.
    # tracing/unified_trace.py (observation 1.30) writes the trace's detail onto an audit-established call and
    # never adds one: a trace-only call goes to trace.tool_calls, which no score reads (its tests pin this).
    allowed = {"contracts/observation.py", "tracing/gateway_join.py", "tracing/build.py", "map/path.py",
               "scorers/right_tool.py",
               # api 1.160: an expected MCP server is judged by the recorded calls (the sources
               # check), and the inventory draws each observed call as a tool line; both only when observed.
               "scorers/sources.py", "inventory.py",
               "tracing/unified_trace.py"}  # observation 1.30: the trace reader writes trace.tool_calls

    named = set()
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            name = node.attr if isinstance(node, ast.Attribute) else node.value if isinstance(node, ast.Constant) \
                else node.id if isinstance(node, ast.Name) else None
            if isinstance(name, str) and "genie_one_tool_calls" in name:
                named.add(str(path.relative_to(SRC)))
    assert named == allowed


# The exact projection, expression and alias, of both reads.
TOOL_USAGE_PROJECTION = ("event_time", "requester", "service_name", "status_code", "latency_ms",
                         "mcp_metadata.tool_name AS tool_name")
TOOL_AUDIT_PROJECTION = ("event_time", "user_agent", "request_params['conversation_id'] AS conversation_id",
                         "request_params['mcp_server_name'] AS mcp_server_name",
                         "request_params['tool_name'] AS tool_name", "request_params['status'] AS status")


def _projection(sql):
    head = sql.split(" FROM ", 1)[0]
    assert head.startswith("SELECT ")
    return tuple(part.strip() for part in head[len("SELECT "):].split(", "))


def test_wi_m3_08_reads_select_only_allow_listed_columns():
    assert _projection(gj._TOOL_USAGE_SQL) == TOOL_USAGE_PROJECTION
    assert _projection(gj._TOOL_AUDIT_SQL) == TOOL_AUDIT_PROJECTION
    for projection, columns in ((TOOL_USAGE_PROJECTION, gj.TOOL_USAGE_COLUMNS),
                                (TOOL_AUDIT_PROJECTION, gj.TOOL_AUDIT_COLUMNS)):
        assert tuple(p.split(" AS ")[-1] for p in projection) == columns


def test_wi_m3_26_a_trace_only_call_is_on_the_path_labelled_apart_and_an_established_one_is_not_repeated():
    # observation 1.30: a call only the trace table saw shows on the
    # path as "observed (trace)", in time order; a trace call matching an audit-established call isn't shown twice.
    from genie_one_eval.contracts.observation import TraceRecord, TraceToolCall
    from genie_one_eval.map.path import TRACE_ONLY_LABEL

    o = _obs()
    audit = [ToolCall(service="system.ai.slack", tool="slack_read_thread", latency_ms=1, status="ok",
                      at=o.asked_at + timedelta(seconds=5), source="gateway")]
    trace = TraceRecord(join_status="joined", tool_calls=[
        TraceToolCall(order=1, service="system.ai.slack", tool="slack_read_thread", kind="mcp_server", status="ok",
                      established=True, at=o.asked_at + timedelta(seconds=5)),
        TraceToolCall(order=2, service=None, tool="execute_sql_query", kind="tool", status="ok", established=False,
                      at=o.asked_at + timedelta(seconds=12)),
        TraceToolCall(order=3, service=None, tool="create_canvas", kind="tool", status="error", established=False)])
    path = path_events(o.model_copy(update={"genie_one_tool_calls": audit, "trace": trace}))
    calls = [(e.ref, e.label) for e in path if e.kind == "tool_call"]
    assert calls == [("system.ai.slack:slack_read_thread", "observed"),
                     ("trace:execute_sql_query", TRACE_ONLY_LABEL), ("trace:create_canvas", TRACE_ONLY_LABEL)]
    timed = [e.at for e in path if e.at is not None]
    assert timed == sorted(timed)


def test_wi_m3_26_no_trace_record_leaves_the_path_as_before():
    o = _obs()
    assert [e.kind for e in path_events(o)] == [e.kind for e in path_events(o.model_copy(update={"trace": None}))]

