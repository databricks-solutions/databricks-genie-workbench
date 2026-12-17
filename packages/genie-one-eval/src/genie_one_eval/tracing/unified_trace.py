"""The unified trace table as the primary source for an ask's path (observation 1.30).

Read in grade as the app service principal from the object ``G1E_TRACE_TABLE`` names (catalog.schema.name): the trace
table itself or a filtered view over it, with the same columns. The reader selects named columns only, never ``*``, so
either works unchanged. Empty
means off: ``fill_trace`` then leaves ``trace`` null and the audit and gateway joins stand alone, as before.

What is read (the SPK-36 shapes; the reader selects these columns and attributes and no others):
- The turn: ``invoke_agent GenieOne`` (under ``data-rooms`` for MCP asks, ``Genie One`` for the web app), matched by
  the ask's response ID. Its children, the spans with the same trace ID, are the turn's tool spans: ``execute_tool
  <tool>``. ``execute_sql_query`` gives the SQL attempts and ``ask_genie_space`` the hand-offs; every other tool is a
  tool call.
- The gateway's MCP call spans (the Genie One MCP service's spans, SERVER kind), each its own trace. They carry no
  conversation attribute: a poll or get names the ask's conversation in its arguments, a genie_ask only in the
  structuredContent of its result. One joins only on that exact ID (or nothing). The engine's own calls to the
  Genie One MCP server (GENIE_ONE_TOOLS) never count as Genie One's tool calls, and a join needs its turn span: with none
  the join stays pending, then not_evaluable (observation 1.33, review of lane L3).

Rules the reader keeps (the request's rules, and ADR-052):
- The join is on ``gen_ai.conversation.id``, and within a turn on its trace ID. The requester (``enduser.id``) is
  corroboration only: the asking run is as the group, so it is never a key.
- Result text is never selected (``gen_ai.tool.call.result``, ``mlflow.spanOutputs``, events). The gateway's result is
  read only for the one conversation ID its structuredContent names, extracted in the statement (get_json_object), so
  the text itself never leaves the table. The arguments are read to match: a SQL attempt to a query item, a hand-off
  to its question and agent, a gateway span to its conversation. Nothing read is stored except allow-listed values: a
  plain identifier, an enum value, a count, a duration, a boolean, or an opaque ID the observation already keeps.
- Logs carry counts and reason codes only, never row content.
- Not delivered yet is ``pending`` (filled in by a later grade). A refused read is ``not_evaluable`` with its grant
  reason. An unreadable span shape is refused with ``trace_span_unrecognised``. A truncated payload is partial with
  ``trace_payload_truncated``. None of these fails a check or a score.
- Observation 1.32 ("primary path should be trace table always"): when the turn is
  joined, the trace's calls establish ``genie_one_tool_calls`` (source trace), one entry per call; an audit call it
  matches corroborates it, and the trace wins where they disagree (recorded); an audit call no span shows is kept as
  the audit's (the default view leaves the gateway's spans out). ``tool_call_source`` is the one rule for who
  established the list. While the trace is off, pending or not evaluable, the audit + gateway join stands.
"""

from __future__ import annotations

import json
import logging
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from genie_one_eval import diagnostics
from genie_one_eval.contracts.observation import (
    Observation,
    ToolCall,
    TraceDisagreements,
    TraceHandoff,
    TraceRecord,
    TraceSqlAttempt,
    TraceToolCall,
    TraceTurn,
)
from genie_one_eval.app_settings import GATEWAY_SERVICE_NAME
from genie_one_eval.scorers.reference import is_no_access
from genie_one_eval.store.sql import Param, SqlError
from genie_one_eval.targets.genie_one_mcp import GENIE_ONE_TOOLS
from genie_one_eval.tracing.gateway_join import (
    IN_CHUNK,
    TOOL_MATCH_S,
    UNRECOGNISED,
)

log = logging.getLogger("genie_one_eval.tracing.unified_trace")  # tracing/ uses no dunders (WI-M2-27 guard)

TABLE_REASON = "no_access:app_sp.trace_table.select"  # api 1.159 grant ID
NO_CONVERSATION = "no_conversation_id"
TRACE_TURN_AMBIGUOUS = "trace_turn_ambiguous"
TRACE_SPAN_UNRECOGNISED = "trace_span_unrecognised"
TRACE_PAYLOAD_TRUNCATED = "trace_payload_truncated"
TRACE_TOOL_CALL_TRACE_ONLY = "genie_one_tool_call_trace_only"
TRACE_AUDIT_DISAGREE = "trace_audit_disagree"
TRACE_TURN_NOT_IN_TABLE = "trace_turn_not_in_table"
TRACE_REASONS = frozenset({TRACE_TURN_AMBIGUOUS, TRACE_SPAN_UNRECOGNISED, TRACE_PAYLOAD_TRUNCATED,
                           TRACE_TOOL_CALL_TRACE_ONLY, TRACE_AUDIT_DISAGREE, TRACE_TURN_NOT_IN_TABLE})
# Delivery is best-effort: usually seconds, up to about an hour on a new table (the unified trace table docs). A turn
# still absent after that reads as not in the table any more, never as a miss: the table has no managed retention, so
# an old turn may have been expired by its owner's TTL (or never delivered at all).
DELIVERY_GRACE_S = 3600.0
MAX_TOOL_SPANS = 128  # per Genie One turn (the docs); the trace caps the spans, and a turn at the cap is partial

SINCE_SKEW_S = 60.0  # the read starts this long before the earliest ask (spans land seconds after the send)
TURN_SERVICES = ("data-rooms", "Genie One")  # MCP asks land under data-rooms; the web app under Genie One
GATEWAY_SERVICE = GATEWAY_SERVICE_NAME  # the one definition (app_settings); a test pins it to the targets module's path
ROOT_NAMES = ("invoke_agent GenieOne", "invoke_agent OneChat")  # OneChat is the documented name; GenieOne observed
TOOL_PREFIX = "execute_tool "
SQL_TOOL = "execute_sql_query"
HANDOFF_TOOL = "ask_genie_space"
TURN_STATUSES = ("completed", "incomplete", "pending_approval")
# The gateway span's arguments key the conversation under this name. A guess from SPK-36's shapes (the key name wasn't
# recorded): the live check confirms it (sandbox step 3).
GATEWAY_CONVERSATION_KEY = "conversation_id"
# A genie_ask's arguments carry only its question; the conversation it started is in the result's structuredContent
# (sandbox). The statement extracts this one value; the result text is never selected.
GATEWAY_RESULT_CONVERSATION_PATH = "$.structuredContent.conversation_id"

# Allow-listed attributes: alias -> attribute key. Nothing else from attributes is selected.
ATTRIBUTES = (
    ("conversation", "gen_ai.conversation.id"),
    ("response_id", "databricks.genie.response_id"),
    ("genie_status", "databricks.genie.status"),
    ("channel", "databricks.genie.channel"),
    ("error_code", "databricks.genie.error_code"),
    ("citations", "databricks.genie.citations"),
    ("requester", "enduser.id"),
    ("tool_name", "gen_ai.tool.name"),
    ("arguments", "gen_ai.tool.call.arguments"),
    ("http_status", "http.response.status_code"),
    ("payload_truncated", "databricks.trace.payload_truncated"),
    ("tool_source", "tool_source"),
    ("uc_service_type", "databricks.uc_service_type"),
    ("connection_type", "databricks.tool.connection_type"),
)
COLUMNS = ("service_name", "trace_id", "span_id", "parent_span_id", "_is_root", "name", "kind", "status.code AS status_code",
           "start_time_unix_nano", "end_time_unix_nano")
def attr(key: str) -> str:
    """One allow-listed attribute, read as the sandbox confirmed: ``attributes:["<key>"]`` on the VARIANT, as a string."""
    if not _ATTR_KEY.fullmatch(key):
        raise ValueError("attribute: not an allow-listed key")
    return f'attributes:["{key}"]::STRING'


_ATTR_KEY = re.compile(r"[a-z][a-z0-9_.]{0,127}")
_PART = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,254}")
_IDENT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")  # used with fullmatch: a plain identifier


@dataclass(frozen=True)
class Span:
    """One trace span, reduced to the allow-listed fields. ``arguments`` is held only to match, never stored."""

    service: str
    trace_id: str
    span_id: str
    is_root: bool
    name: str
    is_server: bool
    status: str  # ok | error | unknown
    start: datetime | None
    end: datetime | None
    conversation_id: str | None
    response_id: str | None
    genie_status: str | None
    channel: str | None
    error_code: str | None
    citations: int | None
    requester: str | None
    tool: str | None
    arguments: dict | None
    http_status: str | None
    truncated: bool
    tool_source: str | None
    uc_service_type: str | None
    connection_type: str | None
    gateway_conversation_id: str | None

    @property
    def duration_ms(self) -> int | None:
        if self.start is None or self.end is None or self.end < self.start:
            return None
        return int((self.end - self.start).total_seconds() * 1000)


def _fold(text: str | None) -> str:
    return " ".join((text or "").split()).casefold()


def _same(a: str | None, b: str | None) -> bool:
    """Two identities equal, case-folded; False when either is unknown."""
    left, right = (a or "").strip(), (b or "").strip()
    return bool(left and right and left.casefold() == right.casefold())


def _id_text(value) -> str | None:
    """An opaque ID as the statement returned it: the text, stripped; None for nothing."""
    text = str(value).strip() if value is not None else ""
    return text or None


def _ident(value: str | None) -> str | None:
    """A plain identifier as it is, else ``unrecognised``; None for nothing."""
    if value is None or not str(value).strip():
        return None
    return value if _IDENT.fullmatch(str(value)) else UNRECOGNISED


def _nano(value) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(value) / 1e9, tz=UTC)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _span_status(code, end: datetime | None) -> str:
    if code == "STATUS_CODE_ERROR":
        return "error"
    if end is None:
        return "unknown"
    return "ok" if code in (None, "", "STATUS_CODE_OK", "STATUS_CODE_UNSET") else "unknown"


def _arguments(value) -> dict | None:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _flag(value) -> bool:
    """A boolean as the statement returns it: the warehouse's text for a boolean ("true") or an int flag ("1")."""
    return str(value).strip().lower() in ("true", "1")


def _count(value) -> int | None:
    try:
        parsed = json.loads(value) if isinstance(value, str) else value
    except ValueError:
        return None
    return len(parsed) if isinstance(parsed, list) else None


def _span(row: dict) -> Span | None:
    """A span from one selected row; None when it has no trace or span ID to key it by."""
    trace_id, span_id = row.get("trace_id"), row.get("span_id")
    if not isinstance(trace_id, str) or not isinstance(span_id, str) or not trace_id or not span_id:
        return None
    start, end = _nano(row.get("start_time_unix_nano")), _nano(row.get("end_time_unix_nano"))
    name = str(row.get("name") or "")
    tool = row.get("tool_name") or (name[len(TOOL_PREFIX):] if name.startswith(TOOL_PREFIX) else None)
    arguments = _arguments(row.get("arguments"))
    return Span(
        service=str(row.get("service_name") or ""), trace_id=trace_id, span_id=span_id,
        is_root=_flag(row.get("_is_root")) or not row.get("parent_span_id"), name=name,
        is_server=str(row.get("kind") or "").upper().endswith("SERVER"),
        status=_span_status(row.get("status_code"), end), start=start, end=end,
        conversation_id=row.get("conversation") or None, response_id=row.get("response_id") or None,
        genie_status=row.get("genie_status") or None, channel=row.get("channel") or None,
        error_code=row.get("error_code") or None, citations=_count(row.get("citations")),
        requester=row.get("requester") or None, tool=tool or None, arguments=arguments,
        http_status=row.get("http_status") or None, truncated=_flag(row.get("payload_truncated") or "false"),
        tool_source=row.get("tool_source") or None, uc_service_type=row.get("uc_service_type") or None,
        connection_type=row.get("connection_type") or None,
        gateway_conversation_id=_id_text(row.get("gateway_args_conversation"))
        or _id_text(row.get("gateway_result_conversation")),
    )


class UnifiedTrace:
    """The trace table or view as the app service principal. ``spans`` returns the allow-listed spans of the given
    conversations' turns (and every gateway MCP call span in the window, joined later by its conversation).

    Raises PermissionError(table) when the table refuses the read, OSError otherwise (a partial read included)."""

    def __init__(self, executor, table: str):
        parts = table.split(".")
        if len(parts) != 3 or not all(_PART.fullmatch(p) for p in parts):
            raise ValueError("trace table or view: not a catalog.schema.name")
        self.executor = executor
        self.table_name = table
        self.table = ".".join(f"`{p}`" for p in parts)

    def _sql(self, n_ids: int) -> str:
        """The statement for one chunk of conversation IDs. The turn spans are matched on their conversation attribute;
        the gateway's call spans on an ID appearing in their arguments (a narrowing only: the join checks the key)."""
        attributes = ", ".join(f"{attr(key)} AS {alias}" for alias, key in ATTRIBUTES)
        ids = ", ".join(f":c{k}" for k in range(n_ids))
        # The gateway's conversation: the ID its arguments name (poll, get) or its result's structuredContent names
        # (genie_ask). Each is extracted as one value; exact equality on it, never a substring.
        args_id = f"get_json_object({attr('gen_ai.tool.call.arguments')}, '$.{GATEWAY_CONVERSATION_KEY}')"
        result_id = f"get_json_object({attr('gen_ai.tool.call.result')}, '{GATEWAY_RESULT_CONVERSATION_PATH}')"
        gateway_columns = (f"{args_id} AS gateway_args_conversation, "
                           f"{result_id} AS gateway_result_conversation")
        in_gateway = f"{args_id} IN ({ids}) OR {result_id} IN ({ids})"
        turn_services = ", ".join(f"'{s}'" for s in TURN_SERVICES)
        return (f"SELECT {', '.join(COLUMNS)}, {attributes}, {gateway_columns} FROM {self.table} "
                f"WHERE time >= :since AND ((service_name = :gateway AND ({in_gateway})) "
                f"OR (service_name IN ({turn_services}) "
                f"AND {attr('gen_ai.conversation.id')} IN ({ids})))")

    def _rows(self, sql: str, params: list[Param]) -> list[dict]:
        # The SDK and its transport log a refused request's body at DEBUG: withheld at the source (as the other readers).
        diagnostics.install()
        try:
            result = self.executor.execute(sql, params)
        except SqlError as exc:
            if exc.access_denied or is_no_access(str(exc)):
                raise PermissionError(self.table_name) from None
            raise OSError("trace table: read failed") from None
        except OSError as exc:
            from databricks.sdk.errors import PermissionDenied

            if isinstance(exc, (PermissionError, PermissionDenied)):
                raise PermissionError(self.table_name) from None
            raise OSError("trace table: read failed") from None
        if result.incomplete is not None:
            raise OSError("trace table: read incomplete")  # a partial read is never every span
        return result.dicts()

    def spans(self, conversation_ids: list[str], *, since: datetime) -> list[Span]:
        """The allow-listed spans of these conversations' turns, plus every gateway MCP call span since ``since``."""
        ids = sorted({c for c in conversation_ids if c})
        if not ids:
            return []
        found: dict[tuple[str, str], Span] = {}
        for start in range(0, len(ids), IN_CHUNK):
            chunk = ids[start:start + IN_CHUNK]
            params = [Param("since", since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"), "TIMESTAMP"),
                      Param("gateway", GATEWAY_SERVICE)]
            params += [Param(f"c{k}", v) for k, v in enumerate(chunk)]
            for row in self._rows(self._sql(len(chunk)), params):
                span = _span(row)
                if span is not None:
                    found[(span.trace_id, span.span_id)] = span
        return list(found.values())


class FakeUnifiedTrace:
    """Spans in memory, as ``UnifiedTrace.spans`` returns them. ``denied`` makes every read PermissionError; ``failing``
    makes it OSError. ``calls`` records the conversation IDs asked for."""

    def __init__(self, spans: list[Span] = (), *, denied: bool = False, failing: bool = False):
        self._spans = list(spans)
        self.denied, self.failing = denied, failing
        self.calls: list[list[str]] = []

    def spans(self, conversation_ids: list[str], *, since: datetime) -> list[Span]:
        self.calls.append(sorted(set(conversation_ids)))
        if self.denied:
            raise PermissionError("trace table")
        if self.failing:
            raise OSError("trace table: read failed")
        ids = set(conversation_ids)
        return [s for s in self._spans if s.conversation_id in ids or s.service == GATEWAY_SERVICE]


# --- the join ---------------------------------------------------------------------------------


@dataclass
class _Call:
    span: Span
    tool: str
    service: str | None
    kind: str
    status: str
    order: int = 0
    matched: ToolCall | None = None


def _start_key(span: Span):
    return (span.start is None, span.start or datetime.max.replace(tzinfo=UTC), span.span_id)


def _turn_record(obs: Observation, root: Span, eval_identity: str) -> TraceTurn:
    matches = None
    if root.response_id and obs.response_id:
        matches = root.response_id == obs.response_id
    requester = (root.requester or "").strip()
    identity = (eval_identity or "").strip()
    corroborates = None
    if requester and identity:
        corroborates = requester.casefold() == identity.casefold()
    status = None
    if root.genie_status:
        status = root.genie_status if root.genie_status in TURN_STATUSES else UNRECOGNISED
    return TraceTurn(
        status=status, channel=_ident(root.channel), response_id=_ident(root.response_id),
        response_id_matches=matches, requester_corroborates=corroborates, error_code=_ident(root.error_code),
        citations=root.citations, duration_ms=root.duration_ms)


def _gateway_status(span: Span) -> str:
    """A gateway call's status: its HTTP status (2xx ok, else error), else the span's own."""
    if not span.http_status:
        return span.status
    code = span.http_status.strip()
    if not code.isdigit():
        return "unknown"
    return "ok" if 200 <= int(code) < 300 else "error"


def _gateway_call(span: Span) -> _Call:
    service = next((v for v in (span.tool_source, span.uc_service_type, span.connection_type) if v), None)
    return _Call(span=span, tool=_ident(span.tool) or UNRECOGNISED, service=_ident(service), kind="mcp_server",
                 status=_gateway_status(span))


def _record(obs: Observation, conv_spans: list[Span], by_trace: dict, gateway_spans: list[Span],
            eval_identity: str) -> tuple[TraceRecord, list[ToolCall] | None, list[str]]:
    """(the observation's trace record, its tool calls with the trace's detail, the path reasons the trace adds)."""
    roots = [s for s in conv_spans if s.is_root and s.service in TURN_SERVICES and s.name in ROOT_NAMES]
    matching = [r for r in roots if r.response_id == obs.response_id] if obs.response_id else roots
    if len(matching) > 1:
        return TraceRecord(join_status="not_evaluable", reason=TRACE_TURN_AMBIGUOUS), obs.genie_one_tool_calls, [
            TRACE_TURN_AMBIGUOUS]
    if not matching:
        return TraceRecord(join_status="pending"), obs.genie_one_tool_calls, []  # not delivered yet: never "no calls"
    root = matching[0]
    reasons: list[str] = []
    truncated = root.truncated

    children = [s for s in by_trace.get(root.trace_id, []) if s.span_id != root.span_id]
    known = [s for s in children if s.name.startswith(TOOL_PREFIX) and (s.tool or "").strip()]
    refused = len(children) - len(known)
    tools = sorted(known, key=_start_key)
    if len(known) >= MAX_TOOL_SPANS:  # at the cap the trace may have dropped spans: the turn is partial, not complete
        truncated = True
    sql_spans = [s for s in tools if s.tool == SQL_TOOL]
    handoff_spans = [s for s in tools if s.tool == HANDOFF_TOOL]
    calls = [_Call(span=s, tool=_ident(s.tool) or UNRECOGNISED, service=None, kind="tool", status=s.status)
             for s in tools if s.tool not in (SQL_TOOL, HANDOFF_TOOL)]
    # The gateway's calls join by the conversation ID they name (exact), and only when it has one turn: two turns can't be
    # told apart. Observation 1.33: the engine's own calls (GENIE_ONE_TOOLS) and the evaluation identity's are not
    # Genie One's tool calls; the requester is excluded here as a corroboration only, never a key.
    gateway = [s for s in gateway_spans if s.is_server and s.name.startswith(TOOL_PREFIX) and (s.tool or "").strip()
               and s.gateway_conversation_id == obs.conversation_id and s.tool not in GENIE_ONE_TOOLS
               and not _same(s.requester, eval_identity)]
    if len(roots) > 1 and gateway:
        reasons.append(TRACE_TURN_AMBIGUOUS)
        gateway = []
    calls += [_gateway_call(s) for s in gateway]
    truncated = truncated or any(s.truncated for s in [*children, *gateway])
    if refused:
        reasons.append(TRACE_SPAN_UNRECOGNISED)
    return _settle(obs, calls, reasons, truncated=truncated, turn=_turn_record(obs, root, eval_identity),
                   handoff_spans=handoff_spans, sql_spans=sql_spans)


def _settle(obs: Observation, calls: list[_Call], reasons: list[str], *, truncated: bool, turn: TraceTurn | None,
            handoff_spans: list[Span], sql_spans: list[Span]) -> tuple[TraceRecord, list[ToolCall] | None, list[str]]:
    """The join's common tail: the calls in order, the audit's corroboration, and the joined record."""
    calls.sort(key=lambda c: _start_key(c.span))
    for order, call in enumerate(calls, start=1):
        call.order = order

    # The audit's calls corroborate the trace's (observation 1.32, TT-1: the joined trace establishes). None: the audit
    # side is unread (its join pending or refused); the trace's calls then stand alone.
    audit_read = obs.genie_one_tool_calls is not None
    audit = [c for c in (obs.genie_one_tool_calls or []) if c.source == "audit"]
    kept: list[ToolCall] = []  # the audit's calls no span shows: kept, the audit's (audit_only)
    audit_only = status_differs = 0
    for call in sorted(audit, key=lambda c: c.at or datetime.max.replace(tzinfo=UTC)):
        # Same tool, within TOOL_MATCH_S, the nearest unmatched span. The services' names aren't compared: the audit's
        # mcp_server_name and the span's server attribute are different vocabularies (the live check confirms).
        found = [] if call.at is None else [
            c for c in calls if c.matched is None and c.tool == call.tool and c.span.start is not None
            and abs((c.span.start - call.at).total_seconds()) <= TOOL_MATCH_S]
        if not found:
            audit_only += 1
            kept.append(call)  # the default filtered view leaves the gateway's spans out: the audit may be the only one
            continue
        best = min(found, key=lambda c: abs((c.span.start - call.at).total_seconds()))
        best.matched = call
        if best.status != "unknown" and call.status != "unknown" and best.status != call.status:
            status_differs += 1  # the trace wins; the disagreement is recorded
    if audit_only or status_differs:
        reasons.append(TRACE_AUDIT_DISAGREE)
    trace_only = [c for c in calls if c.matched is None]
    if audit_read and trace_only:
        reasons.append(TRACE_TOOL_CALL_TRACE_ONLY)

    tool_calls = []
    for c in calls:
        if c.matched is not None:
            agrees: bool | None = True  # an audit row established it: the audit and the trace agree on the call
        else:
            agrees = False if audit_read else None  # a trace-only call; None while the audit side is unread
        tool_calls.append(TraceToolCall(  # 1.32: a joined trace's calls are established
            order=c.order, service=c.service, tool=c.tool, kind=c.kind, status=c.status,
            duration_ms=c.span.duration_ms, established=True, agrees_with_audit=agrees, at=c.span.start))
    handoffs = [TraceHandoff(order=i, status=s.status, duration_ms=s.duration_ms,
                             agent_matches=_agent_matches(obs, s), question_matches=_question_matches(obs, s))
                for i, s in enumerate(handoff_spans, start=1)]
    sql = [TraceSqlAttempt(order=i, status=s.status, duration_ms=s.duration_ms, query_item_id=_query_item(obs, s))
           for i, s in enumerate(sql_spans, start=1)]
    record = TraceRecord(
        join_status="joined", turn=turn, tool_calls=tool_calls, sql_attempts=sql,
        handoffs=handoffs,
        disagreements=TraceDisagreements(audit_only=audit_only, status_differs=status_differs,
                                         trace_only=len(trace_only) if audit_read else 0),
        payload_truncated=truncated)
    if truncated:
        reasons.append(TRACE_PAYLOAD_TRUNCATED)
    return record, _established(calls, kept), reasons


def _established(calls: list[_Call], kept: list[ToolCall]) -> list[ToolCall]:
    """1.32: a joined trace's genie_one_tool_calls: each trace call one entry, source trace (an audit call it
    matched corroborates it: the trace's status wins unless unknown, the trace's duration unless none, the audit's
    server when the span names none), then the audit's calls no span shows; in time order. Never None."""
    out = []
    for c in calls:
        m = c.matched
        status = c.status if c.status != "unknown" or m is None else m.status
        latency = c.span.duration_ms if c.span.duration_ms is not None else (m.latency_ms if m else None)
        out.append(ToolCall(service=c.service if c.service is not None else (m.service if m else None), tool=c.tool,
                            latency_ms=latency, status=status, at=c.span.start or (m.at if m else None), source="trace",
                            order=c.order, trace=True))
    out += kept
    late = datetime.max.replace(tzinfo=UTC)
    return sorted(out, key=lambda c: (c.at is None, c.at or late, c.order or 0))


def tool_call_source(obs: Observation) -> str | None:
    """Observation 1.32 ("primary path should be trace table always"): the one rule for who
    established an observation's genie_one_tool_calls. ``trace`` when its trace join is joined (the trace's calls are
    the list); else ``audit`` when the audit + gateway join holds a list; else None (nothing read yet, or refused).
    tracing.build.tool_calls_state, and so every reader, reads it."""
    if obs.trace is not None and obs.trace.join_status == "joined":
        return "trace"
    return "audit" if obs.genie_one_tool_calls is not None else None


def _agent_matches(obs: Observation, span: Span) -> bool | None:
    space = (span.arguments or {}).get("space_id")
    if obs.handoff is None or not isinstance(space, str) or not space:
        return None
    return space.strip().casefold() == obs.handoff.agent_id.strip().casefold()


def _question_matches(obs: Observation, span: Span) -> bool | None:
    question = (span.arguments or {}).get("question")
    if obs.handoff is None or not obs.handoff.question_as_handed_off or not isinstance(question, str):
        return None
    return _fold(question) == _fold(obs.handoff.question_as_handed_off)


def _query_item(obs: Observation, span: Span) -> str | None:
    sql = (span.arguments or {}).get("query")
    if not isinstance(sql, str) or not sql.strip():
        return None
    return next((q.item_id for q in obs.query_items if _fold(q.sql) == _fold(sql)), None)


def _with_trace(obs: Observation, record: TraceRecord | None, calls, reasons: list[str]) -> Observation:
    merged = list(obs.path_reasons or [])
    merged += [r for r in dict.fromkeys(reasons) if r not in merged]
    update = {"trace": record, "path_reasons": merged or obs.path_reasons}
    if calls is not None:
        update["genie_one_tool_calls"] = calls
    return obs.model_copy(update=update)


def fill_trace(observations: list[Observation], reader: UnifiedTrace | FakeUnifiedTrace | None, *,
               eval_identity: str, now: datetime | None = None) -> list[Observation]:
    """Every observation in, the same order out, with ``trace`` filled (observation 1.30) and the audit's calls given
    the trace's detail. ``reader`` None is off: ``trace`` is cleared, so a setting turned off reads as off. A read that
    fails now (not a refusal) keeps what an earlier grade found. ``now`` (the run's clock) decides when a turn still
    absent is past the delivery grace: then it's not in the table any more, not pending and not a miss."""
    clock = now or datetime.now(UTC)
    if reader is None:
        cleared = []
        for obs in observations:
            if obs.trace is None:
                cleared.append(obs)
                continue
            reasons = [r for r in (obs.path_reasons or []) if r not in TRACE_REASONS and r != TABLE_REASON]
            cleared.append(obs.model_copy(update={"trace": None, "path_reasons": reasons or obs.path_reasons}))
        return cleared
    if not observations:
        return []
    conv_ids = sorted({o.conversation_id for o in observations if o.conversation_id})
    since = min(o.asked_at for o in observations) - timedelta(seconds=SINCE_SKEW_S)
    try:
        spans = reader.spans(conv_ids, since=since) if conv_ids else []
    except PermissionError:
        return [_refused(o) for o in observations]
    except Exception:  # OSError from a reader, or anything else: this grade can't read the table; keep what it had
        log.warning("unified trace table unread; the earlier grade's trace is kept", exc_info=True)
        return list(observations)
    by_conv: dict[str, list[Span]] = defaultdict(list)
    by_trace: dict[str, list[Span]] = defaultdict(list)
    gateway: list[Span] = []
    for span in spans:
        by_trace[span.trace_id].append(span)
        if span.service == GATEWAY_SERVICE:
            gateway.append(span)
        elif span.conversation_id:
            by_conv[span.conversation_id].append(span)
    out = []
    for obs in observations:
        if not obs.conversation_id:
            out.append(_with_trace(obs, TraceRecord(join_status="not_evaluable", reason=NO_CONVERSATION), None, []))
            continue
        record, calls, reasons = _record(obs, by_conv.get(obs.conversation_id, []), by_trace, gateway, eval_identity)
        if record.join_status == "pending" and obs.asked_at + timedelta(seconds=DELIVERY_GRACE_S) < clock:
            # Past the delivery grace and still absent: it isn't in the table any more (or was never delivered).
            record = TraceRecord(join_status="not_evaluable", reason=TRACE_TURN_NOT_IN_TABLE)
            reasons = [TRACE_TURN_NOT_IN_TABLE]
        out.append(_with_trace(obs, record, calls, reasons))
    return out


class SeenSpans:
    """A trace reader that keeps what its last read returned, so the grade can record what it saw (uc 1.77,
    runs.config_json.preflight.trace_arrival). ``last`` is None until a read answers; a failed read raises through."""

    def __init__(self, reader):
        self.reader = reader
        self.last: list[Span] | None = None

    def spans(self, conversation_ids: list[str], *, since: datetime) -> list[Span]:
        found = list(self.reader.spans(conversation_ids, since=since))
        self.last = found
        return found


def arrival_record(spans: Sequence[Span], table: str) -> dict:
    """uc 1.78: one trace read's record for Setup's trace row. ``observed_at``: the newest span of the engine's
    asks among the spans read (the gateway MCP spans; they prove delivery and never establish a tool call), null when
    none. ``turn_seen``: whether a Genie One turn span was among the spans read. ``table``: the object that was read."""
    asks = [s.start for s in spans if s.service == GATEWAY_SERVICE and s.start is not None]
    turn = any(s.service in TURN_SERVICES and s.name in ROOT_NAMES for s in spans)
    newest = max(asks, default=None)
    return {"table": table, "observed_at": newest.astimezone(UTC).isoformat() if newest else None, "turn_seen": turn}


def _refused(obs: Observation) -> Observation:
    record = TraceRecord(join_status="not_evaluable", reason=TABLE_REASON)
    return _with_trace(obs, record, None, [TABLE_REASON])
