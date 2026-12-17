"""Observation, schema_version 1 (contract package/observation.yaml@1.13).

One per (run, question, repeat), stored as JSON in ``observations.observation``.
The fields (``handoff``, ``gateway``, ``path``, ``missing``, ``path_reasons``,
``trace_id``, ``trace_status``) are optional and nullable, so an document parses
with them None. So are the fields of 1.7 (``persona``, ``run_as``, ``turn``,
``session_id``): an or document parses with each None, and so is
``genie_one_tool_calls``: None while the gateway join is pending or the
usage table is unreadable. Readers ignore unknown keys.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal
from urllib.parse import unquote, urlsplit

from pydantic import BaseModel, ConfigDict, Field

from genie_one_eval.contracts.rows import SAMPLE_ROWS, ValueOverflow, rows_hash

ObservationStatus = Literal["completed", "incomplete", "failed", "error"]
FINAL_STATUSES = frozenset({"completed", "incomplete", "failed"})
# FD-17 (serving genie_one_mcp, observation.yaml): the one place for the guardrail's code and words. The MCP route's
# policy refused the ask (JSON-RPC -32003 only). The message is these fixed words, never the policy's text.
GUARDRAIL_REFUSED = "guardrail_refused"
GUARDRAIL_WORDS = ("The Genie One MCP route's policy refused this ask (its data-exfiltration guardrail). Its owner can allow "
                   "evaluation answers, or the run uses the Genie One API when it's available.")
TARGETS = ("mcp", "api")  # observation target: the Genie One target that asked the repeat
REPEAT_ERROR = "repeat_error"
# CV3 (observation 1.35): a follow-up turn whose ask result named another conversation, or none. It is not a follow-up.
CONVERSATION_NOT_CONTINUED = "conversation_not_continued"
CONVERSATION_NOT_CONTINUED_WORDS = ("Genie One answered this follow-up outside the conversation it was asked in, so it "
                                    "isn't a follow-up and its turn can't be graded as one.")


def errored_reason(obs: "Observation") -> str:
    """The not_evaluable reason of an errored repeat: guardrail_refused when the MCP route's guardrail refused it,
    else repeat_error. The one place the two are told apart; no scorer reads the policy's message. CV3: a follow-up
    turn that Genie One answered outside its conversation is conversation_not_continued, never repeat_error."""
    if obs.error is not None and obs.error.code in (GUARDRAIL_REFUSED, CONVERSATION_NOT_CONTINUED):
        return obs.error.code
    return REPEAT_ERROR
CitationKind = Literal["agent", "table_or_metric_view", "page", "query_result", "conversation", "snippet", "unknown", "web",
                       "dashboard"]


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore")


class ObservationError(_Model):
    code: str  # timeout | http_<status> | tool_error | transport
    message: str
    retryable: bool


class Citation(_Model):
    kind: CitationKind
    ref: str
    label: str
    url: str


class ProgressStep(_Model):
    poll_index: int  # 1-based poll that first showed the step
    text: str


class QueryItem(_Model):
    item_id: str
    sql: str
    source: Literal["mcp", "handoff"] = "mcp"
    statement_id: str | None = None


class Column(_Model):
    name: str
    type_text: str | None = None


class QueryResult(_Model):
    item_id: str
    columns: list[Column]
    row_count: int
    rows_sample: list[list[Any]]
    rows_hash: str


def shown_complete(result: QueryResult) -> bool:
    """A stored result's shape agrees with itself: at least one column, every kept row exactly that
    wide, and the kept rows all of them, or the first SAMPLE_ROWS of more."""
    return (bool(result.columns) and result.row_count >= 0
            and len(result.rows_sample) == min(result.row_count, SAMPLE_ROWS)
            and all(isinstance(row, list) and len(row) == len(result.columns) for row in result.rows_sample))


# --- fields (observation.yaml 1.2): optional and nullable, schema_version stays 1 ---------


class Handoff(_Model):
    """The Genie Agent hand-off; ambiguous carries no SQL."""

    status: Literal["matched", "ambiguous"]
    agent_id: str
    agent_conversation_id: str | None = None
    message_id: str | None = None
    question_as_handed_off: str | None = None
    sql: str | None = None
    statement_id: str | None = None
    # 1.12: what proved the conversation this ask's; None when ambiguous, or stored before 1.12 (time)
    claimed_by: Literal["time", "answer_table"] | None = None


class Gateway(_Model):
    """System-table joins, filled in grade."""

    join_status: Literal["pending", "joined", "not_evaluable"]
    reason: str | None = None
    ambiguous: bool = False
    usage_rows: list[dict[str, Any]] = Field(default_factory=list)
    audit_turn: dict[str, Any] | None = None
    query_history: list[dict[str, Any]] = Field(default_factory=list)


class PathEvent(_Model):
    seq: int = Field(ge=1)
    kind: Literal["step", "citation", "handoff", "sql_table", "tool_call", "answer", "error"]  # tool_call: 1.7
    ref: str | None = None
    label: str
    at: datetime | None = None


class MissingSource(_Model):
    ref: str
    label: str
    reason: Literal["uncited", "missing_definition"]
    domain_ref: str | None = None


class ToolCall(_Model):
    """One MCP tool Genie One called on its own (observation 1.7). Every value comes from an
    allow-list (tracing/gateway_join.py): names matching a plain identifier or ``unrecognised``, status
    ok | error | denied | unknown. Never an argument or a body. 1.30: ``order`` and ``trace``
    come from the trace span that matched an audit-established call. 1.32: with the trace joined, the trace
    establishes the entries (source ``trace``; tracing/unified_trace.py ``tool_call_source``), and ``service`` is None
    for a turn's own tool span, whose server the trace doesn't name."""

    service: str | None
    tool: str
    latency_ms: int | None
    status: str
    at: datetime | None = None
    source: Literal["gateway", "audit", "trace"] | None = None
    order: int | None = Field(default=None, ge=1)
    trace: bool | None = None


# --- the unified trace table (observation 1.30; tracing/unified_trace.py) -------------


class TraceTurn(_Model):
    """The turn's root span. Every value is allow-listed; the requester is corroboration only."""

    status: str | None = None  # completed | incomplete | pending_approval | unrecognised
    channel: str | None = None
    response_id: str | None = None
    response_id_matches: bool | None = None
    requester_corroborates: bool | None = None
    error_code: str | None = None
    citations: int | None = None
    duration_ms: int | None = None
    source: Literal["trace"] = "trace"


class TraceToolCall(_Model):
    order: int = Field(ge=1)
    service: str | None = None
    tool: str
    kind: Literal["mcp_server", "tool", "skill"]
    status: Literal["ok", "error", "unknown"]
    duration_ms: int | None = None
    established: bool
    agrees_with_audit: bool | None = None
    source: Literal["trace"] = "trace"
    at: datetime | None = None  # 1.30 (amended in the same lane): the span's start, for the path's time order


class TraceSqlAttempt(_Model):
    order: int = Field(ge=1)
    status: Literal["ok", "error", "unknown"]
    duration_ms: int | None = None
    query_item_id: str | None = None
    source: Literal["trace"] = "trace"


class TraceHandoff(_Model):
    order: int = Field(ge=1)
    status: Literal["ok", "error", "unknown"]
    duration_ms: int | None = None
    agent_matches: bool | None = None
    question_matches: bool | None = None
    source: Literal["trace"] = "trace"


class TraceDisagreements(_Model):
    audit_only: int = Field(default=0, ge=0)
    status_differs: int = Field(default=0, ge=0)
    trace_only: int = Field(default=0, ge=0)


class TraceRecord(_Model):
    """observation 1.30: the unified trace table's record for one ask. None on an observation when the table
    setting is empty (off)."""

    join_status: Literal["pending", "joined", "not_evaluable"]
    reason: str | None = None
    turn: TraceTurn | None = None
    tool_calls: list[TraceToolCall] = Field(default_factory=list)
    sql_attempts: list[TraceSqlAttempt] = Field(default_factory=list)
    handoffs: list[TraceHandoff] = Field(default_factory=list)
    disagreements: TraceDisagreements = Field(default_factory=TraceDisagreements)
    payload_truncated: bool = False


class Observation(_Model):
    schema_version: Literal[1] = 1
    run_id: str
    question_id: str
    repeat: int = Field(ge=1)
    identity: str
    conversation_id: str | None = None
    response_id: str | None = None
    status: ObservationStatus
    error: ObservationError | None = None
    asked_at: datetime
    completed_at: datetime | None = None
    # observation 1.6: for status error, when ask recorded the error (a timeout: when the last poll
    # returned); None for every other status, and on observations written before 1.6
    error_at: datetime | None = None
    # observation 1.14: a stopped ask's settle wait (serving genie_one_mcp 1.3); None otherwise
    settled_at: datetime | None = None
    settle_expired_at: datetime | None = None
    latency_ms: int | None = None
    polls: int
    final_answer: str | None = None
    citations: list[Citation] = Field(default_factory=list)
    progress_steps: list[ProgressStep] = Field(default_factory=list)
    query_items: list[QueryItem] = Field(default_factory=list)
    result: list[QueryResult] = Field(default_factory=list)
    deep_link: str | None = None
    raw_ref: str | None = None
    # Null in every document.
    handoff: Handoff | None = None
    gateway: Gateway | None = None
    path: list[PathEvent] | None = None
    missing: list[MissingSource] | None = None
    path_reasons: list[str] | None = None
    handoff_waits_s: list[int] | None = None  # 1.15: grade's waits before re-reading the hand-off
    asked_alone: bool | None = None  # 1.14: ask's one-at-a-time phase
    target: Literal["mcp", "api"] | None = None
    trace_id: str | None = None
    trace_status: Literal["ok", "failed"] | None = None
    # M3-A: null in every and document.
    persona: str | None = None  # the persona_id that asked, or base
    run_as: str | None = None  # the authorization identity the audit join reads; identity stays the evaluator
    turn: int | None = Field(default=None, ge=1)  # a scripted conversation's turn, from 1
    session_id: str | None = None
    genie_one_tool_calls: list[ToolCall] | None = None  # 1.7; right_tool reads these (audit-established)
    trace: TraceRecord | None = None  # 1.30: None when G1E_TRACE_TABLE is empty

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, text: str | bytes) -> "Observation":
        return cls.model_validate_json(text)


# --- citations -------------------------------------------------

# 1.29: a link's text may hold balanced brackets, one level deep, as CommonMark allows, so
# "[[dev team] Revenue](#source-…)" is a citation labelled with the whole name.
_LINK = re.compile(r"\[((?:[^\[\]]|\[[^\[\]]*\])*)\]\(\s*([^()\s]+)\s*\)")
_AGENT = re.compile(r"^/genie/rooms/([0-9a-fA-F]{32})/?$")
_TABLE = re.compile(r"^/explore/data/([^/]+)/([^/]+)/([^/]+)/?$")
_PAGE = re.compile(r"^/one/discover/pages/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})/?$")
# observation 1.18: the documented dashboard form, not yet proven against a live citation.
_DASHBOARD = re.compile(r"^/sql/dashboardsv3/([0-9a-fA-F]{32})(?:/published)?/?$")
_THREAD = re.compile(r"^/one/chat/threads/([^/]+)/?$")
_EMBED_QUERY = re.compile(r"^embed-query_(.+)$")
_SNIPPET = re.compile(r"^snippet-(.+)$")
# observation 1.21: Genie One's in-page source anchor; its label is the asset's three-part name.
_SOURCE_ANCHOR = re.compile(r"^source-.+$")
_THREE_PART = re.compile(r"^[^.\s]+\.[^.\s]+\.[^.\s]+$")


def classify_url(url: str, workspace_host: str | None, label: str | None = None) -> tuple[str, str]:
    """(kind, ref) for one link URL, by path in the design §6.2 order; query strings ignored. ``label`` is the link's
    text: only a ``#source-`` anchor reads it (observation 1.21), where it is the asset's three-part name."""
    parts = urlsplit(url)
    if not parts.netloc:
        if parts.path:
            return "unknown", url
        if m := _SNIPPET.match(parts.fragment):
            return "snippet", m.group(1)
        name = (label or "").strip()
        if _SOURCE_ANCHOR.match(parts.fragment) and _THREE_PART.match(name):
            return "table_or_metric_view", name
        return "unknown", url
    if workspace_host is None or parts.netloc.lower() != workspace_host.lower():
        return "web", url
    path = unquote(parts.path)
    if m := _AGENT.match(path):
        return "agent", m.group(1).lower()
    if m := _TABLE.match(path):
        return "table_or_metric_view", ".".join(m.groups())
    if m := _PAGE.match(path):
        return "page", m.group(1).lower()
    if m := _DASHBOARD.match(path):
        return "dashboard", m.group(1).lower()
    if m := _THREAD.match(path):
        if q := _EMBED_QUERY.match(parts.fragment):
            return "query_result", q.group(1)
        # observation 1.4: no #embed-query_ fragment is an earlier conversation; an empty item
        # after #embed-query_ is neither, so it stays unknown.
        if not parts.fragment.startswith("embed-query_"):
            return "conversation", m.group(1)
    return "unknown", url


# observation 1.22: Genie One names a #source-<id> citation's asset in a source block in the answer itself:
# <a id="source-<id>"></a>, the heading "Source <N>: <name>" (bold or not), then its "<TYPE>: <ref>" line. 1.111 (lane
# That line is the first one anywhere in the block, up to the next source anchor.
_SOURCE_BLOCK = re.compile(
    r"""<a\s+id=["'](?P<id>source-[^"']+)["']\s*>\s*</a>\s*(?:\*\*)?\s*Source\s+\d+\s*:\s*(?P<name>[^\n]*?)\s*(?:\*\*)?[ \t]*(?:\n|$)"""
    r"""(?P<body>(?:(?!<a\s+id=["']source-)[\s\S])*)""",
    re.IGNORECASE)
_TYPE_LINE = re.compile(r"^(?P<type>[A-Za-z_]+)\s*:\s*(?P<ref>\S+)\s*$")
_HEX32 = re.compile(r"^[0-9a-fA-F]{32}$")
_HTTP = re.compile(r"^https?://\S+$", re.IGNORECASE)
_TABLE_TYPES = ("TABLE", "METRIC_VIEW", "VIEW")
# 1.23: a markdown backslash escape, "\(" for "(", as a real answer writes its headings.
# 1.28: and a character reference, named, decimal or hex (CommonMark 6.2), in the same one
# pass, so an escaped "\&" is a literal ampersand and the entity after it stays as written.
_MD_ESCAPE = re.compile(r"\\([\\`*_{}\[\]()#+\-.!|<>~&])"
                        r"|(&(?:#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});)")
# 1.23: Genie One's inline citation directive, :citation[<kind>.<id>].
_DIRECTIVE = re.compile(r":citation\[(?P<kind>[A-Za-z_]+)\.(?P<id>[^\]\s]+)\]")
_UUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_CITE = re.compile(f"{_LINK.pattern}|{_DIRECTIVE.pattern}")


def unescape_markdown(text: str) -> str:
    """1.23: ``text`` with markdown backslash escapes undone; 1.28: and its character references
    decoded, so a label is plain text (a screen escapes it once). An unknown name stays as written."""
    return _MD_ESCAPE.sub(lambda m: m.group(1) if m.group(1) is not None else _character(m.group(2)), text)


# 1.28: the named references an answer's escaping writes (HTML's basic set and nbsp); any other name stays as
# written. Here, not html.unescape: the rules' imports are an allow-list.
_NAMED = {"amp": "&", "lt": "<", "gt": ">", "quot": '"', "apos": "'", "nbsp": " "}


def _character(reference: str) -> str:
    """One character reference (``&amp;``, ``&#38;``, ``&#x26;``) as its character; one it can't read, as written."""
    body = reference[1:-1]
    if body.startswith(("#x", "#X")):
        code = int(body[2:], 16)
    elif body.startswith("#"):
        code = int(body[1:])
    else:
        return _NAMED.get(body, reference)
    # CommonMark 6.2: 0 and anything past Unicode, or a surrogate, reads as the replacement character.
    return "�" if code == 0 or code > 0x10FFFF or 0xD800 <= code <= 0xDFFF else chr(code)


def _type_line(body: str) -> str:
    """The block's first ``<TYPE>: <ref>`` line, else its first non-empty line (the unavailable notice), else ""."""
    lines = [unescape_markdown(line.strip()) for line in body.splitlines() if line.strip()]
    return next((line for line in lines if _TYPE_LINE.match(line)), lines[0] if lines else "")


def source_blocks(final_answer: str | None) -> dict[str, tuple[str, str]]:
    """observation 1.22: each source block's (heading name, its type line), by its anchor id (``source-<id>``)."""
    return {m.group("id"): (unescape_markdown(m.group("name").strip()), _type_line(m.group("body")))
            for m in _SOURCE_BLOCK.finditer(final_answer or "")}


def classify_directive(kind: str, ident: str) -> tuple[str, str] | None:
    """1.23: (kind, ref) for a ``:citation[<kind>.<id>]`` directive; None when its kind or id is unknown."""
    if kind.lower() == "knowledge_page" and _UUID.match(ident):
        return "page", ident.lower()
    if kind.lower() in _SNIPPET_KINDS and _TOKEN.match(ident):  # observation 1.24
        return "snippet", ident
    return None


# observation 1.24: Genie One's Pages and knowledge snippets, by a source block's type or a directive's.
_PAGE_TYPES = ("KNOWLEDGE_PAGE", "PAGE")
_SNIPPET_TYPES = ("KNOWLEDGE_SNIPPET", "SNIPPET")
_SNIPPET_KINDS = ("knowledge_snippet", "snippet")
_TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}$")


def classify_source_block(line: str) -> tuple[str, str] | None:
    """(kind, ref) for a source block's ``<TYPE>: <ref>`` line, by the Genie One API's citation asset types; None when
    the line is no such line, the type is another, or the ref is off its type's shape (the citation stays unknown)."""
    m = _TYPE_LINE.match(line)
    if m is None:
        return None
    kind, ref = m.group("type").upper(), m.group("ref")
    if kind == "GENIE_SPACE" and _HEX32.match(ref):
        return "agent", ref.lower()
    if kind in _TABLE_TYPES and _THREE_PART.match(ref):
        return "table_or_metric_view", ref
    if kind == "DASHBOARD" and _HEX32.match(ref):
        return "dashboard", ref.lower()
    if kind == "WEB" and _HTTP.match(ref):
        return "web", ref
    if kind in _PAGE_TYPES and _UUID.match(ref):  # observation 1.24
        return "page", ref.lower()
    if kind in _SNIPPET_TYPES and _TOKEN.match(ref):
        return "snippet", ref
    return None


# observation 1.26: Genie One's real block for a knowledge snippet has no type line,
# only the heading "Source <N>: Knowledge snippet" and the snippet's text.
_KNOWN_TYPES = frozenset({"GENIE_SPACE", *_TABLE_TYPES, "DASHBOARD", "WEB", *_PAGE_TYPES, *_SNIPPET_TYPES})
_SNIPPET_HEADING = re.compile(r"^knowledge\s+snippet$", re.IGNORECASE)


def untyped_snippet(anchor_id: str, name: str, line: str) -> tuple[str, str] | None:
    """observation 1.26: (snippet, ref) for a block headed "Knowledge snippet" whose first ``<TYPE>: <ref>`` line is
    absent or names no known type (a line of the snippet's own text can look like one); ref is the anchor's id after
    ``source-``. None for any other block, so a typed block keeps its own rule."""
    if not _SNIPPET_HEADING.match(name.strip()):
        return None
    m = _TYPE_LINE.match(line)
    if m is not None and m.group("type").upper() in _KNOWN_TYPES:
        return None
    ident = anchor_id.removeprefix("source-")
    return ("snippet", ident) if _TOKEN.match(ident) else None


def parse_citations(final_answer: str | None, workspace_host: str | None) -> list[Citation]:
    """Markdown links in ``final_answer``, typed, first occurrence of each (kind, ref) kept. A ``#source-<id>`` link
    reads its kind from the answer's own source block for that id (observation 1.22), else by 1.21's rule."""
    out: list[Citation] = []
    seen: set[tuple[str, str]] = set()
    blocks = source_blocks(final_answer)
    for m in _CITE.finditer(final_answer or ""):
        if m.group("kind") is not None:
            # 1.23: a :citation[<kind>.<id>] directive; its label is the block naming its id, else the id.
            url, ident = m.group(0), m.group("id")
            kind, ref = classify_directive(m.group("kind"), ident) or ("unknown", url)
            label = next((name for name, line in blocks.values()
                          if (t := _TYPE_LINE.match(line)) and t.group("ref").lower() == ident.lower()), ident)
        else:
            label, url = unescape_markdown(m.group(1)), m.group(2)
            parts = urlsplit(url)
            block = blocks.get(parts.fragment) if not parts.netloc and not parts.path else None
            if block is not None:
                label = block[0] or label
                kind, ref = (classify_source_block(block[1]) or untyped_snippet(parts.fragment, *block)
                             or ("unknown", url))
            else:
                kind, ref = classify_url(url, workspace_host, label)
        if (kind, ref) in seen:
            continue
        seen.add((kind, ref))
        out.append(Citation(kind=kind, ref=ref, label=label, url=url))
    return out


# CV1 (problem B): what an answer's prose is, with its source machinery taken out. A source anchor, a link or directive
# that cites a source, and a source block's heading and type line. The block's own text (a snippet's) stays.
_SOURCE_ANCHOR_TEXT = re.compile(r"""<a\s+id=["']source-[^"']+["']\s*>\s*</a>""", re.IGNORECASE)
_SOURCE_LINK_TEXT = re.compile(r"\[(?:[^\[\]]|\[[^\[\]]*\])*\]\(\s*#(?:source|snippet)-[^()\s]+\s*\)")
_DIRECTIVE_TEXT = re.compile(r":citation\[[^\]\n]*\]")
_SOURCE_HEADING_LINE = re.compile(r"^(?:\*\*)?\s*Source\s+\d+\s*:[^\n]*$", re.IGNORECASE)


def answer_text(final_answer: str | None) -> str:
    """The answer's prose without its source anchors, citation links and directives, and without its source blocks'
    headings and type lines (observation 1.22). Saved as a ground truth, it compares with an answer's own text (the
    judge reads the same words on both sides). The sources are kept apart: ``parse_citations`` reads them."""
    text = _SOURCE_LINK_TEXT.sub("", final_answer or "")
    text = _DIRECTIVE_TEXT.sub("", text)
    kept: list[str] = []
    heading_due = False  # the heading is the first non-empty line after a source anchor, and only then
    for line in text.split("\n"):
        if _SOURCE_ANCHOR_TEXT.search(line):
            heading_due = True
            line = _SOURCE_ANCHOR_TEXT.sub("", line)
        plain = unescape_markdown(line.strip())
        if plain and heading_due:
            heading_due = False
            if _SOURCE_HEADING_LINE.match(plain):
                continue
        m = _TYPE_LINE.match(plain)
        if m is not None and m.group("type").upper() in _KNOWN_TYPES:
            continue
        # a removed link or directive leaves a gap: close it on prose lines (a table or an indented line keeps its spacing)
        if line.startswith(("|", "    ", "\t")):
            kept.append(line.rstrip())
        else:
            kept.append(re.sub(r"[ \t]{2,}", " ", line).rstrip())
    return re.sub(r"\n{3,}", "\n\n", "\n".join(kept)).strip()


def host_of(url: str | None) -> str | None:
    return urlsplit(url).netloc or None if url else None


# --- assembly from MCP results ----------------------------------------------


def collect_progress_steps(polls: list[dict]) -> list[ProgressStep]:
    """Each distinct step once, at the first (1-based) poll that shows it."""
    out: list[ProgressStep] = []
    seen: set[str] = set()
    for i, poll in enumerate(polls, start=1):
        for text in poll.get("progress_steps") or []:
            if text not in seen:
                seen.add(text)
                out.append(ProgressStep(poll_index=i, text=text))
    return out


def collect_query_items(polls: list[dict]) -> list[dict]:
    """Every query item any poll carried, in first-seen order; a later poll's SQL for the
    same item wins. A terminal poll that leaves ``query_items`` out loses nothing."""
    items: dict[str, dict] = {}
    for poll in polls:
        for q in poll.get("query_items") or []:
            if q.get("item_id"):
                items[q["item_id"]] = {**items.get(q["item_id"], {}), **{k: v for k, v in q.items() if v is not None}}
    return list(items.values())


def last_value(polls: list[dict], key: str):
    """The latest non-empty value of ``key`` across the polls."""
    return next((p[key] for p in reversed(polls) if p.get(key)), None)


RESULT_SET_INCOMPLETE = "result_set_incomplete"  # design §6.4 (lead ruling 2026-10-31)

# W75 (api app_sp.genie_agents.can_manage; diagnosis): a hand-off the app service principal couldn't read.
# Under ADR-118 the asking group owns the hand-off's conversation in the Genie Agent; grade reads it as the app, which
# the Genie API allows only with CAN MANAGE on the space (list_conversations include_all). The one reason, set by
# tracing/handoff.py and read by the row check (scorers/exact.py). A row stored before it carries the retired evaluation
# identity's reason, which reads as this one.
HANDOFF_NO_ACCESS = "no_access:app_sp.genie_agents.can_manage"
HANDOFF_NO_ACCESS_LEGACY = "no_access:eval_sp.genie_agents.can_view"


def handoff_unreadable(path_reasons) -> bool:
    """Whether an observation's path reasons say its hand-off couldn't be read (the reason, or its legacy form)."""
    reasons = path_reasons or []
    return HANDOFF_NO_ACCESS in reasons or HANDOFF_NO_ACCESS_LEGACY in reasons


# Observation 1.34: a cited Genie Agent whose Genie One path has no hand-off step, with no
# conversation of that agent in the ask's window. Recorded by the claim step; grade never re-reads it, and the row check
# grades Genie One's own SQL, not handoff_unread.
HANDOFF_NO_STEP = "handoff_no_step"


def handoff_no_step(obs: "Observation") -> bool:
    """Whether the observation's path is known and holds no hand-off step (its Genie One path never handed off)."""
    return obs.path is not None and not any(event.kind == "handoff" for event in obs.path)


def incomplete_reason(r: dict, item_id: str | None) -> str | None:
    """None only when a ``genie_get_query_result`` result is shown complete (the slice-004
    allow-list): its own item, ``statement_state`` SUCCEEDED and ``ready`` true (stated, never
    defaulted), ``truncated`` false (stated), at least one column, ``rows`` a list of rows each
    exactly the columns' width, and ``total_row_count`` equal to the rows when it is given (the
    serving contract allows null: then ``truncated: false`` says the rows are all of them).
    Otherwise the condition that failed."""
    state = r.get("statement_state")
    if not item_id or r.get("item_id") != item_id:
        return "another item's result"
    if not (isinstance(state, str) and state.upper() == "SUCCEEDED") or r.get("ready") is not True:
        return "not stated succeeded and ready"
    if r.get("truncated") is not False:
        return "not stated untruncated"
    columns, rows = r.get("columns"), r.get("rows")
    if not isinstance(columns, list) or not columns:
        return "no columns"
    if not isinstance(rows, list) or any(not isinstance(row, list) or len(row) != len(columns) for row in rows):
        return "a row isn't the columns' width"
    total = r.get("total_row_count")
    if total is not None and (not isinstance(total, int) or isinstance(total, bool) or total != len(rows)):
        return "row count differs from the rows returned"
    return None


def query_result_from_mcp(payload: dict, *, order_sensitive: bool = False, spec: list[dict] | None = None) -> QueryResult:
    """One ``genie_get_query_result`` structured result as a QueryResult.

    ``spec`` is the reference's normalization (``rows.reference_spec``); with it the hash of
    all rows follows the same rule the row check uses.
    """
    columns = [{"name": c.get("name", ""), "type_text": c.get("type_text")} for c in payload.get("columns") or []]
    rows = payload.get("rows") or []
    total = payload.get("total_row_count")
    try:
        digest = rows_hash(columns, rows, order_sensitive=order_sensitive, spec=spec)
    except ValueOverflow:  # a cell too wide to write at its scale: no hash; the row check grades it value_overflow (JR-1 P1-5)
        digest = ""
    return QueryResult(
        item_id=payload["item_id"],
        columns=[Column(**c) for c in columns],
        row_count=total if isinstance(total, int) else len(rows),
        rows_sample=rows[:SAMPLE_ROWS],
        rows_hash=digest,
    )


def observation_from_polls(
    *,
    run_id: str,
    question_id: str,
    repeat: int,
    identity: str,
    asked_at: datetime,
    polls: list[dict],
    query_results: list[dict] = (),
    conversation_id: str | None = None,
    response_id: str | None = None,
    completed_at: datetime | None = None,
    error: ObservationError | None = None,
    workspace_host: str | None = None,
    order_sensitive: bool = False,
    raw_ref: str | None = None,
    polls_sent: int | None = None,
    spec: list[dict] | None = None,
    error_at: datetime | None = None,  # observation 1.6: kept only on an error repeat
    settled_at: datetime | None = None,  # 1.14: kept only on a repeat stopped before its answer
    settle_expired_at: datetime | None = None,
) -> Observation:
    """Build the Observation for one ask from the structured content of each poll, in order.

    ``error`` set means the engine stopped the repeat (status ``error``); otherwise the
    final poll's status is used. ``polls_sent`` counts a poll that errored, which has
    no content in ``polls``. Evidence accumulates across polls: query items, the deep link
    and the answer are kept from the latest poll that carried them. An error after the
    answer finished (a result fetch) still fails the repeat but keeps what was collected.
    """
    final = polls[-1] if polls else {}
    deep_link = last_value(polls, "deep_link")
    answer = last_value(polls, "final_answer")
    host = workspace_host or host_of(deep_link)
    if error is not None:
        status = "error"
    else:
        status = final.get("status")
        if status not in FINAL_STATUSES:
            raise ValueError(f"the last poll has no final status: {status!r}")
    finished = error is None or (completed_at is not None and final.get("status") in FINAL_STATUSES)
    items = [
        QueryItem(item_id=q["item_id"], sql=q.get("sql") or "", source="mcp")
        for q in (collect_query_items(polls) if finished else [])
    ]
    # The allow-list: only a result shown complete is stored. An incomplete one is
    # left out and named in path_reasons, so the row check knows a result set was incomplete.
    complete = [r for r in query_results if incomplete_reason(r, r.get("item_id")) is None] if finished else []
    reasons = [RESULT_SET_INCOMPLETE] if finished and len(complete) < len(query_results) else None
    return Observation(
        run_id=run_id,
        question_id=question_id,
        repeat=repeat,
        identity=identity,
        conversation_id=conversation_id or final.get("conversation_id"),
        response_id=response_id or final.get("response_id"),
        status=status,
        error=error,
        asked_at=asked_at,
        completed_at=completed_at if finished else None,
        error_at=error_at if status == "error" else None,
        settled_at=settled_at if not finished else None,
        settle_expired_at=settle_expired_at if not finished else None,
        latency_ms=int((completed_at - asked_at).total_seconds() * 1000) if finished and completed_at else None,
        polls=len(polls) if polls_sent is None else polls_sent,
        final_answer=answer if finished else None,
        citations=parse_citations(answer, host) if finished else [],
        progress_steps=collect_progress_steps(polls),
        query_items=items,
        result=[query_result_from_mcp(r, order_sensitive=order_sensitive, spec=spec) for r in complete],
        deep_link=deep_link,
        raw_ref=raw_ref,
        path_reasons=reasons,
    )
