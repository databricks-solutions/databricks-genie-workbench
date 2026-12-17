"""Task 6A.3: Genie One Eval Advisor Agent mode transport (contract serving/eval_advisor.yaml@2.1).

Calls ONLY the configured Genie Agent Responses API in Agent mode:
- POST /api/2.0/genie/agents/{agent_id}/responses (one user message, execution_mode=STANDARD)
- POST /api/2.0/genie/agents/{agent_id}/conversations/{conversation_id}/responses/{response_id}/cancel

Security & reliability invariants:
1. Caller OBO token ONLY (`genie` scope). NEVER falls back to app SP credentials and NEVER escalates
   to an asking group. Token is held strictly for the duration of one HTTP call.
2. Zero automatic paid retries on ambiguous transport/network errors.
3. Strict fragmented SSE parser:
   - Handles arbitrary byte chunk boundaries across UTF-8 characters, lines, and `\n\n` delimiters.
   - Enforces bounded byte and event ceilings (`max_bytes`, `max_events`) fail-closed.
   - Validates matching `conversation_id` and `response_id` across frames.
   - Requires a strictly increasing `sequence_number` on every event.
   - Rejects ANY interactive tool call, approval request, or sign-in/consent event fail-closed.
   - Requires terminal `response.completed` with a validated final assistant message; rejects
     `response.incomplete`, `response.failed`, or truncated streams.
4. Explicit cancel endpoint distinguishes confirmed stop from unconfirmed stop.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, field
from time import monotonic
from typing import Any, Protocol
from urllib.parse import quote, urlsplit

from genie_one_eval.targets.genie_one_api import HttpxApiTransport

DEFAULT_MAX_STREAM_BYTES = 262_144
DEFAULT_MAX_STREAM_EVENTS = 2_000
DEFAULT_TIMEOUT_S = 60.0

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")

# Events that indicate an interactive tool, approval, or sign-in flow — ALWAYS rejected fail-closed!
FORBIDDEN_EVENT_PREFIXES: tuple[str, ...] = (
    "response.function_call",
    "response.mcp_approval",
    "response.approval",
    "response.oauth",
    "response.signin",
    "response.sign_in",
    "response.requires_action",
)
FORBIDDEN_ITEM_TYPES: frozenset[str] = frozenset({
    "mcp_call",
    "elicitation",
    "mcp_approval_request",
    "approval_request",
    "oauth_consent",
    "sign_in_request",
    "user_approval",
})
_ITEM_EVENTS = frozenset({"response.output_item.added", "response.output_item.updated", "response.output_item.done"})
_RESPONSE_STATUSES = {
    "response.created": "in_progress",
    "response.in_progress": "in_progress",
    "response.completed": "completed",
    "response.failed": "failed",
    "response.incomplete": "incomplete",
}


class EvalAdvisorError(Exception):
    """Fail-closed transport or protocol error from the Eval Advisor Agent mode client.

    Built by ``advisor_error`` (no ``__init__`` override, matching test_wi_m2_29's reflection guard).
    """

    code: str
    status: int | None


def advisor_error(code: str, status: int | None = None, detail: str | None = None) -> EvalAdvisorError:
    exc = EvalAdvisorError(detail or code)
    exc.code = code
    exc.status = status
    return exc


@dataclass(frozen=True)
class EvalAdvisorConfig:
    """Admin-qualified runtime binding. The warehouse is pinned here, never overridden in a turn."""

    workspace_host: str
    agent_id: str
    warehouse_id: str
    definition_hash: str | None = None
    manifest_hash: str | None = None


@dataclass(frozen=True)
class AdvisorStreamResult:
    """Validated final result from one completed Agent mode SSE stream."""

    response_id: str
    conversation_id: str
    final_text: str
    # Legacy search hints only. A completed search establishes neither a citation nor document identity.
    retrieved_guide_ids: tuple[str, ...] = ()
    status: str = "completed"
    event_count: int = 0
    bytes_read: int = 0


@dataclass(frozen=True)
class AdvisorCancelOutcome:
    """Outcome of an explicit upstream cancel call."""

    confirmed: bool
    status: str  # cancelled | cancel_unconfirmed | already_finished
    detail: str


class AdvisorHttpStreamResponse(Protocol):
    status_code: int

    def iter_bytes(self) -> Iterable[bytes]:
        ...


class AdvisorHttpTransport(Protocol):
    def post_stream(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Mapping[str, Any],
        timeout_s: float,
    ) -> AdvisorHttpStreamResponse:
        ...

    def post_json(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Mapping[str, Any] | None,
        timeout_s: float,
    ) -> tuple[int, dict[str, Any] | None]:
        ...


@dataclass
class _HttpxResponse:
    response: Any
    resources: ExitStack
    deadline: float

    @property
    def status_code(self) -> int:
        return self.response.status

    def iter_bytes(self) -> Iterator[bytes]:
        for chunk in self.response.iter_bytes():
            if monotonic() > self.deadline:
                raise advisor_error("upstream_timeout", status=502)
            yield chunk
        if monotonic() > self.deadline:
            raise advisor_error("upstream_timeout", status=502)

    def close(self) -> None:
        self.resources.close()


@dataclass(frozen=True)
class HttpxAdvisorTransport:
    """Explicitly injected only. Isolate each viewer's connection and cookies; never retry a POST."""

    contain_diagnostics: Callable[[], AbstractContextManager]
    transport: Any = None  # The offline boundary is httpx.MockTransport, below the HTTP client.

    def _open(self, url, headers, body, timeout_s, media_type):
        deadline = monotonic() + timeout_s
        with ExitStack() as resources:
            # The request handler may have exited before this worker starts. Keep
            # HTTP diagnostics withheld through stream consumption and both closes.
            resources.enter_context(self.contain_diagnostics())
            # Reuse the engine's raw-HTTP boundary and path guard only, not Genie One's
            # endpoints, authentication, retries or response recovery.
            client = HttpxApiTransport(transport=self.transport, trust_env=False)
            resources.callback(client.close)
            response = client.open_stream(
                "POST", url, {**headers, "Accept-Encoding": "identity"}, timeout_s,
                body=json.dumps(body, separators=(",", ":")).encode() if body is not None else None,
            )
            resources.callback(response.close)
            if response.status == 200 and (
                response.headers.get("content-type", "").partition(";")[0].strip().lower() != media_type
                or response.headers.get("content-encoding", "identity").lower() != "identity"
            ):
                raise advisor_error("unexpected_response_format", status=502)
            return _HttpxResponse(response, resources.pop_all(), deadline)

    def post_stream(self, url, *, headers, body, timeout_s):
        return self._open(url, headers, body, timeout_s, "text/event-stream")

    def post_json(self, url, *, headers, body, timeout_s):
        response = self._open(url, headers, body, timeout_s, "application/json")
        try:
            if response.status_code != 200:
                return response.status_code, None
            raw = bytearray()
            for chunk in response.iter_bytes():
                if len(raw) + len(chunk) > DEFAULT_MAX_STREAM_BYTES:
                    return response.status_code, None
                raw.extend(chunk)
            payload = json.loads(raw, object_pairs_hook=_unique_fields)
            return response.status_code, payload if isinstance(payload, dict) else None
        finally:
            response.close()


def _validate_id(value: str, label: str) -> str:
    if not isinstance(value, str) or not _SAFE_ID_RE.fullmatch(value):
        raise advisor_error(f"invalid_{label}", status=400)
    return value


def _normalize_host(workspace_host: str) -> str:
    parsed = urlsplit(workspace_host.strip())
    if (parsed.scheme != "https" or not re.fullmatch(r"[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+", parsed.netloc)
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
        raise advisor_error("invalid_workspace_host", status=400)
    return f"https://{parsed.netloc}"


def agent_responses_path(agent_id: str) -> str:
    aid = _validate_id(agent_id, "agent_id")
    return f"/api/2.0/genie/agents/{quote(aid, safe='')}/responses"


def agent_cancel_path(agent_id: str, conversation_id: str, response_id: str) -> str:
    aid = _validate_id(agent_id, "agent_id")
    cid = _validate_id(conversation_id, "conversation_id")
    rid = _validate_id(response_id, "response_id")
    return (
        f"/api/2.0/genie/agents/{quote(aid, safe='')}"
        f"/conversations/{quote(cid, safe='')}/responses/{quote(rid, safe='')}/cancel"
    )


def require_caller_obo_token(token: str | None) -> str:
    """Enforce caller OBO token only — zero app SP fallback."""
    cleaned = (token or "").strip()
    if not cleaned:
        raise advisor_error("missing_caller_obo_token", status=401)
    return cleaned


def build_agent_request_body(
    *,
    input_text: str,
    conversation_id: str | None = None,
) -> dict[str, Any]:
    """The Agent mode API always streams. It accepts one user message, not a Genie One payload."""
    text = (input_text or "").strip()
    if not text:
        raise advisor_error("empty_input", status=400)
    if len(text.encode("utf-8")) > 25_000:
        raise advisor_error("input_too_large", status=400)
    payload: dict[str, Any] = {
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}]}],
        "execution_mode": "STANDARD",
        "enable_viz": False,
    }
    if conversation_id is not None:
        payload["conversation_id"] = _validate_id(conversation_id, "conversation_id")
    return payload


def _iter_sse_frames(
    chunks: Iterable[bytes],
    *,
    max_bytes: int,
    max_events: int,
) -> Iterator[tuple[str | None, str, int]]:
    """Decode arbitrarily fragmented UTF-8 byte chunks into `(event_name, data_str, total_bytes)` frames."""
    buf = bytearray()
    total_bytes = 0
    event_count = 0

    def _emit_frame(raw_frame: bytes) -> tuple[str | None, str, int] | None:
        nonlocal event_count
        text = raw_frame.decode("utf-8")
        event_name: str | None = None
        data_lines: list[str] = []
        for line in text.split("\n"):
            line = line.removesuffix("\r")
            if not line or line.startswith(":"):
                continue
            if line.startswith("event:"):
                if event_name is not None:
                    raise advisor_error("duplicate_event_type", status=502)
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].removeprefix(" "))
        if not data_lines and event_name is None:
            return None
        event_count += 1
        if event_count > max_events:
            raise advisor_error("stream_event_limit_exceeded", status=502)
        return (event_name, "\n".join(data_lines), total_bytes)

    for chunk in chunks:
        if not isinstance(chunk, (bytes, bytearray)):
            raise advisor_error("invalid_stream_chunk", status=502)
        total_bytes += len(chunk)
        if total_bytes > max_bytes:
            raise advisor_error("stream_byte_limit_exceeded", status=502)
        buf.extend(chunk)
        # Normalize CRLF frame boundaries safely without losing partial CR at end of chunk
        while True:
            idx_lf = buf.find(b"\n\n")
            idx_crlf = buf.find(b"\r\n\r\n")
            if idx_lf == -1 and idx_crlf == -1:
                break
            if idx_crlf != -1 and (idx_lf == -1 or idx_crlf < idx_lf):
                raw_frame = bytes(buf[:idx_crlf])
                del buf[: idx_crlf + 4]
            else:
                raw_frame = bytes(buf[:idx_lf])
                del buf[: idx_lf + 2]
            try:
                frame = _emit_frame(raw_frame)
            except UnicodeDecodeError as exc:
                raise advisor_error("invalid_utf8_stream", status=502) from exc
            if frame is not None:
                yield frame

    if buf.strip():
        raise advisor_error("truncated_sse_frame", status=502)


# The Agent's own managed tools: SQL over its views, and (found live) content_search over its attached
# guide volume. Opaque activity: their arguments and outputs are never read. Any other tool refuses the reply.
MANAGED_CALLS: frozenset[str] = frozenset({"execute_sql", "content_search"})


def _item_kind(item: Any) -> str:
    """Managed SQL is opaque activity. Workbench never consumes the SQL or its result."""
    if not isinstance(item, Mapping) or not isinstance(item.get("type"), str):
        raise advisor_error("malformed_output_item", status=502)
    kind = item["type"]
    if kind in FORBIDDEN_ITEM_TYPES or (kind == "function_call" and item.get("name") not in MANAGED_CALLS):
        raise advisor_error("forbidden_interactive_item", status=502)
    if kind not in {"message", "reasoning", "function_call", "function_call_output", "guide_retrieval", "file_search_call"}:
        raise advisor_error("unknown_output_item", status=502)
    return kind


def _completed_item_digest(item: Mapping[str, Any]) -> bytes:
    """Compare the entire finished item without retaining intermediate text, SQL or results."""
    if item.get("status", "completed") != "completed" or item.get("error") is not None:
        raise advisor_error("unfinished_output_item", status=502)
    encoded = json.dumps(item, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).digest()


def _extract_final_answer(
    response_obj: Mapping[str, Any], indexed: dict[int, dict[str, str]], finished: dict[int, bytes],
) -> str:
    """Read only assistant output_text. No managed annotation format is qualified for citations."""
    output = response_obj.get("output")
    if response_obj.get("error") is not None or not isinstance(output, list) or not output:
        raise advisor_error("missing_final_output", status=502)

    # Found live: the published API streams reasoning items that its terminal output omits. Such an item
    # carries an ID and is never consumed, so it may be absent; the rest keep their order and are matched exactly.
    terminal_ids = {item.get("id") for item in output if isinstance(item, Mapping)}
    omitted = {index for index, identity in indexed.items()
               if identity.get("type") == "reasoning" and isinstance(identity.get("id"), str) and identity["id"]
               and identity["id"] not in terminal_ids}
    if omitted:
        kept = sorted(index for index in set(indexed) | set(finished) if index not in omitted)
        renumber = {old: new for new, old in enumerate(kept)}
        indexed = {renumber[i]: v for i, v in indexed.items() if i in renumber}
        finished = {renumber[i]: v for i, v in finished.items() if i in renumber}
    if any(index >= len(output) for index in indexed):
        raise advisor_error("missing_indexed_output", status=502)
    final_parts: list[str] = []
    calls: set[str] = set()
    results: set[str] = set()
    for index, item in enumerate(output):
        itype = _item_kind(item)
        digest = _completed_item_digest(item)
        if index in finished and finished[index] != digest:
            raise advisor_error("contradictory_finished_item", status=502)
        if any(item.get(key) != value for key, value in indexed.get(index, {}).items()):
            raise advisor_error("mismatched_indexed_output", status=502)
        if itype in ("function_call", "function_call_output"):
            call = item.get("call_id")
            seen = calls if itype == "function_call" else results
            if (not isinstance(call, str) or not call or call in seen
                    or (itype == "function_call_output" and (call not in calls or item.get("id") != f"{call}_output"))):
                raise advisor_error("invalid_sql_activity", status=502)
            seen.add(call)
        if itype != "message":
            continue
        if item.get("role") != "assistant":
            continue
        phase = item.get("phase")
        if phase not in (None, "final_answer"):
            continue
        if final_parts:
            raise advisor_error("ambiguous_final_message", status=502)
        content = item.get("content")
        if not isinstance(content, list) or not content:
            raise advisor_error("empty_final_message", status=502)
        for block in content:
            if (not isinstance(block, Mapping) or block.get("type") != "output_text"
                    or not isinstance(block.get("text"), str)):
                raise advisor_error("invalid_final_content", status=502)
            final_parts.append(block["text"])

    if calls != results:
        raise advisor_error("incomplete_sql_activity", status=502)
    final_text = "\n".join(p for p in final_parts if p).strip()
    if not final_text:
        raise advisor_error("empty_final_message", status=502)
    return final_text


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise advisor_error("duplicate_sse_field", status=502)
    return fields


def _event_binding(payload: Mapping[str, Any], etype: str) -> tuple[str, str]:
    """When a frame supplies either ID, it must supply and match both."""
    response = payload.get("response")
    if etype in _ITEM_EVENTS and "response" not in payload:
        rid, cid = payload.get("response_id"), payload.get("conversation_id")
    else:
        if not isinstance(response, Mapping) or response.get("status") != _RESPONSE_STATUSES.get(etype, "in_progress"):
            raise advisor_error("invalid_response_status", status=502)
        rid, cid = response.get("id"), response.get("conversation_id")
    if not isinstance(rid, str) or not _SAFE_ID_RE.fullmatch(rid) or payload.get("response_id", rid) != rid:
        raise advisor_error("invalid_response_id", status=502)
    if not isinstance(cid, str) or not _SAFE_ID_RE.fullmatch(cid) or payload.get("conversation_id", cid) != cid:
        raise advisor_error("invalid_conversation_id", status=502)
    return cid, rid


def parse_agent_sse_stream(
    chunks: Iterable[bytes],
    *,
    expected_conversation_id: str | None = None,
    max_bytes: int = DEFAULT_MAX_STREAM_BYTES,
    max_events: int = DEFAULT_MAX_STREAM_EVENTS,
    on_created: Callable[[str, str], None] | None = None,
    on_activity: Callable[[str], None] | None = None,
) -> AdvisorStreamResult:
    """Parse and strictly validate an Agent mode SSE stream fail-closed."""
    seen_response_id: str | None = None
    seen_conversation_id: str | None = expected_conversation_id
    last_seq = -1
    terminal_response: Mapping[str, Any] | None = None
    indexed: dict[int, dict[str, str]] = {}
    finished: dict[int, bytes] = {}
    seen_done = False
    retrieved_guides: list[str] = []
    event_count = 0
    bytes_read = 0

    for event_name, data_str, bytes_read in _iter_sse_frames(
        chunks, max_bytes=max_bytes, max_events=max_events
    ):
        # Consume through EOF: a second terminal (even after [DONE]) invalidates the whole response.
        if terminal_response is not None:
            if not seen_done and event_name is None and data_str == "[DONE]":
                seen_done = True
                continue
            raise advisor_error("event_after_terminal", status=502)
        event_count += 1
        try:
            payload = json.loads(data_str, object_pairs_hook=_unique_fields)
        except json.JSONDecodeError as exc:
            raise advisor_error("malformed_sse_json", status=502) from exc
        if not isinstance(payload, Mapping):
            raise advisor_error("malformed_sse_payload", status=502)

        etype = payload.get("type", event_name)
        if not isinstance(etype, str) or (event_name is not None and event_name != etype):
            raise advisor_error("invalid_event_type", status=502)

        # Reject interactive tool / approval / sign-in requests immediately (fail closed!)
        if any(etype.startswith(pref) for pref in FORBIDDEN_EVENT_PREFIXES):
            raise advisor_error("forbidden_interactive_event", status=502)
        if etype not in _RESPONSE_STATUSES and etype not in _ITEM_EVENTS:
            raise advisor_error("unknown_event_type", status=502)
        if (seen_response_id is None) != (etype == "response.created"):
            raise advisor_error("invalid_created_transition", status=502)

        seq = payload.get("sequence_number")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
            raise advisor_error("invalid_sequence_number", status=502)
        if seq <= last_seq:
            raise advisor_error("non_monotonic_sequence_number", status=502)
        last_seq = seq

        has_binding = any(key in payload for key in ("response", "response_id", "conversation_id"))
        if etype not in _ITEM_EVENTS or has_binding:
            cid, rid = _event_binding(payload, etype)
            if seen_response_id is not None and seen_response_id != rid:
                raise advisor_error("mismatched_response_id", status=502)
            if seen_conversation_id is not None and seen_conversation_id != cid:
                raise advisor_error("mismatched_conversation_id", status=502)

        # The published API's activity frames often carry only output_index. Bind their
        # identities to the final, ID-checked response. No intermediate content is retained.
        item = payload.get("item")
        if etype in _ITEM_EVENTS:
            itype = _item_kind(item)
            # Unindexed guide hints bearing both response IDs can never prove retrieval.
            # Messages and managed calls need a unique terminal item even with those IDs.
            if not has_binding or "output_index" in payload or itype not in ("file_search_call", "guide_retrieval"):
                index = payload.get("output_index")
                if type(index) is not int or not 0 <= index < max_events:
                    raise advisor_error("invalid_output_index", status=502)
                if index in finished:
                    raise advisor_error("event_after_finished_item", status=502)
                if etype == "response.output_item.done":
                    finished[index] = _completed_item_digest(item)
                identity = indexed.setdefault(index, {})
                for key in ("type", "id", "call_id", "name", "role"):
                    if key in item and (not isinstance(item[key], str) or identity.setdefault(key, item[key]) != item[key]):
                        raise advisor_error("mismatched_indexed_output", status=502)
            if etype == "response.output_item.done" and itype in ("file_search_call", "guide_retrieval"):
                hints = item.get("section_ids")
                if isinstance(hints, list) and item.get("status") in (None, "completed"):
                    retrieved_guides.extend(s.strip() for s in hints if isinstance(s, str) and s.strip())

        if etype == "response.created":
            seen_conversation_id, seen_response_id = cid, rid
            if on_created is not None:
                on_created(cid, rid)
            if on_activity is not None:
                on_activity("Checking saved results...")
        elif etype == "response.in_progress" or etype in _ITEM_EVENTS:
            if on_activity is not None:
                on_activity("Reviewing evidence...")
        else:
            terminal_response = payload["response"]

    if terminal_response is None:
        raise advisor_error("stream_missing_completed", status=502)
    if terminal_response["status"] != "completed":
        raise advisor_error(f"upstream_response_{terminal_response['status']}", status=502)
    if not seen_response_id or not seen_conversation_id:
        raise advisor_error("stream_missing_ids", status=502)

    return AdvisorStreamResult(
        response_id=seen_response_id,
        conversation_id=seen_conversation_id,
        final_text=_extract_final_answer(terminal_response, indexed, finished),
        retrieved_guide_ids=tuple(dict.fromkeys(retrieved_guides)),
        status="completed",
        event_count=event_count,
        bytes_read=bytes_read,
    )


@dataclass
class EvalAdvisorClient:
    """Caller-OBO-only Agent mode client for the Genie One Eval Advisor.

    Single-attempt delivery (zero automatic paid retry).
    """

    config: EvalAdvisorConfig
    transport: AdvisorHttpTransport
    timeout_s: float = DEFAULT_TIMEOUT_S
    max_bytes: int = DEFAULT_MAX_STREAM_BYTES
    max_events: int = DEFAULT_MAX_STREAM_EVENTS
    _base_url: str = field(init=False)

    def __post_init__(self) -> None:
        self._base_url = _normalize_host(self.config.workspace_host)
        _validate_id(self.config.agent_id, "agent_id")
        _validate_id(self.config.warehouse_id, "warehouse_id")

    def send_turn(
        self,
        *,
        caller_obo_token: str | None,
        input_text: str,
        conversation_id: str | None = None,
        on_created: Callable[[str, str], None] | None = None,
        on_activity: Callable[[str], None] | None = None,
    ) -> AdvisorStreamResult:
        """Send ONE Advisor turn using the caller's OBO token (zero retries, zero SP fallback)."""
        token = require_caller_obo_token(caller_obo_token)
        path = agent_responses_path(self.config.agent_id)
        body = build_agent_request_body(
            input_text=input_text,
            conversation_id=conversation_id,
        )
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "text/event-stream",
            "Content-Type": "application/json",
            "User-Agent": "genie-one-eval-advisor/2.0",
        }
        resp = None
        try:
            resp = self.transport.post_stream(
                f"{self._base_url}{path}",
                headers=headers,
                body=body,
                timeout_s=self.timeout_s,
            )
            if resp.status_code != 200:
                code = {401: "caller_unauthorized", 403: "caller_unauthorized", 404: "advisor_not_found",
                        409: "conversation_busy", 429: "rate_limited"}.get(resp.status_code)
                if code:
                    raise advisor_error(code, status=resp.status_code)
                raise advisor_error(f"upstream_http_{resp.status_code}", status=502)
            return parse_agent_sse_stream(
                resp.iter_bytes(),
                expected_conversation_id=conversation_id,
                max_bytes=self.max_bytes,
                max_events=self.max_events,
                on_created=on_created,
                on_activity=on_activity,
            )
        except EvalAdvisorError:
            raise
        except Exception:  # noqa: BLE001 - transport and callback exceptions may contain private upstream text
            raise advisor_error("upstream_transport_error", status=502) from None
        finally:
            if isinstance(resp, _HttpxResponse):
                resp.close()

    def cancel_turn(
        self,
        *,
        caller_obo_token: str | None,
        conversation_id: str,
        response_id: str,
    ) -> AdvisorCancelOutcome:
        """Send explicit upstream cancel using the caller's OBO token."""
        token = require_caller_obo_token(caller_obo_token)
        path = agent_cancel_path(self.config.agent_id, conversation_id, response_id)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "genie-one-eval-advisor/2.0",
        }
        try:
            status_code, payload = self.transport.post_json(
                f"{self._base_url}{path}",
                headers=headers,
                body=None,
                timeout_s=min(self.timeout_s, 15.0),
            )
        except Exception:  # noqa: BLE001 - transport failures never prove cancellation or supply safe error text
            return AdvisorCancelOutcome(
                confirmed=False,
                status="cancel_unconfirmed",
                detail="Couldn't confirm it stopped.",
            )

        if status_code in (401, 403):
            raise advisor_error("caller_unauthorized", status=status_code)
        if (status_code == 200 and isinstance(payload, Mapping)
                and payload.get("space_id") == self.config.agent_id
                and payload.get("message_id") == response_id
                and payload.get("id", response_id) == response_id
                and payload.get("conversation_id") == conversation_id):
            state = payload.get("status")
            if state == "CANCELLED":
                return AdvisorCancelOutcome(confirmed=True, status="cancelled", detail="Stopped.")
            if state == "COMPLETED":
                return AdvisorCancelOutcome(
                    confirmed=True, status="already_finished", detail="Finished before stop completed."
                )
        return AdvisorCancelOutcome(
            confirmed=False,
            status="cancel_unconfirmed",
            detail="Couldn't confirm it stopped.",
        )
