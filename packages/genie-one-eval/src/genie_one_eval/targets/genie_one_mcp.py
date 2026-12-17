"""Genie One over MCP through Unity Gateway (contract serving/genie_one_mcp.yaml@1).

The only module that calls Genie One. Every request goes to the gateway MCP
service path below, never to the deprecated per-space endpoint.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Mapping, Protocol
from urllib.parse import unquote, urlsplit

from genie_one_eval import __version__
from genie_one_eval.contracts.observation import (
    FINAL_STATUSES,
    GUARDRAIL_REFUSED,
    GUARDRAIL_WORDS,
    Observation,
    ObservationError,
    QueryResult,
    collect_query_items,
    incomplete_reason,
    observation_from_polls,
    query_result_from_mcp,
)
from genie_one_eval.contracts.run import MAX_CONCURRENCY
from genie_one_eval.errors import PreflightError
from genie_one_eval.jobs import execution_limits
from genie_one_eval.targets.base import RawSink

_log = logging.getLogger("genie_one_eval.targets.genie_one_mcp")

GATEWAY_PATH = "/ai-gateway/mcp-services/system.ai.genie_one_mcp"
PROTOCOL_VERSION = "2025-06-18"
POLL_INTERVAL_S = 4.0
MAX_POLLS = 60
SETTLE_POLLS = 30  # serving contract 1.3: the bounded wait after a stop, 2 minutes at the poll interval
BACKOFF_S = (1, 2, 4, 8, 16)
MAX_RESULT_POLLS = 15
REQUEST_TIMEOUT_S = 120.0
CANCEL_RESERVE_S = 12
# The tools the probe expects (the SPK-06 tools/list; serving/genie_one_mcp.yaml calls all four,
# the cancel only after the last poll from 1.1).
GENIE_ONE_TOOLS = ("genie_ask", "genie_poll_response", "genie_get_query_result", "genie_cancel_response")
GUARDRAIL_CODE = -32003  # FD-17 (serving genie_one_mcp X.next): the gateway policy's refusal, the only code it maps
TARGET_NAME = "mcp"  # the observation's target (observation 1.31, uc)

# (force_refresh) -> bearer token. Called before every request, so a provider
# that refreshes ahead of expiry keeps a run going past one token's lifetime.
TokenProvider = Callable[[bool], str]


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: Mapping[str, str]  # lower-case names
    text: str


class Transport(Protocol):
    def post(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> HttpResponse: ...


class TransportError(Exception):
    """The request didn't get an HTTP response (connection reset, timeout...)."""


# No raw request names MLflow (W-08 part 2, qa W-4): a trace or experiment is deleted only through
# tracing/build.py replace_trace, never over REST, even by the two transports allowed raw HTTP
# (test_s005_raw_http_guard). Its own class, so no back-off retries it.
MLFLOW_SEGMENT = "mlflow"
DECODE_ROUNDS = 4  # a path still changing after this many percent-decodes has no stable form


class RawPathRefused(Exception):
    """A raw request whose path names MLflow, or has no stable form: it is never sent."""


def normalised_path(url: str) -> str | None:
    """The path as a server reads it, for the comparison (qa W-4 rerun S-1): percent-decoded until
    stable, each segment's ``;`` parameters dropped, lower case, dot segments resolved and ``//``
    collapsed. None when it doesn't reach a stable form, or still holds ``%`` after decoding (an
    escape that isn't one): such a path is refused, never guessed."""
    path = urlsplit(url).path
    for _ in range(DECODE_ROUNDS):
        decoded = unquote(path)
        if decoded == path:
            break
        path = decoded
    else:
        return None
    if "%" in path:
        return None
    segments: list[str] = []
    for segment in path.split("/"):
        segment = segment.split(";", 1)[0].lower()
        if segment in ("", "."):
            continue
        if segment == "..":
            if segments:
                segments.pop()
            continue
        segments.append(segment)
    return "/" + "/".join(segments)


def refuse_mlflow_path(url: str) -> None:
    path = normalised_path(url)
    if path is None:
        raise RawPathRefused("a raw request's path has no stable form")
    if MLFLOW_SEGMENT in path.split("/"):
        raise RawPathRefused("a raw request may not name MLflow")


class HttpxTransport:
    def __init__(self, client=None):
        import httpx

        self._httpx = httpx
        self._client = client or httpx.Client()

    def post(self, url, headers, body, timeout):
        refuse_mlflow_path(url)
        try:
            r = self._client.post(url, headers=dict(headers), content=body, timeout=timeout)
        except self._httpx.HTTPError as exc:
            raise TransportError(str(exc)) from exc
        return HttpResponse(r.status_code, {k.lower(): v for k, v in r.headers.items()}, r.text)


def sdk_token_provider(workspace_client) -> TokenProvider:
    """Bearer tokens from a Databricks SDK client; the SDK refreshes OAuth tokens before they expire."""

    lock = threading.Lock()

    def provider(force_refresh: bool) -> str:
        config = workspace_client.config
        if force_refresh:
            # The SDK caches the token inside its header factory; rebuilding the factory from the
            # configured credentials strategy drops the cached token, so the next call fetches anew.
            with lock:
                config.init_auth()
        headers = config.authenticate()
        return headers["Authorization"].split(" ", 1)[1]

    return provider


NO_ASK_IDS = "genie_ask returned no conversation_id or response_id, so there is nothing to poll"


class McpCallError(Exception):
    def __init__(self, code: str, message: str, retryable: bool):
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable

    def as_error(self) -> ObservationError:
        return ObservationError(code=self.code, message=self.message, retryable=self.retryable)


def user_agent(run_id: str, question_id: str, repeat: int) -> str:
    """The gateway join key."""
    return f"genie-one-eval/{__version__} (run={run_id}; q={question_id}; r={repeat})"


def parse_body(text: str, content_type: str) -> dict | None:
    """A JSON-RPC message from a JSON body or an SSE stream (the last ``data:`` event)."""
    if "text/event-stream" in (content_type or "").lower():
        events, current = [], []
        for line in text.splitlines():
            if line.startswith("data:"):
                current.append(line[5:].lstrip(" "))
            elif not line.strip() and current:
                events.append("\n".join(current))
                current = []
        if current:
            events.append("\n".join(current))
        return json.loads(events[-1]) if events else None
    return json.loads(text) if text.strip() else None


def structured(result: dict) -> dict:
    """``structuredContent`` when present, else the first text block parsed as JSON."""
    if isinstance(result.get("structuredContent"), dict):
        return result["structuredContent"]
    for block in result.get("content") or []:
        if block.get("type") == "text":
            return json.loads(block["text"])
    raise McpCallError("tool_error", "tool result has no structured or text content", False)


def _tool_text(result: dict) -> str:
    texts = [b.get("text", "") for b in result.get("content") or [] if b.get("type") == "text"]
    return "\n".join(texts) or "tool returned isError with no text"


@dataclass
class _Session:
    target: "GenieOneMcpTarget"
    user_agent: str
    session_id: str | None = None
    next_id: int = 1

    def _headers(self, token: str) -> dict[str, str]:
        h = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": self.user_agent,
        }
        if self.session_id:
            h["Mcp-Session-Id"] = self.session_id
        return h

    def send(self, method: str, params: dict | None, *, notification: bool = False, once: bool = False) -> dict | None:
        """``once``: one POST, with no token refresh and no back-off; any failure raises."""
        t = self.target
        msg: dict = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        if not notification:
            msg["id"] = self.next_id
            self.next_id += 1
        body = json.dumps(msg).encode()
        refreshed: str | None = None  # the token fetched after a 401
        retries = 0
        bounded = execution_limits.single_attempt()
        # Ordinary progress polls leave time to stop the acknowledged turn.
        # Settlement polls already set once=True and may use the reserve.
        progress = not once and params and params.get("name") == "genie_poll_response"
        once = once or bounded
        while True:
            token = refreshed or t.token_provider(False)
            timeout = REQUEST_TIMEOUT_S
            if bounded:
                left = execution_limits.remaining_seconds()
                timeout = min(timeout, left - CANCEL_RESERVE_S if progress else left)
                if timeout <= 0:
                    raise McpCallError("timeout", "Execution window is closing", False)
            try:
                resp = t.transport.post(t.url, self._headers(token), body, timeout)
            except TransportError as exc:
                code, message = "transport", str(exc)
            else:
                if resp.headers.get("mcp-session-id"):
                    self.session_id = resp.headers["mcp-session-id"]
                if resp.status == 401 and refreshed is None and not once:
                    refreshed = t.token_provider(True)
                    continue
                if 200 <= resp.status < 300:
                    return self._result(resp, notification)
                code, message = f"http_{resp.status}", resp.text[:500]
                if not (resp.status == 429 or resp.status >= 500):
                    raise McpCallError(code, message, False)
            if once or retries >= len(BACKOFF_S):
                raise McpCallError(code, message, True)
            t.sleep(BACKOFF_S[retries])
            retries += 1

    @staticmethod
    def _result(resp: HttpResponse, notification: bool) -> dict | None:
        if notification:
            return None
        msg = parse_body(resp.text, resp.headers.get("content-type", ""))
        if not msg:
            raise McpCallError("transport", "empty response to a JSON-RPC request", True)
        if msg.get("error"):
            err = msg["error"]
            # FD-17 (serving genie_one_mcp X.next): exactly -32003 is the gateway policy's refusal; its message is never kept.
            if type(err.get("code")) is int and err.get("code") == GUARDRAIL_CODE:
                raise McpCallError(GUARDRAIL_REFUSED, GUARDRAIL_WORDS, False)
            raise McpCallError("tool_error", f"{err.get('code')}: {err.get('message')}", False)
        return msg.get("result") or {}

    def initialize(self) -> None:
        self.send(
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "genie-one-eval", "version": __version__},
            },
        )
        self.send("notifications/initialized", None, notification=True)

    def call(self, name: str, arguments: dict, *, once: bool = False) -> tuple[dict, dict]:
        """(structured content, raw result) of one tool call; isError fails the repeat."""
        result = self.send("tools/call", {"name": name, "arguments": arguments}, once=once)
        if result.get("isError"):
            raise McpCallError("tool_error", _tool_text(result), False)
        return structured(result), result


_IDENTITY_SLOTS: dict[str, threading.BoundedSemaphore] = {}
_IDENTITY_LOCK = threading.Lock()


def identity_slots(identity: str) -> threading.BoundedSemaphore:
    """The process-wide slots for one evaluation identity: at most MAX_CONCURRENCY asks in flight
    for it, however many targets are built."""
    with _IDENTITY_LOCK:
        if identity not in _IDENTITY_SLOTS:
            _IDENTITY_SLOTS[identity] = threading.BoundedSemaphore(MAX_CONCURRENCY)
        return _IDENTITY_SLOTS[identity]


class GenieOneMcpTarget:
    """Asks Genie One through the Unity Gateway MCP service.

    At most ``min(concurrency, MAX_CONCURRENCY)`` asks run at once on this target, and at most
    MAX_CONCURRENCY run for one evaluation identity across every target in the process.
    """

    contract_name = "genie_one_mcp"  # the target a live turn trace records for this ask (mlflow_conventions targets)

    def __init__(
        self,
        *,
        host: str,
        workspace_id: str | None,
        token_provider: TokenProvider,
        transport: Transport | None = None,
        concurrency: int = 4,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        poll_interval: float = POLL_INTERVAL_S,
        max_polls: int = MAX_POLLS,
        history=None,  # the history client (GenieOneApi) for these credentials, when built without a workspace client
    ):
        host = host.rstrip("/")
        if "://" not in host:
            host = "https://" + host
        self.history = history
        self.host = host
        self.url = host + GATEWAY_PATH + (f"?o={workspace_id}" if workspace_id else "")
        self.token_provider = token_provider
        self.transport = transport or HttpxTransport()
        self.sleep = sleep
        self.now = now
        self.poll_interval = poll_interval
        self.max_polls = max_polls
        if concurrency < 1:
            raise ValueError("concurrency: must be at least 1")
        self.concurrency = min(concurrency, MAX_CONCURRENCY)
        self._slots = threading.BoundedSemaphore(self.concurrency)
        self._attempts: set[tuple[str, str]] = set()
        self._attempt_lock = threading.Lock()

    @classmethod
    def from_workspace_client(cls, workspace_client, *, concurrency: int = 4, **kwargs) -> "GenieOneMcpTarget":
        target = cls(
            host=workspace_client.config.host,
            workspace_id=str(workspace_client.get_workspace_id()),
            token_provider=sdk_token_provider(workspace_client),
            concurrency=concurrency,
            **kwargs,
        )
        target.workspace_client = workspace_client
        return target

    workspace_client = None  # set by from_workspace_client: the asks' credentials

    def history_api(self):
        """The Genie One API client with the asks' credentials: the one given, else one built on
        the same workspace client, else None (clearing then fails closed). For ``eval_sp`` the
        pipeline gives one built on the evaluation identity's client, whose ``expected_principal``
        is the confirmed client-id; one built here has none, so ``eval_sp``
        clearing through it is ``forbidden``."""
        if self.history is not None:
            return self.history
        if self.workspace_client is None:
            return None
        from genie_one_eval.targets.genie_one_api import GenieOneApiClient

        return GenieOneApiClient.from_workspace_client(self.workspace_client)

    def list_tools(self, *, run_id: str = "-", question_id: str = "-", repeat: int = 0) -> list[str]:
        s = _Session(self, user_agent(run_id, question_id, repeat))
        s.initialize()
        return [t["name"] for t in (s.send("tools/list", {}) or {}).get("tools", [])]

    def probe(self, *, run_id: str = "-") -> dict:
        """The read-only access probe: initialize, then tools/list, never an ask.

        ``ok``: the four Genie One tools are listed. ``missing``: HTTP 401 or 403 (after the one
        token refresh), or a tool absent. ``unknown``: a timeout or any other error.
        """
        try:
            tools = self.list_tools(run_id=run_id)
        except McpCallError as exc:
            http = int(exc.code[5:]) if exc.code.startswith("http_") and exc.code[5:].isdigit() else None
            return {"status": "missing" if http in (401, 403) else "unknown", "http_status": http, "tools": []}
        except Exception:  # an unexpected failure must not stop the run
            return {"status": "unknown", "http_status": None, "tools": []}
        ok = all(t in tools for t in GENIE_ONE_TOOLS)
        return {"status": "ok" if ok else "missing", "http_status": 200, "tools": tools}

    def ask(
        self,
        question: str,
        *,
        identity: str,
        run_id: str,
        question_id: str,
        repeat: int,
        conversation_id: str | None = None,
        order_sensitive: bool = False,
        raw_sink: RawSink | None = None,
        spec: list[dict] | None = None,
    ) -> Observation:
        with self._slots, identity_slots(identity):
            obs = self._ask(
                question, identity, run_id, question_id, repeat, conversation_id, order_sensitive, raw_sink, spec
            )
        return obs.model_copy(update={"target": TARGET_NAME})  # Every observation records its target

    def _ask(self, question, identity, run_id, question_id, repeat, conversation_id, order_sensitive, raw_sink, spec):
        single = execution_limits.single_attempt()
        if single:
            # Local duplicate guard only. The child DAG, not this process, owns the list of questions.
            key = (run_id, question_id)
            with self._attempt_lock:
                if type(repeat) is not int or repeat != 1 or conversation_id is not None or key in self._attempts:
                    raise PreflightError("single_attempt: repeat or conversation refused")
                self._attempts.add(key)
        session = _Session(self, user_agent(run_id, question_id, repeat))
        asked_at = self.now()
        polls: list[dict] = []
        results: list[dict] = []
        completed_at = None
        error = None
        error_at = None  # observation 1.6: when ask recorded the error
        last_poll_at = None  # when the last poll returned, a timeout's error_at
        raw_ref = None
        conv = resp_id = None
        polls_sent = 0
        try:
            session.initialize()
            args = {"question": question}
            if conversation_id:
                args["conversation_id"] = conversation_id
            start, start_raw = session.call("genie_ask", args, once=single)
            # serving 1.5: every later call names the ids this ask returned, never the conversation it sent
            conv, resp_id = start.get("conversation_id"), start.get("response_id")
            if not (isinstance(conv, str) and conv and isinstance(resp_id, str) and resp_id):
                raise McpCallError("tool_error", NO_ASK_IDS, False)
            final_raw = None
            if start.get("status") in FINAL_STATUSES:  # streaming hosts answer in the ask itself
                polls.append(start)
                polls_sent = 1
                final_raw = start_raw
            else:
                for _ in range(self.max_polls):
                    if single and execution_limits.remaining_seconds() <= CANCEL_RESERVE_S + self.poll_interval:
                        raise McpCallError("timeout", "Execution window is closing", False)
                    self.sleep(self.poll_interval)
                    polls_sent += 1
                    poll, poll_raw = session.call("genie_poll_response", {"conversation_id": conv, "response_id": resp_id})
                    last_poll_at = self.now()
                    polls.append(poll)
                    if poll.get("status") in FINAL_STATUSES:
                        final_raw = poll_raw
                        break
            if final_raw is None:
                timed_out_at = last_poll_at  # before the cancel, which may take its own time
                if not single:
                    self._cancel(session, conv, run_id, question_id, repeat)
                error_at = timed_out_at
                raise McpCallError("timeout", f"No final status after {self.max_polls} polls", True)
            completed_at = self.now()
            try:
                for item in collect_query_items(polls):  # every item any poll carried
                    r = self._query_result(session, conv, resp_id, item["item_id"])
                    if r is not None:
                        results.append(r)
            except McpCallError as exc:
                # A fetch error fails the repeat (serving contract), but the answer is complete:
                # the evidence and the raw final poll collected so far are kept.
                error, error_at = exc.as_error(), self.now()
            if raw_sink is not None:
                raw_ref = raw_sink(final_raw)
        except McpCallError as exc:
            error = exc.as_error()
            if error_at is None:  # a timeout has its own; any other error is recorded now
                error_at = self.now()
        settled_at = settle_expired_at = None
        if error is not None and completed_at is None:
            if single and isinstance(conv, str) and conv and isinstance(resp_id, str) and resp_id:
                self._cancel(session, conv, run_id, question_id, repeat)
            settled_at, settle_expired_at = self._settle(session, conv, resp_id)
        return observation_from_polls(
            run_id=run_id,
            question_id=question_id,
            repeat=repeat,
            identity=identity,
            asked_at=asked_at,
            polls=polls,
            query_results=results,
            conversation_id=conv,
            response_id=resp_id,
            completed_at=completed_at,
            error=error,
            error_at=error_at,
            workspace_host=self.host.split("://", 1)[1],
            order_sensitive=order_sensitive,
            raw_ref=raw_ref,
            polls_sent=polls_sent,
            spec=spec,
            settled_at=settled_at,
            settle_expired_at=settle_expired_at,
        )

    def _settle(self, session: _Session, conv: str | None, resp_id: str | None) -> tuple[datetime | None, datetime | None]:
        """The settle wait (serving contract 1.3): after a stop, poll until the response is shown
        final, at most SETTLE_POLLS times. Returns (settled_at, None), or (None, settle_expired_at)
        when no poll showed it final or there is no response to poll. A poll that errors counts and
        isn't retried; nothing a poll returns changes the repeat."""
        if not (conv and resp_id):
            return None, self.now()
        for _ in range(SETTLE_POLLS):
            if execution_limits.single_attempt() and execution_limits.remaining_seconds() <= self.poll_interval:
                return None, self.now()
            self.sleep(self.poll_interval)
            try:
                poll, _ = session.call("genie_poll_response", {"conversation_id": conv, "response_id": resp_id},
                                       once=True)
            except Exception:  # an error, an isError result or an unparseable reply: not shown final
                continue
            if poll.get("status") in FINAL_STATUSES:
                return self.now(), None
        return None, self.now()

    @staticmethod
    def _cancel(session: _Session, conv: str | None, run_id: str, question_id: str, repeat: int) -> None:
        """One best-effort ``genie_cancel_response`` after the last poll (serving contract 1.1). A
        failure (HTTP error, isError, no answer in time) is logged and changes nothing on the
        observation, which observation 1.2 has no field for; never retried."""
        if not conv:
            _log.warning("genie_cancel_response skipped, no conversation_id (run=%s, question=%s, repeat=%s)",
                         run_id, question_id, repeat)
            return
        try:
            session.call("genie_cancel_response", {"conversation_id": conv}, once=True)
        except Exception as exc:  # best effort: no cancel failure may change the repeat
            code = exc.code if isinstance(exc, McpCallError) else "bad_response"  # an unparseable reply
            _log.warning("genie_cancel_response failed (run=%s, question=%s, repeat=%s): %s",
                         run_id, question_id, repeat, code)

    def fetch_result(
        self,
        *,
        conversation_id: str,
        response_id: str,
        item_id: str,
        identity: str,
        run_id: str,
        question_id: str,
        repeat: int,
        order_sensitive: bool = False,
        spec: list[dict] | None = None,
    ) -> QueryResult | ObservationError | None:
        """Grade re-fetches a large result whose ask had no reference spec to hash it with.

        A tool error or exhausted retries comes back as the error that fails the repeat
        (serving contract), as it would during the ask; None when no complete result came back.
        """
        with self._slots, identity_slots(identity):
            session = _Session(self, user_agent(run_id, question_id, repeat))
            try:
                session.initialize()
                r = self._query_result(session, conversation_id, response_id, item_id)
            except McpCallError as exc:
                return exc.as_error()
        if r is None or incomplete_reason(r, item_id) is not None:
            return None
        return query_result_from_mcp(r, order_sensitive=order_sensitive, spec=spec)

    def _query_result(self, session: _Session, conv: str, resp_id: str, item_id: str) -> dict | None:
        """The item's result once it is stated ready and SUCCEEDED, or its last answer when it never
        is; None when its statement failed. Completeness is the builder's to judge
        (``incomplete_reason``): an incomplete result is left out and named, never stored."""
        args = {"conversation_id": conv, "response_id": resp_id, "item_id": item_id}
        r = None
        for _ in range(MAX_RESULT_POLLS):
            r, _ = session.call("genie_get_query_result", args)
            state = r.get("statement_state")
            state = state.upper() if isinstance(state, str) else None
            if state in ("FAILED", "CANCELED", "CLOSED"):
                return None  # the item's statement failed; the row check reports no result
            if r.get("ready") is True and state == "SUCCEEDED":
                break
            self.sleep(self.poll_interval)
        if r is None:
            return None
        r.setdefault("item_id", item_id)
        reason = incomplete_reason(r, item_id)
        if reason is not None:
            _log.warning("genie_get_query_result not shown complete (item=%s): %s", item_id, reason)
        return r
