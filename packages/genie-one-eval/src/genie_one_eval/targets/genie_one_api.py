"""The Genie One API (contract serving/genie_one_api.yaml@1).

The only module that calls ``/api/2.0/genie/one/conversations`` and ``/api/2.0/genie/one/responses``:
``history.clear_history`` lists the evaluation identity's own conversations and deletes them
through this client, and ``ApiAskTarget`` asks pinned to a timezone and a warehouse (5.2, serving/genie_one_api 1.2). It uses the asks' credentials, the MCP target's back-off and 401 refresh,
and a ``User-Agent`` carrying the run marker.

Counts only: the list parser keeps ``conversation_id`` and ``update_time`` of each item and
never reads ``title``; no log line carries a conversation ID. Every transport, HTTP and SDK
failure is converted here into ``GenieOneApiError``, whose ``reason`` is the record's reason.
"""

from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Mapping, Protocol
from urllib.parse import quote, urlencode, urlsplit

from genie_one_eval.targets.genie_one_mcp import (
    BACKOFF_S,
    REQUEST_TIMEOUT_S,
    HttpResponse,
    TokenProvider,
    TransportError,
    refuse_mlflow_path,
    sdk_token_provider,
)
from genie_one_eval.targets.genie_one_mcp import user_agent as mcp_user_agent
from genie_one_eval.contracts.observation import Observation, ObservationError, parse_citations

TARGET_NAME = "api"  # the observation's target (observation, uc): the Genie One API ask
from genie_one_eval.rules.citations import names_a_source

_log = logging.getLogger("genie_one_eval.targets.genie_one_api")

CONVERSATIONS_PATH = "/api/2.0/genie/one/conversations"
RESPONSES_PATH = "/api/2.0/genie/one/responses"  # serving/genie_one_api 1.2: the ask (POST, a text/event-stream)
PAGE_SIZE = 100  # the contract's maximum
_GET = "GET"

# The record's not_cleared reasons that come from this client (uc 1.7 runs.config_json).
PREVIEW_OFF = "preview_off"
FORBIDDEN = "forbidden"
DELETE_FAILED = "delete_failed"
ERROR = "error"


class GenieOneApiError(Exception):
    """A Genie One API call that failed for good. ``status`` is the HTTP status after the
    back-off (None for transport, SDK or parse failures); ``reason`` is the record's reason.
    Built by ``api_error`` (no ``__init__`` override, as test_wi_m2_27's reflection guard asks)."""

    reason: str
    status: int | None


def api_error(reason: str, status: int | None = None) -> GenieOneApiError:
    exc = GenieOneApiError(f"genie_one_api {reason}" + (f" (http {status})" if status is not None else ""))
    exc.reason = reason
    exc.status = status
    return exc


class GenieOneApi(Protocol):
    expected_principal: str | None  # eval_sp: the scope's client-id; app: None

    def list_page(self, *, run_id: str, page_token: str | None,
                  time_left: Callable[[], float] | None = None) -> tuple[list[dict], str | None]:
        """One page: items with ``conversation_id`` and ``update_time`` only, and the next
        page's token (None on the last page). Raises GenieOneApiError. ``time_left``: the seconds
        to the caller's deadline, which no request, timeout or back-off may outlast."""
        ...

    def send_raw(self, method: str, path: str, *, run_id: str) -> None:
        """One request on a conversations path (``conversation_path``), as the asks' identity.
        Raises GenieOneApiError. Only ``history._deleter`` names it (test_wi_m2_29_guard)."""
        ...

    def principal(self) -> str | None:
        """``current_user.me()`` with the asks' credentials. Raises GenieOneApiError."""
        ...


def conversation_path(conversation_id: str) -> str:
    """The path of one conversation, the ID quoted whole, so it can't add a path segment, a query
    or a fragment. A missing or empty ID is ``delete_failed``: nothing is sent."""
    if not isinstance(conversation_id, str) or not conversation_id:
        raise api_error(DELETE_FAILED)
    return f"{CONVERSATIONS_PATH}/{quote(conversation_id, safe='')}"


def _on_conversations(path: str) -> bool:
    """A path ``conversation_path`` builds: the conversations path and one quoted segment."""
    prefix = CONVERSATIONS_PATH + "/"
    rest = path[len(prefix):] if isinstance(path, str) and path.startswith(prefix) else ""
    return bool(rest) and not any(ch in rest for ch in "/?#")


def reason_for(method: str, status: int | None) -> str:
    """The record's reason for a call that ended with ``status`` (None: no HTTP response)."""
    if status in (401, 403):
        return FORBIDDEN
    if method != _GET:
        return DELETE_FAILED
    if status == 404:
        return PREVIEW_OFF  # the workspace preview is off: every call answers 404
    return ERROR


def listing_check(workspace_client, *, run_id: str = "-", transport=None) -> tuple[str, str | None]:
    """The preview check, as history clearing makes it. Page 1 of the conversations, with the asks' client and the
    one classifier (reason_for, through GenieOneApiError). (ok, None) when the listing answers; (missing, preview_off) on
    HTTP 404; (missing, forbidden) on 401 or 403; otherwise (unknown, error:http_<status>), or error:no_response with no
    HTTP status (a transport failure). The message of an error is never read."""
    try:
        client = GenieOneApiClient.from_workspace_client(workspace_client, transport=transport)
        client.list_page(run_id=run_id, page_token=None)
    except GenieOneApiError as exc:
        if exc.reason in (PREVIEW_OFF, FORBIDDEN):
            return "missing", exc.reason
        return "unknown", f"{ERROR}:http_{exc.status}" if exc.status is not None else f"{ERROR}:no_response"
    return "ok", None


# "genie-one-eval/<version>", from the MCP target's marker, so the version has one source.
_PRODUCT = mcp_user_agent("-", "-", 0).split(" ", 1)[0]


def user_agent(run_id: str) -> str:
    """The run marker, as for MCP (serving/genie_one_api.yaml)."""
    return f"{_PRODUCT} (run={run_id})"


class ApiTransport(Protocol):
    def request(self, method: str, url: str, headers: Mapping[str, str], timeout: float,
                body: bytes | None = None) -> HttpResponse: ...


class HttpxApiTransport:
    def __init__(self, client=None, *, transport=None, trust_env=True):
        import httpx

        self._httpx = httpx
        self._client = client or httpx.Client(transport=transport, trust_env=trust_env, follow_redirects=False)

    def close(self):
        self._client.close()

    def request(self, method, url, headers, timeout, body=None):
        refuse_mlflow_path(url)
        try:
            r = self._client.request(method, url, headers=dict(headers), timeout=timeout,
                                     **({"content": body} if body is not None else {}))
        except self._httpx.HTTPError as exc:
            raise TransportError(str(exc)) from exc
        return HttpResponse(r.status_code, {k.lower(): v for k, v in r.headers.items()}, r.text)

    def open_stream(self, method, url, headers, timeout, body=None):
        """One streamed request (the live ask): the status now, and the lines as they arrive (``_HttpxStream``)."""
        refuse_mlflow_path(url)
        try:
            request = self._client.build_request(method, url, headers=dict(headers), timeout=timeout,
                                                 **({"content": body} if body is not None else {}))
            response = self._client.send(request, stream=True)
        except self._httpx.HTTPError as exc:
            raise TransportError(str(exc)) from exc
        return _HttpxStream(response, self._httpx.HTTPError)


class _HttpxStream:
    """An open streamed response. ``lines()`` yields each line as it arrives; a read that fails mid-stream is a
    TransportError (the caller reads the response back, it never resends the POST)."""

    def __init__(self, response, http_error):
        self._response = response
        self._http_error = http_error
        self.status = response.status_code
        self.headers = {k.lower(): v for k, v in response.headers.items()}

    def lines(self):
        try:
            yield from self._response.iter_lines()
        except self._http_error as exc:
            raise TransportError(str(exc)) from exc

    def iter_bytes(self):
        """The Advisor must enforce a byte limit before decoding or splitting SSE frames."""
        try:
            yield from self._response.iter_bytes()
        except self._http_error:
            raise TransportError("stream interrupted") from None

    def close(self):
        self._response.close()


class _Buffered:
    """A whole response held as a stream: for a transport with only ``request`` (a test double, or a plain client)."""

    def __init__(self, response: HttpResponse):
        self._response = response
        self.status = response.status
        self.headers = response.headers

    def lines(self):
        yield from (self._response.text or "").split("\n")

    def close(self):
        return None


def _close(resp) -> None:
    """Release a streamed response; a whole response (HttpResponse) holds nothing to release."""
    if isinstance(resp, (_HttpxStream, _Buffered)):
        resp.close()


def parse_page(body: object) -> tuple[list[dict], str | None]:
    """(items, next_page_token) from one list response, by allow-list (serving/genie_one_api 1.1).

    Admitted: a JSON object whose ``conversations`` is a list of objects, each with a non-empty
    string ``conversation_id``, and a ``next_page_token`` that is either absent (the last page) or
    a non-empty string; or a JSON object with neither key, the empty page (proto3 JSON leaves an
    empty repeated field out). Everything else is an error: no ``conversations`` beside a token,
    ``conversations`` not a list (``null`` included), a bad item, a ``""``, null or non-string
    token, or a body that isn't an object. Only ``conversation_id`` and ``update_time`` are copied
    out (``title`` is never read); the caller decides on ``update_time``."""
    if not isinstance(body, dict):
        raise api_error(ERROR)
    has_token = "next_page_token" in body
    token = body.get("next_page_token")
    if has_token and (not isinstance(token, str) or not token):
        raise api_error(ERROR)
    if "conversations" not in body:
        if has_token:
            raise api_error(ERROR)  # a next page, but none of this one: not shown empty
        return [], None  # the empty page
    if not isinstance(body["conversations"], list):
        raise api_error(ERROR)
    items = []
    for raw in body["conversations"]:
        if not isinstance(raw, dict):
            raise api_error(ERROR)
        conversation_id = raw.get("conversation_id")
        if not isinstance(conversation_id, str) or not conversation_id:
            raise api_error(ERROR)
        items.append({"conversation_id": conversation_id, "update_time": raw.get("update_time")})
    return items, (token if has_token else None)  # absent: the last page


class GenieOneApiClient:
    """Lists the calling identity's Genie One conversations, and sends one raw request on a
    conversation's path (``send_raw``) for the deleter ``history.py`` builds."""

    def __init__(
        self,
        *,
        host: str,
        token_provider: TokenProvider,
        me: Callable[[], object],
        expected_principal: str | None = None,
        transport: ApiTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        host = host.rstrip("/")
        if "://" not in host:
            host = "https://" + host
        self.url = host + CONVERSATIONS_PATH
        self.token_provider = token_provider
        self._me = me
        self.expected_principal = expected_principal
        self.transport = transport or HttpxApiTransport()
        self.sleep = sleep

    @classmethod
    def from_workspace_client(cls, workspace_client, *, expected_principal: str | None = None,
                              transport=None, sleep=time.sleep) -> "GenieOneApiClient":
        """``workspace_client`` holds the asks' credentials (the app's, or eval_sp's)."""
        return cls(
            host=workspace_client.config.host,
            token_provider=sdk_token_provider(workspace_client),
            me=lambda: workspace_client.current_user.me(),
            expected_principal=expected_principal,
            transport=transport,
            sleep=sleep,
        )

    def _token(self, force_refresh: bool) -> str:
        try:
            return self.token_provider(force_refresh)
        except Exception:  # the SDK's credential errors: never let one escape as another type
            raise api_error(ERROR) from None

    def _send(self, method: str, url: str, run_id: str, time_left: Callable[[], float] | None = None) -> HttpResponse:
        """One call with the MCP target's policy: 401 refreshes the token once, 429, 5xx and
        transport errors back off ``BACKOFF_S``, anything else non-2xx fails at once.
        ``time_left`` (seconds to a caller's deadline): no attempt starts with none left, each
        request's timeout is capped at what is left, and no back-off pause outlasts it."""
        refreshed: str | None = None
        retries = 0
        while True:
            token = refreshed or self._token(False)
            headers = {"Authorization": f"Bearer {token}", "Accept": "application/json", "User-Agent": user_agent(run_id)}
            # Read immediately before dispatch, after the credential: a slow token lookup (or a
            # refresh after a 401) is spent from the same budget (F-065 lag fix r2).
            timeout = REQUEST_TIMEOUT_S
            if time_left is not None:
                left = time_left()
                if left <= 0:
                    raise api_error(ERROR)  # past the deadline: never sent
                timeout = min(REQUEST_TIMEOUT_S, left)
            status: int | None
            try:
                resp = self.transport.request(method, url, headers, timeout)
            except TransportError:
                status = None
            else:
                status = resp.status
                if status == 401 and refreshed is None:
                    refreshed = self._token(True)
                    continue
                if 200 <= status < 300:
                    return resp
                if not (status == 429 or status >= 500):
                    raise api_error(reason_for(method, status), status)
            if retries >= len(BACKOFF_S):
                raise api_error(reason_for(method, status), status)
            if time_left is not None and BACKOFF_S[retries] >= time_left():
                raise api_error(reason_for(method, status), status)  # the pause would outlast the deadline
            self.sleep(BACKOFF_S[retries])
            retries += 1

    def list_page(self, *, run_id: str, page_token: str | None,
                  time_left: Callable[[], float] | None = None) -> tuple[list[dict], str | None]:
        query = {"page_size": PAGE_SIZE, **({"page_token": page_token} if page_token else {})}
        resp = self._send(_GET, f"{self.url}?{urlencode(query)}", run_id, time_left)
        try:
            body = json.loads(resp.text)
        except ValueError:
            raise api_error(ERROR, resp.status) from None
        items, token = parse_page(body)
        _log.info("genie_one_api list: %d conversations on the page", len(items))
        return items, token

    def send_raw(self, method: str, path: str, *, run_id: str) -> None:
        """One request on one conversation's path, with the asks' credentials, back-off and token
        refresh. The client has no delete of its own: the deleting capability is built only in
        ``history._deleter``, which names the verb (history review r2, fail closed)."""
        if not _on_conversations(path):
            raise api_error(ERROR)  # only a path conversation_path builds
        self._send(method, self.url[: -len(CONVERSATIONS_PATH)] + path, run_id)

    def principal(self) -> str | None:
        try:
            me = self._me()
        except Exception as exc:  # SDK errors subclass OSError; convert every one here
            raise api_error(FORBIDDEN if _access_denied(exc) else ERROR) from None
        try:
            name = me.user_name
        except AttributeError:
            return None
        return name if isinstance(name, str) and name else None


def _access_denied(exc: Exception) -> bool:
    if isinstance(exc, PermissionError):
        return True
    try:
        from databricks.sdk.errors import PermissionDenied, Unauthenticated
    except ImportError:  # pragma: no cover - the SDK is a dependency
        return False
    return isinstance(exc, (PermissionDenied, Unauthenticated))


# --- The ask (serving/genie_one_api 1.2, 5.2) ------------------------------------------------------------

MAX_INPUT_BYTES = 25_000  # AskBody.input: at most 25,000 UTF-8 bytes
MAX_ZONE = 255
MAX_CONVERSATION_ID = 128
_CONVERSATION_ID = re.compile(r"^[A-Za-z0-9_-]+$")
ASK_TERMINAL = {"response.completed": "completed", "response.failed": "failed", "response.incomplete": "incomplete"}


def ask_body(question: str, *, warehouse_id: str, user_timezone: str | None = None,
             conversation_id: str | None = None) -> dict:
    """AskBody (serving 1.2): exactly ``input``, ``warehouse_id``, ``user_timezone`` (omitted when the set has none) and
    ``conversation_id`` (a follow-up turn only). Anything outside the contract is a ValueError before any request, since
    the API refuses unknown fields."""
    if not isinstance(question, str) or not question.strip():
        raise ValueError("input: must be one nonblank string")
    if len(question.encode("utf-8")) > MAX_INPUT_BYTES:
        raise ValueError("input: over 25,000 bytes")
    if not isinstance(warehouse_id, str) or not warehouse_id.strip():
        raise ValueError("warehouse_id: required")
    body: dict = {"input": question, "warehouse_id": warehouse_id}
    if user_timezone is not None:
        if not isinstance(user_timezone, str) or not user_timezone.strip() or len(user_timezone) > MAX_ZONE:
            raise ValueError("user_timezone: must be an IANA zone name")
        body["user_timezone"] = user_timezone
    if conversation_id is not None:
        if (not isinstance(conversation_id, str) or len(conversation_id) > MAX_CONVERSATION_ID
                or not _CONVERSATION_ID.match(conversation_id)):
            raise ValueError("conversation_id: not a conversation id")
        body["conversation_id"] = conversation_id
    return body


@dataclass(frozen=True)
class StreamResult:
    """One response's event stream, read to its end: the terminal status (None when the stream ends without one
    terminal event and [DONE]), the final_answer text (commentary is progress, never the answer), and the error."""

    status: str | None
    response_id: str | None = None
    conversation_id: str | None = None
    answer: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    retryable: bool | None = None


def _answer(output: dict[int, dict]) -> str | None:
    """The text of the final_answer messages, in output order; None when there is none."""
    parts: list[str] = []
    for index in sorted(output):
        item = output[index]
        if item.get("type") != "message" or item.get("phase") != "final_answer":
            continue
        for content in item.get("content") or []:
            if isinstance(content, dict) and content.get("type") == "output_text" and isinstance(content.get("text"), str):
                parts.append(content["text"])
    return "".join(parts) if parts else None


def parse_stream(text: str) -> StreamResult:
    """The event stream's events, in order. An output item at an index is replaced by each later event for it (never
    appended). Exactly one terminal event, then ``[DONE]``, makes a status; anything else is status None."""
    if not isinstance(text, str):
        return StreamResult(status=None)
    response_id = conversation_id = None
    output: dict[int, dict] = {}
    terminal: StreamResult | None = None
    done = False
    terminals = 0
    for block in text.split("\n\n"):
        data = None
        for line in block.split("\n"):
            if line.startswith("data:"):
                data = line[len("data:"):].strip()
        if data is None:
            continue
        if data == "[DONE]":
            done = True
            continue
        try:
            event = json.loads(data)
        except ValueError:
            return StreamResult(status=None)
        kind = event.get("type") if isinstance(event, dict) else None
        if kind == "response.created":
            response = event.get("response") or {}
            response_id = response.get("id") or response_id
            conversation_id = response.get("conversation_id") or conversation_id
        elif kind in ("response.output_item.added", "response.output_item.updated", "response.output_item.done"):
            index, item = event.get("output_index"), event.get("item")
            if isinstance(index, int) and isinstance(item, dict):
                output[index] = item  # replace, never append
        elif kind in ASK_TERMINAL:
            terminals += 1
            response = event.get("response") or {}
            error = response.get("error") or {}
            terminal = StreamResult(
                status=ASK_TERMINAL[kind], response_id=response.get("id") or response_id,
                conversation_id=response.get("conversation_id") or conversation_id,
                answer=_answer(output) if kind == "response.completed" else None,
                error_code=error.get("code") if isinstance(error, dict) else None,
                error_message=error.get("message") if isinstance(error, dict) else None,
                retryable=error.get("retryable") if isinstance(error, dict) else None)
    if terminals != 1 or not done or terminal is None:
        return StreamResult(status=None, response_id=response_id, conversation_id=conversation_id)
    return terminal


def _error_observation(run_id, question_id, repeat, identity, *, code: str, message: str, retryable: bool,
                       now: datetime, conversation_id=None, response_id=None,
                       asked_at: datetime | None = None) -> Observation:
    """An errored repeat: asked at ``asked_at`` (default ``now``), its error recorded at ``now`` (observation 1.6)."""
    return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity, status="error",
                       error=ObservationError(code=code, message=message[:200], retryable=retryable),
                       asked_at=asked_at or now, error_at=now, polls=1, conversation_id=conversation_id,
                       response_id=response_id)


class ApiAskTarget:
    """The Genie One API ask (serving/genie_one_api 1.2): asks pinned to the run's warehouse and the question set's zone.
    The POST is sent once per repeat; only a 401 (token refresh) and a 429 (not accepted, so it backs off) send it again.
    A 5xx or a broken stream after the POST is an error (the POST is never resent: each one starts a new response).
    Its token comes from ``token_provider`` for one request's header and is never stored, logged or put in an error."""

    contract_name = "genie_one_api"  # the target a live turn trace records for this ask (mlflow_conventions targets, 1.35)

    def __init__(self, *, host: str, token_provider, warehouse_id: str, user_timezone: str | None = None,
                 transport=None, sleep: Callable[[float], None] = time.sleep):
        host = host.rstrip("/")
        if "://" not in host:
            host = "https://" + host
        self.url = host + RESPONSES_PATH
        self.token_provider = token_provider
        self.warehouse_id = warehouse_id
        self.user_timezone = user_timezone
        self.transport = transport or HttpxApiTransport()
        self.sleep = sleep

    @classmethod
    def from_workspace_client(cls, workspace_client, *, warehouse_id: str, user_timezone: str | None = None,
                              transport=None, sleep=time.sleep) -> "ApiAskTarget":
        return cls(host=workspace_client.config.host, token_provider=sdk_token_provider(workspace_client),
                   warehouse_id=warehouse_id, user_timezone=user_timezone, transport=transport, sleep=sleep)

    def probe(self, *, run_id: str = "-") -> dict:
        return {"status": "unknown", "http_status": None, "tools": []}  # the MCP target probes; this one only asks

    def history_api(self):
        return None  # history clearing uses the MCP target's client, which fails closed when it has none

    def fetch_result(self, **kw):
        return None  # the API answer carries no SQL: no rows to give

    def _token(self, refresh: bool) -> str:
        try:
            return self.token_provider(refresh)
        except Exception:  # the credential's own errors, never their text
            raise _CredentialUnusable() from None

    def _post(self, body: dict, run_id: str, *, stream: bool = False):
        """The POST, with the token and back-off rules above. ``stream``: the 2xx response is returned open, its lines
        read as they arrive (the live ask); otherwise it's read whole, as the job's ask is."""
        refreshed = False
        retries = 0
        payload = json.dumps(body).encode("utf-8")
        while True:
            token = self._token(False) if not refreshed else self._token(True)
            headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream",
                       "Content-Type": "application/json", "User-Agent": user_agent(run_id)}
            try:
                resp = self._dispatch(headers, payload, stream)
            except TransportError:
                raise ask_failed("transport", retryable=True) from None  # maybe accepted: never resent
            if resp.status == 401 and not refreshed:
                _close(resp)
                refreshed = True
                continue
            if 200 <= resp.status < 300:
                return resp
            _close(resp)
            if resp.status == 409:
                raise ask_failed("conversation_busy", retryable=True)
            if resp.status == 429 and retries < len(BACKOFF_S):  # not accepted: safe to send again after the pause
                self.sleep(BACKOFF_S[retries])
                retries += 1
                continue
            raise ask_failed(f"http_{resp.status}", retryable=resp.status >= 500)

    def _dispatch(self, headers, payload: bytes, stream: bool):
        if not stream:
            return self.transport.request("POST", self.url, headers, REQUEST_TIMEOUT_S, body=payload)
        try:
            opener = self.transport.open_stream
        except AttributeError:  # a transport with only request(): its whole response is read as the stream
            return _Buffered(self.transport.request("POST", self.url, headers, REQUEST_TIMEOUT_S, body=payload))
        return opener("POST", self.url, headers, REQUEST_TIMEOUT_S, body=payload)

    def read_response(self, conversation_id: str, response_id: str, *, run_id: str) -> dict:
        """The response read (serving 1.2 get_response): the Response object as the API gives it. One GET with the
        caller's token; a failure raises GenieOneApiError-free ``_AskFailed`` the live stream turns into an error."""
        url = (self.url[: -len(RESPONSES_PATH)] + f"/api/2.0/genie/one/conversations/{quote(conversation_id, safe='')}"
               f"/responses/{quote(response_id, safe='')}")
        refreshed = False
        while True:
            token = self._token(False) if not refreshed else self._token(True)
            headers = {"Authorization": f"Bearer {token}", "Accept": "application/json",
                       "User-Agent": user_agent(run_id)}
            try:
                resp = self.transport.request("GET", url, headers, REQUEST_TIMEOUT_S)
            except TransportError:
                raise ask_failed("transport", retryable=True) from None
            if resp.status == 401 and not refreshed:
                refreshed = True
                continue
            if not 200 <= resp.status < 300:
                raise ask_failed(f"http_{resp.status}", retryable=resp.status >= 500)
            try:
                body = json.loads(resp.text)
            except ValueError:
                raise ask_failed("read_failed", retryable=True) from None
            if not isinstance(body, dict):
                raise ask_failed("read_failed", retryable=True)
            return body

    def ask_stream(self, question: str, *, identity: str, run_id: str, question_id: str, repeat: int,
                   conversation_id: str | None = None) -> "LiveStream":
        """The live ask (api 1.90): the question as the caller, its answer relayed as it arrives. Nothing
        is sent until the stream's ``events()`` is first read; ``finish()`` gives the observation, reading the response back
        when the stream broke or was left early (never a second POST)."""
        return LiveStream(self, question, identity=identity, run_id=run_id, question_id=question_id, repeat=repeat,
                          conversation_id=conversation_id)

    def ask(self, question: str, *, identity: str, run_id: str, question_id: str, repeat: int,
            conversation_id: str | None = None, order_sensitive: bool = False, raw_sink=None,
            spec: list[dict] | None = None) -> Observation:
        """One repeat through the API; the observation records its target (observation)."""
        obs = self._ask(question, identity=identity, run_id=run_id, question_id=question_id, repeat=repeat,
                        conversation_id=conversation_id, order_sensitive=order_sensitive, raw_sink=raw_sink, spec=spec)
        return obs.model_copy(update={"target": TARGET_NAME})

    def _ask(self, question: str, *, identity: str, run_id: str, question_id: str, repeat: int,
             conversation_id: str | None = None, order_sensitive: bool = False, raw_sink=None,
             spec: list[dict] | None = None) -> Observation:
        now = datetime.now(timezone.utc)
        try:
            body = ask_body(question, warehouse_id=self.warehouse_id, user_timezone=self.user_timezone,
                            conversation_id=conversation_id)
        except ValueError as exc:
            return _error_observation(run_id, question_id, repeat, identity, code="invalid_request",
                                      message=str(exc), retryable=False, now=now)
        try:
            resp = self._post(body, run_id)
        except _CredentialUnusable:
            return _error_observation(run_id, question_id, repeat, identity, code="credential_unusable",
                                      message="the credential could not be used", retryable=False, now=now)
        except _AskFailed as failed:
            return _error_observation(run_id, question_id, repeat, identity, code=failed.code,
                                      message=failed.code, retryable=failed.retryable, now=now)
        result = parse_stream(resp.text)
        if result.status == "completed":
            # Every target records its answer's citations (observation 1.21): this ask recorded none before.
            return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                               status="completed", final_answer=result.answer, asked_at=now,
                               citations=parse_citations(result.answer, urlsplit(self.url).netloc)
                               if result.answer else [],
                               completed_at=datetime.now(timezone.utc), polls=1,
                               conversation_id=result.conversation_id, response_id=result.response_id)
        if result.status == "failed":
            return _error_observation(run_id, question_id, repeat, identity, code=result.error_code or "response_failed",
                                      message=result.error_message or "the response failed",
                                      retryable=bool(result.retryable), now=now,
                                      conversation_id=result.conversation_id, response_id=result.response_id)
        if result.status == "incomplete":
            return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                               status="incomplete", asked_at=now, polls=1, conversation_id=result.conversation_id,
                               response_id=result.response_id)
        return _error_observation(run_id, question_id, repeat, identity, code="stream_incomplete",
                                  message="the stream ended without one terminal event", retryable=True, now=now,
                                  conversation_id=result.conversation_id, response_id=result.response_id)


RECOVER_POLL_S = 2.0  # the pause between reads of a response that is still in_progress
RECOVER_MAX_POLLS = 150  # about five minutes; then the read gives up with the error code timeout


def caller_token_provider(token: str):
    """The caller's own token for one request's header (the app's OBO pattern, AGENTS.md). It can't be refreshed here: a
    refresh raises, so the ask fails closed (credential_unusable) and no other identity is tried."""
    def provider(refresh: bool) -> str:
        if refresh:
            raise RuntimeError("the caller's token can't be refreshed")
        if not isinstance(token, str) or not token:
            raise RuntimeError("no caller token")
        return token

    return provider


def _answer_of(items: list[dict]) -> str | None:
    return _answer({index: item for index, item in enumerate(items)})


class LiveStream:
    """One live ask: ``events()`` yields the relay as ``(name, payload)`` pairs (commentary, final_answer, citation), and
    ``finish()`` returns the Observation once the stream has ended. A repeat's observation is final once ``finish()``
    returns."""

    def __init__(self, target: ApiAskTarget, question: str, *, identity: str, run_id: str, question_id: str,
                 repeat: int, conversation_id: str | None):
        self._target = target
        self._run_id = run_id
        self._question_id = question_id
        self._repeat = repeat
        self._identity = identity
        self.conversation_id = conversation_id
        self.response_id: str | None = None
        self.observation: Observation | None = None
        self._asked_at = datetime.now(timezone.utc)
        self._sent = False
        self._error: tuple[str, bool] | None = None  # (code, retryable) from the POST or a stream error
        self._terminal: str | None = None  # completed | failed | incomplete, from the stream's terminal event
        self._terminal_error: dict | None = None
        self._output: dict[int, dict] = {}
        self._commentary: dict[int, str] = {}
        self._relayed_answer: str | None = None
        self._cited: set[tuple[str, str]] = set()
        try:
            self._body = ask_body(question, warehouse_id=target.warehouse_id, user_timezone=target.user_timezone,
                                  conversation_id=conversation_id)
        except ValueError:
            self._body = None
            self._error = ("invalid_request", False)

    def events(self):
        if self._sent:
            return
        self._sent = True
        if self._body is None:
            return
        try:
            resp = self._target._post(self._body, self._run_id, stream=True)
        except _CredentialUnusable:
            self._error = ("credential_unusable", False)
            return
        except _AskFailed as failed:
            self._error = (failed.code, failed.retryable)
            return
        try:
            data = None
            for line in resp.lines():
                if line.startswith("data:"):
                    part = line[len("data:"):].strip()
                    data = part if data is None else data + "\n" + part
                elif line == "" and data is not None:
                    relayed, terminal = self._handle(data)
                    data = None
                    yield from relayed
                    if terminal:
                        return
            if data is not None:
                relayed, _ = self._handle(data)
                yield from relayed
        except TransportError:
            self._error = None  # a broken stream: finish reads the response back if its ID is known
        finally:
            _close(resp)

    def _handle(self, data: str) -> tuple[list[tuple[str, dict]], bool]:
        """One SSE event's data: the relay it makes, and whether it was the terminal event."""
        if data == "[DONE]":
            return [], True
        try:
            event = json.loads(data)
        except ValueError:
            return [], False
        if not isinstance(event, dict):
            return [], False
        kind = event.get("type")
        if kind == "response.created":
            response = event.get("response") or {}
            self.response_id = response.get("id") or self.response_id
            self.conversation_id = response.get("conversation_id") or self.conversation_id
            return [], False
        if kind in ("response.output_item.added", "response.output_item.updated", "response.output_item.done"):
            index, item = event.get("output_index"), event.get("item")
            if isinstance(index, int) and isinstance(item, dict):
                self._output[index] = item  # replace, never append
                return self._relay(index, item), False
            return [], False
        if kind in ASK_TERMINAL:
            response = event.get("response") or {}
            error = response.get("error") or {}
            self._terminal = ASK_TERMINAL[kind]
            self.response_id = response.get("id") or self.response_id
            self.conversation_id = response.get("conversation_id") or self.conversation_id
            if isinstance(error, dict) and error:
                self._terminal_error = {"code": error.get("code"), "retryable": error.get("retryable")}
            return [], True
        return [], False

    def _relay(self, index: int, item: dict) -> list[tuple[str, dict]]:
        out: list[tuple[str, dict]] = []
        text = "".join(c.get("text", "") for c in item.get("content") or []
                       if isinstance(c, dict) and c.get("type") == "output_text" and isinstance(c.get("text"), str))
        if item.get("type") != "message":
            return out
        if item.get("phase") == "commentary":
            if text and self._commentary.get(index) != text:
                self._commentary[index] = text
                out.append(("commentary", {"index": index, "text": text}))
            return out
        if item.get("phase") == "final_answer":
            answer = _answer(self._output)
            if answer and answer != self._relayed_answer:
                self._relayed_answer = answer
                out.append(("final_answer", {"text": answer}))
            for citation in parse_citations(answer, urlsplit(self._target.url).netloc) if answer else []:
                key = (citation.kind, citation.ref)
                if key in self._cited:
                    continue
                self._cited.add(key)
                out.append(("citation", {"kind": citation.kind, "ref": citation.ref, "label": citation.label,
                                         "url": citation.url, "names_a_source": names_a_source(citation.kind)}))
        return out

    def finish(self) -> Observation:
        if self.observation is not None:
            return self.observation
        now = datetime.now(timezone.utc)
        host = urlsplit(self._target.url).netloc
        if not self._sent:
            self.observation = self._error_obs("not_sent", "the question was never sent", False, now)
            return self.observation
        if self._error is not None:
            code, retryable = self._error
            self.observation = self._error_obs(code, code, retryable, now)
            return self.observation
        if self._terminal is None and self.response_id is not None and self.conversation_id is not None:
            response = self._read_back(now)
            if response is None:
                return self.observation
            return self._from_response(response, host, now)
        if self._terminal is None:
            self.observation = self._error_obs("stream_incomplete", "the stream ended without one terminal event",
                                                True, now)
            return self.observation
        return self._from_terminal(host, now)

    def _from_terminal(self, host: str, now: datetime) -> Observation:
        answer = _answer(self._output)
        if self._terminal == "completed":
            self.observation = self._answered(answer, host, now, status="completed")
        elif self._terminal == "incomplete":
            self.observation = self._answered(answer, host, now, status="incomplete")
        else:
            err = self._terminal_error or {}
            self.observation = self._error_obs(err.get("code") or "response_failed", "the response failed",
                                                bool(err.get("retryable")), now)
        return self.observation

    def _from_response(self, response: dict, host: str, now: datetime) -> Observation:
        status = response.get("status")
        items = [i for i in response.get("output") or [] if isinstance(i, dict)]
        answer = _answer_of(items)
        if status == "completed":
            self.observation = self._answered(answer, host, now, status="completed")
        elif status == "incomplete":
            self.observation = self._answered(answer, host, now, status="incomplete")
        elif status == "failed":
            err = response.get("error") or {}
            self.observation = self._error_obs(err.get("code") or "response_failed", "the response failed",
                                                bool(err.get("retryable")), now)
        else:
            self.observation = self._error_obs("timeout", "the response didn't end in time", True, now)
        return self.observation

    def _read_back(self, now: datetime) -> dict | None:
        """The recovery: Genie One's GET for the response, polled while it is in_progress. Returns the Response, or
        None when the read itself failed (the observation is set to that error)."""
        polls = 0
        while True:
            try:
                body = self._target.read_response(self.conversation_id, self.response_id, run_id=self._run_id)
            except _AskFailed as failed:
                self.observation = self._error_obs(failed.code, failed.code, failed.retryable, now)
                return None
            if body.get("status") != "in_progress":
                return body
            polls += 1
            if polls >= RECOVER_MAX_POLLS:
                return {"status": "in_progress"}  # from _from_response: timeout
            self._target.sleep(RECOVER_POLL_S)

    def _answered(self, answer: str | None, host: str, now: datetime, *, status: str) -> Observation:
        return Observation(run_id=self._run_id, question_id=self._question_id, repeat=self._repeat,
                           identity=self._identity, status=status, final_answer=answer,
                           citations=parse_citations(answer, host) if answer else [], asked_at=self._asked_at,
                           completed_at=now, polls=1, conversation_id=self.conversation_id,
                           response_id=self.response_id)

    def _error_obs(self, code: str, message: str, retryable: bool, now: datetime) -> Observation:
        return _error_observation(self._run_id, self._question_id, self._repeat, self._identity, code=code,
                                  message=message, retryable=retryable, now=now, asked_at=self._asked_at,
                                  conversation_id=self.conversation_id, response_id=self.response_id)


class _AskFailed(Exception):
    """An ask that failed before a stream could be read: ``code`` is the observation's error code. Built by
    ``ask_failed`` (no ``__init__`` override, as test_wi_m2_27's reflection guard asks, as ``api_error`` does)."""

    code: str
    retryable: bool


def ask_failed(code: str, *, retryable: bool) -> _AskFailed:
    exc = _AskFailed(code)
    exc.code = code
    exc.retryable = retryable
    return exc


class _CredentialUnusable(Exception):
    """The token provider refused: the ask isn't sent, and nothing of the credential's error is kept."""
