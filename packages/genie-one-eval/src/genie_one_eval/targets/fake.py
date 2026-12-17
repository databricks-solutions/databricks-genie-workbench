"""Offline targets built on the recorded SPK-06 fixtures (tests/fixtures/mcp/).

A fixture is one recorded call: ``exchanges`` holds every JSON-RPC call in order
with its HTTP status, content type and parsed response. The error fixture has no
``polls`` key and carries ``is_error: true``; nothing here reads ``polls``.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from typing import Callable, Mapping
from urllib.parse import unquote

from genie_one_eval.contracts.observation import Observation, ObservationError, QueryResult, observation_from_polls
from genie_one_eval.targets.base import RawSink
from genie_one_eval.targets.genie_one_api import CONVERSATIONS_PATH, ERROR, api_error, reason_for
from genie_one_eval.targets.genie_one_mcp import GENIE_ONE_TOOLS, GenieOneMcpTarget, HttpResponse, TransportError

FIXTURE_HOST = "workspace.example.com"
FIXTURE_WORKSPACE_ID = "1234567890123456"
RECORDED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _tool(exchange: dict) -> str | None:
    params = exchange.get("params") or {}
    return params.get("name") if exchange.get("method") == "tools/call" else None


def _result(exchange: dict) -> dict:
    return (exchange.get("response") or {}).get("result") or {}


def observation_from_fixture(
    fixture: dict,
    *,
    run_id: str = "fixture-run",
    question_id: str | None = None,
    repeat: int = 1,
    identity: str = "app",
    order_sensitive: bool = False,
) -> Observation:
    """Parse a recorded exchange sequence straight into an Observation (no transport)."""
    polls: list[dict] = []
    results: list[dict] = []
    error = None
    error_at = None
    last_at = 0.0
    polls_sent = 0
    for ex in fixture["exchanges"]:
        tool = _tool(ex)
        if tool is None:
            continue
        polls_sent += tool == "genie_poll_response"
        result = _result(ex)
        if result.get("isError"):
            text = "\n".join(b.get("text", "") for b in result.get("content") or [])
            error = ObservationError(code="tool_error", message=text, retryable=False)
            error_at = RECORDED_AT + timedelta(seconds=ex.get("at", 0.0) + ex.get("ms", 0) / 1000)  # when it answered
            break
        content = result.get("structuredContent") or {}
        if tool == "genie_poll_response":
            polls.append(content)
            last_at = ex.get("at", 0.0) + ex.get("ms", 0) / 1000
        elif tool == "genie_get_query_result":
            results.append(content)
    return observation_from_polls(
        run_id=run_id,
        question_id=question_id or fixture.get("qid") or "fixture",
        repeat=repeat,
        identity=identity,
        asked_at=RECORDED_AT,
        polls=polls,
        query_results=results,
        conversation_id=fixture.get("conversation_id"),
        response_id=fixture.get("response_id"),
        completed_at=RECORDED_AT + timedelta(seconds=last_at),
        error=error,
        error_at=error_at,
        workspace_host=FIXTURE_HOST,
        order_sensitive=order_sensitive,
        polls_sent=polls_sent,
    )


class ReplayTransport:
    """Answers a GenieOneMcpTarget's requests from one fixture's exchanges, in order.

    Each request takes the next exchange with the same method and tool name, skipping
    exchanges the target doesn't make (``tools/list``). ``sse=True`` wraps every JSON
    body as a server-sent event stream. Every request is kept in ``requests``.
    """

    def __init__(self, fixture: dict, *, sse: bool = False):
        self._exchanges = list(fixture["exchanges"])
        self._pos = 0
        self.sse = sse
        self.requests: list[dict] = []

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        self.requests.append({"url": url, "headers": dict(headers), "body": msg})
        method, tool = msg["method"], (msg.get("params") or {}).get("name") if msg["method"] == "tools/call" else None
        while self._pos < len(self._exchanges):
            ex = self._exchanges[self._pos]
            self._pos += 1
            if ex["method"] == method and _tool(ex) == tool:
                return self._respond(ex, msg.get("id"))
        raise AssertionError(f"fixture has no further {method} {tool or ''} exchange")

    def _respond(self, ex: dict, request_id) -> HttpResponse:
        headers = {"mcp-session-id": "fake-session"}
        if ex.get("response") is None:
            return HttpResponse(ex.get("http_status", 202), headers, "")
        response = dict(ex["response"], id=request_id)
        text = json.dumps(response)
        if self.sse:
            headers["content-type"] = "text/event-stream"
            text = f"event: message\ndata: {text}\n\n"
        else:
            headers["content-type"] = ex.get("content_type") or "application/json"
        return HttpResponse(ex.get("http_status", 200), headers, text)


CANCEL_REPLIES = ("ok", "http_error", "is_error", "timeout", "unparseable")


class PollingServer:
    """A synthetic Genie One for the poll limit and the cancel (serving contract 1.1).

    Each ask finishes on poll ``finish_at`` with ``finish_status`` (never, if None). ``fail_at``
    answers that poll with isError instead. ``genie_cancel_response`` answers per ``cancel``, one
    of CANCEL_REPLIES (``timeout`` raises TransportError, as a call timeout does). ``settle_at``
    is the poll, counted with the settle wait's (serving contract 1.3), from which every poll is
    final whatever ``fail_at`` says. ``ask_error`` answers ``genie_ask`` with isError;
    ``fetch_error`` puts one query item on the final poll and answers its fetch with isError.
    Every request is kept in ``requests``; ``tool_calls(name)`` lists one tool's arguments in order.
    """

    def __init__(self, *, finish_at: int | None = None, finish_status: str = "completed",
                 fail_at: int | None = None, cancel: str = "ok", settle_at: int | None = None,
                 ask_error: bool = False, fetch_error: bool = False):
        if cancel not in CANCEL_REPLIES:
            raise ValueError(f"cancel: must be one of {', '.join(CANCEL_REPLIES)}")
        self.finish_at, self.finish_status, self.fail_at, self.cancel = finish_at, finish_status, fail_at, cancel
        self.settle_at, self.ask_error, self.fetch_error = settle_at, ask_error, fetch_error
        self.requests: list[dict] = []
        self.polls = 0

    def tool_calls(self, name: str) -> list[dict]:
        return [r["body"]["params"]["arguments"] for r in self.requests
                if r["body"].get("method") == "tools/call" and r["body"]["params"]["name"] == name]

    @staticmethod
    def _reply(request_id, result: dict, status: int = 200) -> HttpResponse:
        body = {"jsonrpc": "2.0", "id": request_id, "result": result}
        return HttpResponse(status, {"content-type": "application/json", "mcp-session-id": "fake-session"}, json.dumps(body))

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        self.requests.append({"url": url, "headers": dict(headers), "body": msg, "timeout": timeout})
        if msg["method"] == "notifications/initialized":
            return HttpResponse(202, {}, "")
        if msg["method"] != "tools/call":
            return self._reply(msg.get("id"), {})
        name = msg["params"]["name"]
        if name == "genie_ask":
            if self.ask_error:
                return self._reply(msg["id"], {"isError": True, "content": [{"type": "text", "text": "Ask failed"}]})
            return self._reply(msg["id"], {"structuredContent": {
                "conversation_id": "conv-stall", "response_id": "resp-stall", "status": "in_progress"}})
        if name == "genie_cancel_response":
            return self._cancel_reply(msg["id"])
        if name == "genie_get_query_result" and self.fetch_error:
            return self._reply(msg["id"], {"isError": True, "content": [{"type": "text", "text": "Fetch failed"}]})
        if name == "genie_poll_response":
            self.polls += 1
            settled = self.settle_at is not None and self.polls >= self.settle_at
            if self.fail_at is not None and self.polls >= self.fail_at and not settled:
                return self._reply(msg["id"], {"isError": True, "content": [{"type": "text", "text": "Poll failed"}]})
            done = settled or (self.finish_at is not None and self.polls >= self.finish_at)
            items = [{"item_id": "item-1", "sql": "SELECT 1"}] if done and self.fetch_error else None
            return self._reply(msg["id"], {"structuredContent": {
                "status": self.finish_status if done else "in_progress",
                "final_answer": "Done." if done else None,
                "progress_steps": [f"step {self.polls}"], "query_items": items, "deep_link": None}})
        raise AssertionError(f"PollingServer has no tool {name}")

    def _cancel_reply(self, request_id) -> HttpResponse:
        if self.cancel == "timeout":
            raise TransportError("timed out")
        if self.cancel == "http_error":
            return HttpResponse(503, {"content-type": "text/plain"}, "unavailable")
        if self.cancel == "is_error":
            return self._reply(request_id, {"isError": True, "content": [{"type": "text", "text": "Cancel failed"}]})
        if self.cancel == "unparseable":
            return HttpResponse(200, {"content-type": "application/json"}, "not json")
        return self._reply(request_id, {"structuredContent": {"status": "cancelled"}})


class FakeGenieOneTarget:
    """An EvalTarget answering from fixtures, keyed by question text or question id.

    Completed fixtures replay through the real GenieOneMcpTarget over a ReplayTransport,
    so the wire parsing is exercised too; an error fixture parses directly. ``timeout_ids``
    answer as a timed-out repeat; ``crash_ids`` raise, as a bug in the target would.
    """

    contract_name = "genie_one_mcp"  # it replays the MCP target, so a live turn trace records that one

    def __init__(
        self,
        fixtures: Mapping[str, dict],
        *,
        timeout_ids: set[str] = frozenset(),
        crash_ids: set[str] = frozenset(),
        probe_result: dict | None = None,
        history: "FakeGenieOneApi | None" = None,
    ):
        self.fixtures = dict(fixtures)
        self.timeout_ids = set(timeout_ids)
        self.crash_ids = set(crash_ids)
        self.probe_result = probe_result or {"status": "ok", "http_status": 200, "tools": list(GENIE_ONE_TOOLS)}
        self.calls: list[tuple[str, int]] = []
        self.probes = 0
        self._lock = threading.Lock()
        # The identity's Genie One history: an empty one by default, so a run clears nothing.
        self.history = history if history is not None else FakeGenieOneApi([])

    def probe(self, *, run_id: str = "-") -> dict:
        self.probes += 1
        return dict(self.probe_result)

    def history_api(self) -> "FakeGenieOneApi":
        return self.history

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
        with self._lock:
            self.calls.append((question_id, repeat))
        if question_id in self.crash_ids:
            raise RuntimeError(f"fake target crashed on {question_id}")
        fixture = self.fixtures.get(question) or self.fixtures.get(question_id)
        if fixture is None:
            raise KeyError(f"no fixture for question {question_id!r}")
        if question_id in self.timeout_ids:
            return Observation(
                run_id=run_id,
                question_id=question_id,
                repeat=repeat,
                identity=identity,
                status="error",
                error=ObservationError(code="timeout", message="No final status after 60 polls", retryable=True),
                asked_at=RECORDED_AT,
                error_at=RECORDED_AT + timedelta(seconds=60),  # when the last of 60 polls returned
                polls=60,
            )
        if fixture.get("is_error"):
            return observation_from_fixture(
                fixture, run_id=run_id, question_id=question_id, repeat=repeat, identity=identity
            )
        target = GenieOneMcpTarget(
            host=FIXTURE_HOST,
            workspace_id=FIXTURE_WORKSPACE_ID,
            token_provider=lambda refresh: "fake-token",
            transport=ReplayTransport(fixture),
            sleep=lambda s: None,
        )
        obs = target.ask(
            question,
            identity=identity,
            run_id=run_id,
            question_id=question_id,
            repeat=repeat,
            conversation_id=conversation_id,
            order_sensitive=order_sensitive,
            raw_sink=raw_sink,
            spec=spec,
        )
        # Each fixture was recorded as its own conversation; this fake Genie One continues the conversation a
        # follow-up was sent (rules/asks.continued reads a follow-up's conversation as Genie One's).
        if conversation_id is not None and obs.conversation_id is not None:
            obs = obs.model_copy(update={"conversation_id": conversation_id})
        return obs

    def fetch_result(self, *, conversation_id: str, item_id: str, **kw) -> QueryResult | ObservationError | None:
        """Replays the fixture's recorded result for ``item_id`` from the matching conversation (or, for a follow-up
        this fake continued, the fixture of its response)."""
        response_id = kw.get("response_id")
        for fixture in self.fixtures.values():
            if fixture.get("is_error") or (fixture.get("conversation_id") != conversation_id
                                           and (response_id is None or fixture.get("response_id") != response_id)):
                continue
            exchanges = [
                ex for ex in fixture["exchanges"]
                if _tool(ex) is None or ((ex.get("params") or {}).get("arguments") or {}).get("item_id") == item_id
            ]
            target = GenieOneMcpTarget(
                host=FIXTURE_HOST,
                workspace_id=FIXTURE_WORKSPACE_ID,
                token_provider=lambda refresh: "fake-token",
                transport=ReplayTransport({"exchanges": exchanges}),
                sleep=lambda s: None,
            )
            return target.fetch_result(conversation_id=conversation_id, item_id=item_id, **kw)
        return None


class FakeGenieOneApi:
    """The Genie One API in memory (``targets.genie_one_api.GenieOneApi``), over one identity's
    ``conversations`` (dicts with ``conversation_id`` and ``update_time``; any ``title`` is never
    returned), in the order given, ``page_size`` to a page. Page 2's token is ``page-2``, and so on.

    ``fail`` maps (``"GET"``, page_token) (None: the first page) or (``"DELETE"``, conversation_id)
    to the HTTP status that call ends with, as the client would after its back-off. A delete of an
    ID it doesn't hold answers 404, as for another identity's conversation. ``requests`` holds
    (method, path) in call order; ``principal_calls`` counts ``principal()``."""

    def __init__(self, conversations: list[dict], *, page_size: int = 100,
                 fail: dict[tuple[str, str | None], int] | None = None,
                 principal: str | None = "app-sp", expected_principal: str | None = None):
        self.conversations = [dict(c) for c in conversations]
        self.page_size = page_size
        self.fail = dict(fail or {})
        self._principal = principal
        self.expected_principal = expected_principal
        self.requests: list[tuple[str, str]] = []
        self.principal_calls = 0
        self.times_left: list[float | None] = []  # each list call's time to the caller's deadline

    def _fail(self, method: str, key: str | None) -> None:
        if (method, key) in self.fail:
            status = self.fail[(method, key)]
            raise api_error(reason_for(method, status), status)

    def list_page(self, *, run_id: str, page_token: str | None,
                  time_left: Callable[[], float] | None = None) -> tuple[list[dict], str | None]:
        self.requests.append(("GET", CONVERSATIONS_PATH))
        self.times_left.append(time_left() if time_left is not None else None)
        self._fail("GET", page_token)
        if page_token is None:
            page = 1
        elif page_token.startswith("page-") and page_token[5:].isdigit() and int(page_token[5:]) >= 2:
            page = int(page_token[5:])
        else:
            raise api_error(ERROR, 400)
        start = (page - 1) * self.page_size
        items = [{"conversation_id": c["conversation_id"], "update_time": c.get("update_time")}
                 for c in self.conversations[start:start + self.page_size]]
        more = start + self.page_size < len(self.conversations)
        return items, (f"page-{page + 1}" if more else None)

    def send_raw(self, method: str, path: str, *, run_id: str) -> None:
        """The server side of one raw request on a conversation's path: only the delete verb is
        served (the client sends nothing else raw); any other method or path answers 400."""
        prefix = CONVERSATIONS_PATH + "/"
        if method != "DELETE" or not path.startswith(prefix):
            raise api_error(ERROR, 400)
        conversation_id = unquote(path[len(prefix):])
        self.requests.append((method, f"{CONVERSATIONS_PATH}/{conversation_id}"))
        self._fail(method, conversation_id)
        if not any(c["conversation_id"] == conversation_id for c in self.conversations):
            raise api_error(reason_for(method, 404), 404)
        self.conversations = [c for c in self.conversations if c["conversation_id"] != conversation_id]

    def principal(self) -> str | None:
        self.principal_calls += 1
        return self._principal
