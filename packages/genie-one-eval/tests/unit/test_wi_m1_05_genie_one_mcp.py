"""The Genie One MCP target (serving/genie_one_mcp.yaml@1)."""

import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

import pytest

import genie_one_eval
from genie_one_eval.targets.fake import ReplayTransport, observation_from_fixture
from genie_one_eval.targets.genie_one_mcp import (
    BACKOFF_S,
    GATEWAY_PATH,
    GenieOneMcpTarget,
    HttpResponse,
    TransportError,
    parse_body,
)

from .helpers import completed_fixture_names, load_fixture

SRC = Path(genie_one_eval.__file__).resolve().parent
DEPRECATED = "/api/2.0/mcp/genie"
UA = re.compile(r"^genie-one-eval/(?P<v>[^ ]+) \(run=(?P<run>[^;]+); q=(?P<q>[^;]+); r=(?P<r>\d+)\)$")


def _target(transport, *, sleeps=None, tokens=None, **kw):
    def token_provider(refresh):
        if tokens is not None:
            tokens.append(refresh)
        return "fresh-token" if refresh else "token-1"

    return GenieOneMcpTarget(
        host="https://workspace.example.com",
        workspace_id="1234567890123456",
        token_provider=token_provider,
        transport=transport,
        sleep=(sleeps.append if sleeps is not None else (lambda s: None)),
        **kw,
    )


def _ask(target, question="Which route has the highest load factor?", *, run_id="run-1", qid="q13", repeat=1, **kw):
    return target.ask(question, identity="eval-identity", run_id=run_id, question_id=qid, repeat=repeat, **kw)


def _calls(transport, tool):
    return [r for r in transport.requests if (r["body"].get("params") or {}).get("name") == tool]


class Wrapping:
    """Delegates to an inner transport; ``hook(msg, attempt)`` may return a response to send instead."""

    def __init__(self, inner, hook):
        self.inner, self.hook, self.requests, self.attempts = inner, hook, [], {}

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        self.requests.append({"url": url, "headers": dict(headers), "body": msg})
        key = (msg["method"], (msg.get("params") or {}).get("name"))
        self.attempts[key] = self.attempts.get(key, 0) + 1
        override = self.hook(msg, self.attempts[key], headers)
        return override if override is not None else self.inner.post(url, headers, body, timeout)


def _json(payload, status=200):
    return HttpResponse(status, {"content-type": "application/json"}, json.dumps(payload))


class Synthetic:
    """A minimal Genie One: every ask finishes after ``polls_to_finish`` polls (never, if None)."""

    def __init__(self, polls_to_finish=1, delay=0.0):
        self.polls_to_finish, self.delay = polls_to_finish, delay
        self.requests, self.lock = [], threading.Lock()
        self.polls = {}
        self.active = self.max_active = 0

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        with self.lock:
            self.requests.append({"url": url, "headers": dict(headers), "body": msg})
        time.sleep(self.delay)
        if msg["method"] == "initialize":
            with self.lock:
                self.active += 1
                self.max_active = max(self.max_active, self.active)
            return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
        if msg["method"] == "notifications/initialized":
            return HttpResponse(202, {}, "")
        name, args = msg["params"]["name"], msg["params"]["arguments"]
        if name == "genie_ask":
            sc = {"conversation_id": "c-" + headers["User-Agent"], "response_id": "r", "status": "in_progress"}
        else:
            ua = headers["User-Agent"]
            with self.lock:
                self.polls[ua] = n = self.polls.get(ua, 0) + 1
            done = self.polls_to_finish is not None and n >= self.polls_to_finish
            sc = {"status": "completed" if done else "in_progress", "final_answer": "ok" if done else None,
                  "progress_steps": [f"step {n}"], "query_items": None, "deep_link": None}
            if done:
                with self.lock:
                    self.active -= 1
        return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {"structuredContent": sc}})


# --- AC-WI-M1-05.1 -----------------------------------------------------------


@pytest.mark.parametrize("name", completed_fixture_names())
def test_wi_m1_05_replay_keeps_every_poll_fetches_rows_and_records_identity(name):
    fixture = load_fixture(name)
    transport = ReplayTransport(fixture)
    obs = _ask(_target(transport), fixture["question"], qid=name)

    every_step = []
    recorded_polls = [e for e in fixture["exchanges"] if (e.get("params") or {}).get("name") == "genie_poll_response"]
    for e in recorded_polls:
        for s in e["response"]["result"]["structuredContent"].get("progress_steps") or []:
            if s not in every_step:
                every_step.append(s)
    assert [s.text for s in obs.progress_steps] == every_step
    assert obs.polls == len(recorded_polls) == len(_calls(transport, "genie_poll_response"))

    final_items = recorded_polls[-1]["response"]["result"]["structuredContent"].get("query_items") or []
    fetched = [r["body"]["params"]["arguments"]["item_id"] for r in _calls(transport, "genie_get_query_result")]
    assert fetched == [q["item_id"] for q in final_items]
    assert [r.item_id for r in obs.result] == fetched
    assert [q.sql for q in obs.query_items] == [q["sql"] for q in final_items]

    assert obs.identity == "eval-identity"
    assert obs.status == "completed" and obs.latency_ms is not None


def test_wi_m1_05_replay_matches_the_direct_parse_of_the_fixture():
    for name in completed_fixture_names():
        fixture = load_fixture(name)
        live = _ask(_target(ReplayTransport(fixture)), fixture["question"], qid=name, run_id="fixture-run")
        direct = observation_from_fixture(fixture, question_id=name, identity="eval-identity")
        direct = direct.model_copy(update={"target": "mcp"})  # The MCP target stamps every observation it asks
        skip = {"asked_at", "completed_at", "latency_ms"}
        assert live.model_dump(exclude=skip) == direct.model_dump(exclude=skip), name


def test_wi_m1_05_rows_keep_200_and_hash_all():
    from genie_one_eval.contracts.rows import rows_hash

    rows = [[str(i), f"r{i}"] for i in range(250)]
    columns = [{"name": "n", "type_text": "INT"}, {"name": "s", "type_text": "STRING"}]
    fixture = load_fixture("q01")
    for ex in fixture["exchanges"]:
        if (ex.get("params") or {}).get("name") == "genie_get_query_result":
            ex["response"]["result"]["structuredContent"].update(columns=columns, rows=rows, total_row_count=250)
    obs = _ask(_target(ReplayTransport(fixture)), fixture["question"], qid="q01")
    (res,) = obs.result
    assert res.row_count == 250 and len(res.rows_sample) == 200
    assert res.rows_hash == rows_hash(columns, rows)


def test_wi_m1_05_raw_final_poll_goes_to_the_sink():
    fixture = load_fixture("q13")
    seen = []
    obs = _ask(_target(ReplayTransport(fixture)), raw_sink=lambda raw: seen.append(raw) or "/Volumes/c/s/raw/x.json")
    assert obs.raw_ref == "/Volumes/c/s/raw/x.json"
    assert seen[0]["structuredContent"]["status"] == "completed"


def test_wi_m1_05_tool_error_fails_the_repeat_with_the_tool_text():
    bad = load_fixture("fail-bogus-poll")
    is_error = next(e for e in bad["exchanges"] if (e.get("params") or {}).get("name") == "genie_poll_response")

    def hook(msg, attempt, headers):
        if (msg.get("params") or {}).get("name") == "genie_poll_response":
            return _json(dict(is_error["response"], id=msg["id"]))

    t = Wrapping(ReplayTransport(load_fixture("q13")), hook)
    obs = _ask(_target(t))
    assert obs.status == "error" and obs.error.code == "tool_error" and not obs.error.retryable
    assert "Conversation not found" in obs.error.message
    assert obs.polls == 1 and obs.citations == [] and obs.result == []


def test_wi_m1_05_tools_list_names_the_three_tools():
    fx = load_fixture("fail-bogus-poll")
    names = [t["name"] for e in fx["exchanges"] if e["method"] == "tools/list" for t in e["response"]["result"]["tools"]]
    assert {"genie_ask", "genie_poll_response", "genie_get_query_result"} <= set(names)
    assert set(_target(ReplayTransport(fx)).list_tools()) == set(names)


# --- AC-WI-M1-05.2 -----------------------------------------------------------


def test_wi_m1_05_backs_off_on_429_twice_then_succeeds():
    def hook(msg, attempt, headers):
        if (msg.get("params") or {}).get("name") == "genie_ask" and attempt <= 2:
            return HttpResponse(429, {}, "rate limited")

    sleeps = []
    t = Wrapping(ReplayTransport(load_fixture("q13")), hook)
    obs = _ask(_target(t, sleeps=sleeps))
    assert obs.status == "completed"
    assert sleeps[:2] == [1, 2]
    assert t.attempts[("tools/call", "genie_ask")] == 3


def test_wi_m1_05_5xx_and_transport_errors_back_off_then_fail_the_repeat():
    def hook(msg, attempt, headers):
        if (msg.get("params") or {}).get("name") == "genie_ask":
            if attempt % 2:
                return HttpResponse(503, {}, "unavailable")
            raise TransportError("connection reset")

    sleeps = []
    t = Wrapping(ReplayTransport(load_fixture("q13")), hook)
    obs = _ask(_target(t, sleeps=sleeps))
    assert sleeps == list(BACKOFF_S) == [1, 2, 4, 8, 16]
    assert obs.status == "error" and obs.error.retryable
    assert obs.error.code in ("http_503", "transport")
    assert t.attempts[("tools/call", "genie_ask")] == len(BACKOFF_S) + 1


def test_wi_m1_05_other_4xx_fails_without_retry():
    sleeps = []
    t = Wrapping(ReplayTransport(load_fixture("q13")), lambda m, a, h: HttpResponse(403, {}, "forbidden") if m["method"] == "initialize" else None)
    obs = _ask(_target(t, sleeps=sleeps))
    assert obs.error.code == "http_403" and not obs.error.retryable and sleeps == []


# --- AC-WI-M1-05.3 -----------------------------------------------------------


def test_wi_m1_05_sixty_polls_without_final_status_is_a_timeout():
    transport = Synthetic(polls_to_finish=None)
    sleeps = []
    obs = _ask(_target(transport, sleeps=sleeps))
    assert obs.status == "error" and obs.error.code == "timeout" and obs.error.retryable
    assert obs.polls == 60
    # What the server saw: no 61st poll in the ask; after its cancel, the settle wait's 30 (serving 1.3)
    assert len(_calls(transport, "genie_poll_response")) == 60 + 30
    assert sleeps == [4.0] * 90  # one wait before each poll, each poll after the last returned
    assert obs.settled_at is None and obs.settle_expired_at is not None
    assert obs.final_answer is None and obs.completed_at is None


# --- AC-WI-M1-05.4 -----------------------------------------------------------


def test_wi_m1_05_no_more_than_four_asks_in_flight():
    transport = Synthetic(polls_to_finish=2, delay=0.01)
    target = _target(transport, concurrency=4)
    with ThreadPoolExecutor(max_workers=10) as pool:  # more callers than slots
        obs = list(pool.map(lambda i: _ask(target, f"question {i}", qid=f"q{i}"), range(10)))
    assert all(o.status == "completed" for o in obs)
    assert transport.max_active == 4


# --- AC-WI-M1-05.5 -----------------------------------------------------------


def test_wi_m1_05_every_request_goes_to_the_gateway_service_never_the_deprecated_path():
    urls = []
    for name in completed_fixture_names():
        fixture = load_fixture(name)
        t = ReplayTransport(fixture)
        _ask(_target(t), fixture["question"], qid=name)
        urls += [r["url"] for r in t.requests]
    t = Synthetic(polls_to_finish=None)
    _ask(_target(t))
    urls += [r["url"] for r in t.requests]
    assert urls and all(urlsplit(u).path == GATEWAY_PATH for u in urls)
    assert all(DEPRECATED not in u for u in urls)
    assert GATEWAY_PATH == "/ai-gateway/mcp-services/system.ai.genie_one_mcp"
    assert urlsplit(urls[0]).query == "o=1234567890123456"


def test_wi_m1_05_no_source_file_names_the_deprecated_endpoint():
    offenders = [p for p in SRC.rglob("*.py") if DEPRECATED in p.read_text()]
    assert offenders == []


# --- AC-WI-M1-05.6 -----------------------------------------------------------


@pytest.mark.parametrize("name", ["q01", "q13", "q02"])
def test_wi_m1_05_sse_and_json_responses_parse_the_same(name):
    fixture = load_fixture(name)
    as_json = _ask(_target(ReplayTransport(fixture)), fixture["question"], qid=name)
    sse = ReplayTransport(fixture, sse=True)
    as_sse = _ask(_target(sse), fixture["question"], qid=name)
    skip = {"asked_at", "completed_at", "latency_ms"}
    assert as_sse.model_dump(exclude=skip) == as_json.model_dump(exclude=skip)
    assert sse._respond(fixture["exchanges"][0], 1).headers["content-type"] == "text/event-stream"


def test_wi_m1_05_sse_takes_the_last_data_event():
    stream = (
        'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'
        'event: message\ndata: {"jsonrpc":"2.0","id":3,\ndata: "result":{"ok":true}}\n\n'
    )
    assert parse_body(stream, "text/event-stream; charset=utf-8") == {"jsonrpc": "2.0", "id": 3, "result": {"ok": True}}
    assert parse_body('{"jsonrpc":"2.0","id":1,"result":{}}', "application/json")["id"] == 1


def test_wi_m1_05_text_content_is_parsed_when_structured_content_is_absent():
    fixture = load_fixture("q13")
    for ex in fixture["exchanges"]:
        result = (ex.get("response") or {}).get("result") or {}
        if "structuredContent" in result and ex["params"]["name"] != "genie_poll_response":
            result["content"] = [{"type": "text", "text": json.dumps(result.pop("structuredContent"))}]
    obs = _ask(_target(ReplayTransport(fixture)))
    assert obs.status == "completed" and len(obs.result) == 2


def test_wi_m1_05_401_refreshes_the_token_and_retries_once():
    def hook(msg, attempt, headers):
        if (msg.get("params") or {}).get("name") == "genie_ask" and attempt == 1:
            return HttpResponse(401, {}, "expired")

    tokens = []
    t = Wrapping(ReplayTransport(load_fixture("q13")), hook)
    obs = _ask(_target(t, tokens=tokens))
    assert obs.status == "completed"
    asks = _calls(t, "genie_ask")
    assert [r["headers"]["Authorization"] for r in asks] == ["Bearer token-1", "Bearer fresh-token"]
    assert tokens.count(True) == 1


def test_wi_m1_05_a_second_401_fails_the_repeat():
    t = Wrapping(ReplayTransport(load_fixture("q13")), lambda m, a, h: HttpResponse(401, {}, "no") if m["method"] == "initialize" else None)
    tokens = []
    obs = _ask(_target(t, tokens=tokens))
    assert obs.error.code == "http_401" and tokens.count(True) == 1
    assert t.attempts[("initialize", None)] == 2


# --- AC-WI-M1-05.7 -----------------------------------------------------------


def test_wi_m1_05_every_request_carries_the_user_agent_join_key():
    fixture = load_fixture("q13")
    t = ReplayTransport(fixture)
    _ask(_target(t), run_id="3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", qid="q13", repeat=2)
    assert t.requests
    for r in t.requests:
        ua = r["headers"]["User-Agent"]
        assert ua == f"genie-one-eval/{genie_one_eval.__version__} (run=3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b; q=q13; r=2)"
        assert UA.match(ua)


def test_wi_m1_05_headers_follow_the_wire_contract():
    t = ReplayTransport(load_fixture("q13"))
    _ask(_target(t))
    first, *rest = t.requests
    assert first["body"]["method"] == "initialize" and "Mcp-Session-Id" not in first["headers"]
    for r in t.requests:
        assert r["headers"]["Content-Type"] == "application/json"
        assert r["headers"]["Accept"] == "application/json, text/event-stream"
        assert r["headers"]["Authorization"].startswith("Bearer ")
    assert all(r["headers"]["Mcp-Session-Id"] == "fake-session" for r in rest)
    assert [r["body"]["method"] for r in t.requests[:3]] == ["initialize", "notifications/initialized", "tools/call"]
    assert "id" not in t.requests[1]["body"]
