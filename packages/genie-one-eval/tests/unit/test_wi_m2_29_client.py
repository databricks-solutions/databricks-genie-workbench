"""The Genie One API client (targets/genie_one_api.py) through a fake
transport, never a real host: paths, paging, the MCP target's back-off, 401 refresh and run
marker, title never read, and every transport, HTTP and SDK failure converted to
GenieOneApiError."""

import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated

from genie_one_eval import __version__
from genie_one_eval.history import HistoryNotCleared, _deleter, clear_as_group
from genie_one_eval.targets.genie_one_api import (
    CONVERSATIONS_PATH,
    GenieOneApiClient,
    GenieOneApiError,
    parse_page,
)
from genie_one_eval.targets.genie_one_mcp import BACKOFF_S, HttpResponse, TransportError

HOST = "https://workspace.example.com"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


class Transport:
    """Answers each request from a queue of (status, body) or exceptions; records the calls."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls: list[tuple[str, str, dict]] = []

    def request(self, method, url, headers, timeout):
        self.calls.append((method, url, dict(headers)))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        status, body = answer
        return HttpResponse(status, {"content-type": "application/json"}, body if isinstance(body, str) else json.dumps(body))


class Tokens:
    def __init__(self):
        self.calls: list[bool] = []

    def __call__(self, force_refresh):
        self.calls.append(force_refresh)
        return f"tok-{len(self.calls)}"


def _client(transport, *, me=lambda: SimpleNamespace(user_name="app-sp"), tokens=None, expected=None):
    slept: list[float] = []
    c = GenieOneApiClient(host=HOST, token_provider=tokens or Tokens(), me=me, expected_principal=expected,
                          transport=transport, sleep=slept.append)
    return c, slept


def _page(ids, token=None):
    body = {"conversations": [{"conversation_id": i, "title": "secret title", "create_time": "2026-10-31T02:29:59.439Z",
                               "update_time": "2026-10-31T02:30:50.340Z"} for i in ids]}
    if token is not None:
        body["next_page_token"] = token
    return 200, body


def test_wi_m2_29_client_lists_with_page_size_and_token_and_drops_title():
    t = Transport(_page(["a", "b"], "tok2"), _page(["c"]))
    c, _ = _client(t)
    items, token = c.list_page(run_id=RUN, page_token=None)
    assert items == [{"conversation_id": "a", "update_time": "2026-10-31T02:30:50.340Z"},
                     {"conversation_id": "b", "update_time": "2026-10-31T02:30:50.340Z"}]
    assert token == "tok2"
    assert c.list_page(run_id=RUN, page_token=token) == ([{"conversation_id": "c", "update_time": "2026-10-31T02:30:50.340Z"}], None)
    (m1, u1, _), (m2, u2, _) = t.calls
    assert (m1, urlsplit(u1).path, parse_qs(urlsplit(u1).query)) == ("GET", CONVERSATIONS_PATH, {"page_size": ["100"]})
    assert parse_qs(urlsplit(u2).query) == {"page_size": ["100"], "page_token": ["tok2"]}
    assert urlsplit(u1).netloc == "workspace.example.com"


def test_wi_m2_29_client_deletes_only_the_conversation_path_with_the_id_quoted_whole():
    t = Transport((200, ""), (200, "{}"))
    c, _ = _client(t)
    # owned holds "" too, so the empty ID reaches conversation_path's own refusal
    delete_one = _deleter(c, RUN, owned=frozenset({"conv-a", "x/../../genie/rooms/y?z#w", ""}))
    delete_one("conv-a")
    delete_one("x/../../genie/rooms/y?z#w")
    assert [(m, urlsplit(u).path, urlsplit(u).query) for m, u, _ in t.calls] == [
        ("DELETE", CONVERSATIONS_PATH + "/conv-a", ""),
        ("DELETE", CONVERSATIONS_PATH + "/x%2F..%2F..%2Fgenie%2Frooms%2Fy%3Fz%23w", ""),
    ]
    with pytest.raises(GenieOneApiError) as e:
        delete_one("")
    assert e.value.reason == "delete_failed" and len(t.calls) == 2


@pytest.mark.parametrize("path", ["/api/2.0/genie/rooms/x", CONVERSATIONS_PATH, CONVERSATIONS_PATH + "/",
                                  CONVERSATIONS_PATH + "/a/b", CONVERSATIONS_PATH + "/a?x=1", CONVERSATIONS_PATH + "/a#f",
                                  "/api/2.0/genie/one/conversationsX/a"])
def test_wi_m2_29_client_send_raw_sends_only_on_one_conversations_path(path):
    t = Transport((200, ""))
    c, _ = _client(t)
    with pytest.raises(GenieOneApiError) as e:
        c.send_raw("GET", path, run_id=RUN)
    assert e.value.reason == "error" and t.calls == []


def test_wi_m2_29_client_sends_the_run_marker_and_the_asks_token():
    t = Transport(_page([]))
    c, _ = _client(t)
    c.list_page(run_id=RUN, page_token=None)
    headers = t.calls[0][2]
    assert headers["User-Agent"] == f"genie-one-eval/{__version__} (run={RUN})"
    assert headers["Authorization"] == "Bearer tok-1"


def test_wi_m2_29_client_refreshes_the_token_once_on_401():
    tokens = Tokens()
    t = Transport((401, ""), _page(["a"]))
    c, _ = _client(t, tokens=tokens)
    assert c.list_page(run_id=RUN, page_token=None)[0][0]["conversation_id"] == "a"
    assert tokens.calls == [False, True]
    assert [h["Authorization"] for _, _, h in t.calls] == ["Bearer tok-1", "Bearer tok-2"]
    t2 = Transport((401, ""), (401, ""))
    c2, _ = _client(t2)
    with pytest.raises(GenieOneApiError) as e:
        c2.list_page(run_id=RUN, page_token=None)
    assert (e.value.reason, e.value.status, len(t2.calls)) == ("forbidden", 401, 2)


@pytest.mark.parametrize("retryable", [(429, ""), (500, ""), (503, ""), TransportError("reset")])
def test_wi_m2_29_client_backs_off_as_the_mcp_target_then_gives_up(retryable):
    t = Transport(*[retryable] * (len(BACKOFF_S) + 1))
    c, slept = _client(t)
    with pytest.raises(GenieOneApiError) as e:
        c.list_page(run_id=RUN, page_token=None)
    assert slept == list(BACKOFF_S) and len(t.calls) == len(BACKOFF_S) + 1
    assert e.value.reason == "error"
    t = Transport(*[retryable] * (len(BACKOFF_S) + 1))
    c, slept = _client(t)
    with pytest.raises(GenieOneApiError) as e:
        _deleter(c, RUN, owned=frozenset({"conv-a"}))("conv-a")
    assert e.value.reason == "delete_failed" and slept == list(BACKOFF_S)


def test_wi_m2_29_client_recovers_within_the_back_off():
    t = Transport((503, ""), TransportError("reset"), _page(["a"]))
    c, slept = _client(t)
    assert c.list_page(run_id=RUN, page_token=None)[0] == [{"conversation_id": "a", "update_time": "2026-10-31T02:30:50.340Z"}]
    assert slept == [1, 2]


@pytest.mark.parametrize("status, reason", [(404, "preview_off"), (403, "forbidden"), (400, "error"), (409, "error")])
def test_wi_m2_29_client_list_errors_are_classified_without_retry(status, reason):
    t = Transport((status, "detail with conv-secret"))
    c, slept = _client(t)
    with pytest.raises(GenieOneApiError) as e:
        c.list_page(run_id=RUN, page_token=None)
    assert (e.value.reason, e.value.status, slept) == (reason, status, [])
    assert "conv-secret" not in str(e.value)  # the body isn't carried


@pytest.mark.parametrize("status, reason", [(404, "delete_failed"), (403, "forbidden"), (400, "delete_failed")])
def test_wi_m2_29_client_delete_errors_are_classified(status, reason):
    c, _ = _client(Transport((status, "")))
    with pytest.raises(GenieOneApiError) as e:
        _deleter(c, RUN, owned=frozenset({"conv-a"}))("conv-a")
    assert e.value.reason == reason


@pytest.mark.parametrize("body", [
    "not json", "[]", "null", '"text"', {"conversations": None}, {"conversations": {}}, {"conversations": ["a"]},
    {"conversations": [{"title": "t", "update_time": "2026-10-31T02:30:50.340Z"}]},
    {"conversations": [{"conversation_id": "", "update_time": "2026-10-31T02:30:50.340Z"}]},
    {"conversations": [{"conversation_id": 7}]},
    {"conversations": [], "next_page_token": 3},
    # serving/genie_one_api 1.1's fail-closed list
    {"next_page_token": "tok2"},  # no conversations beside a next page
    {"conversations": [], "next_page_token": ""},  # "" is an error, never the last page
    {"conversations": [], "next_page_token": None},
    {"next_page_token": ""},
    {"next_page_token": None},
])
def test_wi_m2_29_client_a_page_not_in_the_listed_shape_is_an_error(body):
    c, _ = _client(Transport((200, body)))
    with pytest.raises(GenieOneApiError) as e:
        c.list_page(run_id=RUN, page_token=None)
    assert e.value.reason == "error"


def _outcome(call):
    """The call's result, or the reason it raised: an assertion, never an error, decides."""
    try:
        return call()
    except GenieOneApiError as exc:
        return f"raised {exc.reason}"


@pytest.mark.parametrize("body", [{}, {"conversations": []}])
def test_wi_m2_29_client_an_empty_page_is_no_conversations_and_the_last_page(body):
    assert _outcome(lambda: parse_page(body)) == ([], None)
    c, _ = _client(Transport((200, body)))
    assert _outcome(lambda: c.list_page(run_id=RUN, page_token=None)) == ([], None)


def test_wi_m2_29_client_a_present_token_is_the_next_page():
    assert parse_page({"conversations": [], "next_page_token": "tok2"}) == ([], "tok2")


def test_wi_m2_29_an_empty_later_page_ends_the_listing_and_keeps_what_was_listed():
    """Review P2: page 1 has two conversations and a token, page 2 is an empty 200 ({}); the listing
    ends there, both listed conversations are deleted, and the counts say so."""
    from genie_one_eval.history import HistoryNotCleared

    from .test_wi_m2_29_history import _clear

    t = Transport(_page(["conv-a", "conv-b"], "tok2"), (200, {}), (200, ""), (200, ""), (200, {}))
    c, _ = _client(t)
    try:
        record = _clear(c)
    except HistoryNotCleared as exc:
        record = exc.record
    assert (record["status"], record["reason"], record["deleted"], record["kept_recent"]) == ("cleared", None, 2, 0)
    calls = [(m, urlsplit(u).path, parse_qs(urlsplit(u).query).get("page_token")) for m, u, _ in t.calls]
    assert calls == [("GET", CONVERSATIONS_PATH, None), ("GET", CONVERSATIONS_PATH, ["tok2"]),
                     ("DELETE", CONVERSATIONS_PATH + "/conv-a", None), ("DELETE", CONVERSATIONS_PATH + "/conv-b", None),
                     ("GET", CONVERSATIONS_PATH, None)]  # listed again, now empty: cleared


def test_wi_m2_29_an_identity_with_no_history_is_cleared_with_nothing_deleted():
    """The empty page through the real client and clear_history: cleared, deleted 0."""
    from genie_one_eval.history import HistoryNotCleared

    from .test_wi_m2_29_history import _clear

    t = Transport((200, {}))
    c, _ = _client(t)
    try:
        record = _clear(c)
    except HistoryNotCleared as exc:
        record = exc.record  # asserted below: a not_cleared record fails on the status
    assert record["status"] == "cleared", record
    assert (record["status"], record["reason"], record["deleted"], record["kept_recent"]) == ("cleared", None, 0, 0)
    assert [m for m, _, _ in t.calls] == ["GET"]


class _Poison(dict):
    def __getitem__(self, key):
        if key == "title":
            raise AssertionError("title was read")
        return super().__getitem__(key)

    def get(self, key, default=None):
        if key == "title":
            raise AssertionError("title was read")
        return super().get(key, default)


def test_wi_m2_29_client_never_reads_title():
    items, _ = parse_page({"conversations": [_Poison(conversation_id="a", title="t", update_time="x")]})
    assert items == [{"conversation_id": "a", "update_time": "x"}]


@pytest.mark.parametrize("exc", [TimeoutError("t"), ConnectionError("c"), ValueError("no auth configured"),
                                 PermissionDenied("p")])
def test_wi_m2_29_client_a_failing_token_provider_is_a_genie_one_api_error(exc):
    def tokens(force):
        raise exc

    c, _ = _client(Transport(), tokens=tokens)
    with pytest.raises(GenieOneApiError) as e:
        c.list_page(run_id=RUN, page_token=None)
    assert e.value.reason == "error"


@pytest.mark.parametrize("exc, reason", [
    (PermissionDenied("denied"), "forbidden"), (Unauthenticated("no"), "forbidden"), (PermissionError("p"), "forbidden"),
    (NotFound("nf"), "error"), (TimeoutError("t"), "error"), (ConnectionError("c"), "error"), (KeyError("k"), "error"),
])
def test_wi_m2_29_client_principal_converts_the_sdks_errors(exc, reason):
    def me():
        raise exc

    c, _ = _client(Transport(), me=me)
    with pytest.raises(GenieOneApiError) as e:
        c.principal()
    assert e.value.reason == reason


@pytest.mark.parametrize("user, expected", [(SimpleNamespace(user_name="client-1"), "client-1"),
                                            (SimpleNamespace(user_name=""), None), (SimpleNamespace(), None),
                                            (SimpleNamespace(user_name=3), None)])
def test_wi_m2_29_client_principal_is_me_user_name(user, expected):
    c, _ = _client(Transport(), me=lambda: user)
    assert c.principal() == expected


def test_wi_m2_29_client_from_workspace_client_uses_the_asks_credentials():
    seen = []

    class Config:
        host = "workspace.example.com"

        def authenticate(self):
            seen.append("auth")
            return {"Authorization": "Bearer sdk-token"}

        def init_auth(self):
            seen.append("refresh")

    w = SimpleNamespace(config=Config(), current_user=SimpleNamespace(me=lambda: SimpleNamespace(user_name="client-1")))
    t = Transport(_page([]))
    c = GenieOneApiClient.from_workspace_client(w, expected_principal="client-1", transport=t, sleep=lambda s: None)
    c.list_page(run_id=RUN, page_token=None)
    assert t.calls[0][1].startswith("https://workspace.example.com" + CONVERSATIONS_PATH)
    assert t.calls[0][2]["Authorization"] == "Bearer sdk-token" and seen == ["auth"]
    assert c.principal() == "client-1" and c.expected_principal == "client-1"


def test_wi_m2_29_client_end_to_end_with_clear_as_group_counts_only(caplog):
    """The real client under the asking run's clearing: two pages, then deletes; a delete failing for good stops the
    clearing as delete_failed with the counts so far (one deleted; b and c, from before guard_at, still there)."""
    from datetime import datetime, timezone

    now = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    t = Transport(_page(["a", "b"], "p2"), _page(["c"]), (200, ""), *[(500, "")] * (len(BACKOFF_S) + 1))
    c, _ = _client(t)
    with pytest.raises(HistoryNotCleared) as e:
        clear_as_group(c, RUN, now, sleep=lambda _s: None)
    assert e.value.record == {"status": "not_cleared", "reason": "delete_failed", "deleted": 1, "failed": 2}
    assert [m for m, _, _ in t.calls[:3]] == ["GET", "GET", "DELETE"]
    assert all(m == "DELETE" and urlsplit(u).path == CONVERSATIONS_PATH + "/b" for m, u, _ in t.calls[3:])
    assert "secret" not in caplog.text and "/a" not in caplog.text
