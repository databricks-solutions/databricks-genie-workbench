"""CV3 (the lead's sandbox run of 2026-12-11): a conversation's follow-up turn and its ids.

Live: a 2-turn conversation, repeats 2. Repeat 1's turn 2 errored with the MCP tool's text "response_id <X> not found in
conversation <Y>", Y being turn 1's conversation. Two rules, both on a fake Genie One MCP server that keeps which
response is in which conversation (and answers a poll naming the wrong one as the live server did):

- A turn polls and fetches its results with the ids its own genie_ask returned, never the conversation it sent; two
  repeats asked at once never cross ids.
- A follow-up whose genie_ask names another conversation (or none) didn't continue the conversation: it isn't a
  follow-up, so the turn is recorded as error ``conversation_not_continued`` (observation), its answer kept, the
  session ends there, and grading reads it not_evaluable, reason ``conversation_not_continued``.

Synthetic ids and questions only."""

from __future__ import annotations

import itertools
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from genie_one_eval.contracts.observation import CONVERSATION_NOT_CONTINUED, Observation, errored_reason
from genie_one_eval.persona_ask import Route
from genie_one_eval.rules.asks import ask_units, unit_errored
from genie_one_eval.simulate.replay import replay_turns
from genie_one_eval.simulate.session import TURN_ERRORED
from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget, HttpResponse

NOW = datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)
TURNS = ["Which route had the most flights last month?", "And the month before?"]


def _json(payload):
    return HttpResponse(200, {"content-type": "application/json"}, json.dumps(payload))


class FakeGenieOne:
    """A Genie One MCP server that remembers each response's conversation. ``fork``: a follow-up's ask starts a new
    conversation (its result names the new one). A poll or result fetch naming a conversation the response isn't in is
    the live server's isError. ``delay`` spaces the calls so concurrent repeats interleave."""

    def __init__(self, *, fork: bool = False, omit_conversation: bool = False, delay: float = 0.0):
        self.fork, self.omit_conversation, self.delay = fork, omit_conversation, delay
        self.lock = threading.Lock()
        self.ids = itertools.count(1)
        self.where: dict[str, str] = {}  # response -> conversation
        self.asks: list[dict] = []
        self.polls: list[dict] = []
        self.fetches: list[dict] = []
        self.wrong: list[dict] = []

    def _id(self, kind):
        return f"{kind}{next(self.ids):030d}"

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        time.sleep(self.delay)
        if msg["method"] == "initialize":
            return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
        if msg["method"] == "notifications/initialized":
            return HttpResponse(202, {}, "")
        name, args = msg["params"]["name"], dict(msg["params"]["arguments"])
        with self.lock:
            if name == "genie_ask":
                self.asks.append(args)
                sent = args.get("conversation_id")
                conv = self._id("c") if sent is None or self.fork else sent
                resp = self._id("r")
                self.where[resp] = conv
                sc = {"response_id": resp, "status": "in_progress"}
                if not self.omit_conversation:
                    sc["conversation_id"] = conv
                return self._result(msg, sc)
            (self.polls if name == "genie_poll_response" else self.fetches).append(args)
            if self.where.get(args["response_id"]) != args["conversation_id"]:
                self.wrong.append(args)
                text = (f"Your input couldn't be processed: polling Genie response failed with HTTP 404: response_id "
                        f"{args['response_id']} not found in conversation {args['conversation_id']}.")
                return _json({"jsonrpc": "2.0", "id": msg["id"],
                              "result": {"isError": True, "content": [{"type": "text", "text": text}]}})
            if name == "genie_poll_response":
                conv = args["conversation_id"]
                sc = {"status": "completed", "conversation_id": conv, "response_id": args["response_id"],
                      "final_answer": "Route A. [table](https://workspace.example.com/one/chat/threads/" + conv + ")",
                      "query_items": [{"item_id": "item-1", "sql": "SELECT 1"}], "deep_link": None}
                return self._result(msg, sc)
            return self._result(msg, {"item_id": args["item_id"], "statement_state": "SUCCEEDED", "ready": True,
                                      "columns": [{"name": "n", "type_text": "BIGINT"}], "rows": [[1]],
                                      "total_row_count": 1, "truncated": False})

    @staticmethod
    def _result(msg, sc):
        return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {"structuredContent": sc}})


class Captured:
    def __init__(self):
        self.rows: list[Observation] = []

    def upsert_observation(self, obs, created_at=None):
        self.rows.append(obs)


def _target(server):
    return GenieOneMcpTarget(host="https://workspace.example.com", workspace_id="1234567890123456",
                             token_provider=lambda refresh: "token", transport=server, sleep=lambda s: None)


def _replay(target, repeat, store=None):
    store = store or Captured()
    session = replay_turns(TURNS, question_id="conv-1", route=Route(persona="base", run_as="g", target=target),
                           run_id="run-1", identity="group-1", store=store, now=NOW, repeat=repeat)
    return session, store


# --- the ids: a turn polls and fetches with its own genie_ask's ids ---------------------------------------------------

def test_cv3_a_follow_up_sends_turn_ones_conversation_and_polls_with_its_own_asks_ids():
    server = FakeGenieOne()
    session, _ = _replay(_target(server), 1)
    assert [o.status for o in session.turns] == ["completed", "completed"]
    first, second = session.turns
    assert server.asks[1]["conversation_id"] == first.conversation_id  # the follow-up continues turn 1's
    assert second.conversation_id == first.conversation_id and server.wrong == []


def test_cv3_a_follow_up_genie_one_moved_polls_and_fetches_with_the_conversation_its_ask_returned():
    server = FakeGenieOne(fork=True)
    session, _ = _replay(_target(server), 1)
    first, second = session.turns
    assert server.asks[1]["conversation_id"] == first.conversation_id
    assert second.conversation_id != first.conversation_id  # the new conversation, as genie_ask returned it
    assert server.wrong == []  # never turn 1's conversation with turn 2's response
    assert {p["conversation_id"] for p in server.polls[1:] + server.fetches[1:]} == {second.conversation_id}


def test_cv3_two_repeats_asked_at_once_never_cross_ids():
    server = FakeGenieOne(delay=0.002)
    target = _target(server)
    with ThreadPoolExecutor(max_workers=2) as pool:
        sessions = [s for s, _ in pool.map(lambda r: _replay(target, r), (1, 2))]
    assert server.wrong == []
    for session in sessions:
        assert [o.status for o in session.turns] == ["completed", "completed"]
        assert session.turns[0].conversation_id == session.turns[1].conversation_id
    assert sessions[0].turns[0].conversation_id != sessions[1].turns[0].conversation_id


# --- continuity: a follow-up that landed in another conversation isn't a follow-up -----------------------------------

def test_cv3_a_follow_up_in_a_new_conversation_is_recorded_conversation_not_continued():
    server = FakeGenieOne(fork=True)
    session, store = _replay(_target(server), 1)
    first, second = session.turns
    assert first.status == "completed" and first.error is None
    assert second.status == "error" and second.error.code == CONVERSATION_NOT_CONTINUED
    assert second.error.retryable is False
    assert first.conversation_id not in second.error.message and second.conversation_id not in second.error.message
    assert second.final_answer and second.completed_at is not None  # the answer it got is kept, as evidence
    assert session.ended == TURN_ERRORED
    assert [o.error.code if o.error else None for o in store.rows] == [None, CONVERSATION_NOT_CONTINUED]
    assert errored_reason(second) == CONVERSATION_NOT_CONTINUED  # grading: not_evaluable, never repeat_error


def test_cv3_an_ask_that_names_no_conversation_polls_nothing():
    server = FakeGenieOne(omit_conversation=True)
    session, _ = _replay(_target(server), 1)
    # no conversation to poll: the turn fails at its ask (the ids are its own ask's, or none), never polls another's
    assert [o.error.code if o.error else "ok" for o in session.turns] == ["tool_error"]
    assert server.polls == [] and server.wrong == []


def test_cv3_a_not_continued_turn_leaves_the_repeat_asked_when_turn_one_answered():
    session, _ = _replay(_target(FakeGenieOne(fork=True)), 1)
    (unit,) = ask_units([], session.turns).values()
    assert unit_errored(unit) is False  # turn 1 answered: the repeat was asked (rules/asks)


def test_cv3_turn_one_and_a_single_ask_are_never_not_continued():
    server = FakeGenieOne(fork=True)
    obs = _target(server).ask("Which route had the most flights?", identity="group-1", run_id="run-1",
                              question_id="q1", repeat=1)
    assert obs.status == "completed"
    session, _ = _replay(_target(server), 1)
    assert session.turns[0].error is None
