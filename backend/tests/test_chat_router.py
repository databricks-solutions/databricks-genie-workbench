"""The Chat face's router (Chat 1): one chat turn as SSE on the shared runtime, and the caller's own sessions.

The exported ``router`` runs the eval's access gate (``genie_one_eval_access``) before the body is read: 404 with
the feature off, 403 outside the group. ``build_router(gate)`` lets the other tests pass their own.
"""

from __future__ import annotations

import json

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from backend.routers import genie_one_eval_chat as chat_router
from backend.services import create_agent_session
from backend.services.genie_one_eval_chat import agent as chat_agent
from backend.services.genie_one_eval_access import FORBIDDEN_DETAIL
from backend.services.genie_one_eval_chat import session as chat_session
from backend.tests._g1e_fakes import MEMBER, OTHER, g1e  # noqa: F401 - g1e is a fixture

ALICE = {"X-Forwarded-Email": "alice@example.com"}
BOB = {"X-Forwarded-Email": "bob@example.com"}
PREFIX = "/api/genie-one-eval/chat"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    """No Lakebase, no token and no LLM: the agent's stream is scripted."""
    monkeypatch.delenv("DEV_USER_EMAIL", raising=False)
    monkeypatch.setattr("backend.services.agent_runtime.sse.set_obo_user_token", lambda t: None)
    monkeypatch.setattr("backend.services.agent_runtime.sse.clear_obo_user_token", lambda: None)
    monkeypatch.setattr(chat_session, "pool", lambda: None)

    async def stream(self, messages, tools, session):
        yield {"choices": [{"delta": {"content": "I can help you test Genie One."}}]}

    monkeypatch.setattr(chat_agent.ChatAgent, "stream", stream)


def _client(gate=None) -> tuple[TestClient, list[str]]:
    seen: list[str] = []

    def allow(request: Request) -> None:
        seen.append(request.url.path)

    app = FastAPI()
    app.include_router(chat_router.build_router(gate or allow))
    return TestClient(app), seen


def _session_id(body: str) -> str:
    return body.split('"session_id": "', 1)[1].split('"', 1)[0]


def _gated(g1e, monkeypatch) -> TestClient:
    """The exported router, as main.py mounts it, with the evaluation group configured."""
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    app = FastAPI()
    app.include_router(chat_router.router)
    return TestClient(app)


def test_the_exported_router_runs_the_eval_s_access_gate_before_the_body(g1e, monkeypatch):
    c = _gated(g1e, monkeypatch)
    bad = {"content": b"{not json", "headers": {**OTHER, "Content-Type": "application/json"}}

    assert c.post(f"{PREFIX}/turn", **bad).status_code == 403
    assert c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=OTHER).json()["detail"] == FORBIDDEN_DETAIL
    assert c.get(f"{PREFIX}/sessions/not-a-session-id", headers=OTHER).status_code == 403
    assert c.delete(f"{PREFIX}/sessions/not-a-session-id", headers=OTHER).status_code == 403


def test_a_member_s_turn_reaches_the_agent(g1e, monkeypatch):
    c = _gated(g1e, monkeypatch)

    r = c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=MEMBER)

    assert r.status_code == 200
    assert "I can help you test Genie One." in r.text


def test_with_the_feature_off_every_route_is_not_found(g1e, monkeypatch):
    c = _gated(g1e, monkeypatch)
    monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")

    assert c.post(f"{PREFIX}/turn", content=b"{not json",
                  headers={**MEMBER, "Content-Type": "application/json"}).status_code == 404
    assert c.get(f"{PREFIX}/sessions/{'a' * 32}", headers=MEMBER).status_code == 404
    assert c.delete(f"{PREFIX}/sessions/{'a' * 32}", headers=MEMBER).status_code == 404


def test_the_routes_are_these_three():
    routes = {(m, r.path) for r in chat_router.build_router(lambda request: None).routes for m in r.methods}

    assert routes == {
        ("POST", f"{PREFIX}/turn"),
        ("GET", f"{PREFIX}/sessions/{{session_id}}"),
        ("DELETE", f"{PREFIX}/sessions/{{session_id}}"),
        ("POST", f"{PREFIX}/review/turn"),
        ("GET", f"{PREFIX}/review/sessions/{{session_id}}"),
        ("POST", f"{PREFIX}/review/sessions/{{session_id}}/turns/{{turn_id}}/cancel"),
    }


def test_every_route_runs_the_gate():
    def deny(request: Request) -> None:
        raise HTTPException(status_code=403, detail="Forbidden")

    c, _ = _client(deny)

    assert c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).status_code == 403
    assert c.get(f"{PREFIX}/sessions/{'a' * 32}", headers=ALICE).status_code == 403
    assert c.delete(f"{PREFIX}/sessions/{'a' * 32}", headers=ALICE).status_code == 403
    assert c.post(f"{PREFIX}/review/turn", json={"run_id": "01234567-89ab-4def-8123-456789abcdef", "turn_id": "t1", "message": "hi"}, headers=ALICE).status_code == 403
    assert c.get(f"{PREFIX}/review/sessions/{'a' * 32}", headers=ALICE).status_code == 403
    assert c.post(f"{PREFIX}/review/sessions/{'a' * 32}/turns/t1/cancel", headers=ALICE).status_code == 403


def test_a_turn_streams_the_runtime_s_events_into_a_new_owned_session():
    c, seen = _client()

    body = c.post(f"{PREFIX}/turn", json={"message": "What can you do?"}, headers=ALICE).text

    names = [line[7:] for line in body.splitlines() if line.startswith("event: ")]
    assert names == ["session", "thinking", "message_delta", "message", "done"]
    s = chat_session.store.get(_session_id(body))
    assert (s.KIND, s.owner) == ("g1e_chat", "alice@example.com")
    assert s.history == [{"role": "user", "content": "What can you do?"},
                         {"role": "assistant", "content": "I can help you test Genie One."}]
    assert seen == [f"{PREFIX}/turn"]


def test_m18_a_turn_with_no_caller_is_refused_and_makes_no_session():
    """chat-3ac (with no caller, every such request would share the owner-None sessions."""
    c, _ = _client()
    before = len(chat_session.store.cache)

    resp = c.post(f"{PREFIX}/turn", json={"message": "hi"})

    assert resp.status_code == 403
    assert len(chat_session.store.cache) == before


def test_m18_reading_or_deleting_a_session_with_no_caller_is_refused():
    c, _ = _client()

    assert c.get(f"{PREFIX}/sessions/{'a' * 32}").status_code == 403
    assert c.delete(f"{PREFIX}/sessions/{'a' * 32}").status_code == 403


def test_a_continuation_needs_a_session():
    c, _ = _client()

    assert c.post(f"{PREFIX}/turn", json={"message": ""}, headers=ALICE).status_code == 400


def test_someone_else_s_session_is_not_found():
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)

    assert c.post(f"{PREFIX}/turn", json={"message": "", "session_id": sid}, headers=BOB).status_code == 404
    assert c.get(f"{PREFIX}/sessions/{sid}", headers=BOB).status_code == 404
    assert c.delete(f"{PREFIX}/sessions/{sid}", headers=BOB).status_code == 404
    assert chat_session.store.get(sid) is not None


def test_the_owner_reads_and_deletes_it():
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)

    got = c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()
    assert got == {"session_id": sid, "history": [{"role": "user", "content": "hi"},
                                                   {"role": "assistant", "content": "I can help you test Genie One."}],
                   "draft_id": None, "run_ids": [], "saved": None}
    assert c.delete(f"{PREFIX}/sessions/{sid}", headers=ALICE).json() == {"deleted": True}
    assert c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).status_code == 404


def test_a_create_session_is_not_a_chat_session():
    c, _ = _client()
    create = create_agent_session.create_session(owner="alice@example.com")

    assert c.post(f"{PREFIX}/turn", json={"message": "hi", "session_id": create.session_id},
                  headers=ALICE).status_code == 404


def test_a_malformed_session_id_is_refused():
    c, _ = _client()

    assert c.post(f"{PREFIX}/turn", json={"message": "hi", "session_id": "../x"}, headers=ALICE).status_code == 422


# ── Panel notes on a turn ─────────────────────────────────────────────────────────────────────────────────────

from backend.services.genie_one_eval_chat import notes as chat_notes  # noqa: E402


def _applies(make):
    """``notes.apply``'s stand-in (a coroutine, as it is): ``make(session, notes)``'s result."""
    async def apply(session, notes, **kw):
        return make(session, notes)
    return apply


def test_a_turn_s_notes_reach_the_agent_before_its_message(monkeypatch):
    seen = {}

    async def chat(self, session, message):
        seen["message"] = message
        yield {"event": "done", "data": {"needs_continuation": False}}

    monkeypatch.setattr(chat_agent.ChatAgent, "chat", chat)
    monkeypatch.setattr(chat_notes, "apply", _applies(lambda session, notes: chat_notes.Applied(
        lines=["The user saved revision 3 of the draft as a question-set version."],
        events=[{"event": "run_linked", "data": {"run_id": "r1"}}])))
    c, _ = _client()

    body = c.post(f"{PREFIX}/turn", json={"message": "Run it", "notes": [{"kind": "draft_saved"}]}, headers=ALICE).text

    assert seen["message"] == "[The panel] The user saved revision 3 of the draft as a question-set version.\n\nRun it"
    names = [line[7:] for line in body.splitlines() if line.startswith("event: ")]
    assert names == ["session", "run_linked", "done"]


def test_a_turn_of_notes_only_is_a_user_turn_not_a_continuation(monkeypatch):
    seen = {}

    async def chat(self, session, message):
        seen["message"] = message
        yield {"event": "done", "data": {"needs_continuation": False}}

    monkeypatch.setattr(chat_agent.ChatAgent, "chat", chat)
    monkeypatch.setattr(chat_notes, "apply", _applies(lambda session, notes: chat_notes.Applied(lines=["The user marked a fix applied."])))
    c, _ = _client()

    resp = c.post(f"{PREFIX}/turn", json={"notes": [{"kind": "fix_marked_applied"}]}, headers=ALICE)

    assert resp.status_code == 200
    assert seen["message"] == "[The panel] The user marked a fix applied."


def test_v_the_notes_are_checked_with_the_caller_s_own_token(monkeypatch):
    """api 1.92: a verdict note is read back as the caller, so the turn hands notes.apply the request's user token."""
    seen = []

    async def apply(session, notes, **kw):
        seen.append(kw.get("user_token"))
        return chat_notes.Applied()

    monkeypatch.setattr(chat_notes, "apply", apply)

    def obo(request: Request) -> None:  # as main.py's OBO middleware leaves it
        request.state.user_token = "alice-token"

    c, _ = _client(obo)

    c.post(f"{PREFIX}/turn", json={"message": "hi", "notes": [{"kind": "fix_marked_applied"}]}, headers=ALICE)

    assert seen == ["alice-token"]


def test_ms1_a_new_session_takes_the_model_the_catalog_allows(monkeypatch):
    seen = []
    monkeypatch.setattr(chat_router.model_catalog, "validate_chat_model", lambda m, **kw: seen.append(m) or m)
    c, _ = _client()

    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi", "model": "some-model"}, headers=ALICE).text)

    assert seen == ["some-model"]
    assert chat_session.store.get(sid).llm_model == "some-model"


def test_ms1_a_refused_model_is_422_in_the_catalog_s_words_and_runs_no_round(monkeypatch):
    def refuse(m, **kw):
        raise chat_router.model_catalog.ModelValidationError("not a model this app can use")

    async def never(self, session, message):
        raise AssertionError("no round for a refused model")
        yield  # pragma: no cover

    monkeypatch.setattr(chat_router.model_catalog, "validate_chat_model", refuse)
    monkeypatch.setattr(chat_agent.ChatAgent, "chat", never)
    c, _ = _client()

    resp = c.post(f"{PREFIX}/turn", json={"message": "hi", "model": "nope"}, headers=ALICE)

    assert resp.status_code == 422
    assert resp.json()["detail"] == "not a model this app can use"


def test_ms1_a_session_keeps_its_first_model_on_later_turns_and_continuations(monkeypatch):
    seen = []
    monkeypatch.setattr(chat_router.model_catalog, "validate_chat_model", lambda m, **kw: seen.append(m) or m)
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi", "model": "first"}, headers=ALICE).text)

    c.post(f"{PREFIX}/turn", json={"session_id": sid, "message": "again", "model": "second"}, headers=ALICE)
    c.post(f"{PREFIX}/turn", json={"session_id": sid, "model": "third"}, headers=ALICE)

    assert seen == ["first"]
    assert chat_session.store.get(sid).llm_model == "first"


def test_ms1_no_model_leaves_the_session_on_the_default(monkeypatch):
    monkeypatch.setattr(chat_router.model_catalog, "validate_chat_model", lambda m, **kw: pytest.fail("not asked"))
    c, _ = _client()

    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)

    assert chat_session.store.get(sid).llm_model in (None, "")


def test_a_bad_note_is_422_naming_it_and_runs_no_round(monkeypatch):
    async def never(self, session, message):
        raise AssertionError("no round for a bad note")
        yield  # pragma: no cover

    async def refuse(session, notes, **kw):
        raise chat_notes.BadNote(1, "no such run")

    monkeypatch.setattr(chat_agent.ChatAgent, "chat", never)
    monkeypatch.setattr(chat_notes, "apply", refuse)
    c, _ = _client()

    resp = c.post(f"{PREFIX}/turn", json={"message": "hi", "notes": [{"kind": "fact_confirmed"},
                                                                     {"kind": "run_started"}]}, headers=ALICE)

    assert resp.status_code == 422
    assert resp.json()["detail"] == "notes[1]: no such run"


def test_at_most_twenty_notes():
    c, _ = _client()

    assert c.post(f"{PREFIX}/turn", json={"message": "hi", "notes": [{"kind": "fix_marked_applied"}] * 21},
                  headers=ALICE).status_code == 422


def test_notes_with_nothing_new_end_the_turn_without_a_round(monkeypatch):
    async def never(self, session, message):
        raise AssertionError("nothing new: no round")
        yield  # pragma: no cover

    monkeypatch.setattr(chat_agent.ChatAgent, "chat", never)
    monkeypatch.setattr(chat_notes, "apply", _applies(lambda session, notes: chat_notes.Applied()))
    c, _ = _client()

    body = c.post(f"{PREFIX}/turn", json={"notes": [{"kind": "run_started"}]}, headers=ALICE).text

    names = [line[7:] for line in body.splitlines() if line.startswith("event: ")]
    assert names == ["session", "done"]


def test_a_note_the_contract_doesn_t_know_is_422_naming_it():
    c, _ = _client()

    resp = c.post(f"{PREFIX}/turn", json={"message": "hi", "notes": [{"kind": "saved_everything"}]}, headers=ALICE)

    assert resp.status_code == 422
    assert resp.json()["detail"][0]["loc"][:3] == ["body", "notes", 0]


def test_rw7_a_session_read_back_names_the_version_the_panel_last_saved(monkeypatch):
    """api 1.88: the panel shows it again on return, so Run is there without saving twice."""
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "Add a question"}, headers=ALICE).text)
    s = chat_session.store.get(sid)
    s.saved_revision, s.saved_ref = 3, "/Volumes/main/g1e/question_sets/draft-x-r3.yaml"

    body = c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()

    assert body.get("saved") == {"revision": 3, "question_set_ref": "/Volumes/main/g1e/question_sets/draft-x-r3.yaml"}


def test_rw7_a_session_never_saved_reads_back_with_saved_null(monkeypatch):
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "Add a question"}, headers=ALICE).text)

    body = c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()

    assert body.get("saved", "absent") is None


def test_a_session_read_back_shows_the_user_s_own_words_not_the_panel_s_notes(monkeypatch):
    """The notes reach the agent as "[The panel] ..." lines in the user's turn; reading the session back (to return to
    the chat) shows what the person typed, and a turn of notes only isn't a line of theirs."""
    monkeypatch.setattr(chat_notes, "apply", _applies(lambda session, notes: chat_notes.Applied(
        lines=["The user saved revision 3 of the draft as a question-set version."])))
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "Add a question"}, headers=ALICE).text)
    c.post(f"{PREFIX}/turn", json={"session_id": sid, "notes": [{"kind": "fix_marked_applied"}]}, headers=ALICE)
    c.post(f"{PREFIX}/turn", json={"session_id": sid, "message": "Now run it", "notes": [{"kind": "fix_marked_applied"}]},
           headers=ALICE)

    users = [m["content"] for m in c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()["history"] if m["role"] == "user"]

    assert users == ["Add a question", "Now run it"]


def test_m16_each_turn_reads_its_caller_for_the_redaction_and_never_stores_them(monkeypatch):
    """the agent's run reads are redacted for the turn's own caller, read from the request."""
    monkeypatch.setattr(chat_router, "caller_groups", lambda request: {"analysts"})
    monkeypatch.setattr(chat_router, "is_workspace_admin", lambda request: False)
    c, _ = _client()

    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)
    s = chat_session.store.get(sid)

    assert (s.viewer.user, s.viewer.groups, s.viewer.is_admin) == ("alice@example.com", frozenset({"analysts"}), False)
    assert "viewer" not in s.state()


def _call(cid: str, name: str) -> dict:
    return {"id": cid, "type": "function", "function": {"name": name, "arguments": "{}"}}


def test_request_w_each_reply_carries_its_turn_s_card_steps_in_order():
    """Request w (api 1.105): a reload draws the cards again; only the card tools' steps ride back, on their reply."""
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)
    offered = {"offered": {"action": "try_question", "draft_id": "d" * 32, "question_id": "q1", "question": "Revenue?"}}
    chat_session.store.get(sid).history = [
        {"role": "user", "content": "Add a question"},
        {"role": "assistant", "content": None, "tool_calls": [_call("t1", "add_questions")]},
        {"role": "tool", "tool_call_id": "t1", "content": '{"changed": {"revision": 2}}'},
        {"role": "assistant", "content": "Added it. Try it live:", "tool_calls": [_call("t2", "offer_try")]},
        {"role": "tool", "tool_call_id": "t2", "content": json.dumps(offered)},
        {"role": "user", "content": "How did the run go?"},
        {"role": "assistant", "content": None, "tool_calls": [_call("t3", "run_results"), _call("t4", "ask_to_save")]},
        {"role": "tool", "tool_call_id": "t3", "content": '{"run_id": "r1", "status": "succeeded"}'},
        {"role": "tool", "tool_call_id": "t4", "content": '{"confirm": {"action": "save"}}'},
        {"role": "assistant", "content": "It finished."},
        {"role": "user", "content": "Which agent?"},
        {"role": "assistant", "content": None, "tool_calls": [_call("t5", "offer_action")]},
        {"role": "tool", "tool_call_id": "t5", "content": '{"offered": {"action": "open_run", "run_id": "r1"}}'},
    ]

    history = c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()["history"]

    assert history[1] == {"role": "assistant", "content": "Added it. Try it live:", "steps": [{"tool": "offer_try", "result": offered}]}
    assert [s["tool"] for s in history[3]["steps"]] == ["run_results", "ask_to_save"]  # ahead of the turn's reply
    assert history[3]["content"] == "It finished."
    assert history[5] == {"role": "assistant", "content": "",  # cards with no reply in their turn still come back
                          "steps": [{"tool": "offer_action", "result": {"offered": {"action": "open_run", "run_id": "r1"}}}]}
    assert all(s["tool"] != "add_questions" for m in history for s in m.get("steps") or [])


def test_chat_3t_the_live_card_add_questions_offered_comes_back_as_an_offer_try_step():
    """A step's tool is one of the contract's card tools: the card add_questions offered replays as offer_try."""
    c, _ = _client()
    sid = _session_id(c.post(f"{PREFIX}/turn", json={"message": "hi"}, headers=ALICE).text)
    offered = {"action": "try_question", "draft_id": "d" * 32, "question_id": "q1", "question": "Revenue?"}
    chat_session.store.get(sid).history = [
        {"role": "user", "content": "Revenue?"},
        {"role": "assistant", "content": None, "tool_calls": [_call("t1", "add_questions")]},
        {"role": "tool", "tool_call_id": "t1", "content": json.dumps({"changed": {"revision": 2}, "offered": offered})},
        {"role": "assistant", "content": "Added it. Ask it live:"},
    ]

    history = c.get(f"{PREFIX}/sessions/{sid}", headers=ALICE).json()["history"]

    assert history[1]["steps"] == [{"tool": "offer_try", "result": {"offered": offered}}]
