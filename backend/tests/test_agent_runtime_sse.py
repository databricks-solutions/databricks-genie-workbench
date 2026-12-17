"""The shared SSE pump (contract f): session first, keepalives while a round is quiet, the caller's token inside
the generator, the session's lock held, and the session persisted after the round."""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.services.agent_runtime import RuntimeSession, format_event, sse_response


@pytest.fixture(autouse=True)
def tokens(monkeypatch):
    """No test here builds a real client: the token functions are recorded, never run."""
    calls = {"set": [], "clear": []}
    monkeypatch.setattr("backend.services.agent_runtime.sse.set_obo_user_token", calls["set"].append)
    monkeypatch.setattr("backend.services.agent_runtime.sse.clear_obo_user_token",
                        lambda: calls["clear"].append(True))
    return calls


def test_an_event_is_formatted_as_sse():
    assert format_event("done", {"needs_continuation": False}) == (
        'event: done\ndata: {"needs_continuation": false}\n\n')


def _app(rounds, session, persisted, token="tok-1", keepalive=15.0):
    app = FastAPI()

    @app.post("/turn")
    async def turn():
        async def persist(s):
            persisted.append((s.session_id, s._lock.locked()))
        return sse_response(rounds, session=session, user_token=token, persist=persist,
                            keepalive_seconds=keepalive)

    return TestClient(app)


def test_the_stream_opens_with_the_session_and_persists_after(tokens):
    seen = {}
    session = RuntimeSession(session_id="sse-1")

    async def rounds():
        seen["locked"] = session._lock.locked()
        yield {"event": "message", "data": {"content": "hi"}}

    persisted = []

    body = _app(rounds, session, persisted).post("/turn").text

    assert body.startswith('event: session\ndata: {"session_id": "sse-1"}\n\n')
    assert 'event: message\ndata: {"content": "hi"}\n\n' in body
    assert seen["locked"] is True
    assert tokens == {"set": ["tok-1"], "clear": [True]}
    assert persisted == [("sse-1", False)]


def test_no_token_sets_none(tokens):
    session = RuntimeSession(session_id="sse-2")

    async def rounds():
        yield {"event": "done", "data": {}}

    persisted = []
    body = _app(rounds, session, persisted, token="").post("/turn").text

    assert "event: done" in body and persisted == [("sse-2", False)]
    assert tokens == {"set": [], "clear": [True]}


def test_a_quiet_round_sends_keepalives():
    session = RuntimeSession(session_id="sse-3")

    async def rounds():
        await asyncio.sleep(0.12)
        yield {"event": "done", "data": {}}

    body = _app(rounds, session, [], keepalive=0.03).post("/turn").text

    assert ": keepalive\n\n" in body
    assert body.index(": keepalive") < body.index("event: done")
