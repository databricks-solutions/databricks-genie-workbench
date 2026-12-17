"""Create's sessions belong to their caller (the runtime checks the owner on every
session kind, Create's included). Before contract f any holder of a session ID could read, continue or delete it."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.routers import create
from backend.services import create_agent_session
from backend.services.create_agent_session import AgentSession

ALICE = {"X-Forwarded-Email": "alice@example.com"}
BOB = {"X-Forwarded-Email": "bob@example.com"}


class FakeAgent:
    async def chat(self, session, user_message, selections=None, vc_capture=None):
        yield {"event": "done", "data": {"needs_continuation": False}}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.delenv("DEV_USER_EMAIL", raising=False)
    monkeypatch.setattr("backend.services.create_agent.get_create_agent", lambda: FakeAgent())
    monkeypatch.setattr("backend.services.model_catalog.validate_chat_model", lambda model, client=None: model)
    monkeypatch.setattr("backend.services.auth.get_workspace_client", lambda: object())

    async def no_persist(session):
        return None

    monkeypatch.setattr(create_agent_session, "persist_session", no_persist)
    app = FastAPI()
    app.include_router(create.router)
    with TestClient(app) as c:
        yield c


def _alice_session():
    s = create_agent_session.create_session(owner="alice@example.com")
    s.history = [{"role": "user", "content": "build"}]
    return s


def test_a_new_session_is_owned_by_its_caller(client):
    resp = client.post("/api/create/agent/chat", json={"message": "build a space"}, headers=ALICE)

    assert resp.status_code == 200
    session_id = resp.text.split('"session_id": "', 1)[1].split('"', 1)[0]
    assert create_agent_session.get_session(session_id).owner == "alice@example.com"


def test_another_caller_cannot_read_it(client):
    s = _alice_session()

    assert client.get(f"/api/create/agent/sessions/{s.session_id}", headers=BOB).status_code == 404
    assert client.get(f"/api/create/agent/sessions/{s.session_id}", headers=ALICE).status_code == 200


def test_another_caller_cannot_continue_it(client):
    s = _alice_session()

    resp = client.post("/api/create/agent/chat", json={"message": "", "session_id": s.session_id}, headers=BOB)

    assert resp.status_code == 404


def test_another_caller_cannot_delete_it(client):
    s = _alice_session()

    assert client.delete(f"/api/create/agent/sessions/{s.session_id}", headers=BOB).status_code == 404
    assert create_agent_session.get_session(s.session_id) is s
    assert client.delete(f"/api/create/agent/sessions/{s.session_id}", headers=ALICE).status_code == 200


def test_a_session_from_before_owners_is_refused_to_a_named_caller(client):
    s = AgentSession(session_id="legacy-session-from-before-owners")
    create_agent_session._sessions[s.session_id] = s

    assert client.get(f"/api/create/agent/sessions/{s.session_id}", headers=ALICE).status_code == 404
