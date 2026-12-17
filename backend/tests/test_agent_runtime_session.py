"""The shared session store (contract f): one Lakebase table, genie.agent_sessions, for every agent kind.

Each kind keeps its own memory cache; a row carries its kind, its owner (every kind is
owner-checked) and a JSON state; Create's older columns stay as they are.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import ClassVar

from starlette.requests import Request

from backend.services.agent_runtime import RuntimeSession, SessionStore, caller_of
from backend.services.agent_runtime import session as session_module


@dataclass
class NoteSession(RuntimeSession):
    KIND: ClassVar[str] = "notes"
    notes: list[str] = field(default_factory=list)

    def state(self) -> dict:
        return {"notes": self.notes}

    @classmethod
    def from_state(cls, base: dict, row, state: dict) -> "NoteSession":
        return cls(**base, notes=list(state.get("notes", [])))


class FakeConn:
    def __init__(self, row=None):
        self.calls: list[tuple[str, tuple]] = []
        self.row = row

    async def execute(self, sql, *args):
        self.calls.append((sql, args))
        return "DELETE 1"

    async def fetchrow(self, sql, session_id):
        self.calls.append((sql, (session_id,)))
        return self.row


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *a):
                return False

        return Acquire()


def _row(**over):
    now = time.time()
    row = {"session_id": "s1", "kind": "notes", "owner": "a@example.com", "history": json.dumps([]),
           "state": json.dumps({"notes": ["n1"]}), "llm_model": None, "created_at": now, "last_active": now,
           "space_config": None, "space_id": None, "space_url": None, "selected_catalogs": "[]",
           "selected_schemas": "[]", "selected_tables": "[]", "feasibility_confirmed": False}
    row.update(over)
    return row


def _request(headers: dict[str, str]) -> Request:
    return Request({"type": "http", "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()]})


def test_a_new_session_carries_its_kind_and_owner():
    store = SessionStore(NoteSession)

    s = store.create(owner="a@example.com")

    assert (s.KIND, s.owner, len(s.session_id)) == ("notes", "a@example.com", 32)
    assert store.get(s.session_id) is s


def test_each_kind_has_its_own_cache():
    notes, others = SessionStore(NoteSession), SessionStore(RuntimeSession)

    s = notes.create(owner=None)

    assert others.get(s.session_id) is None


def test_the_owner_check_is_exact():
    s = NoteSession(session_id="x", owner="a@example.com")

    assert s.owned_by("a@example.com")
    assert not s.owned_by("b@example.com")
    assert not s.owned_by(None)
    assert NoteSession(session_id="y", owner=None).owned_by(None)


def test_the_caller_is_the_forwarded_email_lowercased(monkeypatch):
    monkeypatch.delenv("DEV_USER_EMAIL", raising=False)

    assert caller_of(_request({"X-Forwarded-Email": " A@Example.com "})) == "a@example.com"
    assert caller_of(_request({"X-Forwarded-Preferred-Username": "b@example.com"})) == "b@example.com"
    assert caller_of(_request({})) is None
    monkeypatch.setenv("DEV_USER_EMAIL", "dev@example.com")
    assert caller_of(_request({})) == "dev@example.com"


def test_the_table_gains_kind_owner_and_state_additively():
    conn = FakeConn()

    asyncio.run(session_module.ensure_table(FakePool(conn)))

    sql = "\n".join(c[0] for c in conn.calls)
    for column in ("kind", "owner", "state"):
        assert f"ADD COLUMN IF NOT EXISTS {column} " in sql
    assert "DROP" not in sql.upper()


def test_persist_writes_kind_owner_and_state():
    conn = FakeConn()
    s = NoteSession(session_id="s1", owner="a@example.com", notes=["n1"])

    asyncio.run(SessionStore(NoteSession).persist(s, FakePool(conn)))

    sql, args = conn.calls[-1]
    assert "ON CONFLICT (session_id)" in sql
    assert "notes" in args and "a@example.com" in args and json.dumps({"notes": ["n1"]}) in args


def test_load_restores_the_kind_s_state():
    store = SessionStore(NoteSession)

    s = asyncio.run(store.load("s1", FakePool(FakeConn(_row()))))

    assert isinstance(s, NoteSession) and s.notes == ["n1"] and s.owner == "a@example.com"


def test_load_refuses_a_row_of_another_kind():
    store = SessionStore(NoteSession)

    assert asyncio.run(store.load("s1", FakePool(FakeConn(_row(kind="create"))))) is None


def test_a_row_from_before_the_columns_reads_as_create_with_no_owner():
    legacy = _row()
    for column in ("kind", "owner", "state"):
        legacy.pop(column)

    class Create(RuntimeSession):
        KIND: ClassVar[str] = "create"

    s = asyncio.run(SessionStore(Create).load("s1", FakePool(FakeConn(legacy))))

    assert s is not None and s.owner is None


def test_an_expired_row_is_not_restored():
    old = time.time() - session_module.SESSION_TTL_SECONDS - 5

    assert asyncio.run(SessionStore(NoteSession).load(
        "s1", FakePool(FakeConn(_row(last_active=old))))) is None


def test_get_async_promotes_a_loaded_session_to_memory():
    store = SessionStore(NoteSession)

    s = asyncio.run(store.get_async("s1", FakePool(FakeConn(_row()))))

    assert store.get("s1") is s


def test_delete_names_the_kind():
    conn = FakeConn()

    asyncio.run(SessionStore(NoteSession).delete_async("s1", FakePool(conn)))

    sql, args = conn.calls[-1]
    assert "kind" in sql and args == ("s1", "notes")


def test_no_pool_keeps_sessions_in_memory_only():
    store = SessionStore(NoteSession)
    s = store.create(owner=None)

    asyncio.run(store.persist(s, None))

    assert asyncio.run(store.get_async(s.session_id, None)) is s
