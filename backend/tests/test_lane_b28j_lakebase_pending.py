"""(option 1; mlflow_conventions 1.45 human_verdict.pending_store): the app's Lakebase
store of pending verdict writes. Two app processes (two stores over one database) see the same row; the app creates
the table at startup; an install with no Lakebase keeps the in-process fallback; Lakebase configured but unreachable
fails the read and the write, never the fallback. The database is an in-memory fake asyncpg pool on a real event loop
in a thread, as the app's own loop runs; synthetic data only."""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest

from backend.services import genie_one_eval_pending_verdicts as pending_store
from backend.services import lakebase
from genie_one_eval.tracing import verdict as verdict_mod

TRACE = "trace:/cat_a.schema_b.g1e_trace/" + "0" * 32
ME = "1001"


class FakeDatabase:
    """genie.g1e_pending_verdicts as rows; it reads the four statements the store sends, and records every one."""

    def __init__(self):
        self.rows: dict[tuple[str, str], dict] = {}
        self.statements: list[str] = []

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def execute(self, sql, *args):
        self.statements.append(" ".join(sql.split()))
        text = self.statements[-1]
        if text.startswith("INSERT INTO genie.g1e_pending_verdicts"):
            trace_id, source_id, value, assessment_id, at = args
            self.rows[(trace_id, source_id)] = {"trace_id": trace_id, "source_id": source_id, "verdict": value,
                                                "assessment_id": assessment_id, "acknowledged_at": at}
        elif text.startswith("DELETE FROM genie.g1e_pending_verdicts"):
            trace_id, source_id, assessment_id = args
            if self.rows.get((trace_id, source_id), {}).get("assessment_id") == assessment_id:
                del self.rows[(trace_id, source_id)]

    async def fetchrow(self, sql, *args):
        self.statements.append(" ".join(sql.split()))
        return self.rows.get((args[0], args[1]))


@pytest.fixture
def loop():
    """The app's event loop, running in its own thread; the verdict calls come from worker threads, as in the app."""
    running = asyncio.new_event_loop()
    thread = threading.Thread(target=running.run_forever, daemon=True)
    thread.start()
    yield running
    running.call_soon_threadsafe(running.stop)
    thread.join(5)
    running.close()


def _store(database, loop):
    return pending_store.LakebasePendingWrites(pool_of=lambda: database, loop=loop)


def _pending(assessment_id="a-1", value="right"):
    return verdict_mod.Pending(TRACE, ME, value, assessment_id, 1_765_000_000.0)


def test_b28j_a_row_one_process_puts_is_the_row_another_process_gets(loop):
    database = FakeDatabase()
    _store(database, loop).put(_pending())
    got = _store(database, loop).get(TRACE, ME)  # another process: its own store, the same database
    assert got == _pending()


def test_b28j_a_put_replaces_the_persons_row_and_a_drop_keeps_a_newer_write(loop):
    database = FakeDatabase()
    store = _store(database, loop)
    store.put(_pending("a-1"))
    store.put(_pending("a-2", "wrong"))
    store.drop(TRACE, ME, "a-1")  # an older assessment: the newer row stays
    assert store.get(TRACE, ME).assessment_id == "a-2"
    store.drop(TRACE, ME, "a-2")
    assert store.get(TRACE, ME) is None


def test_b28j_the_upsert_and_the_conditional_delete_are_one_statement_each(loop):
    database = FakeDatabase()
    store = _store(database, loop)
    store.put(_pending())
    store.drop(TRACE, ME, "a-1")
    assert any("ON CONFLICT (trace_id, source_id) DO UPDATE" in s for s in database.statements)
    assert any(s.startswith("DELETE FROM genie.g1e_pending_verdicts WHERE trace_id = $1 AND source_id = $2 "
                            "AND assessment_id = $3") for s in database.statements)


def test_b28j_lakebase_configured_but_not_connected_fails_every_call(loop):
    store = pending_store.LakebasePendingWrites(pool_of=lambda: None, loop=loop)
    for call in (lambda: store.get(TRACE, ME), lambda: store.put(_pending()), lambda: store.drop(TRACE, ME, "a-1")):
        with pytest.raises(verdict_mod.PendingWritesUnavailable):
            call()


def test_b28j_a_failing_database_is_unavailable_too(loop):
    class Broken(FakeDatabase):
        async def fetchrow(self, sql, *args):
            raise OSError("connection reset")

    with pytest.raises(verdict_mod.PendingWritesUnavailable):
        _store(Broken(), loop).get(TRACE, ME)


def test_b28j_install_with_no_lakebase_keeps_the_in_process_fallback(monkeypatch):
    monkeypatch.delenv("LAKEBASE_HOST", raising=False)
    pending_store.install(asyncio.new_event_loop())
    assert isinstance(verdict_mod.pending_writes(), verdict_mod.InProcessPendingWrites)


def test_b28j_install_with_lakebase_configured_uses_it_even_before_it_connects(monkeypatch, loop):
    monkeypatch.setenv("LAKEBASE_HOST", "projects/p/branches/b/endpoints/e")
    monkeypatch.setattr(lakebase, "connected_pool", lambda: None)
    pending_store.install(loop)
    installed = verdict_mod.pending_writes()
    assert isinstance(installed, pending_store.LakebasePendingWrites)
    with pytest.raises(verdict_mod.PendingWritesUnavailable):  # never the fallback, which another process can't see
        installed.get(TRACE, ME)


def test_b28j_unreachable_lakebase_fails_the_verdict_read_as_an_mlflow_failure_does(monkeypatch, loop):
    from backend.services import genie_one_eval_live_ask as live
    from genie_one_eval.contracts.observation import Observation

    run, t0 = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", datetime(2026, 12, 6, 10, tzinfo=timezone.utc)
    obs = Observation(run_id=run, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=t0,
                      completed_at=t0 + timedelta(seconds=5), polls=1, final_answer="42", citations=[], trace_id=TRACE,
                      trace_status="ok")
    monkeypatch.setattr(verdict_mod, "_get_trace", lambda api, trace_id: type("T", (), {"info": type("I", (), {
        "assessments": []})()})())
    verdict_mod.set_pending_writes(pending_store.LakebasePendingWrites(pool_of=lambda: None, loop=loop))
    readers = dict(principal=ME, run_config_of=lambda run_id: {"mode": "interactive", "asked_by": ME},
                   observation_of=lambda *a: obs)
    with pytest.raises(live.LiveAskUpstream):
        live.read_verdict(f"{run}:q-1:1", **readers)
    with pytest.raises(live.LiveAskUpstream):
        live.accepted_answer(f"{run}:q-1:1", **readers)


def test_b28j_the_app_creates_the_table_at_startup(monkeypatch):
    database = FakeDatabase()
    monkeypatch.setattr(lakebase, "_pool", database)
    asyncio.run(lakebase._ensure_schema())
    created = [s for s in database.statements if "genie.g1e_pending_verdicts" in s]
    assert created and created[0].startswith("CREATE TABLE IF NOT EXISTS genie.g1e_pending_verdicts (")
    assert "PRIMARY KEY (trace_id, source_id)" in created[0]
