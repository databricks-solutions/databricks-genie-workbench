"""The app's startup schema step: once per process, skipped when eval is off, never blocks or
raises, logs the step and the exception class only, and calls the one module's ensure_tables."""

from __future__ import annotations

import asyncio
import logging
import threading
from types import SimpleNamespace

import pytest
from genie_one_eval.store import ddl
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import Param, SqlError, StatementExecutionExecutor

from backend.services import genie_one_eval_schema as schema
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

ON = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=123,
                  warehouse_id="wh")
OFF = EvalSettings(enabled=False, group="", catalog="main", schema="genie_one_eval", job_id=123,
                   warehouse_id="wh")
UNCONFIGURED = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=None,
                            warehouse_id="wh")


@pytest.fixture(autouse=True)
def _fresh_process(monkeypatch):
    """Each test is a new process: the once-per-process claim is open again."""
    monkeypatch.setattr(schema, "_claimed", False)
    monkeypatch.setattr(schema, "_writers_ready", False)
    real_execute = store.execute
    monkeypatch.setattr(store, "execute", lambda *args: [
        {"table_name": table, "column_name": column, "data_type": "STRING", "is_nullable": "YES"}
        for table, column in schema._REQUIRED_COLUMNS
    ])
    return real_execute


def _spy(monkeypatch, calls: list, returns=()):
    def fake(executor, catalog, schema_name, tables=ddl.TABLES):
        calls.append((catalog, schema_name, tables))
        return list(returns)
    monkeypatch.setattr(schema, "ensure_tables", fake)


async def test_runs_once(monkeypatch):
    calls: list = []
    _spy(monkeypatch, calls)
    await schema.ensure_schema_at_startup(ON)
    await schema.ensure_schema_at_startup(ON)
    assert schema.writers_ready() is schema.WRITERS_ENABLED
    assert len(calls) == 1
    assert calls[0] == ("main", "genie_one_eval", ddl.RUNTIME_TABLES)


@pytest.mark.parametrize("publishing", [True, False])
async def test_startup_adds_the_publication_storage_unless_publishing_is_off(monkeypatch, publishing):
    """Publishing is on by default (app_settings.read_publication_writer, tested in the engine), so the app creates its
    tables with the rest, owned by the app. Off, startup migrates nothing for it."""
    engine = FakeSqlEngine()
    confirm = store.execute
    reads = []

    def execute(settings, sql, params=None):
        if "information_schema" in sql:
            return confirm(settings, sql, params)
        return list(engine.execute(sql).dicts())

    monkeypatch.setattr(store, "execute", execute)
    monkeypatch.setattr(schema.app_settings, "read_publication_writer",
                        lambda executor, catalog, name: reads.append((catalog, name)) or publishing)
    await schema.ensure_schema_at_startup(ON)
    assert reads == [("main", "genie_one_eval")]
    assert schema.writers_ready() is schema.WRITERS_ENABLED
    assert any("evaluation_results" in name for name in engine.tables) is publishing
    assert any(name.startswith("publication_") for name in engine.table("runs").names()) is publishing
    assert "coverage_json" in engine.table("benchmark_decisions").names()
    assert "proposal_hash" in engine.table("fix_applications").names()


async def test_skipped_when_eval_is_off_or_unconfigured(monkeypatch):
    calls: list = []
    _spy(monkeypatch, calls)
    await schema.ensure_schema_at_startup(OFF)
    await schema.ensure_schema_at_startup(UNCONFIGURED)
    assert calls == []
    # A later call with eval on still gets the one run: the skipped calls didn't use the claim.
    await schema.ensure_schema_at_startup(ON)
    assert len(calls) == 1


async def test_failure_is_logged_by_step_and_class_only_and_startup_goes_on(monkeypatch, caplog):
    secret_text = "SECRET-DETAIL main.genie_one_eval.scores column evidence_json"

    def failing_execute(settings, sql, params=None):
        raise store.StatementError(secret_text)

    monkeypatch.setattr(store, "execute", failing_execute)
    caplog.set_level(logging.DEBUG, logger="backend.services.genie_one_eval_schema")

    # The real ensure_tables runs: its first statement fails through the app's store.execute.
    await schema.ensure_schema_at_startup(ON)

    messages = [r.getMessage() for r in caplog.records if r.name == "backend.services.genie_one_eval_schema"]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    text = warnings[0].getMessage()
    assert "CREATE SCHEMA" in text            # the step: the first two words of the statement
    assert "StatementError" in text           # the exception class
    assert "SECRET-DETAIL" not in " ".join(messages)  # never the message
    assert "main" not in text                 # never the catalog


async def test_a_hung_step_does_not_hold_startup(monkeypatch, caplog):
    release = threading.Event()

    def hangs(executor, catalog, schema_name, tables=ddl.TABLES):
        release.wait(5)
        return []

    monkeypatch.setattr(schema, "ensure_tables", hangs)
    monkeypatch.setattr(schema, "STARTUP_TIMEOUT_S", 0.05)
    caplog.set_level(logging.WARNING, logger="backend.services.genie_one_eval_schema")
    try:
        await asyncio.wait_for(schema.ensure_schema_at_startup(ON), timeout=2)
    finally:
        release.set()
    assert not schema.writers_ready()
    assert any("TimeoutError" in r.getMessage() for r in caplog.records)


async def _stop_and_release(monkeypatch, stop, started, release, finished):
    if stop == "timeout":
        monkeypatch.setattr(schema, "STARTUP_TIMEOUT_S", 0.2)
    task = asyncio.create_task(schema.ensure_schema_at_startup(ON))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        if stop == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            await asyncio.wait_for(task, 2)
    finally:
        release.set()
    assert await asyncio.to_thread(finished.wait, 2)
    assert not schema.writers_ready()


@pytest.mark.parametrize("stop", ["timeout", "cancel"])
async def test_stopped_startup_submits_nothing_after_the_inflight_statement(monkeypatch, stop):
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    calls = []
    confirm = schema._ensure_and_confirm

    def warehouse(settings, sql, params=None):
        calls.append(sql)
        started.set()
        release.wait(5)
        return []

    def run(executor):
        try:
            return confirm(executor)
        finally:
            finished.set()

    monkeypatch.setattr(schema, "_ensure_and_confirm", run)
    monkeypatch.setattr(store, "execute", warehouse)
    await _stop_and_release(monkeypatch, stop, started, release, finished)
    assert calls == ["CREATE SCHEMA IF NOT EXISTS `main`.`genie_one_eval`"]


@pytest.fixture
def warehouse_metadata(monkeypatch, fault, _fresh_process):
    from databricks.sdk.service.sql import StatementResponse

    monkeypatch.setattr(store, "execute", _fresh_process)
    names = ["col_name", "data_type", "comment"]
    if fault == "names":
        names.append("data_type")
    manifest = {
        "schema": {"columns": [{"name": name, "type_name": "STRING"} for name in names]},
        "truncated": fault == "truncated",
        "total_row_count": 2 if fault == "short" else 1,
        "total_chunk_count": 2 if fault == "chunks" else 1,
        "chunks": [{"chunk_index": 0, "row_count": 1}],
    }
    if fault == "unknown":
        del manifest["truncated"]
    if fault == "offset":
        manifest["chunks"][0]["row_offset"] = 2
    if fault == "column_count":
        manifest["schema"]["column_count"] = 4
    if fault == "chunk_index":
        manifest["chunks"][0]["chunk_index"] = False
    row = ["run_id", "string", None]
    if fault == "width":
        row.pop()
    if fault == "names":
        row.append("string")
    result = {"data_array": [] if fault == "empty" else [row]}
    if fault == "inline_count":
        result["row_count"] = 2
    if fault == "continuation":
        result["next_chunk_internal_link"] = "another-chunk"
    if fault == "external":
        result["external_links"] = [{"chunk_index": 0}]
    response = StatementResponse.from_dict({
        "status": {"state": "SUCCEEDED"}, "manifest": manifest,
        "result": result,
    })
    client = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=lambda **kw: response))
    monkeypatch.setattr(store, "get_service_principal_client", lambda: client)
    return client


@pytest.mark.parametrize("route", ["app", "job"])
@pytest.mark.parametrize("fault", [
    "truncated", "unknown", "short", "chunks", "width", "names", "empty",
    "offset", "column_count", "chunk_index", "inline_count", "continuation", "external", None,
])
def test_ddl_never_passes_partial_warehouse_metadata_to_the_updater(warehouse_metadata, fault, route):
    executor = (schema.AppExecutor(ON) if route == "app"
                else StatementExecutionExecutor(warehouse_metadata, ON.warehouse_id))
    if fault:
        with pytest.raises((store.StatementError, SqlError, ddl.DdlError)):
            ddl.existing_columns(executor, ON.table("runs"))
    else:
        assert ddl.existing_columns(executor, ON.table("runs")) == {"run_id": "STRING"}


@pytest.mark.parametrize("extra", [
    {"next_chunk_internal_link": "another-chunk"}, {"external_links": [{"chunk_index": 0}]},
])
async def test_conflicting_confirmation_never_opens_writes(monkeypatch, _fresh_process, extra):
    from databricks.sdk.service.sql import StatementResponse

    _spy(monkeypatch, [])
    monkeypatch.setattr(schema, "WRITERS_ENABLED", True)
    monkeypatch.setattr(store, "execute", _fresh_process)
    rows = [[table, column, "STRING", "YES"] for table, column in schema._REQUIRED_COLUMNS]
    response = StatementResponse.from_dict({
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "schema": {"columns": [{"name": n, "type_name": "STRING"}
                                   for n in ("table_name", "column_name", "data_type", "is_nullable")]},
            "total_row_count": len(rows), "total_chunk_count": 1, "truncated": False,
        },
        "result": {"data_array": rows, **extra},
    })
    client = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=lambda **kw: response))
    monkeypatch.setattr(store, "get_service_principal_client", lambda: client)
    await schema.ensure_schema_at_startup(ON)
    assert not schema.writers_ready()


@pytest.mark.parametrize("stop", ["timeout", "cancel"])
async def test_stop_during_client_lookup_prevents_alter_submission(monkeypatch, _fresh_process, stop):
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    submissions = []

    def client():
        started.set()
        release.wait(5)
        return SimpleNamespace(statement_execution=SimpleNamespace(
            execute_statement=lambda **kw: submissions.append(kw["statement"])))

    def upgrade(executor, *args):
        try:
            executor.execute("ALTER TABLE `main`.`genie_one_eval`.`benchmark_decisions` ADD COLUMNS (`coverage_json` STRING)")
        finally:
            finished.set()

    monkeypatch.setattr(schema, "ensure_tables", upgrade)
    monkeypatch.setattr(store, "execute", _fresh_process)
    monkeypatch.setattr(store, "get_service_principal_client", client)
    await _stop_and_release(monkeypatch, stop, started, release, finished)
    assert not submissions


async def test_late_confirmation_cannot_open_gate_even_before_the_event_loop_timer_fires(monkeypatch):
    _spy(monkeypatch, [])
    clock = [0.0]
    monkeypatch.setattr(schema, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(schema, "WRITERS_ENABLED", True)
    confirm = store.execute

    def late_confirmation(*args):
        clock[0] += schema.STARTUP_TIMEOUT_S + 1
        return confirm(*args)

    monkeypatch.setattr(store, "execute", late_confirmation)
    await schema.ensure_schema_at_startup(ON)
    assert clock[0] > schema.STARTUP_TIMEOUT_S
    assert not schema.writers_ready()


@pytest.mark.parametrize("layout", ["fresh", "current", "older", "lost_ack"])
async def test_reader_upgrade_writer_and_rollback_share_one_warehouse(monkeypatch, _fresh_process, layout):
    """Exercise the real startup and job adapters; only Statement Execution is offline."""
    from databricks.sdk.service.sql import StatementResponse
    from genie_one_eval.store import Store

    engine = FakeSqlEngine()
    corrections = {"benchmark_decisions": "coverage_json", "fix_applications": "proposal_hash"}
    if layout != "fresh":
        ddl.ensure_tables(engine, ON.catalog, ON.schema, ddl.RUNTIME_TABLES)
        engine.table("runs").rows.append({"run_id": "prior", "status": "succeeded"})
        if layout != "current":
            for name, column in corrections.items():
                table = engine.table(name)
                table.columns = [c for c in table.columns if c.name != column]
    changes = []
    confirmations = []

    def submit(statement, parameters, **kwargs):
        body = {"status": {"state": "SUCCEEDED"}}
        if "information_schema" in statement:
            confirmations.append(parameters[0].value)
            names = ["table_name", "column_name", "data_type", "is_nullable"]
            rows = [[name, c.name, c.type, "YES" if c.nullable else "NO"]
                    for name, column in corrections.items() for c in engine.table(name).columns if c.name == column]
        else:
            result = engine.execute(statement)
            if statement.startswith("ALTER TABLE"):
                changes.append(statement.split("`")[5])
                if layout == "lost_ack" and len(changes) == 1:
                    raise TimeoutError("commit acknowledgment lost")
            if not result.columns:
                return StatementResponse.from_dict(body)
            names, rows = [c["name"] for c in result.columns], result.rows
        body["manifest"] = {
            "truncated": False, "total_row_count": len(rows), "total_chunk_count": 1,
            "schema": {"columns": [{"name": n, "type_name": "STRING", "type_text": "string"} for n in names]},
        }
        body["result"] = {"chunk_index": 0, "row_offset": 0, "row_count": len(rows), "data_array": rows}
        return StatementResponse.from_dict(body)

    client = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=submit))
    monkeypatch.setattr(store, "execute", _fresh_process)
    monkeypatch.setattr(store, "get_service_principal_client", lambda: client)

    async def boot(enabled):
        monkeypatch.setattr(schema, "_claimed", False)
        monkeypatch.setattr(schema, "WRITERS_ENABLED", enabled)
        await schema.ensure_schema_at_startup(ON)
        assert schema.writers_ready() is enabled

    if layout == "lost_ack":
        await boot(False)
        assert not confirmations and changes == ["benchmark_decisions"]
    await boot(False)
    assert confirmations == [ON.schema]
    assert changes == (list(corrections) if layout in ("older", "lost_ack") else [])
    assert not any("evaluation_results" in t for t in engine.tables)
    assert not any(name.startswith("publication_") for name in engine.table("runs").names())
    if layout != "fresh":
        assert engine.table("runs").rows == [{"run_id": "prior", "status": "succeeded"}]
    snapshot = engine.snapshot()
    job = Store(StatementExecutionExecutor(client, ON.warehouse_id), ON.catalog, ON.schema)
    assert job.ensure_tables() == []
    await boot(True)
    await boot(False)
    assert confirmations == [ON.schema] * 3
    assert engine.snapshot() == snapshot


async def test_calls_the_one_modules_ensure_tables_not_a_copy(monkeypatch):
    assert schema.ensure_tables is ddl.ensure_tables
    assert schema.RUNTIME_TABLES is ddl.RUNTIME_TABLES
    calls: list = []
    _spy(monkeypatch, calls)
    await schema.ensure_schema_at_startup(ON)
    assert len(calls) == 1


def test_executor_maps_the_store_rows_to_the_sql_result_ensure_tables_reads(monkeypatch):
    seen = []

    def fake_execute(settings, sql, params=None):
        seen.append((sql, params))
        return [{"col_name": "persona", "data_type": "STRING", "comment": None}]

    monkeypatch.setattr(store, "execute", fake_execute)
    result = schema.AppExecutor(ON).execute("DESCRIBE TABLE `main`.`g`.`scores`", [Param("p", "v")])
    assert result.dicts() == [{"col_name": "persona", "data_type": "STRING", "comment": None}]
    assert result.incomplete is None
    assert seen == [("DESCRIBE TABLE `main`.`g`.`scores`", {"p": "v"})]
