"""Reads and writes on the Genie One Eval Delta tables (uc/genie_one_eval.yaml@1).

Every statement runs as the app service principal through the SQL warehouse, the same
way Auto-Optimize reads its run tables. The router writes the ``runs`` row it creates and
a cancelled run's status, and (uc 1.19) the ``baselines`` rows, which it bootstraps; the
job's phases write everything else. Values travel as named parameters, never spliced into
SQL; only the validated catalog and schema names are.
"""

from __future__ import annotations

import contextvars
import json
import logging
import re
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

from genie_one_eval.ask import persona_key
from genie_one_eval.rules.publication_proofs import unique_fields
from genie_one_eval.store.sql import complete_schema_metadata

from backend.services import genie_one_eval_sql_connector as sql_connector
from backend.services.auth import get_service_principal_client
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

_WAIT_TIMEOUT = "30s"
_POLL_DEADLINE_S = 120.0
_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
SCHEMA_CHECK_SELECT = "SELECT table_name, column_name, data_type, is_nullable"

# uc/genie_one_eval.yaml@1, table runs, in contract order.
RUNS_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("run_id", "STRING", False),
    ("scope", "STRING", True),
    ("question_set_ref", "STRING", False),
    ("question_set_version", "STRING", True),
    ("status", "STRING", False),
    ("phase", "STRING", True),
    ("triggered_by", "STRING", False),
    ("eval_identity", "STRING", False),
    ("repeats", "INT", False),
    ("config_json", "STRING", True),
    ("job_run_id", "BIGINT", True),
    ("mlflow_experiment_id", "STRING", True),
    ("mlflow_run_id", "STRING", True),
    ("started_at", "TIMESTAMP", False),
    ("finished_at", "TIMESTAMP", True),
    ("cost_json", "STRING", True),
    ("error", "STRING", True),
)

_SUMMARY_EXPRESSIONS = (
    # api 1.12 RunSummary.mlflow: the folder, and whether config_json parses.
    "get_json_object(config_json, '$.experiment_folder') AS mlflow_experiment_folder, "
    "CASE WHEN get_json_object(config_json, '$') IS NULL THEN 0 ELSE 1 END AS config_readable, "
    # api 1.13: the scope and the dataset prepare pinned (uc 1.12), for the version label,
    # and whether config_json is a JSON object (an array or a scalar parses, but holds no keys).
    "get_json_object(config_json, '$.dataset_ref') AS dataset_ref, "
    "CASE WHEN get_json_object(config_json, '$') IS NOT NULL "
    "AND substr(ltrim(config_json), 1, 1) = '{' THEN 1 ELSE 0 END AS config_is_object, "
    # api 1.21: the principal an eval_sp run pinned at prepare, for comparing like identities.
    "get_json_object(config_json, '$.eval_principal') AS eval_principal, "
    # api 1.75: its display name, recorded beside it by prepare, for the screens only.
    "get_json_object(config_json, '$.eval_principal_name') AS eval_principal_name, "
    # api 1.125: how many follow_up questions prepare held out of the run.
    "get_json_object(config_json, '$.follow_ups_held.items') AS follow_ups_held, "
    # api 1.138: the questions prepare found contaminated, in no figure.
    "get_json_object(config_json, '$.contaminated') AS contaminated, "
    # api 1.58: the version's questions prepare left out of the run, by why (uc 1.30, 1.31).
    "get_json_object(config_json, '$.awaiting_approval.items') AS left_out_awaiting_approval, "
    "get_json_object(config_json, '$.rejected.items') AS left_out_rejected, "
    "get_json_object(config_json, '$.run_keys.retired') AS left_out_retired, "
    # uc 1.20: the router's retest record, as RunSummary.retest_of's JSON array, and whether it is one.
    "get_json_object(config_json, '$.retest.recommendation_ids') AS retest_of, "
    # api 1.147: the record's fixes, for the run before them (RunSummary.retest_before_run_id).
    "get_json_object(config_json, '$.retest.fixes') AS retest_fixes, "
    "CASE WHEN get_json_object(config_json, '$.retest') IS NOT NULL THEN 1 ELSE 0 END AS is_retest"
)
_SUMMARY_COLUMNS = (
    "run_id, status, phase, question_set_ref, question_set_version, triggered_by, "
    "eval_identity, repeats, started_at, finished_at, job_run_id, error, mlflow_run_id, scope, "
    + _SUMMARY_EXPRESSIONS
)


def _not_retest(alias: str = "") -> str:
    """uc 1.20: a run whose config_json shows it isn't a retest (null, or an object with no
    ``retest``). One that can't be read, or isn't an object, can't show that, so it is left out.
    ``"retest": null`` reads as none here; the engine refuses that record at prepare."""
    column = f"{alias}.config_json" if alias else "config_json"
    return (f"({column} IS NULL OR (get_json_object({column}, '$') IS NOT NULL "
            f"AND substr(ltrim({column}), 1, 1) = '{{' "
            f"AND get_json_object({column}, '$.retest') IS NULL))")

def _not_interactive(alias: str = "") -> str:
    """uc 1.43: THE one predicate that keeps a chat session's run out of figures: a run whose config_json doesn't say
    ``mode: interactive``. Only ``figure_runs`` applies it; a run with no readable config is an official run."""
    column = f"{alias}.config_json" if alias else "config_json"
    return f"COALESCE(get_json_object({column}, '$.mode'), '') <> 'interactive'"


def figure_runs(settings: EvalSettings) -> str:
    """The runs table as every list, figure, trend, baseline, compare, guard and verify read it: each run but a chat
    session's (uc 1.43). Every SELECT from runs in the figure readers takes this source; only a write, or a read the Chat
    session makes of its own run (``run_config``, ``user_interactive_runs``), names the table itself."""
    return f"(SELECT * FROM {settings.table('runs')} WHERE {_not_interactive()})"


_INT_TYPES = {"INT", "BIGINT", "LONG", "SMALLINT", "TINYINT", "SHORT", "BYTE"}
_FLOAT_TYPES = {"DOUBLE", "FLOAT", "DECIMAL"}


class StatementError(RuntimeError):
    """A warehouse statement didn't succeed."""


def _parameter(name: str, value: Any):
    from databricks.sdk.service.sql import StatementParameterListItem

    if value is None:
        return StatementParameterListItem(name=name, value=None, type="STRING")
    if isinstance(value, bool):
        return StatementParameterListItem(name=name, value=str(value).lower(), type="BOOLEAN")
    if isinstance(value, int):
        return StatementParameterListItem(name=name, value=str(value), type="BIGINT")
    if isinstance(value, datetime):
        return StatementParameterListItem(name=name, value=value.isoformat(), type="TIMESTAMP")
    return StatementParameterListItem(name=name, value=str(value), type="STRING")


def _convert(value: str | None, type_name: str) -> Any:
    if value is None:
        return None
    if type_name in _INT_TYPES:
        return int(value)
    if type_name in _FLOAT_TYPES:
        return float(value)
    if type_name == "BOOLEAN":
        return value.lower() == "true"
    return value


_spans: contextvars.ContextVar[list[tuple[float, float, str]] | None] = contextvars.ContextVar(
    "g1e_statement_spans", default=None)
_schema_guard: contextvars.ContextVar[Callable[[], None] | None] = contextvars.ContextVar(
    "g1e_schema_guard", default=None)
_FIRST_TABLE = re.compile(r"FROM `[^`]*`\.`[^`]*`\.`?(\w+)")


@contextmanager
def schema_submission_guard(check_active: Callable[[], None]) -> Iterator[None]:
    """Scope startup cancellation to its own statements, never unrelated requests."""
    guard = _schema_guard.set(check_active)
    try:
        yield
    finally:
        _schema_guard.reset(guard)


def record_statements() -> tuple[list[tuple[float, float, str]], contextvars.Token]:
    """Record this context's statements from now on: (start, end, first table) each, monotonic
    seconds and the bare table name. The list is shared with the reads ``together`` runs, which
    copy this context."""
    spans: list[tuple[float, float, str]] = []
    return spans, _spans.set(spans)


def stop_recording(token: contextvars.Token) -> None:
    _spans.reset(token)


@contextmanager
def timed(sql: str) -> Iterator[None]:
    """One statement's span, kept when this context is recording."""
    start = time.monotonic()
    try:
        yield
    finally:
        spans = _spans.get()
        if spans is not None:
            table = _FIRST_TABLE.search(sql)
            spans.append((start, time.monotonic(), table[1] if table else "other"))


def server_timing(spans: list[tuple[float, float, str]], elapsed_s: float) -> str:
    """A Server-Timing value: the response's time; the statement count with the span from the
    first one's start to the last one's end; their summed time; and the three slowest by bare
    table name. Milliseconds; never a catalog, schema or value."""
    taken = list(spans)
    span = max(e for _, e, _ in taken) - min(s for s, _, _ in taken) if taken else 0.0
    total = sum(e - s for s, e, _ in taken)
    slowest = sorted(taken, key=lambda t: t[0] - t[1])[:3]
    return ", ".join([
        f'app;dur={elapsed_s * 1000:.1f}', f'sql;desc="{len(taken)} statements";dur={span * 1000:.1f}',
        f"sqlsum;dur={total * 1000:.1f}",
        *(f'stmt;desc="{table}";dur={(e - s) * 1000:.1f}' for s, e, table in slowest)])


# The engine's scorers/persona.py CHECK_ID (mirrored here; a parity test keeps the two equal).
PERSONA_OUTCOME_CHECK = "persona_outcome"

_running: dict[tuple, Future] = {}
_running_lock = threading.Lock()
_writes = 0  # bumped as each write starts and ends


def execute(settings: EvalSettings, sql: str, params: dict[str, Any] | None = None) -> list[dict]:
    """Run one statement on the warehouse as the app SP; return its rows as dicts.

    Raises ``StatementError`` when the statement doesn't succeed, so a caller can tell
    "query failed" from "no rows". Tests replace this function with a fake warehouse.

    A SELECT identical to one still running (same warehouse, text and parameters) waits for
    that one's rows instead of running again, and gets its own copy. Every
    statement runs as the app SP, so no identity is crossed. A read started once this process
    has begun a write never joins one started before it; a write by another process is seen
    as it would be by a read started up to one statement earlier.
    """
    with timed(sql):
        if not sql.lstrip()[:6].upper() == "SELECT":
            return _write(settings, sql, params)
        try:
            key = (settings.warehouse_id, sql, tuple(sorted((params or {}).items())), _writes)
            hash(key)
        except TypeError:
            return _execute(settings, sql, params)
        with _running_lock:
            shared = _running.get(key)
            mine = shared is None
            if mine:
                shared = _running[key] = Future()
        if mine:
            try:
                shared.set_result(_execute(settings, sql, params))
            except BaseException as exc:
                shared.set_exception(exc)
            finally:
                with _running_lock:
                    del _running[key]
        return [dict(row) for row in shared.result()]


def _write(settings: EvalSettings, sql: str, params: dict[str, Any] | None) -> list[dict]:
    global _writes
    with _running_lock:
        _writes += 1
    try:
        return _execute(settings, sql, params)
    finally:
        with _running_lock:
            _writes += 1


def _execute(settings: EvalSettings, sql: str, params: dict[str, Any] | None) -> list[dict]:
    """One statement as the app SP: a read over the SQL connector's open sessions when it can (about 160 ms against
    REST's 430 ms on dev), else, and for every write and schema check, over the REST Statement Execution API. Both
    give the same rows (genie_one_eval_sql_connector)."""
    if not settings.warehouse_id:
        raise StatementError("No SQL warehouse configured (SQL_WAREHOUSE_ID)")
    ws = get_service_principal_client()
    if check_active := _schema_guard.get():
        check_active()  # client initialization may have outlasted startup's deadline
    if sql_connector.wanted(sql, _REST_ONLY_PREFIXES):
        rows = sql_connector.select_rows(ws, settings.warehouse_id, sql, params, StatementError)
        if rows is not None:
            return rows
    return _execute_rest(ws, settings, sql, params)


# Statements whose result check reads the REST response's manifest (complete_schema_metadata), so they stay on REST.
_REST_ONLY_PREFIXES = ("DESCRIBE TABLE ", SCHEMA_CHECK_SELECT)


def _execute_rest(ws, settings: EvalSettings, sql: str, params: dict[str, Any] | None) -> list[dict]:
    from databricks.sdk.service.sql import (
        Disposition,
        ExecuteStatementRequestOnWaitTimeout,
        Format,
    )

    submit = ws.statement_execution.execute_statement
    parameters = [_parameter(k, v) for k, v in (params or {}).items()] or None
    response = submit(
        statement=sql,
        warehouse_id=settings.warehouse_id,
        parameters=parameters,
        wait_timeout=_WAIT_TIMEOUT,
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
    )
    deadline = time.monotonic() + _POLL_DEADLINE_S
    while _state(response) not in _TERMINAL and time.monotonic() < deadline:
        time.sleep(1.0)
        response = ws.statement_execution.get_statement(response.statement_id)
    state = _state(response)
    if state != "SUCCEEDED":
        error = getattr(getattr(response, "status", None), "error", None)
        message = getattr(error, "message", None) or "no error message"
        raise StatementError(f"{state or 'UNKNOWN'}: {message}")

    if sql.startswith(("DESCRIBE TABLE ", SCHEMA_CHECK_SELECT)) and not complete_schema_metadata(response):
        raise StatementError("Incomplete schema metadata")
    columns = [
        (c.name, str(getattr(c.type_name, "value", c.type_name) or "").upper())
        for c in (response.manifest.schema.columns or [])
    ] if response.manifest and response.manifest.schema else []
    result = response.result
    data = list(result.data_array or []) if result else []
    next_chunk = result.next_chunk_index if result else None
    while next_chunk is not None:
        chunk = ws.statement_execution.get_statement_result_chunk_n(
            response.statement_id, next_chunk)
        data.extend(chunk.data_array or [])
        next_chunk = chunk.next_chunk_index
    return [
        {name: _convert(value, type_name) for (name, type_name), value in zip(columns, row)}
        for row in data
    ]


_TOGETHER_MAX = 16


def together(*calls: Callable[[], Any]) -> tuple:
    """Run independent reads at once (at most 16), each in the caller's context; their results in
    call order. Every call ends before this returns; then the first failure in call order is
    raised. A pool per call, so a call may itself call ``together``."""
    if len(calls) <= 1:
        return tuple(call() for call in calls)
    workers = min(len(calls), _TOGETHER_MAX)
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="g1e-read") as pool:
        futures = [pool.submit(contextvars.copy_context().run, call) for call in calls]
    for future in futures:
        if future.exception() is not None:
            raise future.exception()
    return tuple(future.result() for future in futures)


def _state(response) -> str:
    state = getattr(getattr(response, "status", None), "state", None)
    return str(getattr(state, "value", state) or "")


# The warehouse states a statement would wait through (a stopped warehouse starts on its first
# statement; a cold start can take minutes), and how long a client waits before it reads again.
_WAREHOUSE_NOT_RUNNING = {"STARTING", "STOPPED", "STOPPING"}
WAREHOUSE_RETRY_AFTER_S = 5


def warehouse_starting(settings: EvalSettings) -> bool:
    """True while the SQL warehouse isn't running, so a read now would wait on its start. A stopped
    (or stopping) warehouse is asked to start by one statement submitted without waiting for it, which is how any
    statement starts it (CAN_USE, no other grant). False when it runs, when no warehouse is set, or when its state can't
    be read or the start can't be asked (the class is logged): the caller then reads through, as before."""
    if not settings.warehouse_id:
        return False
    try:
        ws = get_service_principal_client()
        state = getattr(ws.warehouses.get(settings.warehouse_id), "state", None)
        word = str(getattr(state, "value", state) or "")
        if word not in _WAREHOUSE_NOT_RUNNING:
            return False
        if word != "STARTING":
            ws.statement_execution.execute_statement(statement="SELECT 1", warehouse_id=settings.warehouse_id,
                                                     wait_timeout="0s")
        return True
    except Exception as exc:  # noqa: BLE001 - advisory only: the read goes ahead and starts the warehouse itself
        logger.warning("The SQL warehouse's state wasn't read (%s)", type(exc).__name__)
        return False


def _table_missing(exc: Exception) -> bool:
    return "TABLE_OR_VIEW_NOT_FOUND" in str(exc)


def counted_rows(rows: list[dict]) -> list[dict]:
    """JUDGE-1 (uc 1.75, api 1.195): a scores row an older run wrote ``uncalibrated`` reads as its evidence's verdict
    (the engine's one rule, contracts.score.counted_outcome), else not_evaluable; every other row is as stored. Every
    read of a job table goes through here, so no reader of the app sees ``uncalibrated``."""
    from genie_one_eval.contracts.score import LEGACY_UNCALIBRATED, counted_outcome

    out = []
    for row in rows:
        if row.get("outcome") == LEGACY_UNCALIBRATED and "check_id" in row:
            raw = row.get("evidence_json")
            try:
                evidence = json.loads(raw) if isinstance(raw, str) and raw.strip() else {}
            except ValueError:
                evidence = {}
            row = {**row, "outcome": counted_outcome(str(row["check_id"]), LEGACY_UNCALIBRATED,
                                                     evidence if isinstance(evidence, dict) else {})}
        out.append(row)
    return out


def _rows_or_empty(settings: EvalSettings, sql: str, params: dict[str, Any]) -> list[dict]:
    """Rows of a table the job writes; a table the job hasn't created yet reads as empty. JUDGE-1: a scores row reads
    through counted_rows."""
    try:
        return counted_rows(execute(settings, sql, params))
    except StatementError as exc:
        if _table_missing(exc):
            return []
        raise


def as_datetime(value: Any) -> datetime | None:
    """A warehouse TIMESTAMP (ISO string) as an aware UTC datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value).replace(" ", "T"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _in_list(prefix: str, values: list[str]) -> tuple[str, dict[str, str]]:
    names = [f"{prefix}{i}" for i in range(len(values))]
    return ", ".join(f":{n}" for n in names), dict(zip(names, values))


# ── runs: the row the router owns ─────────────────────────────────────────────

_ensured_runs_tables: set[tuple[str, str]] = set()


def ensure_runs_table(settings: EvalSettings) -> None:
    """Create ``runs`` with exactly the contract's columns if it doesn't exist yet.

    The router writes the row before the job runs, so before any engine DDL.
    """
    key = (settings.catalog or "", settings.schema or "")
    if key in _ensured_runs_tables:
        return
    columns = ", ".join(
        f"{name} {type_name}{'' if nullable else ' NOT NULL'}"
        for name, type_name, nullable in RUNS_COLUMNS
    )
    execute(settings, f"CREATE TABLE IF NOT EXISTS {settings.table('runs')} ({columns})")
    _ensured_runs_tables.add(key)


def insert_run(settings: EvalSettings, row: dict[str, Any]) -> None:
    names = list(row)
    values = ", ".join(
        "CAST(:repeats AS INT)" if name == "repeats" else f":{name}" for name in names
    )
    execute(
        settings,
        f"INSERT INTO {settings.table('runs')} ({', '.join(names)}) VALUES ({values})",
        row,
    )


def insert_run_claimed(settings: EvalSettings, row: dict[str, Any], eval_identity: str) -> bool:
    """api 1.149: the runs row, written only when, in the same statement, no run
    of ``eval_identity`` reads queued or running (Chat's interactive runs aside, as ``runs_going``), so two starts that
    both passed the going check can't both write. True when this row was written."""
    names = list(row)
    values = ", ".join("CAST(:repeats AS INT)" if name == "repeats" else f":{name}" for name in names)
    execute(
        settings,
        f"INSERT INTO {settings.table('runs')} ({', '.join(names)}) SELECT {values} "
        f"WHERE NOT EXISTS (SELECT 1 FROM {figure_runs(settings)} going "
        "WHERE going.eval_identity = :claim_identity AND going.status IN ('queued', 'running'))",
        {**row, "claim_identity": eval_identity},
    )
    return bool(_rows_or_empty(settings, f"SELECT run_id FROM {settings.table('runs')} WHERE run_id = :run_id",
                               {"run_id": row["run_id"]}))


def set_run_config(settings: EvalSettings, run_id: str, config_json: str) -> None:
    """Chat 3 (uc 1.43): one interactive run's config_json, rewritten whole (its marks grow as the user asks)."""
    execute(
        settings,
        f"UPDATE {settings.table('runs')} SET config_json = :config_json WHERE run_id = :run_id",
        {"run_id": run_id, "config_json": config_json},
    )


def user_interactive_runs(settings: EvalSettings, asked_by: str) -> list[dict]:
    """Chat 3 (uc 1.43): the caller's interactive runs, newest first, with their configs: the contamination check reads
    the marks in them. Only the caller's own (asked_by is the caller's Databricks user id)."""
    return _rows_or_empty(
        settings,
        f"SELECT run_id, config_json FROM {settings.table('runs')} "
        "WHERE get_json_object(config_json, '$.asked_by') = :asked_by "
        "AND get_json_object(config_json, '$.mode') = 'interactive' "
        "ORDER BY started_at DESC, run_id DESC LIMIT 200",
        {"asked_by": asked_by},
    )


def user_owns_conversation(settings: EvalSettings, asked_by: str, conversation_id: str) -> bool:
    """Whether a Genie One conversation is one of the caller's own live asks': an
    observation whose conversation_id it is, in one of their interactive runs (asked_by is the caller's Databricks
    user id). A follow-up continues only such a conversation. Read from the stored observations, so a conversation
    held before this check counts too."""
    rows = _rows_or_empty(
        settings,
        f"SELECT o.run_id FROM {settings.table('observations')} o JOIN {settings.table('runs')} r "
        "ON o.run_id = r.run_id "
        "WHERE get_json_object(o.observation, '$.conversation_id') = :conversation_id "
        "AND get_json_object(r.config_json, '$.asked_by') = :asked_by "
        "AND get_json_object(r.config_json, '$.mode') = 'interactive' LIMIT 1",
        {"conversation_id": conversation_id, "asked_by": asked_by},
    )
    return bool(rows)


def set_job_run_id(settings: EvalSettings, run_id: str, job_run_id: int) -> None:
    execute(
        settings,
        f"UPDATE {settings.table('runs')} SET job_run_id = :job_run_id WHERE run_id = :run_id",
        {"job_run_id": job_run_id, "run_id": run_id},
    )


def mark_run_failed(settings: EvalSettings, run_id: str, error: str) -> None:
    execute(
        settings,
        f"UPDATE {settings.table('runs')} SET status = 'failed', error = :error, "
        "finished_at = :finished_at WHERE run_id = :run_id",
        {"error": error, "finished_at": datetime.now(UTC), "run_id": run_id},
    )


def mark_run_cancelled(settings: EvalSettings, run_id: str, error: str) -> None:
    """uc 1.19: after jobs.cancel_run, on a row the caller read queued or running. A failed
    row is the stopped task's own failure write, which can land first; a succeeded or partial
    one finished first and keeps its status. A failed row's error is kept after the cancel's.
    The caller re-reads the row to tell."""
    execute(
        settings,
        f"UPDATE {settings.table('runs')} SET status = 'cancelled', error = CASE "
        "WHEN status = 'failed' AND error IS NOT NULL THEN :error || ' (after ' || error || ')' "
        "ELSE :error END, finished_at = :finished_at WHERE run_id = :run_id "
        "AND status IN ('queued', 'running', 'failed')",
        {"error": error, "finished_at": datetime.now(UTC), "run_id": run_id},
    )


def mark_run_ended_by_job(settings: EvalSettings, run_id: str, status: str, error: str,
                          finished_at: datetime) -> None:
    """uc runs.status: the end of a run whose job run ended without the run writing it (a task timed out,
    crashed or was cancelled in Jobs), as the app SP. Written only over a row still queued or running, so a row the
    job (or POST /cancel) finished is never touched, and a second write is a no-op."""
    if status not in ("failed", "cancelled"):
        raise ValueError(f"a job's end is failed or cancelled, not {status}")
    execute(
        settings,
        f"UPDATE {settings.table('runs')} SET status = :status, error = :error, finished_at = :finished_at "
        "WHERE run_id = :run_id AND status IN ('queued', 'running')",
        {"status": status, "error": error, "finished_at": finished_at, "run_id": run_id},
    )


def run_ends(settings: EvalSettings, run_ids: list[str]) -> dict[str, dict]:
    """Each listed run's status, error and finished_at as the row holds them now, by run_id."""
    if not run_ids:
        return {}
    markers, params = _in_list("e", sorted(set(run_ids)))
    rows = execute(settings, f"SELECT run_id, status, error, finished_at FROM {settings.table('runs')} "
                             f"WHERE run_id IN ({markers})", params)
    return {row["run_id"]: row for row in rows}


def runs_by_id(settings: EvalSettings, run_ids: list[str], candidates_of: str | None = None, *,
               include_config: bool = False) -> list[dict]:
    """The summary columns of the given runs (or of ``_runs_in``'s candidates), in no order."""
    runs = _runs_in(settings, run_ids, candidates_of)
    if runs is None:
        return []
    runs_in, params = runs
    # W41 + uc 1.84: include scope and publication columns so baseline/compared runs read authoritatively.
    return _with_run_columns(
        settings, lambda columns: f"SELECT {columns} FROM {figure_runs(settings)} WHERE run_id {runs_in}", params,
        base=_SUMMARY_COLUMNS + (", config_json" if include_config else ""))


def _keys_in(settings: EvalSettings, scope_keys: list[str],
             of_run: str | None) -> tuple[str, dict] | None:
    """``IN`` of the given scope keys, or of the scope key of run ``of_run``'s row (its
    scope with ``-`` written as ``_``; none when the scope is null or empty); None for no keys."""
    if of_run is not None:
        return (f"IN (SELECT replace(scope, '-', '_') FROM {figure_runs(settings)} "
                "WHERE run_id = :of_run AND scope IS NOT NULL AND scope <> '')", {"of_run": of_run})
    if not scope_keys:
        return None
    markers, params = _in_list("k", scope_keys)
    return f"IN ({markers})", params


def first_succeeded_runs(settings: EvalSettings, scope_keys: list[str],
                         of_run: str | None = None) -> list[dict]:
    """Per runs.scope form and set kind, of the given scope keys (or of run ``of_run``'s): its
    first succeeded run by started_at then run_id, among runs whose question rows are all of one
    kind and that aren't retests (uc 1.20). What a set's first-run baseline is chosen from
    (uc 1.19); the caller folds the forms of one key."""
    keys = _keys_in(settings, scope_keys, of_run)
    if keys is None:
        return []
    return _rows_or_empty(settings, *_first_succeeded_sql(settings, *keys))


def _first_succeeded_sql(settings: EvalSettings, keys_in: str, params: dict) -> tuple[str, dict]:
    runs, questions = figure_runs(settings), settings.table("questions")
    return (
        "SELECT scope, kind, run_id, started_at FROM ("
        "SELECT scope, kind, run_id, started_at, ROW_NUMBER() OVER "
        "(PARTITION BY scope, kind ORDER BY started_at, run_id) AS n FROM ("
        f"SELECT r.run_id, r.scope, r.started_at, MIN(q.kind) AS kind "
        f"FROM {runs} r JOIN {questions} q ON q.run_id = r.run_id "
        "WHERE r.status = 'succeeded' AND r.scope IS NOT NULL "
        f"AND replace(r.scope, '-', '_') {keys_in} AND {_not_retest('r')} "
        "GROUP BY r.run_id, r.scope, r.started_at HAVING MIN(q.kind) = MAX(q.kind)) s) t "
        "WHERE n = 1",
        params,
    )


# ── tables the backend alone writes (uc 1.19): bootstrapped from the engine's DDL ──────

_ensured_tables: set[tuple[str, str, str]] = set()


def ensure_table(settings: EvalSettings, table) -> None:
    """CREATE TABLE IF NOT EXISTS with ``store/ddl.py``'s columns; never an ALTER or DROP."""
    key = (settings.catalog or "", settings.schema or "", table.name)
    if key in _ensured_tables:
        return
    columns = ", ".join(f"{c.name} {c.type}{'' if c.nullable else ' NOT NULL'}"
                        for c in table.columns)
    execute(settings, f"CREATE TABLE IF NOT EXISTS {settings.table(table.name)} ({columns})")
    _ensured_tables.add(key)


def newest_baselines(settings: EvalSettings, scope_keys: list[str],
                     of_run: str | None = None) -> list[dict]:
    """The newest baselines row (ties: the larger run_id) of each set of the given scope keys
    (or of run ``of_run``'s). No table yet reads as none set."""
    keys = _keys_in(settings, scope_keys, of_run)
    if keys is None:
        return []
    return _rows_or_empty(settings, *_newest_baselines_sql(settings, *keys))


def _newest_baselines_sql(settings: EvalSettings, keys_in: str, params: dict) -> tuple[str, dict]:
    return (
        "SELECT question_set_key, set_kind, run_id, set_by, set_at FROM ("
        "SELECT question_set_key, set_kind, run_id, set_by, set_at, ROW_NUMBER() OVER "
        "(PARTITION BY question_set_key, set_kind ORDER BY set_at DESC, run_id DESC) AS n "
        f"FROM {settings.table('baselines')} WHERE question_set_key {keys_in}) t WHERE n = 1",
        params,
    )


def _runs_in(settings: EvalSettings, run_ids: list[str], candidates_of: str | None) -> tuple[str, dict] | None:
    """``IN`` of the given runs, or of every run ``newest_baselines`` or
    ``first_succeeded_runs`` names for run ``candidates_of``'s scope key: each run its baseline
    index can choose, by the same SQL. None for no runs."""
    if candidates_of is not None:
        keys = _keys_in(settings, [], candidates_of)
        newest, params = _newest_baselines_sql(settings, *keys)
        first, _ = _first_succeeded_sql(settings, *keys)
        return f"IN (SELECT run_id FROM ({newest}) nb UNION SELECT run_id FROM ({first}) fs)", params
    if not run_ids:
        return None
    markers, params = _in_list("r", run_ids)
    return f"IN ({markers})", params


def insert_baseline(settings: EvalSettings, row: dict[str, Any]) -> None:
    from genie_one_eval.store.ddl import BASELINES

    ensure_table(settings, BASELINES)
    names = ("question_set_key", "set_kind", "run_id", "set_by", "set_at")
    execute(
        settings,
        f"INSERT INTO {settings.table('baselines')} ({', '.join(names)}) "
        f"VALUES ({', '.join(f':{n}' for n in names)})",
        {n: row[n] for n in names},
    )


def list_runs(settings: EvalSettings, limit: int,
              question_set_ref: str | None = None,
              scope_id: str | None = None) -> list[dict]:
    # limit is an int validated by the route; LIMIT takes no parameter marker.
    conditions, params = [], {}
    if question_set_ref is not None:
        conditions.append("question_set_ref = :question_set_ref")
        params["question_set_ref"] = question_set_ref
    if scope_id is not None:
        # api 1.73: uc 1.16's columns, which prepare adds to a runs table the app created first.
        conditions.append("scope_id = :scope_id")
        params["scope_id"] = scope_id
    where = f"WHERE {' AND '.join(conditions)} " if conditions else ""

    def sql(columns: str) -> str:
        return f"SELECT {columns} FROM {figure_runs(settings)} {where}ORDER BY started_at DESC LIMIT {int(limit)}"

    try:
        return _with_run_columns(settings, sql, params)
    except StatementError as exc:
        # A runs table without scope_id yet (no prepare since uc 1.16) holds no scope's run.
        if scope_id is not None and "UNRESOLVED_COLUMN" in str(exc):
            return []
        raise


def newest_runs_by_scope(settings: EvalSettings, scope_ids: list[str], *, finished_only: bool = False) -> list[dict]:
    """Each listed scope's newest run, as ``list_runs(settings, 1, scope_id=...)`` reads it for one scope, for every
    scope in one statement (the Scopes list makes no read per row). A tie on started_at breaks on
    run_id, the larger first. A runs table without scope_id yet holds no scope's run. ``finished_only`` (api 1.147 ScopeSummary.last_result): the newest that finished succeeded or partial and isn't a
    retest."""
    if not scope_ids:
        return []
    markers, params = _in_list("s", sorted(set(scope_ids)))
    finished = (f" AND status IN ('succeeded', 'partial') AND {_not_retest()}" if finished_only else "")

    def _sql(columns: str) -> str:
        return (f"SELECT * FROM (SELECT {columns}, ROW_NUMBER() OVER (PARTITION BY scope_id "
                f"ORDER BY started_at DESC, run_id DESC) AS newest FROM {figure_runs(settings)} "
                f"WHERE scope_id IN ({markers}){finished}) AS n WHERE newest = 1")

    try:
        rows = _with_run_columns(settings, _sql, params)
    except StatementError as exc:
        if "UNRESOLVED_COLUMN" in str(exc) and "scope_id" in str(exc):
            return []
        raise
    for row in rows:
        row.pop("newest", None)
    return rows


TREND_DEPTH = 40  # each benchmark's newest finished runs read for its trend: room for 12 of one identity


def finished_runs_by_benchmark(settings: EvalSettings, *, scope_ids: list[str], dataset_refs: list[str],
                               set_refs: list[str]) -> list[dict]:
    """api 1.152 Benchmark.trend and an imported set's latest_run: each benchmark's newest
    runs that aren't retests, newest first, at most TREND_DEPTH each, for every benchmark in one statement (the trend
    keeps the finished ones). A generated benchmark's are its scope's runs (scope_id), an authored one's its latest version's
    (the dataset the run pinned, else the ref it was started on), an imported set's the runs started on its file
    (question_set_ref: a YAML run keeps the volume path, uc 1.12). Each row carries ``benchmark_key``:
    ``scope:<id>``, ``ref:<dataset>`` or ``set:<path>``."""
    parts: list[str] = []
    params: dict = {}
    finished = _not_retest()
    pinned = "COALESCE(get_json_object(config_json, '$.dataset_ref'), question_set_ref)"
    for tag, column, values, prefix in (("s", "scope_id", scope_ids, "scope:"), ("d", pinned, dataset_refs, "ref:"),
                                        ("q", "question_set_ref", set_refs, "set:")):
        if not values:
            continue
        markers, more = _in_list(tag, sorted(set(values)))
        params.update(more)
        parts.append(f"'{prefix}' || {column} AS benchmark_key, ROW_NUMBER() OVER (PARTITION BY {column} "
                     f"ORDER BY started_at DESC, run_id DESC) AS newest FROM {figure_runs(settings)} "
                     f"WHERE {column} IN ({markers}) AND {finished}")
    if not parts:
        return []
    def sql(columns: str) -> str:
        union = " UNION ALL ".join(f"SELECT {columns}, {part}" for part in parts)
        return f"SELECT * FROM ({union}) AS n WHERE newest <= {TREND_DEPTH} ORDER BY benchmark_key, newest"

    try:
        rows = _with_run_columns(settings, sql, params)
    except StatementError as exc:
        if "UNRESOLVED_COLUMN" in str(exc):
            return []
        raise
    for row in rows:
        row.pop("newest", None)
    return rows


def newest_runs_by_dataset_ref(settings: EvalSettings, refs: list[str]) -> list[dict]:
    """api 1.147 Benchmark.latest_run: each listed benchmark version's newest run that isn't
    a retest, for every version in one statement, as ``newest_runs_by_scope`` reads a scope's. A run's version is the
    dataset prepare pinned (uc 1.12 config_json.dataset_ref), else the ref it was started on; each row carries it as
    ``run_dataset_ref``. A tie on started_at breaks on run_id, the larger first."""
    if not refs:
        return []
    markers, params = _in_list("d", sorted(set(refs)))
    ref = "COALESCE(get_json_object(config_json, '$.dataset_ref'), question_set_ref)"

    def sql(columns: str) -> str:
        return (f"SELECT * FROM (SELECT {columns}, {ref} AS run_dataset_ref, ROW_NUMBER() OVER (PARTITION BY {ref} "
                f"ORDER BY started_at DESC, run_id DESC) AS newest FROM {figure_runs(settings)} "
                f"WHERE {ref} IN ({markers}) AND {_not_retest()}) AS n WHERE newest = 1")

    rows = _with_run_columns(settings, sql, params)
    for row in rows:
        row.pop("newest", None)
    return rows


PER_SET_DEPTH = 40  # Each question set's newest finished runs, for its card's trend


def newest_runs_per_question_set(settings: EvalSettings, depth: int = PER_SET_DEPTH) -> list[dict]:
    """api GET /runs ``per_set``: the Benchmarks tab's runs for every question set in
    one statement, grouped by ``question_set_ref`` as Home's cards group them. Per set, over the figure runs that aren't
    retests: its newest run (any status), and its newest ``depth`` finished runs (succeeded or partial). A run that is both
    is one row. Ties on started_at break on run_id, the larger first, as ``newest_runs_by_scope`` breaks them."""
    finished = "status IN ('succeeded', 'partial')"

    def sql(columns: str) -> str:
        return (f"SELECT * FROM (SELECT {columns}, "
                f"ROW_NUMBER() OVER (PARTITION BY question_set_ref ORDER BY started_at DESC, run_id DESC) AS newest, "
                f"ROW_NUMBER() OVER (PARTITION BY question_set_ref, {finished} ORDER BY started_at DESC, run_id DESC) "
                f"AS finished_rank FROM {figure_runs(settings)} WHERE {_not_retest()}) AS n "
                f"WHERE newest = 1 OR ({finished} AND finished_rank <= {int(depth)})")

    rows = _with_run_columns(settings, sql, {})
    for row in rows:
        row.pop("newest", None)
        row.pop("finished_rank", None)
    return rows


# The preflight records prepare writes into runs.config_json (uc contract): the Genie One
# probe and the reference-data check. Only these names reach the SQL.
PREFLIGHT_KEYS = ("genie_one_mcp", "reference_access", "genie_one_history",
                  "handoff_access",  # W75 (uc): grade's hand-off reads, per Genie Agent
                  "trace_arrival")  # L2c (uc 1.78): grade's read of the trace view, what arrived


def recent_preflight_records(settings: EvalSettings, key: str, limit: int = 5) -> Iterator[dict]:
    """``config_json`` of every run whose text names ``preflight.<key>``, newest first,
    read ``limit`` rows at a time as the caller asks for more.

    A LIKE filter, so the read needs no JSON function; the caller parses each row and
    decides whether it really is a record. A run that only mentions the name elsewhere is
    a false positive the caller skips, so the reader never stops at a fixed count: the
    newest real record may sit behind any number of them. Ties on started_at break on
    run_id, so pages neither skip nor repeat a row."""
    if key not in PREFLIGHT_KEYS:
        raise ValueError(f"unknown preflight record {key!r}")
    size, offset = int(limit), 0
    while True:
        page = f" OFFSET {offset}" if offset else ""
        rows = _rows_or_empty(
            settings,
            f"SELECT run_id, started_at, config_json FROM {figure_runs(settings)} "
            f"WHERE config_json LIKE '%{key}%' ORDER BY started_at DESC, run_id DESC "
            f"LIMIT {size}{page}",
            {},
        )
        yield from rows
        if len(rows) < size:
            return
        offset += size


# api 1.12: the finished statuses a run's recorded asking identity counts from.
FINISHED_STATUSES = ("succeeded", "partial", "failed", "cancelled")
# How many of the newest group runs the asking group's identity is read from.
GROUP_RUN_LIMIT = 200


def group_run_configs(settings: EvalSettings, limit: int = GROUP_RUN_LIMIT) -> list[tuple[str, object, dict]]:
    """The newest finished runs that asked as a group (``eval_identity`` group) and have
    at least one observation, newest first, as (run_id, started_at, config_json). The caller reads which group each
    names; a run of an older kind (app, eval_sp) is never among them."""
    runs, observations = figure_runs(settings), settings.table("observations")
    statuses, params = _in_list("s", list(FINISHED_STATUSES))
    rows = _rows_or_empty(
        settings,
        f"SELECT r.run_id, r.started_at, r.config_json FROM {runs} r "
        f"WHERE r.eval_identity = 'group' AND r.status IN ({statuses}) "
        f"AND EXISTS (SELECT 1 FROM {observations} o WHERE o.run_id = r.run_id AND {plain_ask('o')}) "
        f"ORDER BY r.started_at DESC, r.run_id DESC LIMIT {int(limit)}",
        params,
    )
    return [(row.get("run_id"), row.get("started_at"), _config_of(row.get("config_json"))) for row in rows]


def plain_ask(alias: str | None = None) -> str:
    """The predicate for a plain ask (uc 1.50): a scripted conversation's turn (turn 1 or more) is never one of
    a question's repeats, so every reader of observations keeps only the rows whose turn is null or 0. ``alias`` is the
    observations table's alias in the query, or None when the query has none."""
    column = f"{alias}.turn" if alias else "turn"
    return f"coalesce({column}, 0) = 0"


def question_score(alias: str | None = None) -> str:
    """The predicate for a question's own score row (uc 1.56): a conversation turn's rows (turn 1 or
    more) count in no figure, so every reader of scores keeps only the rows whose turn is null or 0. The conversation's
    verdict (check conversation) is turn 0, so it is kept. ``alias`` is the scores table's alias, or None."""
    return plain_ask(alias)


_OBSERVATION_FACTS = (
    "get_json_object(observation, '$.identity') AS identity, "
    "get_json_object(observation, '$.handoff') AS handoff, "
    "get_json_object(observation, '$.path_reasons') AS path_reasons"
)


def observation_facts(settings: EvalSettings, run_id: str) -> list[dict]:
    """Each observation's ``identity``, ``handoff`` and ``path_reasons`` (as JSON text) for
    one run: what /config reads for the evaluation identity's rows. Never anything else."""
    return _rows_or_empty(
        settings,
        f"SELECT {_OBSERVATION_FACTS} FROM {settings.table('observations')} WHERE run_id = :run_id AND {plain_ask()}",
        {"run_id": run_id},
    )


def handoff_facts(settings: EvalSettings, run_ids: list[str]) -> list[dict]:
    """The observations of ``run_ids`` that may hold a hand-off read: a non-null ``handoff``
    or a non-empty ``path_reasons``. A superset; the caller decides by parsing each row."""
    if not run_ids:
        return []
    markers, params = _in_list("r", run_ids)
    return _rows_or_empty(
        settings,
        f"SELECT run_id, {_OBSERVATION_FACTS} FROM {settings.table('observations')} "
        f"WHERE run_id IN ({markers}) AND {plain_ask()} AND (get_json_object(observation, '$.handoff') IS NOT NULL "
        "OR get_json_object(observation, '$.path_reasons[0]') IS NOT NULL)",
        params,
    )


def history_runs(settings: EvalSettings, run_id: str) -> tuple[dict | None, list[dict]]:
    """For ``deep_links_expired`` (api 1.9): this run's row with its ``config_json``,
    and every other run with its ``config_json``. Every run, not only those whose text names
    the record, so an unreadable one is seen; the caller compares the times. One read."""
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, status, started_at, finished_at, config_json FROM {figure_runs(settings)} "
        "ORDER BY started_at, run_id",
        {},
    )
    own = next((r for r in rows if r["run_id"] == run_id), None)
    if own is None:
        return None, []
    return own, [r for r in rows if r["run_id"] != run_id]


def earlier_conversation_fails(settings: EvalSettings, run_id: str) -> list[dict]:
    """The per-repeat ``earlier_conversation`` fails (api 1.9 Scorecard)."""
    return _rows_or_empty(
        settings,
        f"SELECT question_id, repeat FROM {settings.table('scores')} "
        "WHERE run_id = :run_id AND check_id = 'earlier_conversation' AND repeat >= 1 "
        f"AND outcome = 'fail' AND {question_score()}",
        {"run_id": run_id},
    )


_SCOPE_COLUMNS = ("scope_id", "scope_version", "benchmark_version")
_PUBLICATION_COLUMNS = ("publication_required_version", "publication_id", "publication_meta_json")


def _legacy_run(alias: str) -> str:
    """Inspect every available marker even on a partially migrated schema.

    Spark expands the qualified star against the current relation. Keep the
    run JSON on the warehouse side and return only the requested projection.
    """
    return " AND ".join(
        f"get_json_object(to_json(struct({alias}.*)), '$.{column}') IS NULL"
        for column in _PUBLICATION_COLUMNS
    )


def _run_projection(settings: EvalSettings, read: Callable[[tuple[str, ...]], list[dict]]) -> list[dict]:
    """Bootstrap and pre-migration schemas may have only some of the optional fields.
    Never throw away a marker just because a different column was missing."""
    optional = _SCOPE_COLUMNS + _PUBLICATION_COLUMNS
    try:
        return read(optional)
    except StatementError as exc:
        if "UNRESOLVED_COLUMN" not in str(exc):
            raise
        columns = execute(
            settings,
            f"SELECT column_name FROM `{settings.catalog}`.information_schema.columns "
            "WHERE table_schema = lower(:schema) AND table_name = 'runs'",
            {"schema": settings.schema},
        )
        present = {column["column_name"].lower() for column in columns}
        if not {name for name, _, _ in RUNS_COLUMNS} <= present:
            raise StatementError("Run columns could not be confirmed") from exc
        return read(tuple(name for name in optional if name in present))


def _with_run_columns(settings: EvalSettings, sql: Callable[[str], str], params: dict,
                      *, base: str = _SUMMARY_COLUMNS) -> list[dict]:
    def read(optional: tuple[str, ...]) -> list[dict]:
        return _rows_or_empty(settings, sql(", ".join((base, *optional))), params)

    return _run_projection(settings, read)


def run_row(settings: EvalSettings, run_id: str) -> dict | None:
    """The summary columns (``scope`` and, 1.145, the scope columns among them, plus uc 1.84 publication columns)
    plus ``cost_json`` and ``config_json``, for the routes and the run detail. The detail's asking runs
    (api 1.158) are read from config_json here, the one row: without it every run's asking_runs came back empty."""
    source = f"FROM {figure_runs(settings)} WHERE run_id = :run_id"
    params = {"run_id": run_id}
    # This single-run reader already needs config and cost; keep all available
    # markers without guessing the installed schema or probing on every call.
    rows = _rows_or_empty(settings, f"SELECT *, {_SUMMARY_EXPRESSIONS} {source}", params)
    if not rows:
        return None
    allowed = {name for name, _, _ in RUNS_COLUMNS if name != "mlflow_experiment_id"}
    allowed.update(_SCOPE_COLUMNS + _PUBLICATION_COLUMNS)
    allowed.update(re.findall(r" AS (\w+)", _SUMMARY_EXPRESSIONS))
    return {key: value for key, value in rows[0].items() if key in allowed}


def map_snapshot(settings: EvalSettings, run_id: str, scope: str) -> dict | None:
    """uc 1.38: the run's map grade stored for ``scope``, or None (the job hasn't made the table, or no grade has
    stored one yet)."""
    rows = _rows_or_empty(
        settings,
        f"SELECT graph_json FROM {settings.table('map_snapshots')} WHERE run_id = :run_id AND scope = :scope",
        {"run_id": run_id, "scope": scope},
    )
    return rows[0] if rows else None


def question_set_version_owners(settings: EvalSettings, dataset_ref: str) -> list | None:
    """uc 1.55: the owners prepare recorded with a YAML version's dataset, or None when no import
    recorded one (the job hasn't made the table, a plain dataset, or a version imported before uc 1.55). A row whose
    owners don't parse as a list reads as [] (it grants nothing)."""
    rows = _rows_or_empty(
        settings,
        f"SELECT owners_json FROM {settings.table('question_set_versions')} WHERE dataset_ref = :dataset_ref",
        {"dataset_ref": dataset_ref},
    )
    if not rows:
        return None
    try:
        owners = json.loads(rows[0].get("owners_json") or "null")
    except (TypeError, ValueError):
        return []
    return owners if isinstance(owners, list) else []


def dataset_runs(settings: EvalSettings) -> list[dict]:
    """Runs that used an evaluation dataset, newest first: a ``question_set_ref`` that isn't
    a volume file, or (api 1.13, uc 1.12) a ``config_json.dataset_ref`` that prepare pinned,
    as a YAML version's run has. The caller keeps only names in this catalog and schema.
    A run that records a retest (uc 1.20) asks part of a set, so it is never one of them; this
    list only names datasets, so a run whose config_json can't be read still names its
    ``question_set_ref``. Ties on started_at break on run_id, so the order is stable."""
    return _rows_or_empty(
        settings,
        f"SELECT run_id, question_set_ref, question_set_version, scope, started_at, "
        f"get_json_object(config_json, '$.dataset_ref') AS dataset_ref "
        f"FROM {figure_runs(settings)} WHERE {_DATASET_RUN} "
        "ORDER BY started_at DESC, run_id DESC",
        {},
    )


_DATASET_RUN = ("(question_set_ref NOT LIKE '/Volumes/%' "
                "OR get_json_object(config_json, '$.dataset_ref') IS NOT NULL) "
                "AND get_json_object(config_json, '$.retest') IS NULL")


def dataset_run_summaries(settings: EvalSettings) -> dict[str, dict]:
    """``question_summaries`` of every run ``dataset_runs`` lists, read alongside it."""
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, MIN(kind) AS kind, MAX(kind) AS max_kind, COUNT(*) AS n "
        f"FROM {settings.table('questions')} WHERE run_id IN "
        f"(SELECT run_id FROM {figure_runs(settings)} WHERE {_DATASET_RUN}) GROUP BY run_id",
        {},
    )
    return _summaries(rows)


def yaml_run_scopes(settings: EvalSettings) -> list[str]:
    """Each scope YAML runs recorded, once, newest first (question_set 1.4: the form a reader
    shows for a scope key). One row per distinct scope, so the read stays small."""
    rows = _rows_or_empty(
        settings,
        f"SELECT scope, MAX(started_at) AS newest FROM {figure_runs(settings)} "
        "WHERE question_set_ref LIKE '/Volumes/%' AND scope IS NOT NULL GROUP BY scope "
        "ORDER BY newest DESC, scope ASC",
        {},
    )
    return [row["scope"] for row in rows]


def trend_runs(settings: EvalSettings, scope_key: str, limit: int = 50) -> list[dict]:
    """A set's runs over time, oldest first, for the trend figure: the figure source, so a chat session's run is never a
    point on it (uc 1.43). The caller passes the scope key (the scope with - written as _)."""
    return _with_run_columns(
        settings,
        lambda columns: f"SELECT {columns} FROM {figure_runs(settings)} "
        "WHERE scope IS NOT NULL AND replace(scope, '-', '_') = :scope_key "
        f"AND status IN ('succeeded', 'partial') AND {_not_retest()} "
        f"ORDER BY started_at, run_id LIMIT {int(limit)}",
        {"scope_key": scope_key},
    )


def get_run(settings: EvalSettings, run_id: str) -> dict | None:
    """The summary columns, read with ``run_row``'s statement: a screen's reads of one run start
    at once and share it in flight."""
    row = run_row(settings, run_id)
    return None if row is None else {k: v for k, v in row.items() if k != "cost_json"}


# ── tables the job writes ─────────────────────────────────────────────────────

def question_counts(settings: EvalSettings, run_ids: list[str]) -> dict[str, int]:
    if not run_ids:
        return {}
    markers, params = _in_list("r", run_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, COUNT(*) AS n FROM {settings.table('questions')} "
        f"WHERE run_id IN ({markers}) GROUP BY run_id",
        params,
    )
    return {row["run_id"]: int(row["n"]) for row in rows}


def asker_of(persona: str | None) -> str:
    """The asker a persona value names: the core's one rule (``ask.persona_key``). A null, an empty, the question
    set's unset ``default`` or ``base`` is base; the writer stores a base question's ``questions.persona`` as
    ``default`` (uc 1.16), while its asks and scores carry ``base``."""
    return persona_key(persona)


def asked_by(rows: list[dict], asker: str | None) -> list[dict]:
    """The rows of one asker (uc 1.41): a row is its persona's, and a null persona (a row from before
    5.2) is base's. A question's own fields read its own asker's rows through this (pass ``question.persona``);
    a row of any other asker never reaches them."""
    wanted = asker_of(asker)
    return [r for r in rows if asker_of(r.get("persona")) == wanted]


def base_only(rows: list[dict]) -> list[dict]:
    """The rows of the evaluation identity's own asks: a persona's row never counts toward a base
    figure."""
    return asked_by(rows, "base")


def combined_scores(settings: EvalSettings, run_ids: list[str], candidates_of: str | None = None,
                    every_asker: bool = False) -> list[dict]:
    """Combined verdicts: ``scores`` rows with ``repeat = 0``, of the given runs (or of ``_runs_in``'s
    candidates). Base asks only, unless ``every_asker``: a run's per-question readers take each question's own asker
    through ``asked_by``, and base figures take ``base_only`` of the same rows."""
    runs = _runs_in(settings, run_ids, candidates_of)
    if runs is None:
        return []
    runs_in, params = runs
    # CD2f/CD2g: each combined verdict carries its question's expectations_json and its run's Correctness calibration
    # (the calibrations row, judge 'correctness'), in one join and one read, so the answer rule is applied per question
    # wherever these rows are read (rules/answer.py answer_verdict, judge_trusted).
    rows = _rows_or_empty(
        settings,
        f"SELECT s.run_id, s.question_id, s.check_id, s.outcome, s.reason, s.evidence_json, s.persona, "
        f"q.expectations_json, c.status AS calibration_status, c.pairs AS calibration_pairs, "
        f"c.kappa AS calibration_kappa "
        f"FROM {settings.table('scores')} s "
        f"LEFT JOIN {settings.table('questions')} q ON q.run_id = s.run_id AND q.question_id = s.question_id "
        f"LEFT JOIN {settings.table('calibrations')} c ON c.run_id = s.run_id AND c.judge = 'correctness' "
        f"WHERE s.repeat = 0 AND {question_score('s')} AND s.run_id {runs_in}",
        params,
    )
    return rows if every_asker else base_only(rows)


def persona_outcome_rows(settings: EvalSettings, run_id: str) -> list[dict]:
    """The persona_outcome rows of a run (uc 1.41): one combined verdict per question and persona, written by
    grade from scorers/persona.py. A null persona reads as base; base's rows never count as a persona's figure."""
    return _rows_or_empty(
        settings,
        f"SELECT question_id, coalesce(persona, 'base') AS persona, outcome, reason FROM {settings.table('scores')} "
        f"WHERE run_id = :run_id AND repeat = 0 AND check_id = :check_id AND {question_score()}",
        {"run_id": run_id, "check_id": PERSONA_OUTCOME_CHECK},
    )


def memory_result_rows(settings: EvalSettings, run_id: str) -> list[dict]:
    """The run's memory_results rows, by persona then scenario. Every column, so a table from before
    uc 1.53 still reads."""
    return _rows_or_empty(
        settings,
        f"SELECT * FROM {settings.table('memory_results')} WHERE run_id = :run_id ORDER BY persona, scenario_id",
        {"run_id": run_id},
    )


def question_expectations(settings: EvalSettings, run_id: str) -> list[dict]:
    """Each question's stored expectations document: its domains and per-persona expect."""
    return _rows_or_empty(
        settings,
        f"SELECT question_id, expectations_json FROM {settings.table('questions')} WHERE run_id = :run_id",
        {"run_id": run_id},
    )


def run_calibration(settings: EvalSettings, run_id: str) -> dict | None:
    """CD2g: the run's Correctness judge calibration row (uc 1.34, judge 'correctness'), or None when it has none."""
    rows = _rows_or_empty(
        settings,
        f"SELECT status, pairs, kappa FROM {settings.table('calibrations')} "
        "WHERE run_id = :run_id AND judge = 'correctness'",
        {"run_id": run_id},
    )
    return rows[0] if rows else None


def question_ids(settings: EvalSettings, run_ids: list[str]) -> dict[str, set[str]]:
    """Per run, its question IDs."""
    if not run_ids:
        return {}
    markers, params = _in_list("r", run_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, question_id FROM {settings.table('questions')} "
        f"WHERE run_id IN ({markers})",
        params,
    )
    out: dict[str, set[str]] = {}
    for row in rows:
        out.setdefault(row["run_id"], set()).add(row["question_id"])
    return out


def question_ids_and_summaries(settings: EvalSettings, run_ids: list[str], candidates_of: str | None = None
                               ) -> tuple[dict[str, set[str]], dict[str, dict]]:
    """``question_ids`` and ``question_summaries`` of the runs (or of ``_runs_in``'s
    candidates), from one read."""
    runs = _runs_in(settings, run_ids, candidates_of)
    if runs is None:
        return {}, {}
    runs_in, params = runs
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, question_id, kind FROM {settings.table('questions')} WHERE run_id {runs_in}",
        params,
    )
    ids: dict[str, set[str]] = {}
    kinds: dict[str, list] = {}
    for row in rows:
        ids.setdefault(row["run_id"], set()).add(row["question_id"])
        kinds.setdefault(row["run_id"], []).append(row["kind"])
    summaries = {}
    for run_id, of_run in kinds.items():
        known = [k for k in of_run if k is not None]
        low, high = (min(known), max(known)) if known else (None, None)
        summaries[run_id] = {"kind": low, "kinds": {low, high}, "n": len(of_run)}
    return ids, summaries


def questions(settings: EvalSettings, run_id: str) -> list[dict]:
    # expectations_json (CD2f): the answer check is the one rule's, read from it (rules/answer.py)
    return _rows_or_empty(
        settings,
        f"SELECT question_id, kind, question, coalesce(persona, 'base') AS persona, expectations_json "
        f"FROM {settings.table('questions')} "
        "WHERE run_id = :run_id ORDER BY question_id",
        {"run_id": run_id},
    )


def _json_text(text: str | None) -> Any:
    if text is None:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _observation_identity(column: str) -> str:
    """Keep identity separate from the display projection. A document can disagree with its row."""
    return ", ".join(f"get_json_object({column}, '$.{key}') AS doc_{key}"
                     for key in ("run_id", "question_id", "repeat", "persona", "turn", "identity", "run_as"))


def observations(settings: EvalSettings, run_id: str) -> list[dict]:
    """Each repeat's status and, as ``observation``, the four fields of its document a run's
    detail shows; never the document whole, which carries the response and its sample rows."""
    rows = _rows_or_empty(
        settings,
        "SELECT question_id, repeat, status, run_as, coalesce(persona, 'base') AS persona, "
        f"{_observation_identity('observation')}, "
        "get_json_object(observation, '$.trace_id') AS trace_id, "
        "get_json_object(observation, '$.status') AS doc_status, "
        "get_json_object(observation, '$.error.code') AS error_code, "
        "CASE WHEN get_json_object(observation, '$.error') LIKE '{%' THEN 1 ELSE 0 END AS error_is_object, "
        "get_json_object(observation, '$.deep_link') AS deep_link, "
        "get_json_object(observation, '$.citations') AS citations, "
        "CASE WHEN get_json_object(observation, '$.citations') LIKE '[%' THEN 1 ELSE 0 END AS citations_are_list, "
        "get_json_object(observation, '$.target') AS target "
        f"FROM {settings.table('observations')} "
        f"WHERE run_id = :run_id AND {plain_ask()} ORDER BY question_id, persona, repeat",
        {"run_id": run_id},
    )
    return [{
        "question_id": r["question_id"], "repeat": r["repeat"], "status": r["status"], "persona": r.get("persona") or "base",
        "origin": _origin(r), "run_as": r.get("run_as"), "trace_id": r.get("trace_id"),
        "observation": {
            "status": r["doc_status"],
            "error": {"code": r["error_code"]} if r["error_is_object"] else None,
            "deep_link": r["deep_link"],
            "citations": _json_text(r["citations"]) if r["citations_are_list"] else None,
            "target": r.get("target"),  # FD-17 (observation): mcp | api, null before it
        },
    } for r in rows]


def cited(settings: EvalSettings, run_id: str) -> list[dict]:
    """Each repeat of a run's questions, as the run's detail reads them (by question_id, then
    repeat): its question's ``kind`` and its document's ``citations``, None when not a list."""
    rows = _rows_or_empty(
        settings,
        "SELECT q.kind, get_json_object(o.observation, '$.citations') AS citations, "
        "CASE WHEN get_json_object(o.observation, '$.citations') LIKE '[%' THEN 1 ELSE 0 END AS citations_are_list "
        f"FROM {settings.table('observations')} o JOIN {settings.table('questions')} q "
        "ON q.run_id = o.run_id AND q.question_id = o.question_id "
        f"WHERE o.run_id = :run_id AND {plain_ask('o')} ORDER BY o.question_id, o.repeat",
        {"run_id": run_id},
    )
    return [{"kind": r["kind"],
             "citations": _json_text(r["citations"]) if r["citations_are_list"] else None} for r in rows]


def ask_counts(settings: EvalSettings, run_id: str) -> tuple[int, int]:
    """(asks done, asks failed) without reading the observation documents. CV1 (problem A, rules/asks.py): an ask is one
    (question, repeat, persona) unit, so a conversation's repeat (its turns) is one ask, failed only when no turn
    answered. The same unit publish's tally counts."""
    rows = _rows_or_empty(
        settings,
        "SELECT COUNT(*) AS done, "
        "SUM(CASE WHEN answered = 0 THEN 1 ELSE 0 END) AS failed "
        "FROM (SELECT MAX(CASE WHEN status IN ('failed', 'error') THEN 0 ELSE 1 END) AS answered "
        f"FROM {settings.table('observations')} WHERE run_id = :run_id "
        "GROUP BY question_id, repeat, coalesce(persona, 'base')) asks",
        {"run_id": run_id},
    )
    if not rows:
        return 0, 0
    return int(rows[0]["done"] or 0), int(rows[0]["failed"] or 0)


def run_config(settings: EvalSettings, run_id: str) -> str | None:
    """The run's ``config_json`` text, or None."""
    rows = _rows_or_empty(
        settings, f"SELECT config_json FROM {settings.table('runs')} WHERE run_id = :run_id", {"run_id": run_id})
    return rows[0]["config_json"] if rows else None


# api 1.25: when an ask was made. Grade re-writes created_at, so it's the document's asked_at
# when that reads as a time.
_ASKED_AT = "COALESCE(try_to_timestamp(get_json_object(o.observation, '$.asked_at')), o.created_at)"


def recent_asks(settings: EvalSettings, run_id: str, limit: int) -> list[dict]:
    """api 1.25: the newest asks by when they were made, with their question text and whether the
    question has a combined verdict; no document is parsed in Python."""
    return _rows_or_empty(
        settings,
        f"SELECT o.question_id, q.question, o.repeat, o.status, o.latency_ms, {_ASKED_AT} AS asked_at, "
        "CASE WHEN g.question_id IS NULL THEN 0 ELSE 1 END AS graded "
        f"FROM {settings.table('observations')} o "
        f"JOIN {settings.table('questions')} q ON q.run_id = o.run_id AND q.question_id = o.question_id "
        f"LEFT JOIN (SELECT DISTINCT question_id, coalesce(persona, 'base') AS persona FROM {settings.table('scores')} "
        f"WHERE run_id = :run_id AND repeat = 0 AND {question_score()}) g "
        "ON g.question_id = o.question_id AND g.persona = coalesce(o.persona, 'base') "
        f"WHERE o.run_id = :run_id AND {plain_ask('o')} "
        f"ORDER BY asked_at DESC, o.question_id, o.persona, o.repeat LIMIT {int(limit)}",
        {"run_id": run_id},
    )


def graded_count(settings: EvalSettings, run_id: str) -> int:
    """Questions with a combined verdict of the base asks."""
    rows = _rows_or_empty(
        settings,
        f"SELECT COUNT(DISTINCT question_id) AS n FROM {settings.table('scores')} "
        f"WHERE run_id = :run_id AND repeat = 0 AND coalesce(persona, 'base') = 'base' AND {question_score()}",
        {"run_id": run_id},
    )
    return int(rows[0]["n"] or 0) if rows else 0


# ── reads: summary tables ───────────────────

def question_summaries(settings: EvalSettings, run_ids: list[str]) -> dict[str, dict]:
    """Per run: its question count and set kind (every row of a run has the set's kind).
    ``kinds`` is the smallest and largest kind of its rows, so a caller can tell a mixed run."""
    if not run_ids:
        return {}
    markers, params = _in_list("r", run_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, MIN(kind) AS kind, MAX(kind) AS max_kind, COUNT(*) AS n "
        f"FROM {settings.table('questions')} WHERE run_id IN ({markers}) GROUP BY run_id",
        params,
    )
    return _summaries(rows)


def _summaries(rows: list[dict]) -> dict[str, dict]:
    return {row["run_id"]: {"kind": row["kind"], "kinds": {row["kind"], row["max_kind"]},
                            "n": int(row["n"])} for row in rows}


def question(settings: EvalSettings, run_id: str, question_id: str) -> dict | None:
    rows = _rows_or_empty(
        settings,
        f"SELECT question_id, kind, question, persona, expectations_json FROM {settings.table('questions')} "
        "WHERE run_id = :run_id AND question_id = :question_id",
        {"run_id": run_id, "question_id": question_id},
    )
    return rows[0] if rows else None


def _origin(row: dict) -> dict:
    turn = row.get("doc_turn")
    # get_json_object returns text even for integer JSON scalars. Never
    # collapse malformed input to None (which denotes a plain observation).
    if isinstance(turn, str) and re.fullmatch(r"[1-9][0-9]{0,9}", turn):
        turn = int(turn)
    return {"run_id": row.get("doc_run_id"), "question_id": row.get("doc_question_id"),
            "repeat": _json_text(row.get("doc_repeat")), "persona": row.get("doc_persona"),
            "turn": turn, "identity": row.get("doc_identity"), "run_as": row.get("doc_run_as")}


def question_observations(settings: EvalSettings, run_id: str, question_id: str) -> list[dict]:
    """Each ask of the question, by persona then repeat: a persona's observation is its own (uc 1.41)."""
    return _rows_or_empty(
        settings,
        f"SELECT repeat, status, latency_ms, observation, created_at, run_as, coalesce(persona, 'base') AS persona "
        f"FROM {settings.table('observations')} "
        f"WHERE run_id = :run_id AND question_id = :question_id AND {plain_ask()} ORDER BY persona, repeat",
        {"run_id": run_id, "question_id": question_id},
    )


def linked_asks(settings: EvalSettings, run_id: str, peers: set[str] | None = None) -> list[dict]:
    """Citation and origin proof for the Fixes list or just its linked siblings, never answer text."""
    return _linked_asks(settings, [run_id], comparison=False, peers=peers)


def comparison_asks(settings: EvalSettings, run_ids: list[str]) -> list[dict]:
    """All attempts on both sides, including other askers and turns for trace uniqueness."""
    return _linked_asks(settings, run_ids, comparison=True)


def _linked_asks(
    settings: EvalSettings, run_ids: list[str], *, comparison: bool, peers: set[str] | None = None,
) -> list[dict]:
    if not run_ids or (peers is not None and not peers):
        return []
    if comparison:
        markers, params = _in_list("pair", run_ids)
        where = f"o.run_id IN ({markers})"
    else:
        (run_id,) = run_ids
        markers, params = _in_list("peer", sorted(peers)) if peers else ("", {})
        params["run_id"] = run_id
        members = f" AND o.question_id IN ({markers})" if peers else ""
        where = f"o.run_id = :run_id AND {plain_ask('o')}{members}"
    # Even an orphaned observation can conflict with a comparison's trace.
    join = "LEFT JOIN" if comparison else "JOIN"
    extra = (
        "o.run_id, o.turn, get_json_object(o.observation, '$.trace_status') AS trace_status, "
        "get_json_object(o.observation, '$.asked_at') AS asked_at, "
        "get_json_object(o.observation, '$.polls') AS polls, "
        "get_json_object(o.observation, '$.error.code') AS error_code, "
    ) if comparison else ""
    rows = _rows_or_empty(
        settings,
        f"SELECT {extra}q.kind, o.question_id, o.repeat, o.status, o.persona, o.run_as, q.persona AS member_persona, "
        f"{_observation_identity('o.observation')}, "
        "get_json_object(o.observation, '$.trace_id') AS trace_id, "
        "get_json_object(o.observation, '$.status') AS doc_status, "
        "get_json_object(o.observation, '$.citations') AS citations "
        f"FROM {settings.table('observations')} o {join} {settings.table('questions')} q "
        "ON q.run_id = o.run_id AND q.question_id = o.question_id "
        f"WHERE {where} ORDER BY o.question_id, o.repeat", params,
    )
    for row in rows:
        row["observation"] = {**_origin(row), "status": row["doc_status"], "citations": _json_text(row["citations"])}
    return rows


def turn_scores(settings: EvalSettings, run_id: str, question_id: str) -> list[dict]:
    """api 1.128: a conversation's turn rows (uc 1.56 scores.turn 1 or more), the rows
    the engine's StoreReader.turn_scores reads, by turn, repeat and check. The backend's scorecard imports no engine
    store (test_wi_m2_13), so this is the app's own read of the same rows. No figure reader sees them."""
    return _rows_or_empty(
        settings,
        "SELECT run_id, question_id, repeat, check_id, outcome, reason, evidence_json, grader_kind, grader_ref, trace_id, "
        "coalesce(persona, 'base') AS persona, turn "
        f"FROM {settings.table('scores')} "
        "WHERE run_id = :run_id AND question_id = :question_id AND coalesce(turn, 0) >= 1 ORDER BY turn, repeat, check_id",
        {"run_id": run_id, "question_id": question_id},
    )


def turn_observations(settings: EvalSettings, run_id: str, question_id: str) -> list[dict]:
    """api 1.128: a conversation's turn asks (uc 1.50 observations.turn 1 or more), each
    session's answer to each turn, by persona, turn and repeat. Never one of the question's repeats (plain_ask)."""
    return _rows_or_empty(
        settings,
        f"SELECT repeat, turn, status, observation, coalesce(persona, 'base') AS persona "
        f"FROM {settings.table('observations')} "
        "WHERE run_id = :run_id AND question_id = :question_id AND coalesce(turn, 0) >= 1 ORDER BY persona, turn, repeat",
        {"run_id": run_id, "question_id": question_id},
    )


TOOLS_SEEN_RUNS = 50  # api 1.115: the caller's newest runs listToolsSeen reads


def tool_calls_of_own_runs(settings: EvalSettings, caller: str) -> tuple[int, list[dict]]:
    """api 1.115: (how many of the caller's own runs were read, each observation's run_id and its
    genie_one_tool_calls as JSON text) for the caller's newest TOOLS_SEEN_RUNS runs (runs.triggered_by is the caller:
    their runs and Chat sessions). Every run, not only figure runs: a Chat session's asks call tools too. No other
    person's run is read."""
    runs = _rows_or_empty(
        settings,
        f"SELECT run_id FROM {settings.table('runs')} WHERE triggered_by = :caller "
        f"ORDER BY started_at DESC, run_id DESC LIMIT {TOOLS_SEEN_RUNS}",
        {"caller": caller})
    if not runs:
        return 0, []
    marks, params = _in_list("r", [r["run_id"] for r in runs])
    rows = _rows_or_empty(
        settings,
        "SELECT run_id, get_json_object(observation, '$.genie_one_tool_calls') AS calls "
        f"FROM {settings.table('observations')} WHERE run_id IN ({marks}) "
        "AND get_json_object(observation, '$.genie_one_tool_calls') IS NOT NULL",
        params)
    return len(runs), rows


UNRECOGNISED_NAME = "unrecognised"  # the gateway join's word for a name that isn't a plain identifier


def tools_seen(settings: EvalSettings, caller: str, needle: str | None, limit: int) -> dict:
    """api 1.115: listToolsSeen's reply: the distinct (service, tool) pairs of the caller's own runs,
    the most called first, then by service and tool; ``needle`` a case-insensitive substring of either name. An
    unrecognised name is left out; calls that aren't a list of objects with string names are skipped."""
    runs_read, rows = tool_calls_of_own_runs(settings, caller)
    calls: dict[tuple[str, str], int] = {}
    runs: dict[tuple[str, str], set[str]] = {}
    for row in rows:
        try:
            parsed = json.loads(row["calls"]) if isinstance(row.get("calls"), str) else None
        except ValueError:
            continue
        if not isinstance(parsed, list):
            continue
        for call in parsed:
            service = call.get("service") if isinstance(call, dict) else None
            tool = call.get("tool") if isinstance(call, dict) else None
            if not (isinstance(service, str) and isinstance(tool, str) and service and tool) \
                    or UNRECOGNISED_NAME in (service, tool):
                continue
            key = (service, tool)
            calls[key] = calls.get(key, 0) + 1
            runs.setdefault(key, set()).add(row["run_id"])
    wanted = (needle or "").strip().lower()
    pairs = [k for k in calls if not wanted or wanted in k[0].lower() or wanted in k[1].lower()]
    pairs.sort(key=lambda k: (-calls[k], k[0], k[1]))
    return {"tools": [{"service": s, "tool": t, "calls": calls[(s, t)], "runs": len(runs[(s, t)])}
                      for s, t in pairs[:limit]], "runs_read": runs_read}


def answer_traces(settings: EvalSettings, run_id: str) -> list[dict]:
    """api 1.98: each base ask of the run and its trace ID, in question then repeat order; one read, the
    answers the verdict route names (a persona's ask isn't one). trace_id is null for an ask that recorded none."""
    return _rows_or_empty(
        settings,
        "SELECT question_id, repeat, get_json_object(observation, '$.trace_id') AS trace_id "
        f"FROM {settings.table('observations')} "
        f"WHERE run_id = :run_id AND coalesce(persona, 'base') = 'base' AND {plain_ask()} ORDER BY question_id, repeat",
        {"run_id": run_id},
    )


def question_scores(settings: EvalSettings, run_id: str, question_id: str) -> list[dict]:
    """Every repeat's scores for one question. Every column, so a scores table from
    before uc 1.5 still reads, with no trace IDs."""
    return _rows_or_empty(
        settings,
        f"SELECT * FROM {settings.table('scores')} "
        f"WHERE run_id = :run_id AND question_id = :question_id AND {question_score()} "
        "ORDER BY persona, repeat, check_id",
        {"run_id": run_id, "question_id": question_id},
    )


_DIAGNOSIS_COLUMNS = (
    "run_id, question_id, step, category, owner_role, asset_ref, reason, confidence, "
    "provisional, inconsistent, secondary_json, coalesce(persona, 'base') AS persona"
)


def diagnoses(settings: EvalSettings, run_id: str, question_id: str | None = None) -> list[dict]:
    """Each diagnosis of the run, by question then persona: a persona's diagnosis is its own (uc 1.41)."""
    where, params = "WHERE run_id = :run_id", {"run_id": run_id}
    if question_id is not None:
        where += " AND question_id = :question_id"
        params["question_id"] = question_id
    return _rows_or_empty(
        settings,
        f"SELECT {_DIAGNOSIS_COLUMNS} FROM {settings.table('diagnoses')} {where} "
        "ORDER BY question_id, persona",
        params,
    )


_RECOMMENDATION_COLUMNS = (
    "recommendation_id, run_id, theme_id, lever, action, target_ref, owner_role, owner_ref, "
    "proposed_content, evidence_json, expected_effect_json, reach, prerequisites_json, "
    "confidence, verification_status, rank_score"
)


def recommendations(settings: EvalSettings, run_id: str) -> list[dict]:
    return _rows_or_empty(
        settings,
        f"SELECT {_RECOMMENDATION_COLUMNS} FROM {settings.table('recommendations')} "
        "WHERE run_id = :run_id ORDER BY recommendation_id",
        {"run_id": run_id},
    )


_PUB_QUESTION_COLUMNS = (
    "run_id, publication_id, question_id, asker_ref, policy_version, answer_basis, answer_outcome, "
    "counts_in_accuracy, non_verdict_reason, inclusion_reason, all_checks_outcome, coverage, "
    "incomplete, blocked, held_out, primary_review, findings_json, proposal_ids_json, "
    "no_proposal_reason, evidence_refs_json, published_at"
)

_PUB_MEASURE_COLUMNS = (
    "run_id, publication_id, cohort, asker_ref, measure_id, policy_version, status, "
    "numerator, denominator, total, value, coverage, unknown_reason, member_question_ids_json, published_at"
)


def _coerce_bool(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    return value


def _coerce_int(value: Any) -> Any:
    if value is None or type(value) is int:
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return value
    return value


def _coerce_float(value: Any) -> Any:
    if value is None or (isinstance(value, (int, float)) and not isinstance(value, bool)):
        return None if value is None else float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return value
    return value


def question_evaluation_results(
    settings: EvalSettings,
    run_id: str,
    publication_id: str,
    question_id: str | None = None,
) -> list[dict]:
    """uc 1.84: committed question_evaluation_results rows for (run_id, publication_id)."""
    where = "WHERE run_id = :run_id AND publication_id = :publication_id"
    params: dict[str, Any] = {"run_id": run_id, "publication_id": publication_id}
    if question_id is not None:
        where += " AND question_id = :question_id"
        params["question_id"] = question_id
    rows = _rows_or_empty(
        settings,
        f"SELECT {_PUB_QUESTION_COLUMNS} FROM {settings.table('question_evaluation_results')} "
        f"{where} ORDER BY question_id, asker_ref",
        params,
    )
    for row in rows:
        for key in ("counts_in_accuracy", "incomplete", "blocked", "held_out"):
            row[key] = _coerce_bool(row.get(key))
    return rows


def run_evaluation_results(settings: EvalSettings, run_id: str, publication_id: str) -> list[dict]:
    """uc 1.84: committed run_evaluation_results cohort measures for (run_id, publication_id)."""
    rows = _rows_or_empty(
        settings,
        f"SELECT {_PUB_MEASURE_COLUMNS} FROM {settings.table('run_evaluation_results')} "
        "WHERE run_id = :run_id AND publication_id = :publication_id ORDER BY cohort, asker_ref, measure_id",
        {"run_id": run_id, "publication_id": publication_id},
    )
    for row in rows:
        for key in ("numerator", "denominator", "total"):
            row[key] = _coerce_int(row.get(key))
        row["value"] = _coerce_float(row.get("value"))
    return rows


def question_evaluation_results_for_runs(
    settings: EvalSettings,
    run_pub_pairs: list[tuple[str, str]],
) -> dict[str, list[dict]]:
    """Batched read of committed question_evaluation_results for a list of (run_id, publication_id) pairs."""
    if not run_pub_pairs:
        return {}
    run_ids = sorted({r for r, _ in run_pub_pairs})
    wanted = {(r, p) for r, p in run_pub_pairs}
    markers, params = _in_list("r", run_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT {_PUB_QUESTION_COLUMNS} FROM {settings.table('question_evaluation_results')} "
        f"WHERE run_id IN ({markers}) ORDER BY run_id, question_id, asker_ref",
        params,
    )
    out: dict[str, list[dict]] = {}
    for row in rows:
        if (row.get("run_id"), row.get("publication_id")) not in wanted:
            continue
        for key in ("counts_in_accuracy", "incomplete", "blocked", "held_out"):
            row[key] = _coerce_bool(row.get(key))
        out.setdefault(row["run_id"], []).append(row)
    return out


def run_evaluation_results_for_runs(
    settings: EvalSettings,
    run_pub_pairs: list[tuple[str, str]],
) -> dict[str, list[dict]]:
    """Batched read of committed run_evaluation_results for a list of (run_id, publication_id) pairs."""
    if not run_pub_pairs:
        return {}
    run_ids = sorted({r for r, _ in run_pub_pairs})
    wanted = {(r, p) for r, p in run_pub_pairs}
    markers, params = _in_list("r", run_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT {_PUB_MEASURE_COLUMNS} FROM {settings.table('run_evaluation_results')} "
        f"WHERE run_id IN ({markers}) ORDER BY run_id, cohort, asker_ref, measure_id",
        params,
    )
    out: dict[str, list[dict]] = {}
    for row in rows:
        if (row.get("run_id"), row.get("publication_id")) not in wanted:
            continue
        for key in ("numerator", "denominator", "total"):
            row[key] = _coerce_int(row.get(key))
        row["value"] = _coerce_float(row.get("value"))
        out.setdefault(row["run_id"], []).append(row)
    return out


def review_scores_for_run(settings: EvalSettings, run_id: str) -> list[dict]:
    """Task 3 bounded legacy-review score read: all combined rows + matched attempt/turn rows in one statement."""
    return _rows_or_empty(
        settings,
        f"SELECT * FROM {settings.table('scores')} "
        "WHERE run_id = :run_id AND ("
        "repeat = 0 OR coalesce(turn, 0) >= 1 OR check_id IN ("
        "'rows_match', 'reference_wrong', 'facts_match', 'correctness', "
        "'groundedness', 'context_sufficiency', 'citation_match', 'conversation'"
        ")) ORDER BY question_id, coalesce(persona, 'base'), coalesce(turn, 0), repeat, check_id",
        {"run_id": run_id},
    )


def review_asks_for_run(settings: EvalSettings, run_id: str) -> list[dict]:
    """Task 3 bounded legacy-review observation read: validated origin, trace parity, and scalar/result proof."""
    rows = _rows_or_empty(
        settings,
        "SELECT o.question_id, o.repeat, o.status, o.persona, o.run_as, coalesce(o.turn, 0) AS turn, "
        f"{_observation_identity('o.observation')}, "
        "get_json_object(o.observation, '$.status') AS doc_status, "
        "get_json_object(o.observation, '$.trace_id') AS trace_id, "
        "get_json_object(o.observation, '$.trace_status') AS trace_status, "
        "get_json_object(o.observation, '$.error') AS doc_error, "
        "get_json_object(o.observation, '$.path_reasons') AS path_reasons, "
        "get_json_object(o.observation, '$.citations') AS citations, "
        "get_json_object(o.observation, '$.final_answer') AS final_answer, "
        "get_json_object(o.observation, '$.result') AS doc_result "
        f"FROM {settings.table('observations')} o "
        "WHERE o.run_id = :run_id ORDER BY o.question_id, coalesce(o.persona, 'base'), coalesce(o.turn, 0), o.repeat",
        {"run_id": run_id},
    )
    for row in rows:
        parsed_error = _json_text(row["doc_error"])
        row["observation"] = {
            **_origin(row),
            "status": row["doc_status"],
            "trace_id": row["trace_id"],
            "trace_status": row["trace_status"],
            "error": parsed_error if parsed_error is not None else row["doc_error"],
            "path_reasons": _json_text(row["path_reasons"]) or [],
            "citations": _json_text(row["citations"]),
            "final_answer": row["final_answer"],
            "result": _json_text(row["doc_result"]) or [],
        }
    return rows


def holdout_item_ids(settings: EvalSettings, scope_id: str | None, benchmark_version: int | None) -> set[str]:
    """Task 3: batch lookup of held-out item IDs for a legacy benchmark run; no SQL when unscoped."""
    if not scope_id or benchmark_version is None:
        return set()
    rows = _rows_or_empty(
        settings,
        f"SELECT item_id FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id AND benchmark_version = :bv AND holdout = true",
        {"scope_id": scope_id, "bv": benchmark_version},
    )
    return {str(r["item_id"]) for r in rows if r.get("item_id")}


def turn_citations_for_run(settings: EvalSettings, run_id: str) -> list[dict]:
    """Task 3: citation and origin proof for scripted conversation turns (turn >= 1), used when a run has conversations."""
    rows = _rows_or_empty(
        settings,
        "SELECT o.question_id, o.repeat, coalesce(o.turn, 0) AS turn, o.status, o.persona, o.run_as, "
        f"{_observation_identity('o.observation')}, "
        "get_json_object(o.observation, '$.trace_id') AS trace_id, "
        "get_json_object(o.observation, '$.status') AS doc_status, "
        "get_json_object(o.observation, '$.citations') AS citations "
        f"FROM {settings.table('observations')} o "
        "WHERE o.run_id = :run_id AND coalesce(o.turn, 0) >= 1 "
        "ORDER BY o.question_id, o.turn, o.repeat",
        {"run_id": run_id},
    )
    for row in rows:
        row["observation"] = {**_origin(row), "status": row["doc_status"], "citations": _json_text(row["citations"])}
    return rows


def compared_proposals(settings: EvalSettings, ids: list[str]) -> list[dict]:
    """Resolve only the missing proposal IDs from a historical pair, in one statement."""
    if not ids:
        return []
    markers, params = _in_list("compared", ids)
    return _rows_or_empty(
        settings, f"SELECT {_RECOMMENDATION_COLUMNS} FROM {settings.table('recommendations')} "
        f"WHERE recommendation_id IN ({markers}) AND run_id IN ("
        f"SELECT r.run_id FROM {figure_runs(settings)} r WHERE {_legacy_run('r')}) "
        "ORDER BY recommendation_id", params)


def recommendation_owner_counts(settings: EvalSettings, run_ids: list[str]) -> dict[str, dict[str, int]]:
    """Per run, its recommendations still proposed (none marked applied, uc 1.19) counted by
    owner_role. Two reads at once, so a missing fix_applications table reads as nothing applied,
    never as nothing waiting."""
    if not run_ids:
        return {}
    markers, params = _in_list("r", run_ids)
    recommendations = settings.table("recommendations")
    rows, applied_rows = together(
        lambda: _rows_or_empty(
            settings,
            f"SELECT run_id, owner_role, recommendation_id FROM {recommendations} "
            f"WHERE run_id IN ({markers})",
            params,
        ),
        lambda: _rows_or_empty(
            settings,
            f"SELECT DISTINCT recommendation_id FROM {settings.table('fix_applications')} "
            f"WHERE recommendation_id IN (SELECT recommendation_id FROM {recommendations} "
            f"WHERE run_id IN ({markers}))",
            params,
        ))
    applied = {row["recommendation_id"] for row in applied_rows}
    out: dict[str, dict[str, int]] = {}
    for row in rows:
        counts = out.setdefault(row["run_id"], {})
        if row["recommendation_id"] not in applied:
            counts[row["owner_role"]] = counts.get(row["owner_role"], 0) + 1
    return out


# ── verify after apply (uc 1.19 fix_applications and verifications, uc 1.20 retest) ─────

def applied_recommendation_ids(settings: EvalSettings, recommendation_ids: list[str]) -> set[str]:
    """Of the given recommendations, those marked applied at least once."""
    if not recommendation_ids:
        return set()
    markers, params = _in_list("a", recommendation_ids)
    rows = _rows_or_empty(
        settings,
        f"SELECT DISTINCT recommendation_id FROM {settings.table('fix_applications')} "
        f"WHERE recommendation_id IN ({markers})",
        params,
    )
    return {row["recommendation_id"] for row in rows}


def insert_fix_application(settings: EvalSettings, row: dict[str, Any]) -> None:
    from genie_one_eval.store.ddl import FIX_APPLICATIONS

    ensure_table(settings, FIX_APPLICATIONS)
    names = ("recommendation_id", "applied_by", "applied_at", "before_run_id", "proposal_hash")
    execute(
        settings,
        f"INSERT INTO {settings.table('fix_applications')} ({', '.join(names)}) "
        f"VALUES ({', '.join(':' + n for n in names)})",
        {n: row[n] for n in names},
    )


_VERDICT_REVISION = "get_json_object(to_json(struct(v.*)), '$.publication_id')"


def _selected_verification() -> str:
    """Only the header's generation competes for rank. Stars also resolve before migration."""
    meta = "get_json_object(to_json(struct(r.*)), '$.publication_meta_json')"
    version = f"get_json_object({meta}, '$.output_version')"
    digest = f"get_json_object({meta}, '$.report_sha256')"
    committed = "get_json_object(to_json(struct(r.*)), '$.publication_id')"
    return (f"(({_VERDICT_REVISION} IS NULL AND {version} IS NULL AND {digest} IS NULL) OR "
            f"({_VERDICT_REVISION} = {committed} AND {version} = '1' AND length({digest}) = 64))")


def _recommendations_in(settings: EvalSettings, recommendation_ids: list[str], prefix: str,
                        of_run: str | None, verification_run_id: str | None = None) -> tuple[str, dict] | None:
    """``IN`` of the given recommendation IDs, or of every recommendation of run
    ``of_run``; None for no IDs."""
    if verification_run_id is not None:
        if not of_run:
            return None
        # The chosen before run need not be the run that suggested the change.
        selected = (f"IN (SELECT v.recommendation_id FROM {settings.table('verifications')} v "
                    f"JOIN {figure_runs(settings)} r ON r.run_id = v.retest_run_id "
                    f"WHERE v.before_run_id = :of_run AND v.retest_run_id = :verified_by AND {_selected_verification()})")
        return selected, {"of_run": of_run, "verified_by": verification_run_id}
    if of_run is not None:
        return (f"IN (SELECT recommendation_id FROM {settings.table('recommendations')} "
                "WHERE run_id = :of_run)", {"of_run": of_run})
    if not recommendation_ids:
        return None
    markers, params = _in_list(prefix, recommendation_ids)
    return f"IN ({markers})", params


def newest_fix_applications(settings: EvalSettings, recommendation_ids: list[str],
                            of_run: str | None = None, *, verification_run_id: str | None = None) -> dict[str, dict]:
    """Each recommendation's newest fix_applications row by applied_at; none for one never
    applied. Of the given IDs, or of every recommendation of run ``of_run``."""
    ids = _recommendations_in(settings, recommendation_ids, "a", of_run, verification_run_id)
    if ids is None:
        return {}
    ids_in, params = ids
    cutoff = ""
    if verification_run_id is not None:
        cutoff = f" AND applied_at < (SELECT started_at FROM {figure_runs(settings)} WHERE run_id = :verified_by)"
        params["verified_by"] = verification_run_id
    # A store created before uc 1.83 lacks proposal_hash. Read the existing columns
    # without requiring a migration just to inspect old RT-1 verdicts.
    rows = _rows_or_empty(
        settings,
        "SELECT * FROM (SELECT a.*, COUNT(*) OVER (PARTITION BY recommendation_id, applied_at) AS application_ties, "
        "ROW_NUMBER() OVER "
        "(PARTITION BY recommendation_id ORDER BY applied_at DESC) AS n "
        f"FROM {settings.table('fix_applications')} a WHERE recommendation_id {ids_in}{cutoff}) t WHERE n = 1",
        params,
    )
    return {row["recommendation_id"]: row for row in rows}


def _legacy_verdict_candidate(row: dict) -> bool:
    """A legacy retest commits its own verdict before its status changes."""
    if row["retest_status"] is None:
        # Preserve validation of orphaned rows. Without a start or a version
        # they cannot pass the application checks in with_fix_state.
        return row["retest_started_at"] is None and row["actual_version"] is None
    if row["retest_status"] in ("succeeded", "partial"):
        return True
    if row["retest_status"] != "running":
        return False
    try:
        record = json.loads(row.get("retest_record") or "null")
    except (TypeError, ValueError):
        return False
    if (not isinstance(record, dict) or record.get("schema_version") != 1
            or not row["actual_version"] or record.get("target_version") != row["actual_version"]
            or row["actual_version"] != row["before_version"]
            or not isinstance(record.get("recommendation_ids"), list)
            or row["recommendation_id"] not in record["recommendation_ids"]
            or not isinstance(record.get("fixes"), list)):
        return False
    baselines = [fix.get("before_run_id") for fix in record["fixes"]
                 if isinstance(fix, dict) and fix.get("recommendation_id") == row["recommendation_id"]]
    return baselines == [row["before_run_id"]]


def newest_verifications(settings: EvalSettings, recommendation_ids: list[str],
                         of_run: str | None = None, *, verification_run_id: str | None = None) -> dict[str, dict]:
    """Each recommendation's verification from its newest-started eligible legacy retest. By start, not
    verified_at: a retest started before a re-application may publish after a newer one, and the
    newer one is what speaks for that application. Ties: verified_at, then the larger run ID.
    Of the given IDs, or of every recommendation of run ``of_run``."""
    candidates = verification_candidates(settings, recommendation_ids, of_run, verification_run_id=verification_run_id)
    return {key: row for key, row in candidates.items() if row["legacy_pair"]}


def _superseded_verifications(settings: EvalSettings, candidates: dict[str, dict]) -> set[str]:
    """A committed claim still occupies its rank if the mutable verification was deleted.

    Only look for contenders at or after the oldest winner. The string match on a
    fixed-width digest is a prefilter, never proof. A claim can veto a row here;
    only the caller's full publication check can authorize one.
    """
    if not candidates:
        return set()
    params = {f"key{i}": key for i, key in enumerate(candidates)}
    matches = " OR ".join(f"instr(publication_meta_json, :{name}) > 0" for name in params)
    params["since"] = min(as_datetime(row["retest_started_at"]) for row in candidates.values())
    claims = execute(
        settings,
        f"SELECT run_id, started_at, publication_meta_json FROM {figure_runs(settings)} "
        "WHERE status IN ('succeeded', 'partial') AND publication_id IS NOT NULL "
        f"AND (started_at IS NULL OR started_at >= :since) AND ({matches})", params,
    )
    blocked = set()
    for run in claims:
        try:
            meta = json.loads(run["publication_meta_json"], object_pairs_hook=unique_fields)
            for pin in meta["verification_proofs"]:
                key = pin["recommendation_id"]
                row = candidates.get(key)
                if not row or run["run_id"] == row["retest_run_id"]:
                    continue
                start = as_datetime(run["started_at"])
                verified = as_datetime(pin["verified_at"])
                if (not start or not verified or (start, verified, run["run_id"]) > (
                        as_datetime(row["retest_started_at"]), as_datetime(row["verified_at"]), row["retest_run_id"])):
                    blocked.add(key)
        except (KeyError, TypeError, ValueError, OverflowError):
            # Malformed metadata cannot establish a safe ordering for these keys.
            blocked.update(key for key in candidates if key in run["publication_meta_json"])
    return blocked


def verification_candidates(settings: EvalSettings, recommendation_ids: list[str],
                            of_run: str | None = None, *, verification_run_id: str | None = None) -> dict[str, dict]:
    """Rank before checking proof. Nonlegacy rows require both complete publications in the caller."""
    if verification_run_id is not None:
        if not of_run:
            return {}
        # Count conflicting rows for this key before restricting to the requested baseline.
        predicate = "v.retest_run_id = :verified_by"
        params = {"verified_by": verification_run_id, "of_run": of_run}
    else:
        ids = _recommendations_in(settings, recommendation_ids, "v", of_run)
        if ids is None:
            return {}
        ids_in, params = ids
        predicate = f"v.recommendation_id {ids_in}"
    # Ignore other physical attempts before ranking. A missing committed claim
    # still vetoes an older verdict via _superseded_verifications below.
    baseline = " AND before_run_id = :of_run" if verification_run_id is not None else ""
    rows = _rows_or_empty(
        settings,
        "SELECT recommendation_id, retest_run_id, before_run_id, selected_revision AS publication_id, improved, regressed, changed, "
        "p_value, must_never_break_breaks, detail_json, result, verified_at, retest_started_at, "
        "before_version, actual_version, retest_record, retest_status, legacy_pair, pair_count, unranked, has_proofs FROM ("
        f"SELECT v.*, {_VERDICT_REVISION} AS selected_revision, "
        "r.status AS retest_status, r.started_at AS retest_started_at, b.status AS before_status, "
        "b.question_set_version AS before_version, "
        "r.question_set_version AS actual_version, get_json_object(r.config_json, '$.retest') AS retest_record, "
        f"({_legacy_run('r')} AND {_legacy_run('b')}) AS legacy_pair, "
        "(get_json_object(to_json(struct(b.*)), '$.publication_id') IS NOT NULL AND "
        "get_json_object(to_json(struct(r.*)), '$.publication_meta_json') IS NOT NULL) AS has_proofs, "
        "COUNT(*) OVER (PARTITION BY v.recommendation_id, v.retest_run_id) AS pair_count, "
        "MAX(CASE WHEN r.started_at IS NULL THEN 1 ELSE 0 END) OVER (PARTITION BY v.recommendation_id) AS unranked, "
        "ROW_NUMBER() OVER (PARTITION BY v.recommendation_id "
        "ORDER BY r.started_at DESC NULLS LAST, v.verified_at DESC, v.retest_run_id DESC) AS n "
        f"FROM {settings.table('verifications')} v LEFT JOIN {figure_runs(settings)} r "
        f"ON r.run_id = v.retest_run_id LEFT JOIN {figure_runs(settings)} b "
        f"ON b.run_id = v.before_run_id WHERE {predicate} AND {_selected_verification()} "
        "AND (r.run_id IS NULL OR r.status IN ('succeeded', 'partial', 'running'))) "
        f"t WHERE n = 1 AND pair_count = 1 AND before_status IN ('succeeded', 'partial'){baseline}",
        params,
    )
    candidates = {}
    for row in rows:
        row["legacy_pair"] = _coerce_bool(row["legacy_pair"]) is True
        if row["legacy_pair"] and not _legacy_verdict_candidate(row):
            continue
        candidates[row["recommendation_id"]] = row
    if verification_run_id is None:
        ranked = {k: row for k, row in candidates.items() if _coerce_bool(row["has_proofs"]) is True
                  and not row["unranked"]}
        for key in _superseded_verifications(settings, ranked):
            del candidates[key]
    return candidates


def retests_going(settings: EvalSettings) -> list[dict]:
    """Queued or running retests: run_id, started_at and their recommendation IDs' JSON."""
    return _rows_or_empty(
        settings,
        f"SELECT run_id, started_at, get_json_object(config_json, '$.retest.recommendation_ids') "
        f"AS retest_of FROM {figure_runs(settings)} WHERE status IN ('queued', 'running') "
        "AND get_json_object(config_json, '$.retest') IS NOT NULL",
        {},
    )


def runs_going(settings: EvalSettings, eval_identity: str) -> list[str]:
    """The run IDs queued or running for the identity."""
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id FROM {figure_runs(settings)} WHERE eval_identity = :eval_identity "
        "AND status IN ('queued', 'running') ORDER BY run_id",
        {"eval_identity": eval_identity},
    )
    return [row["run_id"] for row in rows]


def runs_going_for_set(settings: EvalSettings, question_set_ref: str) -> list[dict]:
    """The runs of one question set whose rows read queued or running, with their job run IDs (POST
    /runs' 409 run_going): run_id, job_run_id. Chat's interactive runs aren't among them (figure_runs)."""
    return _rows_or_empty(
        settings,
        f"SELECT run_id, job_run_id FROM {figure_runs(settings)} WHERE question_set_ref = :question_set_ref "
        "AND status IN ('queued', 'running') ORDER BY run_id",
        {"question_set_ref": question_set_ref},
    )


def _config_of(config_json: object) -> dict:
    """A run's config_json as a dict; an unreadable one is an empty dict (its run still counts, with no asks)."""
    if not isinstance(config_json, str):
        return {}
    try:
        value = json.loads(config_json)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def recent_run_configs(settings: EvalSettings, question_set_ref: str | None, limit: int = 50) -> list[dict]:
    """The config_json of the newest runs, newest first (the last-used asking group, and each run's
    asking_runs record). With ``question_set_ref``, only that question set's runs. Chat's interactive runs aren't among them."""
    where, params = " WHERE started_at IS NOT NULL", {}
    if question_set_ref is not None:
        where += " AND question_set_ref = :question_set_ref"
        params = {"question_set_ref": question_set_ref}
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, started_at, config_json FROM {figure_runs(settings)}{where} "
        f"ORDER BY started_at DESC LIMIT {int(limit)}",
        params,
    )
    return [_config_of(row.get("config_json")) for row in rows]


def recent_run_starts(settings: EvalSettings, limit: int = 200) -> list[tuple[object, dict]]:
    """(started_at, config_json as a dict) of the newest runs, newest first: the scope's last-used asking group is
    the newest run's of the scope, so the start time decides it against a generate run's (asking.last_used_in_scope)."""
    rows = _rows_or_empty(
        settings,
        f"SELECT run_id, started_at, config_json FROM {figure_runs(settings)} WHERE started_at IS NOT NULL "
        f"ORDER BY started_at DESC LIMIT {int(limit)}",
        {},
    )
    return [(as_datetime(row.get("started_at")), _config_of(row.get("config_json"))) for row in rows]


def running_asks(settings: EvalSettings) -> list[tuple[int | None, dict]]:
    """Each run whose row reads queued or running, as (job_run_id, config_json): the one-run-per-group guard
    reads its asking groups, and the job run's end, through the Jobs API."""
    rows = _rows_or_empty(
        settings,
        f"SELECT job_run_id, config_json FROM {figure_runs(settings)} WHERE status IN ('queued', 'running')",
        {},
    )
    return [(row.get("job_run_id"), _config_of(row.get("config_json"))) for row in rows]


def run_config_of(settings: EvalSettings, run_id: str) -> dict:
    """A run's config_json as a dict (a retest asks as the groups its before run asked as); {} when unread."""
    return _config_of(run_config(settings, run_id))


def _one_kind(settings: EvalSettings, kind: str) -> str:
    """Runs whose question rows are all of ``kind`` (a contract set kind, never caller text)."""
    if kind not in ("target", "must_never_break"):
        raise ValueError(f"kind: {kind!r}")
    return (f"run_id IN (SELECT run_id FROM {settings.table('questions')} GROUP BY run_id "
            f"HAVING MIN(kind) = '{kind}' AND MAX(kind) = '{kind}')")


def last_finished_run(settings: EvalSettings, scope_key: str, kind: str, before: datetime) -> dict | None:
    """uc 1.19 fix_applications.before_run_id: the newest run of the set (scope key and kind),
    succeeded or partial, finished at or before ``before``, that isn't a retest (uc 1.20)."""
    rows = _with_run_columns(
        settings,
        lambda columns: f"SELECT {columns} FROM {figure_runs(settings)} "
        "WHERE scope IS NOT NULL AND replace(scope, '-', '_') = :scope_key "
        "AND status IN ('succeeded', 'partial') AND finished_at IS NOT NULL AND finished_at <= :before "
        f"AND {_not_retest()} AND {_one_kind(settings, kind)} "
        "ORDER BY finished_at DESC, run_id DESC LIMIT 1",
        {"scope_key": scope_key, "before": before},
    )
    return rows[0] if rows else None


def newest_guard_run(settings: EvalSettings, scope_key: str) -> dict | None:
    """The set's newest must-never-break run, succeeded or partial, that isn't a retest: the
    dataset a retest pairs with (uc 1.20 config_json.retest.must_never_break_ref)."""
    rows = _with_run_columns(
        settings,
        lambda columns: f"SELECT {columns} FROM {figure_runs(settings)} "
        "WHERE scope IS NOT NULL AND replace(scope, '-', '_') = :scope_key "
        f"AND status IN ('succeeded', 'partial') AND {_not_retest()} "
        f"AND {_one_kind(settings, 'must_never_break')} "
        "ORDER BY started_at DESC, run_id DESC LIMIT 1",
        {"scope_key": scope_key},
    )
    return rows[0] if rows else None


def _recommendation_parent(settings: EvalSettings) -> str:
    # An orphan still competes for the ID, so keep it until uniqueness has been checked.
    return (f"FROM (SELECT {_RECOMMENDATION_COLUMNS} FROM {settings.table('recommendations')} "
            "WHERE recommendation_id = :recommendation_id) f "
            f"LEFT JOIN {figure_runs(settings)} r ON r.run_id = f.run_id")


def _recommendation_rows(settings: EvalSettings, recommendation_id: str, *, download: bool) -> list[dict]:
    """Count download candidates before either filtering parents or expanding legacy group bindings."""
    legacy = _legacy_run("r")
    if download:
        origin = ("COUNT(*) OVER () AS source_count, r.run_id AS parent_id, "
                  f"CASE WHEN {legacy} THEN 1 ELSE 0 END AS legacy, "
                  "get_json_object(to_json(struct(r.*)), '$.publication_id') AS revision, ")
        guard = ""
    else:
        origin = "1 AS legacy, "
        guard = f"WHERE {legacy}"
    source = (
        f"SELECT f.*, {origin}r.eval_identity, r.repeats, get_json_object(r.config_json, '$.eval_principal') AS principal, "
        "get_json_object(r.config_json, '$.eval_principal_name') AS principal_name, "
        "get_json_object(r.config_json, '$.asking_groups') AS asking_groups, "
        "get_json_object(r.config_json, '$.persona_access') AS persona_access "
        f"{_recommendation_parent(settings)} {guard}"
    )
    return _rows_or_empty(
        settings,
        "SELECT f.*, q.question_id, q.persona AS member_persona, o.repeat, o.persona, o.run_as, "
        "get_json_object(o.observation, '$.persona') AS doc_persona, "
        "get_json_object(o.observation, '$.identity') AS doc_identity, "
        "get_json_object(o.observation, '$.run_as') AS doc_run_as "
        f"FROM ({source}) f "
        f"LEFT JOIN {settings.table('questions')} q ON q.run_id = f.run_id AND f.legacy = 1 AND f.eval_identity = 'group' "
        "AND instr(f.expected_effect_json, '\"' || q.question_id || '\"') > 0 "
        f"LEFT JOIN {settings.table('observations')} o ON o.run_id = q.run_id "
        f"AND o.question_id = q.question_id AND {plain_ask('o')}",
        {"recommendation_id": recommendation_id},
    )


def recommendation(settings: EvalSettings, recommendation_id: str) -> dict | None:
    """Actions remain legacy-only, including for an owner who otherwise needs no run detail."""
    rows = _recommendation_rows(settings, recommendation_id, download=False)
    return _legacy_recommendation(rows) if rows else None


def artifact_source(settings: EvalSettings, recommendation_id: str) -> tuple[dict, str | None] | None:
    """One legacy row with bindings, or a marked candidate that still needs its exact publication proved."""
    rows = _recommendation_rows(settings, recommendation_id, download=True)
    if not rows:
        return None
    first = rows[0]
    if first["source_count"] != 1 or first["parent_id"] is None:
        return None
    if first["legacy"] == 1:
        return _legacy_recommendation(rows), None
    revision = first["revision"]
    if not isinstance(revision, str) or not re.fullmatch("[0-9a-f]{64}", revision):
        return None
    return {k: first[k] for k in _RECOMMENDATION_COLUMNS.split(", ")}, revision


def artifact_run(settings: EvalSettings, candidate: dict) -> dict | None:
    """Recheck the mutable row and its unique parent together after reading the pinned evidence."""
    # r.* preserves the actual marker types (and omissions on older schemas). Use the parent's
    # run_id so a now-orphaned recommendation cannot match the original candidate.
    fields = ", ".join(f"f.{key}" for key in _RECOMMENDATION_COLUMNS.split(", ") if key != "run_id")
    rows = _rows_or_empty(
        settings, f"SELECT r.*, {fields} {_recommendation_parent(settings)}",
        {"recommendation_id": candidate["recommendation_id"]},
    )
    if len(rows) != 1 or any(rows[0][key] != value for key, value in candidate.items()):
        return None
    keys = ("run_id", "status", "eval_identity", "repeats", "config_json", *_PUBLICATION_COLUMNS)
    return {key: rows[0].get(key) for key in keys}


def _legacy_recommendation(rows: list[dict]) -> dict:
    first = rows[0]
    result = {k: first[k] for k in _RECOMMENDATION_COLUMNS.split(", ")}
    if first["eval_identity"] == "group":
        config = {"eval_principal": first["principal"], "eval_principal_name": first["principal_name"],
                  "persona_access": _json_text(first["persona_access"])}
        if first["asking_groups"] is not None:
            config["asking_groups"] = _json_text(first["asking_groups"])
        result["_group_run"] = {"eval_identity": "group", "config_json": config, "repeats": first["repeats"]}
        result["_bindings"] = [
            {"question_id": r["question_id"], "member_persona": r["member_persona"], "repeat": r["repeat"],
             "persona": r["persona"], "run_as": r["run_as"], "observation": _origin(r)}
            for r in rows if r["repeat"] is not None
        ]
    return result


def read_volume_text(path: str) -> str | None:
    """A file in a Unity Catalog volume, as the app SP; None when it doesn't exist."""
    data = read_volume_bytes(path)
    return data.decode("utf-8", errors="replace") if data is not None else None


def read_volume_bytes(path: str) -> bytes | None:
    """Exact bytes for publication integrity checks, before any decoding."""
    from databricks.sdk.errors import NotFound

    try:
        response = get_service_principal_client().files.download(path)
    except NotFound:
        return None
    return response.contents.read()
