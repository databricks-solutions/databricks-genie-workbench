"""Genie One Eval's additive schema step at app startup (decision CD1).

The app runs the same step the evaluation job runs in a run's prepare: ``ensure_tables`` from
``genie_one_eval.store.ddl``. It creates missing tables and appends missing columns as nullable,
and never drops, renames or narrows anything. It runs in the background; readers must still
handle older tables. Publication and job starts wait for a confirmed compatible release.

It runs once per process, as a background task: startup never waits for it. A failure is logged
with the step and the exception class only, never the message; reads keep working on the columns
that exist.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time

from genie_one_eval import app_settings
from genie_one_eval.store.ddl import (
    PUBLICATION_STORAGE,
    RUNTIME_TABLES,
    ensure_tables,
    table_name,
)
from genie_one_eval.store.sql import Param, SqlResult

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings, load_settings

logger = logging.getLogger(__name__)

# A statement already submitted may finish after this bound. Do not submit the rest of the upgrade.
STARTUP_TIMEOUT_S = 240.0

# Release boundary, not a workspace setting. The reader/rollback build leaves this off.
# Enable only in the matching writer build, after verifying both job packages at cutover.
WRITERS_ENABLED = True
_writers_ready = False
_REQUIRED_COLUMNS = {("benchmark_decisions", "coverage_json"), ("fix_applications", "proposal_hash")}

_claim_lock = threading.Lock()
_claimed = False
_background: set[asyncio.Task] = set()


class AppExecutor:
    """The SqlExecutor ``ensure_tables`` takes, over the app's own ``store.execute``: the app SP on the
    app's SQL warehouse, the same path every other app read and write takes. It keeps the first two
    words of the last statement, the step a failure names (never a catalog, schema or value)."""

    def __init__(self, settings: EvalSettings, *, deadline: float | None = None):
        self.settings = settings
        self.step = "start"
        self._deadline = deadline
        self._stopped = threading.Event()

    def stop(self) -> None:
        self._stopped.set()

    def check_active(self) -> None:
        if self._stopped.is_set() or (self._deadline is not None and time.monotonic() >= self._deadline):
            raise TimeoutError("Schema step stopped")

    def execute(self, sql: str, params=()) -> SqlResult:
        self.check_active()
        self.step = " ".join(sql.split()[:2])
        with store.schema_submission_guard(self.check_active):
            rows = store.execute(self.settings, sql, {p.name: p.value for p in params} or None)
        columns = [{"name": name, "type_text": ""} for name in rows[0]] if rows else []
        return SqlResult(columns=columns, rows=[list(row.values()) for row in rows])


def _claim() -> bool:
    """True for the first caller in this process, False for every later one."""
    global _claimed
    with _claim_lock:
        if _claimed:
            return False
        _claimed = True
        return True


def writers_ready() -> bool:
    return _writers_ready


def _ensure_and_confirm(executor: AppExecutor) -> list[str]:
    """Read back both columns after DDL, including nullability (not in DESCRIBE TABLE)."""
    settings = executor.settings
    added = ensure_tables(executor, settings.catalog, settings.schema, RUNTIME_TABLES)
    # Publishing is on unless an admin turned it off, so the app creates its storage here, owned by the app like
    # every other engine table (additive only; the runner's own check at prepare then finds it in place).
    if app_settings.read_publication_writer(executor, settings.catalog, settings.schema):
        added += ensure_tables(executor, settings.catalog, settings.schema, PUBLICATION_STORAGE)
    columns = table_name(settings.catalog, "information_schema", "columns")
    rows = executor.execute(
        f"{store.SCHEMA_CHECK_SELECT} FROM {columns} "
        "WHERE table_schema = lower(:schema) AND ("
        "(table_name = 'benchmark_decisions' AND column_name = 'coverage_json') OR "
        "(table_name = 'fix_applications' AND column_name = 'proposal_hash'))",
        [Param("schema", settings.schema)],
    ).dicts()
    confirmed = {(r["table_name"], r["column_name"]) for r in rows
                 if r["data_type"] == "STRING" and r["is_nullable"] == "YES"}
    if len(rows) != len(_REQUIRED_COLUMNS) or confirmed != _REQUIRED_COLUMNS:
        raise RuntimeError("Unconfirmed benchmark storage")
    return added


async def ensure_schema_at_startup(settings: EvalSettings | None = None) -> None:
    """The additive schema step, once per process. Never raises: a failure is logged and startup goes on."""
    global _writers_ready
    settings = settings or load_settings()
    if not (settings.enabled and settings.configured):
        logger.debug("Genie One Eval: schema step skipped (eval is off or not configured)")
        return
    if not _claim():
        return
    _writers_ready = False
    executor = AppExecutor(settings, deadline=time.monotonic() + STARTUP_TIMEOUT_S)
    try:
        added = await asyncio.wait_for(asyncio.to_thread(_ensure_and_confirm, executor), STARTUP_TIMEOUT_S)
        # Only this task can open the gate. A thread returning after timeout cannot.
        executor.check_active()
        _writers_ready = WRITERS_ENABLED
        logger.info("Genie One Eval: schema ensured (%d column(s) added: %s)", len(added), ", ".join(added) or "none")
        logger.info("Genie One Eval: benchmark storage confirmed; writers %s", "ready" if _writers_ready else "held")
    except Exception as exc:  # noqa: BLE001 - keep reads available; never expose warehouse diagnostics
        logger.warning(
            "Genie One Eval: schema step failed at %r (%s); reads use the columns that exist",
            executor.step, type(exc).__name__,
        )
    finally:
        executor.stop()


def start_ensure_schema() -> None:
    """Start the step as a background task on the running loop (call from the app's lifespan)."""
    task = asyncio.get_running_loop().create_task(ensure_schema_at_startup())
    _background.add(task)  # keep a reference until it ends
    task.add_done_callback(_background.discard)
