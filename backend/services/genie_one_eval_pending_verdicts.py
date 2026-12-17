"""The pending verdict writes in Lakebase (option 1; mlflow_conventions 1.45
assessments.human_verdict.pending_store).

MLflow is the one record of a person's verdict. The Unity Catalog trace store shows a write late, so the package's
``tracing/verdict.py`` lays the write MLflow acknowledged over its read (read your writes, B28i) through one port,
``PendingWrites``. This module is the app's implementation of that port: rows in ``genie.g1e_pending_verdicts``, which
every app process and every restart reads. The package never imports this module; the app installs it at startup.

- Lakebase not configured (no ``LAKEBASE_HOST``): nothing is installed, and the package's in-process store is the
  fallback (one process, lost on restart), as ``services/lakebase.py`` falls back.
- Lakebase configured but not connected, or a statement failing: every call raises ``PendingWritesUnavailable``, so the
  verdict read or write fails as an MLflow failure does (the routes' 502). Never the in-process fallback: another
  process couldn't see what it held, and the read would be wrong there.

The verdict calls run on worker threads (``run_in_threadpool``, ``asyncio.to_thread``, the live ask's bounded reads), and
the pool is the app's asyncpg pool on its event loop, so each call is run on that loop and waited for, bounded.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable
from datetime import UTC, datetime

from genie_one_eval.tracing.verdict import Pending, PendingWrites, PendingWritesUnavailable, set_pending_writes

logger = logging.getLogger(__name__)

TABLE = "genie.g1e_pending_verdicts"
CALL_TIMEOUT_S = 5.0  # a pending-store call is one short statement; past this the verdict call fails, as MLflow's would

CREATE_TABLE = f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        trace_id        TEXT NOT NULL,
        source_id       TEXT NOT NULL,
        verdict         TEXT NOT NULL,
        assessment_id   TEXT NOT NULL,
        acknowledged_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (trace_id, source_id)
    )
"""


class LakebasePendingWrites(PendingWrites):
    """The port over Lakebase. ``pool_of`` gives the connected pool or None (``lakebase.connected_pool``, read at each
    call, so a pool recreated on token refresh is the one used); ``loop`` is the app's event loop."""

    def __init__(self, *, pool_of: Callable[[], object | None], loop: asyncio.AbstractEventLoop):
        self._pool_of = pool_of
        self._loop = loop

    def _run(self, work: Callable[[object], object]):
        pool = self._pool_of()
        if pool is None:
            raise PendingWritesUnavailable()
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is self._loop:
            raise RuntimeError("a pending verdict call on the app's event loop would block it")  # callers use threads
        try:
            return asyncio.run_coroutine_threadsafe(work(pool), self._loop).result(CALL_TIMEOUT_S)
        except Exception as exc:  # the pool, the statement or the wait: the class only, never the message
            logger.warning("Genie One Eval pending verdicts: Lakebase call failed (%s)", type(exc).__name__)
            raise PendingWritesUnavailable() from None

    def get(self, trace_id: str, source_id: str) -> Pending | None:
        async def read(pool):
            async with pool.acquire() as conn:
                return await conn.fetchrow(
                    f"SELECT trace_id, source_id, verdict, assessment_id, acknowledged_at FROM {TABLE} "
                    "WHERE trace_id = $1 AND source_id = $2", trace_id, source_id)

        row = self._run(read)
        if row is None:
            return None
        at = row["acknowledged_at"]
        return Pending(trace_id=row["trace_id"], source_id=row["source_id"], verdict=row["verdict"],
                       assessment_id=row["assessment_id"],
                       acknowledged_at=at.timestamp() if isinstance(at, datetime) else float(at))

    def put(self, pending: Pending) -> None:
        async def write(pool):
            async with pool.acquire() as conn:
                await conn.execute(
                    f"INSERT INTO {TABLE} (trace_id, source_id, verdict, assessment_id, acknowledged_at) "
                    "VALUES ($1, $2, $3, $4, $5) ON CONFLICT (trace_id, source_id) DO UPDATE SET "
                    "verdict = EXCLUDED.verdict, assessment_id = EXCLUDED.assessment_id, "
                    "acknowledged_at = EXCLUDED.acknowledged_at",
                    pending.trace_id, pending.source_id, pending.verdict, pending.assessment_id,
                    datetime.fromtimestamp(pending.acknowledged_at, tz=UTC))

        self._run(write)

    def drop(self, trace_id: str, source_id: str, assessment_id: str) -> None:
        async def delete(pool):
            async with pool.acquire() as conn:
                await conn.execute(
                    f"DELETE FROM {TABLE} WHERE trace_id = $1 AND source_id = $2 AND assessment_id = $3",
                    trace_id, source_id, assessment_id)

        self._run(delete)


def install(loop: asyncio.AbstractEventLoop) -> None:
    """At startup, after ``lakebase.init_pool``: with Lakebase configured, the Lakebase store, whether or not it has
    connected yet (it fails closed until it does); without, the package's in-process fallback."""
    from backend.services import lakebase

    if not os.environ.get("LAKEBASE_HOST"):
        set_pending_writes(None)
        logger.info("Genie One Eval pending verdicts: no Lakebase configured; kept in this process")
        return
    set_pending_writes(LakebasePendingWrites(pool_of=lakebase.connected_pool, loop=loop))
    logger.info("Genie One Eval pending verdicts: kept in Lakebase (%s)", TABLE)
