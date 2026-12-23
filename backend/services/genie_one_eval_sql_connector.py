"""The Genie One Eval store's faster read transport: the Databricks SQL connector over a small pool of open sessions.

The REST Statement Execution API costs about 430 ms a statement on dev's warehouse whatever the statement; the
connector, with its session already open, about 160 ms (measured on the same warehouse, uncached). Only reads use it:
``store._execute`` asks ``select_rows`` first and takes its REST path when that answers None.

The rows it returns are exactly the REST path's: ``_convert`` types only the INT, FLOAT and BOOLEAN types and keeps
every other value as the text the REST API gives (a STRING column's all-digit value stays text; a TIMESTAMP is an ISO
string). A column of any other type, or a value this module can't render as that text, sends the statement to REST.

Never a write: a write whose session failed after the server ran it can't be retried safely, and several engine tables
are append-only. A statement the server refused raises ``StatementError`` as REST's would, and is not retried. A
transport failure (a closed session, a stopped warehouse, a network error) drops that session and answers None, so the
statement goes over REST once; so does a pool that stays full. ``G1E_SQL_TRANSPORT=rest`` turns the connector off.
"""

from __future__ import annotations

import atexit
import logging
import os
import threading
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

logger = logging.getLogger(__name__)

TRANSPORT_ENV = "G1E_SQL_TRANSPORT"
POOL_SIZE = 16  # store._TOGETHER_MAX: one request's reads at once
CHECKOUT_WAIT_S = 2.0  # a pool still full after this sends the statement over REST
IDLE_MAX_S = 300.0  # a session idle longer is closed and reopened (a stopped warehouse ends its sessions)
STATEMENT_TIMEOUT_S = 120  # store._POLL_DEADLINE_S, enforced by the warehouse

# The connector's type names (cursor.description) whose values this module renders as the REST path gives them.
_INT = {"tinyint", "smallint", "int", "integer", "bigint", "long", "short", "byte"}
_FLOAT = {"float", "double", "decimal"}
_TEXT = {"string", "varchar", "char"}
_KNOWN = _INT | _FLOAT | _TEXT | {"boolean", "timestamp", "timestamp_ntz", "date", "null", "void"}

_now = time.monotonic  # the pool's clock (the tests set it)

# A server error that means the session is gone, not that the statement was refused.
_SESSION_GONE = ("invalid sessionhandle", "session is closed", "invalid operationhandle", "session_not_found")


def enabled() -> bool:
    """Whether reads try the connector: on unless ``G1E_SQL_TRANSPORT`` is ``rest``."""
    return (os.environ.get(TRANSPORT_ENV) or "connector").strip().lower() != "rest"


def wanted(sql: str, schema_check_prefixes: tuple[str, ...]) -> bool:
    """A plain read the connector may run. Schema checks stay on REST: their completeness check reads the REST
    response's manifest (``complete_schema_metadata``)."""
    head = sql.lstrip()
    return enabled() and head[:6].upper() == "SELECT" and not head.startswith(schema_check_prefixes)


class _Unrenderable(Exception):
    """A column type or value with no exact REST rendering: the statement goes over REST."""


class _Pool:
    """At most ``POOL_SIZE`` sessions to one warehouse, each used by one statement at a time."""

    def __init__(self, open_session):
        self._open = open_session
        self._slots = threading.BoundedSemaphore(POOL_SIZE)
        self._lock = threading.Lock()
        self._idle: list[tuple[float, Any]] = []

    def checkout(self):
        """An open session, or None when the pool stays full for ``CHECKOUT_WAIT_S``. Raises what opening raises."""
        if not self._slots.acquire(timeout=CHECKOUT_WAIT_S):
            return None
        try:
            now = _now()
            while True:
                with self._lock:
                    if not self._idle:
                        break
                    since, conn = self._idle.pop()
                if now - since < IDLE_MAX_S:
                    return conn
                _close(conn)
            return self._open()
        except BaseException:
            self._slots.release()
            raise

    def checkin(self, conn, healthy: bool) -> None:
        if healthy:
            with self._lock:
                self._idle.append((_now(), conn))
        else:
            _close(conn)
        self._slots.release()

    def close_all(self) -> None:
        with self._lock:
            idle, self._idle = self._idle, []
        for _, conn in idle:
            _close(conn)


_pools: dict[tuple[str, str], _Pool] = {}
_pools_lock = threading.Lock()
_missing_logged = False
_close_at_exit = False

# Statements whose result has a column the connector can't render as REST does (a struct, map or variant): they
# go straight to REST from then on, rather than paying for a connector read they then discard. Keyed by the SQL
# text (the column types don't depend on the parameters); bounded, and a stale entry only costs the REST read.
_REST_SQL_MAX = 512
_rest_sql: set[str] = set()


def _close(conn) -> None:
    try:
        conn.close()
    except Exception:  # noqa: BLE001 - a session that won't close is dropped all the same
        pass


def _host(ws) -> str | None:
    """The workspace host without its scheme, or None for a client that isn't a configured SDK client (the tests'
    stand-ins have only ``statement_execution``): those read over REST, as before."""
    config = getattr(ws, "config", None)
    host = getattr(config, "host", None)
    if not isinstance(host, str) or not host or not callable(getattr(config, "authenticate", None)):
        return None
    return host.split("://", 1)[-1].rstrip("/")


def _pool(ws, host: str, warehouse_id: str) -> _Pool:
    key = (host, warehouse_id)
    with _pools_lock:
        pool = _pools.get(key)
        if pool is None:
            global _close_at_exit
            if not _close_at_exit:
                # Close the sessions while the interpreter still runs: left to the garbage collector at shutdown,
                # each close fails and logs an ERROR ("sys.meta_path is None, Python is likely shutting down").
                _close_at_exit = True
                atexit.register(reset)
            pool = _pools[key] = _Pool(lambda: _connect(ws, host, warehouse_id))
        return pool


def _quiet_connector_logs() -> None:
    """The connector logs two INFO lines per request (its retry policy and its HTTP client): transport chatter that
    would fill the app log at every read. Warnings and errors still log. A level someone set on purpose stays."""
    connector_logger = logging.getLogger("databricks.sql")
    if connector_logger.level == logging.NOTSET:
        connector_logger.setLevel(logging.WARNING)


def _connect(ws, host: str, warehouse_id: str):
    from databricks import sql

    _quiet_connector_logs()
    from backend._telemetry import PRODUCT_NAME, PRODUCT_VERSION

    return sql.connect(
        server_hostname=host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        # The SDK client's own auth (the app service principal's OAuth), asked for headers on each request, so a
        # refreshed token is used as soon as the SDK has one.
        credentials_provider=lambda: ws.config.authenticate,
        session_configuration={"STATEMENT_TIMEOUT": str(STATEMENT_TIMEOUT_S)},
        user_agent_entry=f"{PRODUCT_NAME}/{PRODUCT_VERSION}",
    )


def reset() -> None:
    """Close every pooled session (the tests' isolation, and a clean start)."""
    with _pools_lock:
        pools = list(_pools.values())
        _pools.clear()
    for pool in pools:
        pool.close_all()
    _rest_sql.clear()


def select_rows(ws, warehouse_id: str, sql: str, params: dict[str, Any] | None,
                statement_error: type[Exception]) -> list[dict] | None:
    """The statement's rows over the connector, as the REST path would give them; None sends it over REST.
    Raises ``statement_error`` when the warehouse refused the statement."""
    host = _host(ws)
    if host is None or sql in _rest_sql:
        return None
    try:
        from databricks.sql import exc as sql_exc
    except ImportError:
        global _missing_logged
        if not _missing_logged:
            _missing_logged = True
            logger.warning("Genie One Eval: databricks-sql-connector isn't installed; reading over REST")
        return None
    try:
        parameters = typed_parameters(params)
    except _Unrenderable:
        return None  # a NULL parameter: REST's STRING-typed NULL is the proven one

    pool = _pool(ws, host, warehouse_id)
    try:
        conn = pool.checkout()
    except Exception as exc:  # noqa: BLE001 - a session that won't open: this statement goes over REST
        logger.warning("Genie One Eval: a SQL connector session didn't open (%s); reading over REST",
                       type(exc).__name__)
        return None
    if conn is None:
        logger.warning("Genie One Eval: every SQL connector session was busy; reading over REST")
        return None

    healthy = False
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, parameters)
            rows = cursor.fetchall()
            description = cursor.description or []
        healthy = True
    except sql_exc.ServerOperationError as exc:
        message = str(exc)
        if any(marker in message.lower() for marker in _SESSION_GONE):
            logger.warning("Genie One Eval: a SQL connector session had ended; reading over REST")
            return None
        healthy = True  # the session is fine; the warehouse refused this statement, as it would over REST
        raise statement_error(f"FAILED: {message}") from exc
    except sql_exc.Error as exc:
        logger.warning("Genie One Eval: the SQL connector failed (%s); reading over REST", type(exc).__name__)
        return None
    finally:
        pool.checkin(conn, healthy)

    try:
        return render(description, rows)
    except _Unrenderable as why:
        logger.info("Genie One Eval: a result the connector can't render as REST does (%s); reading over REST", why)
        if len(_rest_sql) >= _REST_SQL_MAX:
            _rest_sql.clear()
        _rest_sql.add(sql)
        return None


def typed_parameters(params: dict[str, Any] | None) -> list | None:
    """The named parameters typed as ``store._parameter`` types them for REST: bool BOOLEAN, int BIGINT, datetime
    TIMESTAMP, anything else its ``str()`` as STRING. A None raises ``_Unrenderable``: the connector's
    ``StringParameter(None)`` would send the text 'None', and its VOID isn't REST's STRING-typed NULL."""
    if not params:
        return None
    from databricks.sql.parameters import BigIntegerParameter, BooleanParameter, StringParameter, TimestampParameter

    out = []
    for name, value in params.items():
        if value is None:
            raise _Unrenderable("a NULL parameter")
        if isinstance(value, bool):
            out.append(BooleanParameter(value, name=name))
        elif isinstance(value, int):
            out.append(BigIntegerParameter(value, name=name))
        elif isinstance(value, datetime):
            out.append(TimestampParameter(value, name=name))
        else:
            out.append(StringParameter(str(value), name=name))
    return out


def render(description, rows) -> list[dict]:
    """Rows as the REST path's ``_execute`` gives them: a dict per row, typed only where ``store._convert`` types."""
    columns = [(d[0], str(d[1] or "").lower()) for d in description]
    for name, type_name in columns:
        if type_name not in _KNOWN:
            raise _Unrenderable(f"column type {type_name}")
    return [{name: _value(value, type_name) for (name, type_name), value in zip(columns, tuple(row))}
            for row in rows]


def _value(value: Any, type_name: str) -> Any:
    if value is None:
        return None
    if type_name in _INT:
        return int(value)
    if type_name in _FLOAT:
        return float(value)
    if type_name == "boolean":
        return bool(value)
    if type_name in _TEXT:
        if not isinstance(value, str):
            raise _Unrenderable(f"{type(value).__name__} in a {type_name} column")
        return value
    if type_name in ("timestamp", "timestamp_ntz"):
        return rest_timestamp(value)
    if type_name == "date":
        if isinstance(value, date) and not isinstance(value, datetime):
            return value.isoformat()
        raise _Unrenderable(f"{type(value).__name__} in a date column")
    if isinstance(value, (Decimal, float, int, bool, str)):
        return value
    raise _Unrenderable(f"{type(value).__name__} in a {type_name} column")


def rest_timestamp(value: Any) -> str:
    """A TIMESTAMP as the REST API's JSON_ARRAY text gives it: ISO 8601 in UTC with a ``Z`` and always exactly
    three fraction digits, truncated to the millisecond, never rounded (``…:12.000Z``, ``.123456`` → ``.123Z``,
    ``.999999`` → ``.999Z``). Read off the dev warehouse over REST."""
    if not isinstance(value, datetime):
        raise _Unrenderable(f"{type(value).__name__} in a timestamp column")
    moment = value.astimezone(UTC) if value.tzinfo else value
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%S')}.{moment.microsecond // 1000:03d}Z"
