"""SQL and volume access for the store: protocols, identifier quoting, and Databricks SDK adapters."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Protocol

_IDENT = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,254}$")


# G13 (benchmark 1.57 excluded_detail): a failed statement's structured detail, parsed from the warehouse's own error text
# at the raise. Closed vocabularies only: the condition is the bracketed name the message leads with, the SQLSTATE its five
# characters, and for a permission error the privilege and the securable it names (kind and identifier). The message itself
# stays on the exception and is never stored, shown or counted; no data value is ever read from it.
PERMISSION_CONDITIONS = frozenset({"INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED"})
# The condition is the bracket the message opens with (after the SDK's "<Class>: " prefix, as execute writes it), its
# subclass included (UNRESOLVED_COLUMN.WITH_SUGGESTION). A bracket later in the message (an echoed statement, a value) is
# never read: the walk's route_error:SqlError rows had no condition, the subclass's dot having stopped the match.
_CONDITION = re.compile(r"\s*(?:[A-Za-z][A-Za-z0-9_]{0,63}:\s*)?\[([A-Z][A-Z0-9_]{2,63}(?:\.[A-Z][A-Z0-9_]{1,63})?)\]")
_SQLSTATE = re.compile(r"SQLSTATE:\s*([0-9A-Z]{5})\b")
_PRIVILEGE = re.compile(r"\b(USE CATALOG|USE SCHEMA|SELECT|BROWSE|MODIFY|EXECUTE|CREATE TABLE|CREATE SCHEMA)\b", re.I)
_SECURABLE = re.compile(r"\bon (catalog|schema|table|view|metric view|function|volume) '?`?([A-Za-z0-9_][A-Za-z0-9_.-]{0,254})`?'?",
                        re.I)
SECURABLE_KINDS = ("catalog", "schema", "table", "view", "metric view", "function", "volume")


def sql_error_detail(message: str, *, access_denied: bool = False) -> dict:
    """The closed detail of a failed statement: ``condition``, ``sqlstate``, and for a permission condition the
    ``privilege`` and the ``securable_kind`` and ``securable_name`` it names. A key a message doesn't state is absent."""
    detail: dict = {}
    found = _CONDITION.match(message or "")
    condition = found.group(1) if found else ("PERMISSION_DENIED" if access_denied else None)
    if condition is not None:
        detail["condition"] = condition
    state = _SQLSTATE.search(message or "")
    if state is not None:
        detail["sqlstate"] = state.group(1)
    if condition in PERMISSION_CONDITIONS or access_denied:
        privilege = _PRIVILEGE.search(message or "")
        if privilege is not None:
            detail["privilege"] = privilege.group(1).upper()
        securable = _SECURABLE.search(message or "")
        if securable is not None:
            detail["securable_kind"] = securable.group(1).lower()
            detail["securable_name"] = securable.group(2)
    return detail


class SqlError(Exception):
    """A statement failed on the warehouse. ``access_denied``: the warehouse or the API refused the
    caller (a permission error), as opposed to the statement failing. ``detail``: the closed structured reason
    (``sql_error_detail``), never the message."""

    def __init__(self, message: str = "", *, access_denied: bool = False):
        super().__init__(message)
        self.access_denied = access_denied
        self.detail = sql_error_detail(message, access_denied=access_denied)


@dataclass(frozen=True)
class Param:
    name: str
    value: str | None  # None is SQL NULL
    type: str = "STRING"


@dataclass
class SqlResult:
    columns: list[dict] = field(default_factory=list)  # {name, type_text}
    rows: list[list] = field(default_factory=list)  # values as the API returns them (strings)
    # Why the transport's result isn't shown complete, or None. StatementExecutionExecutor sets it
    # from the manifest and chunks before discarding them (read_lineage review r1); a reader that
    # must have every row (SqlSystemTables) refuses a result that carries one.
    incomplete: str | None = None

    def dicts(self) -> list[dict]:
        names = [c["name"] for c in self.columns]
        return [dict(zip(names, r)) for r in self.rows]


def has_result_shape(result: SqlResult) -> bool:
    """A transported row must have exactly one value per declared, typed column."""
    columns, rows = result.columns, result.rows
    return (isinstance(columns, list) and isinstance(rows, list)
            and (not rows or bool(columns))
            and all(isinstance(c, dict) and isinstance(c.get("name"), str)
                    and isinstance(c.get("type_text"), str) for c in columns)
            and all(isinstance(row, list) and len(row) == len(columns) for row in rows))


class SqlExecutor(Protocol):
    def execute(self, sql: str, params: list[Param] = ()) -> SqlResult: ...


class Files(Protocol):
    def read_bytes(self, path: str) -> bytes: ...

    def write_bytes(self, path: str, data: bytes) -> None: ...


def ident(name: str) -> str:
    """A back-quoted identifier; anything that isn't a plain name is refused."""
    if not _IDENT.match(name or ""):
        raise ValueError(f"not a valid identifier: {name!r}")
    return f"`{name}`"


def literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


class StatementExecutionExecutor:
    """Runs statements on a SQL warehouse through the Statement Execution API."""

    def __init__(self, workspace_client, warehouse_id: str, *, poll_s: float = 1.0, sleep=time.sleep):
        self.w = workspace_client
        self.warehouse_id = warehouse_id
        self.poll_s = poll_s
        self.sleep = sleep

    def execute(self, sql: str, params: list[Param] = ()) -> SqlResult:
        """The statement's result; any failure, the SDK's or the transport's included, is a SqlError."""
        try:
            return self._execute(sql, params)
        except OSError as exc:  # every databricks-sdk error, and socket, timeout and permission errors
            from databricks.sdk.errors import PermissionDenied

            denied = isinstance(exc, (PermissionError, PermissionDenied))
            raise SqlError(f"{type(exc).__name__}: {exc}", access_denied=denied) from exc

    def _execute(self, sql: str, params: list[Param]) -> SqlResult:
        from databricks.sdk.service.sql import (
            Disposition,
            Format,
            StatementParameterListItem,
            StatementState,
        )

        resp = self.w.statement_execution.execute_statement(
            statement=sql,
            warehouse_id=self.warehouse_id,
            parameters=[StatementParameterListItem(name=p.name, value=p.value, type=p.type) for p in params] or None,
            wait_timeout="50s",
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
        )
        while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
            self.sleep(self.poll_s)
            resp = self.w.statement_execution.get_statement(resp.statement_id)
        state = resp.status.state if resp.status else None
        if state != StatementState.SUCCEEDED:
            message = resp.status.error.message if resp.status and resp.status.error else str(state)
            raise SqlError(message)
        if sql.startswith("DESCRIBE TABLE ") and not complete_schema_metadata(resp):
            raise SqlError("Incomplete schema metadata")
        columns = []
        if resp.manifest and resp.manifest.schema and resp.manifest.schema.columns:
            columns = [{"name": c.name, "type_text": c.type_text} for c in resp.manifest.schema.columns]
        inline = resp.result.data_array if resp.result else None
        advertised, gap = _advertised_chunks(resp.manifest)
        rows: list = []
        # One loop over every advertised chunk, the initial one included (read_lineage review r2):
        # chunk 0 is the inline result, every later one is fetched. Each must hold data, and its
        # row count, when the manifest states one, must match. Every chunk is still read after a
        # gap, so a reader that doesn't need completeness keeps every row it got.
        for index, stated_rows in advertised:
            if index == 0:
                data = inline
            else:
                chunk = self.w.statement_execution.get_statement_result_chunk_n(resp.statement_id, index)
                data = chunk.data_array if chunk is not None else None
            if not data:
                gap = gap or f"chunk {index} brought no rows"
            elif stated_rows is not None and len(data) != stated_rows:
                gap = gap or f"chunk {index}'s rows differ from its stated count"
            rows.extend(data or [])
        if not advertised and inline:
            gap = gap or "rows no chunk advertised"
            rows.extend(inline)
        return SqlResult(columns, rows, incomplete=gap or _counts_differ(resp.manifest, len(rows)))


def _count(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _advertised_chunks(manifest) -> tuple[list[tuple[int, int | None]], str | None]:
    """(index, the chunk's stated row count or None) for every chunk the manifest advertises, and
    the first reason the manifest doesn't show every row arrived (None when it does so far).

    The list is the manifest's ``chunks`` when it states them (their ``chunk_index`` must run 0 to
    n-1 and n must equal ``total_chunk_count``); otherwise chunks 0 to ``total_chunk_count`` - 1.
    A zero-row result states ``total_row_count`` 0 and ``total_chunk_count`` 0 with no chunk
    listed (the SDK's ``as_dict`` leaves an empty ``chunks`` out): then nothing is advertised and
    it is complete. ``truncated`` must be stated false. An absent or malformed count is unknown,
    never complete."""
    if manifest is None:
        return [(0, None)], "no manifest"
    if manifest.truncated is not False:
        gap = "not stated untruncated"
    elif _count(manifest.total_row_count) is None:
        gap = "no declared row count"
    else:
        gap = None
    total_chunks = _count(manifest.total_chunk_count)
    listed = manifest.chunks or []
    if listed:
        indexes = [_count(c.chunk_index) for c in listed]
        advertised = [(i, _count(c.row_count)) for i, c in zip(indexes, listed) if i is not None]
        if indexes != list(range(len(listed))) or total_chunks != len(listed):
            gap = gap or "the chunk list doesn't match the declared chunk count"
        return advertised, gap
    if total_chunks is None:
        return [(0, None)], gap or "no declared chunk count"
    return [(i, None) for i in range(total_chunks)], gap


def _counts_differ(manifest, received: int) -> str | None:
    if manifest is None or _count(manifest.total_row_count) != received:
        return "the declared row count differs from the rows received"
    return None


def complete_schema_metadata(response) -> bool:
    """The app and jobs need a complete, single inline result before inferring absent columns."""
    manifest, result = response.manifest, response.result
    if not manifest or not manifest.schema or not result or not result.data_array:
        return False
    rows = result.data_array
    if (_count(manifest.total_chunk_count) != 1 or _counts_differ(manifest, len(rows))
            or result.next_chunk_index is not None or result.next_chunk_internal_link is not None
            or result.external_links):
        return False
    _, gap = _advertised_chunks(manifest)
    if gap:
        return False
    for chunk in (result, *(manifest.chunks or [])):
        if any(value is not None and _count(value) != expected for value, expected in (
            (chunk.chunk_index, 0), (chunk.row_offset, 0), (chunk.row_count, len(rows)),
        )):
            return False
    names = [column.name for column in manifest.schema.columns or []]
    width = manifest.schema.column_count
    return (bool(names) and all(isinstance(name, str) and name.strip() for name in names)
            and len(set(names)) == len(names) and (width is None or _count(width) == len(names))
            and all(isinstance(row, list) and len(row) == len(names) for row in rows))


class WorkspaceFiles:
    """Volume files through the SDK Files API."""

    def __init__(self, workspace_client):
        self.w = workspace_client

    def read_bytes(self, path: str) -> bytes:
        return self.w.files.download(path).contents.read()

    def write_bytes(self, path: str, data: bytes) -> None:
        import io

        self.w.files.upload(path, io.BytesIO(data), overwrite=True)
