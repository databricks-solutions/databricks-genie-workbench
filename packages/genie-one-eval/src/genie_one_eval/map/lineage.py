"""Tables a statement read, from ``system.access.table_lineage``.

Read as the app service principal through the guarded executor, like the other system tables
(``tracing/gateway_join.py``): a refusal is ``PermissionError``, any other failure ``OSError``.
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from genie_one_eval.store.sql import SqlExecutor
from genie_one_eval.tracing.gateway_join import SqlSystemTables, _ts

LINEAGE_TABLE = "system.access.table_lineage"
_LINEAGE_SQL = (
    "SELECT statement_id, source_table_full_name, event_time FROM system.access.table_lineage "
    "WHERE statement_id IN ({ids}) AND source_table_full_name IS NOT NULL"
)


class LineageReader(Protocol):
    def tables_read(self, statement_ids: list[str]) -> list[dict]:
        """Rows ``{statement_id, source_table_full_name, event_time}``; PermissionError when the
        table can't be read, OSError on any other failure."""
        ...


class SqlLineage:
    def __init__(self, executor: SqlExecutor):
        self._tables = SqlSystemTables(executor)

    def tables_read(self, statement_ids: list[str]) -> list[dict]:
        if not statement_ids:
            return []
        return self._tables._by_ids(LINEAGE_TABLE, _LINEAGE_SQL, statement_ids)


class FakeLineage:
    """Lineage rows in memory; ``denied`` raises PermissionError, ``failing`` OSError."""

    def __init__(self, rows: list[dict] = (), *, denied: bool = False, failing: bool = False):
        self.rows, self.denied, self.failing = list(rows), denied, failing
        self.calls: list[list[str]] = []

    def tables_read(self, statement_ids: list[str]) -> list[dict]:
        self.calls.append(sorted(statement_ids))
        if self.denied:
            raise PermissionError(LINEAGE_TABLE)
        if self.failing:
            raise OSError(f"{LINEAGE_TABLE}: read failed")
        return [r for r in self.rows if r.get("statement_id") in set(statement_ids)]


def event_time(row: dict) -> datetime | None:
    return _ts(row.get("event_time"))
