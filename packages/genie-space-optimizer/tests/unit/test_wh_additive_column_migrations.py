"""The shared warehouse additive-column applicator.

``wh_apply_additive_column_migrations`` is what both installers' table
bootstraps and the app trigger path run, so a schema left by an older install
gets new columns before the app reads it.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd

from genie_space_optimizer.common import warehouse
from genie_space_optimizer.optimization.ddl import ADDITIVE_COLUMN_MIGRATIONS

CATALOG, SCHEMA = "cat", "sch"
ITERATIONS = f"{CATALOG}.{SCHEMA}.genie_opt_iterations"
NEW_ITERATION_COLUMNS = {"evaluated_count", "excluded_count", "rolled_back"}


def _all_columns() -> dict[str, set[str]]:
    """Every table already carrying every additive column."""
    tables: dict[str, set[str]] = {}
    for table, col, _ in ADDITIVE_COLUMN_MIGRATIONS:
        tables.setdefault(f"{CATALOG}.{SCHEMA}.{table}", {"run_id"}).add(col.lower())
    return tables


def _fake_warehouse(monkeypatch, columns: dict[str, set[str]], *, alter_fails: set[str] = frozenset(),
                    describe_fails: set[str] = frozenset()):
    calls = {"describe": [], "execute": []}

    def fake_execute(_ws, _wh, sql):
        calls["execute"].append(sql)
        parts = sql.split()
        if parts[:2] == ["ALTER", "TABLE"] and parts[3:5] == ["ADD", "COLUMN"]:
            if parts[5] in alter_fails:
                raise RuntimeError("[PERMISSION_DENIED] User does not have MODIFY")
            columns.setdefault(parts[2], set()).add(parts[5].lower())

    def fake_query(_ws, _wh, sql):
        fqn = sql.split()[-1]
        calls["describe"].append(fqn)
        if fqn in describe_fails:
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND]")
        return pd.DataFrame([{"col_name": c} for c in sorted(columns.get(fqn, set()))])

    monkeypatch.setattr(warehouse, "sql_warehouse_execute", fake_execute)
    monkeypatch.setattr(warehouse, "sql_warehouse_query", fake_query)
    return calls


def test_a_current_schema_issues_no_alter_and_one_describe_per_entry(monkeypatch) -> None:
    calls = _fake_warehouse(monkeypatch, _all_columns())

    result = warehouse.wh_apply_additive_column_migrations(MagicMock(), "wh", CATALOG, SCHEMA)

    assert result == warehouse.ColumnMigrationResult(added=[], missing=[])
    assert calls["execute"] == []
    assert len(calls["describe"]) == len(ADDITIVE_COLUMN_MIGRATIONS)


def test_an_old_schema_gets_its_missing_columns_and_reports_them(monkeypatch) -> None:
    columns = _all_columns()
    columns[ITERATIONS] -= NEW_ITERATION_COLUMNS  # e.g. left by an older install
    calls = _fake_warehouse(monkeypatch, columns)

    result = warehouse.wh_apply_additive_column_migrations(MagicMock(), "wh", CATALOG, SCHEMA)

    assert sorted(result.added) == sorted(f"genie_opt_iterations.{c}" for c in NEW_ITERATION_COLUMNS)
    assert result.missing == []
    assert NEW_ITERATION_COLUMNS <= columns[ITERATIONS]
    alters = [sql for sql in calls["execute"] if " ADD COLUMN " in sql]
    assert {sql.split()[5] for sql in alters} == NEW_ITERATION_COLUMNS
    # Only the touched table is described a second time, to confirm.
    assert len(calls["describe"]) == len(ADDITIVE_COLUMN_MIGRATIONS) + 1


def test_a_column_the_principal_cannot_add_is_reported_missing(monkeypatch) -> None:
    columns = _all_columns()
    columns[ITERATIONS] -= NEW_ITERATION_COLUMNS
    _fake_warehouse(monkeypatch, columns, alter_fails={"rolled_back"})

    result = warehouse.wh_apply_additive_column_migrations(MagicMock(), "wh", CATALOG, SCHEMA)

    assert result.missing == ["genie_opt_iterations.rolled_back"]
    assert sorted(result.added) == ["genie_opt_iterations.evaluated_count", "genie_opt_iterations.excluded_count"]


def test_a_table_that_cannot_be_described_counts_as_missing(monkeypatch) -> None:
    _fake_warehouse(monkeypatch, _all_columns(), describe_fails={ITERATIONS})

    result = warehouse.wh_apply_additive_column_migrations(MagicMock(), "wh", CATALOG, SCHEMA)

    expected = [f"genie_opt_iterations.{col}" for table, col, _ in ADDITIVE_COLUMN_MIGRATIONS
                if table == "genie_opt_iterations"]
    assert result.missing == expected
    assert result.added == []


def test_the_trigger_bootstrap_uses_the_shared_applicator(monkeypatch) -> None:
    """One applicator: wh_ensure_optimization_tables delegates, it doesn't loop itself."""
    monkeypatch.setattr(warehouse, "sql_warehouse_execute", lambda *a, **k: None)
    monkeypatch.setattr(warehouse, "_wh_verify_required_run_columns", lambda *a, **k: None)
    seen = []
    monkeypatch.setattr(
        warehouse, "wh_apply_additive_column_migrations",
        lambda ws, wh, catalog, schema: seen.append((wh, catalog, schema))
        or warehouse.ColumnMigrationResult([], []),
    )

    warehouse.wh_ensure_optimization_tables(MagicMock(), "wh", CATALOG, SCHEMA)

    assert seen == [("wh", CATALOG, SCHEMA)]

