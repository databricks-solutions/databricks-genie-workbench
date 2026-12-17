"""D3 (scope.yaml 1.30 materialization_tables): a materialized view's backing table, named
``__materialization_*``, is never listed, searched, counted or resolved. One predicate per side, both from one prefix:
SQL here (``not_materialization``) and Python in the engine (``is_materialization``), used by the listing paths.
"""

from __future__ import annotations

from genie_one_eval.generate.scope import MATERIALIZATION_PREFIX, is_materialization

from backend.services import genie_one_eval_scopes as scopes

ORDERS = {"table_catalog": "main", "table_schema": "demo", "table_name": "orders", "table_type": "MANAGED"}
BACKING = {"table_catalog": "main", "table_schema": "demo", "table_name": "__materialization_mat_9f2",
           "table_type": "MANAGED"}


def _fake_rows(monkeypatch, rows):
    seen: list[tuple[str, dict]] = []

    def fake(settings, sql, params):
        seen.append((sql, dict(params)))
        return list(rows)

    monkeypatch.setattr(scopes, "_system_rows", fake)
    return seen


def test_d3_the_scope_rule_has_one_home():
    assert MATERIALIZATION_PREFIX == "__materialization_"
    assert scopes.not_materialization("table_name") == "NOT startswith(table_name, '__materialization_')"
    assert is_materialization("main.demo.__materialization_mat_9f2")
    assert not is_materialization("main.demo.orders")
    assert not is_materialization("main.demo.mv_revenue")


def test_d3_the_asset_list_and_search_leave_out_materialization_tables(monkeypatch):
    seen = _fake_rows(monkeypatch, [ORDERS, BACKING])
    listed = scopes._tables(None, ["table"], "mat", 10)
    assert [o.ref for o in listed] == ["main.demo.orders"]  # the Python side drops it even if the SQL let it through
    (sql, _), = seen
    assert scopes.not_materialization("table_name") in sql


def test_d3_a_domains_tables_leave_out_materialization_tables(monkeypatch):
    seen = _fake_rows(monkeypatch, [ORDERS, BACKING])
    listed = scopes._domain_tables(None, "finance", ["table"], None, 10)
    assert [o.ref for o in listed] == ["main.demo.orders"]
    assert all(scopes.not_materialization("table_name") in sql for sql, _ in seen)


def test_d3_a_schemas_child_counts_leave_out_materialization_tables(monkeypatch):
    seen = _fake_rows(monkeypatch, [])
    scopes._child_counts(None, ["main"], [], None, None)
    (sql, _), = seen
    assert scopes.not_materialization("table_name") in sql


def test_d3_an_excluded_system_table_reads_back_with_its_reason():
    # scope 1.30 / api 1.81: resolution.excluded's reason system_table is a stored, readable value, never refused.
    from backend.models import ExcludedAsset

    entry = ExcludedAsset(kind="table", ref="main.demo.__materialization_mat_9f2", reason="system_table")
    assert entry.model_dump() == {"kind": "table", "ref": "main.demo.__materialization_mat_9f2", "reason": "system_table"}
