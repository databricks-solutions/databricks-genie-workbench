"""A dashboard's owner definitions from its serialized body (SPK-39's shape; scope 1.25
``dashboard_semantics``). Hand-written fixtures with synthetic names only."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.scope import DashboardSemantics
from genie_one_eval.generate import dashboard_semantics as module
from genie_one_eval.generate import levels, table_lint
from genie_one_eval.generate.dashboard_semantics import dashboard_semantics
from genie_one_eval.generate.semantics_merge import merge_table
from genie_one_eval.generate.semantics_read import read_plan_semantics
from genie_one_eval.generate.table_semantics import table_semantics

DASH = "dash-one"
ORDERS, CUSTOMERS = "cat.sales.orders", "cat.sales.customers"
COLUMNS = {ORDERS: ["order_id", "customer_id", "amount", "refund", "status", "order_date"],
           CUSTOMERS: ["customer_id", "region"]}


def _dataset(name="ds_orders", **extra) -> dict:
    return {"name": name, "asset_name": "orders", "catalog": "cat", "schema": "sales", **extra}


def _sql_dataset(name, *lines) -> dict:
    return {"name": name, "queryLines": list(lines)}


JOINED = _sql_dataset("ds_joined", "SELECT SUM(o.amount) FROM cat.sales.orders o JOIN cat.sales.customers c",
                      " ON o.customer_id = c.customer_id")


def _widget(dataset: str, fields=(), filters=()) -> dict:
    return {"widget": {"name": "w", "queries": [{"name": "q", "query": {
        "datasetName": dataset,
        "fields": [{"name": n, "expression": e} for n, e in fields],
        "filters": [{"expression": f} for f in filters],
    }}]}}


def _body(datasets, *widgets) -> dict:
    return {"datasets": list(datasets), "pages": [{"name": "p", "layout": list(widgets)}]}


def _read(body) -> DashboardSemantics:
    return dashboard_semantics(DASH, json.dumps(body), COLUMNS)


def _one_field(expr: str, dataset=None, name="revenue") -> dict:
    return _body([dataset or _dataset()], _widget("ds_orders", [(name, expr)]))


def _skips(record) -> list[tuple[str, str, str]]:
    return [(s.kind, s.id, s.reason) for s in record.skipped]


# --- 32.1 ------------------------------------------------------------------------------------------
def test_wi_m3g_32_1_one_aggregate_over_one_column_of_a_one_table_dataset_is_a_dashboard_field_measure():
    record = _read(_one_field("SUM(`amount`)"))
    assert [m.model_dump() for m in record.measures] == [{
        "asset_ref": ORDERS, "name": "revenue", "expr": "SUM(`amount`)",
        "source": {"kind": "dashboard_field", "id": "dash-one/ds_orders/revenue"}}]
    assert record.skipped == []


@pytest.mark.parametrize("expr", ["COUNT(`amount`)", "COUNT(DISTINCT `customer_id`)", "COUNT_IF(`status`)",
                                  "AVG(`amount`)", "MIN(`order_date`)", "MAX(`amount`)"])
def test_wi_m3g_32_1_each_contracted_aggregate_is_a_measure(expr):
    record = _read(_one_field(expr))
    assert [(m.name, m.expr) for m in record.measures] == [("revenue", expr)]
    assert record.skipped == []


def test_wi_m3g_32_1_count_if_and_count_distinct_pass_table_lint():
    for stmt in ("SELECT COUNT_IF(`status`) FROM cat.sales.orders", "SELECT COUNT(DISTINCT `customer_id`) FROM cat.sales.orders"):
        assert table_lint.lint(stmt, asset_ref=ORDERS, columns=COLUMNS[ORDERS]) == ()


def test_wi_m3g_32_1_measure_function_is_never_a_definition():
    record = _read(_one_field("MEASURE(`amount`)"))
    assert record.measures == []
    assert _skips(record) == [("field", "ds_orders/revenue", "function_not_allowed")]


def test_wi_m3g_32_1_the_measure_guard_is_its_own_layer_before_table_lint():
    # table_lint also refuses MEASURE() (function_not_allowed), so the classifier is checked on its own here
    assert module._kind("MEASURE(`amount`)") == "function_not_allowed"


def test_wi_m3g_32_1_a_plain_column_or_a_time_grain_is_a_dimension_neither_measure_nor_skip():
    record = _body([_dataset()], _widget("ds_orders", [("status", "`status`"),
                                                       ("month", 'DATE_TRUNC("MONTH", `order_date`)')]))
    got = _read(record)
    assert (got.measures, got.filters, got.skipped) == ([], [], [])


def test_wi_m3g_32_1_one_field_used_by_several_widgets_is_one_entry():
    body = _body([_dataset()], _widget("ds_orders", [("revenue", "SUM(`amount`)")]),
                 _widget("ds_orders", [("revenue", "SUM(`amount`)")]))
    record = _read(body)
    assert [m.name for m in record.measures] == ["revenue"]
    assert record.skipped == []


# --- 32.2 ------------------------------------------------------------------------------------------
def test_wi_m3g_32_2_a_field_on_a_joined_dataset_is_skipped_with_its_reason():
    body = _body([JOINED], _widget("ds_joined", [("revenue", "SUM(`amount`)")]))
    record = _read(body)
    assert record.measures == []
    assert _skips(record) == [("dataset", "ds_joined", "joined_dataset"), ("field", "ds_joined/revenue", "joined_dataset")]


def test_wi_m3g_32_2_a_field_on_a_computed_column_is_skipped():
    dataset = _dataset(columns=[{"displayName": "net", "expression": "`amount` - `refund`"}])
    record = _read(_body([dataset], _widget("ds_orders", [("revenue", "SUM(`net`)")])))
    assert record.measures == []
    assert _skips(record) == [("field", "ds_orders/revenue", "computed_column")]


def test_wi_m3g_32_2_a_parameterized_dataset_is_skipped():
    dataset = _dataset(parameters=[{"keyword": "p", "dataType": "STRING"}])
    record = _read(_body([dataset], _widget("ds_orders", [("revenue", "SUM(`amount`)")])))
    assert record.measures == []
    assert ("dataset", "ds_orders", "parameterized") in _skips(record)


def test_wi_m3g_32_2_sql_that_does_not_parse_is_skipped_as_unparseable():
    record = _read(_body([_sql_dataset("ds_sql", "SELECT SUM( FROM")], _widget("ds_sql", [("revenue", "SUM(`amount`)")])))
    assert record.measures == []
    assert ("dataset", "ds_sql", "unparseable_sql") in _skips(record)


def test_wi_m3g_32_2_sql_that_reads_no_table_is_not_one_table():
    record = _read(_body([_sql_dataset("ds_none", "SELECT 1")], _widget("ds_none", [("revenue", "SUM(`amount`)")])))
    assert ("dataset", "ds_none", "not_one_table") in _skips(record)


def test_wi_m3g_32_2_a_table_outside_the_read_columns_is_table_unread():
    dataset = {"name": "ds_missing", "asset_name": "missing", "catalog": "cat", "schema": "sales"}
    record = _read(_body([dataset], _widget("ds_missing", [("revenue", "SUM(`amount`)")])))
    assert record.measures == []
    assert _skips(record) == [("field", "ds_missing/revenue", "table_unread")]


def test_wi_m3g_32_2_arithmetic_over_aggregates_is_not_one_aggregate():
    record = _read(_one_field("SUM(`amount`) / SUM(`refund`)"))
    assert record.measures == []
    assert _skips(record) == [("field", "ds_orders/revenue", "not_one_aggregate")]


def test_wi_m3g_32_2_count_star_is_not_one_aggregate_over_one_column():
    record = _read(_one_field("COUNT(*)"))
    assert _skips(record) == [("field", "ds_orders/revenue", "not_one_aggregate")]


def test_wi_m3g_32_2_a_column_the_table_lacks_is_unknown_name():
    record = _read(_one_field("SUM(`nope`)"))
    assert _skips(record) == [("field", "ds_orders/revenue", "unknown_name")]


def test_wi_m3g_32_2_a_name_no_field_name_can_carry_is_unknown_name():
    record = _read(_one_field("SUM(`amount`)", name="bad`name"))
    assert record.measures == []
    assert _skips(record) == [("field", "ds_orders/bad`name", "unknown_name")]


def test_wi_m3g_32_2_a_second_field_with_one_name_and_another_expression_is_a_duplicate_and_the_first_stays():
    body = _body([_dataset()], _widget("ds_orders", [("revenue", "SUM(`amount`)")]),
                 _widget("ds_orders", [("revenue", "SUM(`refund`)")]))
    record = _read(body)
    assert [(m.expr, m.source.id) for m in record.measures] == [("SUM(`amount`)", "dash-one/ds_orders/revenue")]
    assert _skips(record) == [("field", "ds_orders/revenue", "duplicate_field")]


# --- 32.3 ------------------------------------------------------------------------------------------
def test_wi_m3g_32_3_a_query_filter_on_a_one_table_dataset_is_a_filter_candidate():
    body = _body([_dataset()], _widget("ds_orders", filters=["`status` = 'open'"]))
    record = _read(body)
    assert [f.model_dump() for f in record.filters] == [{
        "asset_ref": ORDERS, "expr": "`status` = 'open'",
        "source": {"kind": "dashboard_field", "id": "dash-one/ds_orders/filter-0"}}]
    assert record.skipped == []


def test_wi_m3g_32_3_a_filter_on_a_joined_dataset_is_not_a_candidate():
    body = _body([JOINED], _widget("ds_joined", filters=["`status` = 'open'"]))
    record = _read(body)
    assert record.filters == []
    assert ("filter", "ds_joined/filter-0", "joined_dataset") in _skips(record)


# --- 32.4 ------------------------------------------------------------------------------------------
@pytest.mark.parametrize("body", ["{not json", None, json.dumps({"datasets": "nope", "pages": []})])
def test_wi_m3g_32_4_a_body_outside_the_shape_is_one_unreadable_entry(body):
    record = dashboard_semantics(DASH, body, COLUMNS)
    assert (record.measures, record.filters) == ([], [])
    assert _skips(record) == [("dashboard", "", "dashboard_unreadable")]


def test_wi_m3g_32_4_one_part_outside_the_shape_reads_nothing_from_the_body():
    body = _body([_dataset()], _widget("ds_orders", [("revenue", "SUM(`amount`)")]))
    body["pages"] = "not a list"
    record = _read(body)
    assert (record.measures, record.filters) == ([], [])
    assert _skips(record) == [("dashboard", "", "dashboard_unreadable")]


# --- merge (F-140's order) and the plan read -------------------------------------------------------
def _table():
    return table_semantics(ORDERS, [{"name": "amount", "type": "double"}, {"name": "refund", "type": "double"}])


def test_wi_m3g_32_merge_a_dashboard_field_defines_the_table_with_its_source():
    dash = _read(_one_field("SUM(`amount`)"))
    merged = merge_table(_table(), (), [dash])
    got = {m.name: (m.expr, m.source.kind, m.source.id) for m in merged.measures}
    assert got["revenue"] == ("SUM(`amount`)", "dashboard_field", "dash-one/ds_orders/revenue")


class _Sp:
    """The app service principal's read of the table and the dashboard body (synthetic names only)."""

    def __init__(self, body=None, fail=False):
        cols = [SimpleNamespace(name=c, type_text="double") for c in COLUMNS[ORDERS]]

        def get_table(full_name):
            return SimpleNamespace(columns=cols, table_constraints=[])

        def get_dashboard(dashboard_id):
            if fail:
                raise RuntimeError("no read")
            return SimpleNamespace(serialized_dashboard=json.dumps(body))

        self.tables = SimpleNamespace(get=get_table)
        self.lakeview = SimpleNamespace(get=get_dashboard)


def _resolution() -> dict:
    return {"assets": [{"ref": ORDERS, "kind": "table", "status": "ok",
                        "included_because": [{"via": "dashboard", "ref": DASH}]}]}


def test_wi_m3g_32_end_to_end_a_table_measure_defined_only_by_a_dashboard_field_forecasts_defined():
    sp = _Sp(_one_field("SUM(`amount`)"))
    (sem,) = [s for s in read_plan_semantics(sp, _resolution()) if s.asset_ref == ORDERS]
    assert levels.table_built(sem, "revenue", "certified")


def test_wi_m3g_32_a_dashboard_that_cannot_be_read_defines_nothing_and_does_not_fail_the_plan_read():
    (sem,) = [s for s in read_plan_semantics(_Sp(fail=True), _resolution()) if s.asset_ref == ORDERS]
    assert not levels.table_built(sem, "revenue", "certified")
