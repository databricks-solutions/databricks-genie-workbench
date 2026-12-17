"""The table builder. A table cell whose measure has an owner's
definition is one read-only SELECT over that table alone, with the definition's expression, the cell's grouping,
filters and time grain, and no model call; the same inputs give byte-identical SQL. The expression is checked by
table_lint in the statement it lands in. Grouping, filter and grain rules are the metric-view builder's (one source
of truth): only the measure's expression differs."""

from __future__ import annotations

import inspect

import pytest
from genie_one_eval.contracts import scope as sc
from genie_one_eval.generate import table_sql as table_sql_module
from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.generate.table_semantics import COUNT_ALL, table_semantics
from genie_one_eval.generate.table_sql import definition_source, table_sql
from genie_one_eval.sqlcheck import is_read_only, single_statement
from hypothesis import given, settings
from hypothesis import strategies as st

REF = "main.demo.orders"
SNIPPET = sc.SemanticSource(kind="genie_snippet", id="space-1/snippet-7")
FIELD = sc.SemanticSource(kind="dashboard_field", id="dash-1/widget-2")
BASE = table_semantics(REF, [
    {"name": "order_id", "type": "bigint"},
    {"name": "region", "type": "string"},
    {"name": "channel", "type": "string"},
    {"name": "status", "type": "string"},
    {"name": "order_date", "type": "date"},
    {"name": "amount", "type": "decimal(18,2)"},
    {"name": "refund", "type": "decimal(18,2)"},
    {"name": "customer_id", "type": "bigint"},
])


def defined(sem, name, expr, source=SNIPPET, type_=None):
    m = sc.TableMeasure(name=name, type=type_, expr=expr, source=source)
    return sem.model_copy(update={"measures": [*sem.measures, m]})


ORDERS = defined(defined(defined(BASE, "net_revenue", "SUM(`amount`) - SUM(`refund`)"),
                         "customers", "COUNT(DISTINCT `customer_id`)", FIELD, "BIGINT"),
                 "paid_revenue", "SUM(CASE WHEN `status` = 'paid' THEN `amount` ELSE 0 END)")


def test_wi_m3g_26_a_genie_expression_by_its_grouping_filters_and_grain():
    sql = table_sql(ORDERS, "net_revenue", group_by=["region"],
                    filters=[{"dimension": "channel", "op": "in", "values": ["web", "store"]}], time_grain="month")
    assert sql == ("SELECT `region`, DATE_TRUNC('MONTH', `order_date`) AS `order_date`, "
                   "SUM(`amount`) - SUM(`refund`) AS `net_revenue` "
                   "FROM `main`.`demo`.`orders` WHERE `channel` IN ('web', 'store') "
                   "GROUP BY `region`, DATE_TRUNC('MONTH', `order_date`)")


def test_wi_m3g_26_a_dashboard_field_and_a_definition_holding_its_own_literal():
    assert table_sql(ORDERS, "customers", group_by=["region"]) == (
        "SELECT `region`, COUNT(DISTINCT `customer_id`) AS `customers` FROM `main`.`demo`.`orders` GROUP BY `region`")
    assert table_sql(ORDERS, "paid_revenue", filters=[{"dimension": "region", "op": "eq", "values": ["EMEA"]}]) == (
        "SELECT SUM(CASE WHEN `status` = 'paid' THEN `amount` ELSE 0 END) AS `paid_revenue` "
        "FROM `main`.`demo`.`orders` WHERE `region` = 'EMEA'")


def test_wi_m3g_26_count_star_alone_and_a_lookup():
    assert table_sql(ORDERS, COUNT_ALL) == "SELECT COUNT(*) AS `COUNT(*)` FROM `main`.`demo`.`orders`"
    assert table_sql(ORDERS, None, group_by=["region"]) == (
        "SELECT `region` FROM `main`.`demo`.`orders` GROUP BY `region`")


def test_wi_m3g_26_the_route_can_record_each_definitions_source():
    assert definition_source(ORDERS, "net_revenue") == SNIPPET
    assert definition_source(ORDERS, "customers") == FIELD
    assert definition_source(ORDERS, COUNT_ALL) == sc.SemanticSource(kind="table_columns", id=REF)
    with pytest.raises(MeasureSqlError):
        definition_source(ORDERS, "amount")


@pytest.mark.parametrize("measure,kw", [
    ("net_revenue", {"group_by": ["region", "channel"]}),
    ("paid_revenue", {"filters": [{"dimension": "region", "op": "eq", "values": ["it's"]}], "time_grain": "year"}),
    (COUNT_ALL, {"group_by": ["order_date"], "time_grain": "week"}),
    (None, {"group_by": ["region"], "filters": [{"dimension": "channel", "op": "between", "values": ["a", "m"]}]}),
])
def test_wi_m3g_26_one_read_only_select_over_that_table_alone(measure, kw):
    sql = table_sql(ORDERS, measure, **kw)
    tokens = single_statement(sql)
    assert tokens and tokens[0].value == "SELECT" and is_read_only(sql)
    words = [t.value for t in tokens if t.kind == "word"]
    assert words.count("FROM") == 1 and "JOIN" not in words and words.count("SELECT") == 1
    assert sql.count("`main`.`demo`.`orders`") == 1


def test_wi_m3g_26_the_same_inputs_give_byte_identical_sql():
    kw = {"group_by": ["region"], "filters": [{"dimension": "channel", "op": "eq", "values": ["web"]}],
          "time_grain": "quarter"}
    assert len({table_sql(ORDERS, "net_revenue", **kw) for _ in range(5)}) == 1
    rebuilt = defined(defined(defined(BASE.model_copy(), "net_revenue", "SUM(`amount`) - SUM(`refund`)"),
                              "customers", "COUNT(DISTINCT `customer_id`)", FIELD, "BIGINT"),
                      "paid_revenue", "SUM(CASE WHEN `status` = 'paid' THEN `amount` ELSE 0 END)")
    assert table_sql(rebuilt, "net_revenue", **kw) == table_sql(ORDERS, "net_revenue", **kw)


def test_wi_m3g_26_the_builder_takes_no_model_and_imports_no_gateway():
    assert set(inspect.signature(table_sql).parameters) == {"semantics", "measure", "group_by", "filters",
                                                            "time_grain", "time_dimension"}
    source = inspect.getsource(table_sql_module)
    assert not {"llm", "gateway", "completer", "scorers"} & set(source.replace(".", " ").split())


# --- refusals ---------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("measure,kw,code", [
    ("amount", {}, "unknown_measure"),  # a numeric column with no definition: the two writers' cell, not this
    ("net_revenue", {"group_by": ["order_id"]}, "unknown_dimension"),
    ("net_revenue", {"group_by": ["region"], "filters": [{"dimension": "region", "op": "eq", "values": ["x"]}]},
     "grouped_and_filtered"),
    ("net_revenue", {"time_grain": "fortnight"}, "unknown_grain"),
    (None, {}, "no_columns"),
])
def test_wi_m3g_26_a_name_the_table_doesnt_define_is_refused_naming_it(measure, kw, code):
    with pytest.raises(MeasureSqlError) as e:
        table_sql(ORDERS, measure, **kw)
    assert e.value.args[0] == code


def test_wi_m3g_26_a_table_with_no_time_dimension_refuses_a_grain():
    sem = table_semantics(REF, [{"name": "region", "type": "string"}])
    with pytest.raises(MeasureSqlError) as e:
        table_sql(sem, COUNT_ALL, time_grain="month")
    assert e.value.args[0] == "no_time_dimension"


@pytest.mark.parametrize("expr,codes", [
    ("SUM(`price`)", "unknown_name"),  # not one of the table's columns
    ("SUM(o.amount)", "unknown_name"),  # a qualifier that isn't the table
    ("MEDIAN_OF(`amount`)", "function_not_allowed"),
    ("MEASURE(`amount`)", "function_not_allowed"),  # only a metric view has MEASURE
    ("`my_udf`(`amount`)", "function_not_allowed"),
    ("SUM((SELECT MAX(`amount`) FROM `main`.`demo`.`orders`))", "subquery"),
    ("SUM(`amount`) FROM `main`.`demo`.`other` --", "unreadable"),
    ("SUM(`amount`); DROP TABLE x", "unreadable"),
    ("SUM(`amount`) || 'open", "unreadable"),
])
def test_wi_m3g_26_a_definition_table_lint_refuses_never_runs(expr, codes):
    with pytest.raises(MeasureSqlError) as e:
        table_sql(defined(BASE, "evil", expr), "evil")
    assert e.value.args[0] == "definition_refused"
    assert codes in e.value.args[1].split(",")


def test_wi_m3g_26_a_definition_reaching_another_table_is_refused():
    with pytest.raises(MeasureSqlError) as e:
        table_sql(defined(BASE, "evil", "SUM(`amount`) FROM `main`.`demo`.`other`, `main`.`demo`"), "evil")
    assert e.value.args[0] in ("definition_refused", "not_read_only")


@pytest.mark.parametrize("sem", [
    defined(BASE, "evil", "SUM(`amount`)", sc.SemanticSource(kind="comment", id=REF)),  # a comment never defines
    defined(BASE, "evil", "SUM(`amount`)", sc.SemanticSource(kind="table_columns", id=REF)),
    defined(BASE, COUNT_ALL + "x", "COUNT(*)", sc.SemanticSource(kind="table_columns", id=REF)),
    AssetSemantics(REF, (Field("n", "BIGINT"),), (), ()),  # a metric view record isn't a table's
])
def test_wi_m3g_26_a_measure_no_owner_defined_is_refused(sem):
    with pytest.raises(MeasureSqlError) as e:
        table_sql(sem, "n" if isinstance(sem, AssetSemantics) else sem.measures[-1].name)
    assert e.value.args[0] == "bad_semantics"


# --- parity: the metric-view builder's rules, with only the measure's expression changed ------------------
def _as_metric_view(sem):
    dims = tuple(Field(d.name, d.type) for d in sem.dimensions)
    return AssetSemantics(sem.asset_ref, tuple(Field(m.name, m.type or "UNTYPED") for m in sem.measures), dims,
                          tuple(f for f in dims if f.name in sem.time_dimensions))


CELLS = st.fixed_dictionaries({
    "measure": st.sampled_from([COUNT_ALL, "net_revenue", "customers", "paid_revenue", None]),
    "group_by": st.lists(st.sampled_from(["region", "channel", "order_date"]), unique=True, max_size=3),
    "filters": st.lists(st.fixed_dictionaries({"dimension": st.sampled_from(["region", "channel"]),
                                               "op": st.just("eq"),
                                               "values": st.lists(st.text(min_size=1, max_size=4), min_size=1,
                                                                  max_size=1)}),
                        max_size=2, unique_by=lambda f: f["dimension"]),
    "time_grain": st.sampled_from([None, "day", "month", "year"]),
})


@settings(max_examples=300, deadline=None)
@given(CELLS)
def test_wi_m3g_26_the_table_builder_is_the_metric_view_builder_with_the_definition_in_place(cell):
    measure, kw = cell["measure"], {k: v for k, v in cell.items() if k != "measure"}
    try:
        expected = measure_sql(_as_metric_view(ORDERS), measure, **kw)
    except MeasureSqlError as e:
        with pytest.raises(MeasureSqlError) as got:
            table_sql(ORDERS, measure, **kw)
        assert got.value.args == e.args
        return
    if measure is not None:
        expr = next(m.expr for m in ORDERS.measures if m.name == measure)
        expected = expected.replace(f"MEASURE(`{measure}`) AS", f"{expr} AS", 1)
    assert table_sql(ORDERS, measure, **kw) == expected
