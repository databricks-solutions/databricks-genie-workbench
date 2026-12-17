"""WI-M3G-03 W-05: the MEASURE builder. Every identifier comes from the
view's semantics, never the caller's text; an undefined name is refused naming it."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.generate.measure_sql import FILTER_OPS, TIME_GRAINS, MeasureSqlError, measure_sql
from genie_one_eval.generate.semantics import AssetSemantics, Field, metric_view_semantics
from genie_one_eval.sqlcheck import is_read_only, single_statement

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_03"
BENCHMARK = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
# Complete column metadata: the builder writes governed SQL only over typed fields.
REVENUE_TYPES = {"region": "STRING", "product_line": "STRING", "order_month": "TIMESTAMP", "order_date": "DATE",
                 "net_revenue": "DECIMAL(18,2)", "order_count": "BIGINT"}
TICKETS_TYPES = {"priority": "STRING", "channel": "STRING", "opened_on": "DATE", "ticket_count": "BIGINT",
                 "avg_hours_to_close": "DOUBLE"}
REVENUE = metric_view_semantics("main.demo.mv_revenue", (FIXTURES / "mv_revenue.yaml").read_text(),
                                column_types=REVENUE_TYPES)
TICKETS = metric_view_semantics("main.support.mv_tickets", (FIXTURES / "mv_tickets.yaml").read_text(),
                                column_types=TICKETS_TYPES)


def _revenue(types):
    return metric_view_semantics("main.demo.mv_revenue", (FIXTURES / "mv_revenue.yaml").read_text(), column_types=types)


@pytest.mark.parametrize("form,types", [
    ("none", None),  # no metadata at all
    ("empty", {}),  # metadata read, holding nothing
    ("partial", {k: v for k, v in REVENUE_TYPES.items() if k != "region"}),  # one selected field missing
    ("empty_string", {**REVENUE_TYPES, "region": ""}),  # a type that is blank
    ("blank", {**REVENUE_TYPES, "region": "   "}),
])
def test_wi_m3g_03_r1_a_field_without_a_type_is_refused_never_built(form, types):
    with pytest.raises(MeasureSqlError) as e:
        measure_sql(_revenue(types), "net_revenue", group_by=["region"])
    assert e.value.args[0] == "missing_type"
    assert e.value.args[1] in ("net_revenue", "region")


@pytest.mark.parametrize("missing,kw", [
    ("net_revenue", {}),  # the measure
    ("product_line", {"group_by": ["product_line"]}),  # a grouped dimension
    ("order_month", {"time_grain": "month", "time_dimension": "order_month"}),  # the time dimension (by its expr)
    ("region", {"filters": [{"dimension": "region", "op": "eq", "values": ["EMEA"]}]}),  # a filtered dimension
])
def test_wi_m3g_03_r1_every_field_the_sql_names_needs_its_type(missing, kw):
    with pytest.raises(MeasureSqlError) as e:
        measure_sql(_revenue({k: v for k, v in REVENUE_TYPES.items() if k != missing}), "net_revenue", **kw)
    assert e.value.args == ("missing_type", missing)


def test_wi_m3g_03_q09_real_display_names_are_written_back_quoted():
    """The lead's Q-09 ruling, on P-01's real names: every name the builder writes is back-quoted."""
    sql = measure_sql(_fleet(), "Total Labor Cost", group_by=["Aircraft Age (Years)"],
                      filters=[{"dimension": "Defect Status", "op": "eq", "values": ["Open"]}])
    assert sql == (
        "SELECT `Aircraft Age (Years)`, MEASURE(`Total Labor Cost`) AS `Total Labor Cost` "
        "FROM `main`.`fleet`.`fleet_reliability` WHERE `Defect Status` = 'Open' GROUP BY `Aircraft Age (Years)`"
    )
    tokens = single_statement(sql)
    assert is_read_only(sql) and [t.value for t in tokens if t.kind == "string"] == ["Open"]


def test_wi_m3g_03_q09_a_quote_mark_in_a_name_stays_inside_its_back_quotes():
    sql = measure_sql(_fleet(), "Total Labor Cost", group_by=["Owner's Region"])
    assert sql.startswith("SELECT `Owner's Region`, MEASURE(`Total Labor Cost`)")
    assert is_read_only(sql) and [t for t in single_statement(sql) if t.kind == "string"] == []


def _fleet():
    yaml_text = (
        "version: 1.1\nsource: c.s.t\n"
        "dimensions:\n  - {name: Defect Status, expr: status}\n  - {name: Aircraft Age (Years), expr: age}\n"
        "  - {name: \"Owner's Region\", expr: region}\n"
        "measures:\n  - {name: Total Labor Cost, expr: SUM(cost)}\n"
    )
    return metric_view_semantics("main.fleet.fleet_reliability", yaml_text, column_types={
        "Defect Status": "STRING", "Aircraft Age (Years)": "INT", "Owner's Region": "STRING",
        "Total Labor Cost": "DOUBLE"})


def test_wi_m3g_03_q09_semantics_with_a_name_the_rule_refuses_is_refused():
    for bad in ("a`b", "a\nb", "a\x07b"):
        with pytest.raises(MeasureSqlError) as e:
            measure_sql(AssetSemantics("main.demo.mv", (Field(bad, "DOUBLE"),), (), ()), bad)
        assert e.value.args == ("bad_semantics", bad)


def test_wi_m3g_03_r1_a_field_the_sql_doesnt_name_may_lack_a_type():  # the rule's control
    types = {k: v for k, v in REVENUE_TYPES.items() if k != "product_line"}
    assert measure_sql(_revenue(types), "net_revenue", group_by=["region"]).startswith("SELECT `region`")


def _refused(semantics=REVENUE, measure="net_revenue", **kw) -> tuple[str, object]:
    with pytest.raises(MeasureSqlError) as e:
        measure_sql(semantics, measure, **kw)
    return e.value.args


def test_wi_m3g_03_builder_returns_one_measure_select():
    sql = measure_sql(TICKETS, "ticket_count", group_by=["priority"],
                      filters=[{"dimension": "channel", "op": "in", "values": ["email", "chat"]}], time_grain="month")
    assert sql == (
        "SELECT `priority`, DATE_TRUNC('MONTH', `opened_on`) AS `opened_on`, MEASURE(`ticket_count`) AS `ticket_count` "
        "FROM `main`.`support`.`mv_tickets` WHERE `channel` IN ('email', 'chat') "
        "GROUP BY `priority`, DATE_TRUNC('MONTH', `opened_on`)"
    )
    tokens = single_statement(sql)
    assert is_read_only(sql) and tokens[0].value == "SELECT"
    assert sum(t.value == "MEASURE" for t in tokens) == 1


@pytest.mark.parametrize("op,values,where", [
    ("eq", ["EMEA"], "`region` = 'EMEA'"),
    ("in", ["EMEA", "APAC"], "`region` IN ('EMEA', 'APAC')"),
    ("between", ["A", "M"], "`region` BETWEEN 'A' AND 'M'"),
    ("gte", ["B"], "`region` >= 'B'"),
    ("lte", ["B"], "`region` <= 'B'"),
])
def test_wi_m3g_03_builder_writes_each_filter_op(op, values, where):
    sql = measure_sql(REVENUE, "order_count", filters=[{"dimension": "region", "op": op, "values": values}])
    assert sql == f"SELECT MEASURE(`order_count`) AS `order_count` FROM `main`.`demo`.`mv_revenue` WHERE {where}"
    assert set(FILTER_OPS) == {"eq", "in", "between", "gte", "lte"}


def test_wi_m3g_03_builder_output_is_byte_identical_for_the_same_inputs():
    def build():
        return measure_sql(metric_view_semantics("main.demo.mv_revenue", (FIXTURES / "mv_revenue.yaml").read_text(),
                                                 column_types=dict(REVENUE_TYPES)),
                           "net_revenue", group_by=("region",), time_grain="quarter", time_dimension="order_date",
                           filters=[SimpleNamespace(dimension="product_line", op="eq", values=["Widgets"])])
    first = build()
    assert all(build().encode() == first.encode() for _ in range(5))
    assert first.encode() == (
        "SELECT `region`, DATE_TRUNC('QUARTER', `order_date`) AS `order_date`, MEASURE(`net_revenue`) AS `net_revenue` "
        "FROM `main`.`demo`.`mv_revenue` WHERE `product_line` = 'Widgets' "
        "GROUP BY `region`, DATE_TRUNC('QUARTER', `order_date`)"
    ).encode()


def test_wi_m3g_03_builder_writes_the_views_names_never_the_callers_text():
    class Sneaky(str):  # equal to a defined name, but carrying other text when written
        def __str__(self):
            return "planted_name"

        __format__ = lambda self, spec: str(self)  # noqa: E731

    sql = measure_sql(REVENUE, Sneaky("net_revenue"), group_by=[Sneaky("region")])
    assert "planted_name" not in sql and sql.startswith("SELECT `region`, MEASURE(`net_revenue`)")

    class Hostile(Sneaky):  # and text that would write: the sqlcheck post-check is the second wall
        def __str__(self):
            return "x`; DROP TABLE t; --"

    assert "DROP" not in measure_sql(REVENUE, Hostile("net_revenue"), group_by=[Hostile("region")])


def test_wi_m3g_03_filter_values_are_literals_whatever_they_hold():
    values = ["O'Brien", "back\\slash", "x') OR 1=1 --", "MONTH"]
    sql = measure_sql(REVENUE, "order_count", time_grain="month", time_dimension="order_month",
                      filters=[{"dimension": "region", "op": "in", "values": values}])
    strings = [t.value for t in single_statement(sql) if t.kind == "string"]
    assert strings == ["MONTH", *values, "MONTH"] and is_read_only(sql)
    assert _refused(measure="order_count", filters=[{"dimension": "region", "op": "eq", "values": ["a\nb"]}]) == (
        "bad_value", "region")


@pytest.mark.parametrize("kw,args", [
    ({"measure": "gross_revenue"}, ("unknown_measure", "gross_revenue")),
    ({"measure": "NET_REVENUE"}, ("unknown_measure", "NET_REVENUE")),  # exact names only, never a near match
    ({"measure": "region"}, ("unknown_measure", "region")),  # a dimension isn't a measure
    ({"group_by": ["country"]}, ("unknown_dimension", "country")),
    ({"group_by": ["net_revenue"]}, ("unknown_dimension", "net_revenue")),
    ({"filters": [{"dimension": "country", "op": "eq", "values": ["x"]}]}, ("unknown_dimension", "country")),
    ({"time_grain": "fortnight"}, ("unknown_grain", "fortnight")),
    ({"time_grain": "month", "time_dimension": "region"}, ("unknown_time_dimension", "region")),
    ({"time_grain": "month"}, ("ambiguous_time_dimension", "order_month, order_date")),
    ({"time_dimension": "order_date"}, ("time_dimension_without_grain", "order_date")),
    ({"filters": [{"dimension": "region", "op": "like", "values": ["E%"]}]}, ("unknown_op", "like")),
])
def test_wi_m3g_03_builder_refuses_an_undefined_name_naming_it(kw, args):
    measure = kw.pop("measure", "net_revenue")
    assert _refused(measure=measure, **kw) == args  # the code and the name it refuses


def test_wi_m3g_03_builder_refuses_a_grain_with_no_time_dimension():
    no_time = metric_view_semantics("main.support.mv_tickets", (FIXTURES / "mv_tickets.yaml").read_text(),
                                    column_types={**TICKETS_TYPES, "opened_on": "STRING"})
    assert _refused(no_time, "ticket_count", time_grain="day") == ("no_time_dimension", "day")


@pytest.mark.parametrize("kw,args", [
    ({"group_by": ["region"], "filters": [{"dimension": "region", "op": "eq", "values": ["EMEA"]}]},
     ("grouped_and_filtered", "region")),
    ({"group_by": ["region", "region"]}, ("duplicate_dimension", "region")),
    ({"group_by": ["order_date"], "time_grain": "day", "time_dimension": "order_month"},
     ("time_dimension_grouped", "order_date")),
    ({"group_by": ["order_date", "order_month"], "time_grain": "day"},
     ("ambiguous_time_dimension", "order_date, order_month")),
    ({"time_grain": "day", "time_dimension": "order_date",
      "filters": [{"dimension": "order_date", "op": "gte", "values": ["2026-01-01"]}]},
     ("grouped_and_filtered", "order_date")),
    ({"group_by": "region"}, ("unknown_dimension", "region")),
    ({"filters": {"dimension": "region", "op": "eq", "values": ["x"]}}, ("bad_filter", "filters")),
    ({"filters": [{"dimension": "region", "op": "eq", "values": ["x"], "extra": 1}]},
     ("bad_filter", ["dimension", "extra", "op", "values"])),
    ({"filters": [{"dimension": "region", "op": "eq", "values": []}]}, ("bad_filter", "region")),
    ({"filters": [{"dimension": "region", "op": "eq", "values": ["a", "b"]}]}, ("bad_filter", "region")),
    ({"filters": [{"dimension": "region", "op": "between", "values": ["a"]}]}, ("bad_filter", "region")),
    ({"filters": [{"dimension": "region", "op": "in", "values": [1]}]}, ("bad_filter", "region")),
    ({"filters": [object()]}, ("bad_filter", "filter item")),
])
def test_wi_m3g_03_builder_refuses_inconsistent_inputs(kw, args):
    assert _refused(**kw) == args


def test_wi_m3g_03_adr055_the_grouped_time_dimension_is_the_one_truncated_in_its_place():
    """A cell names its time dimension in group_by; the builder truncates that one where it stands, even on a
    view with two time dimensions, and a named time_dimension that agrees is accepted."""
    sql = measure_sql(REVENUE, "net_revenue", group_by=["order_date", "region"], time_grain="week")
    assert sql == (
        "SELECT DATE_TRUNC('WEEK', `order_date`) AS `order_date`, `region`, MEASURE(`net_revenue`) AS `net_revenue` "
        "FROM `main`.`demo`.`mv_revenue` GROUP BY DATE_TRUNC('WEEK', `order_date`), `region`"
    )
    assert measure_sql(REVENUE, "net_revenue", group_by=["order_date", "region"], time_grain="week",
                       time_dimension="order_date") == sql
    without = measure_sql(REVENUE, "net_revenue", group_by=["order_month"])  # no grain: a plain dimension
    assert without.startswith("SELECT `order_month`, MEASURE(") and "DATE_TRUNC" not in without


def test_wi_m3g_03_adr055_a_lookup_selects_dimensions_with_no_measure():
    sql = measure_sql(REVENUE, None, group_by=["region"],
                      filters=[{"dimension": "product_line", "op": "eq", "values": ["Widgets"]}])
    assert sql == ("SELECT `region` FROM `main`.`demo`.`mv_revenue` WHERE `product_line` = 'Widgets' "
                   "GROUP BY `region`")
    assert measure_sql(REVENUE, None, group_by=["region"], time_grain="month", time_dimension="order_month") == (
        "SELECT `region`, DATE_TRUNC('MONTH', `order_month`) AS `order_month` FROM `main`.`demo`.`mv_revenue` "
        "GROUP BY `region`, DATE_TRUNC('MONTH', `order_month`)")
    assert "MEASURE" not in sql and is_read_only(sql)
    assert _refused(measure=None) == ("no_columns", "main.demo.mv_revenue")
    assert _refused(measure=None, filters=[{"dimension": "region", "op": "eq", "values": ["x"]}]) == (
        "no_columns", "main.demo.mv_revenue")
    assert _refused(measure=None, time_grain="month", time_dimension="order_month") == (  # degenerate_key reads none
        "no_columns", "main.demo.mv_revenue")


def test_wi_m3g_03_adr055_values_sql_is_the_lookup_shape_or_none():
    from genie_one_eval.generate.measure_sql import values_sql

    assert values_sql("main.demo.mv_revenue", "region") == (
        "SELECT `region` FROM `main`.`demo`.`mv_revenue` GROUP BY `region`")
    assert values_sql("main.demo.mv_revenue", "region", values=["O'Brien"], limit=7) == (
        "SELECT `region` FROM `main`.`demo`.`mv_revenue` WHERE `region` IN ('O\\'Brien') GROUP BY `region` LIMIT 7")
    assert values_sql("main.demo.mv_revenue", "region") == measure_sql(REVENUE, None, group_by=["region"])
    for ref, dim, values in (("main.demo", "region", None), ("main.de`mo.x", "region", None),
                             ("main.demo.mv", "a`b", None), ("main.demo.mv", "region", []),
                             ("main.demo.mv", "region", ["a\nb"]), ("main.demo.mv", "region", [1])):
        assert values_sql(ref, dim, values=values) is None


def test_wi_m3g_03_builder_refuses_semantics_it_did_not_read():
    bad = AssetSemantics("main.demo.mv", (Field("m`) x", None),), (), ())
    assert _refused(bad, "m`) x") == ("bad_semantics", "m`) x")
    assert _refused(AssetSemantics("mv", (Field("m", None),), (), ()), "m") == ("bad_semantics", "asset_ref")
    orphan = AssetSemantics("main.demo.mv", (Field("m", None),), (), (Field("t", "DATE"),))
    assert _refused(orphan, "m") == ("bad_semantics", "time_dimensions")


def test_wi_m3g_03_grains_and_ops_are_the_benchmark_contracts():
    # The enums must match exactly; the file's version moves (1.0 here, 1.2 on the stack)
    contract = load_yaml(BENCHMARK)
    assert TIME_GRAINS == tuple(contract["time_grains"]) and FILTER_OPS == tuple(contract["filter_ops"])
