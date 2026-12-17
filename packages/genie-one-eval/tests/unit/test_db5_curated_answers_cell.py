"""DB5 (benchmark 1.71, proposed): a curated statement over a table keys a cell only when it answers that cell.

Before 1.71 route_cell's table branch (and plan._forecast, by the same branch) made the one curated statement over a
table the key of every cell over it, whatever the cell's measure, grouping, filters or grain. A dashboard dataset is a
widget's input (often SELECT *), so its rows answered none of them, and the round trip then re-keyed each cell an
ambiguity_test. Now one function (generate/curated_answer.py) decides, for the planner and the route alike: the
statement that answers the cell keys it (curated_sql, D5 levels); none answers, the table builder builds it from the
measure's owner definition (a dashboard widget's field), else it corroborates; two that answer differently
are AmbiguousCurated.

Everything is built by the engine: the dashboard's curated statements by scope.dashboard_read, its definitions by
dashboard_semantics, the table record by table_semantics + merge_table, the route by route_cell and the forecast by
plan.forecast_cells. Synthetic data only.
"""

import copy
import json

import pytest
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate import route as rt
from genie_one_eval.generate import scope as sc
from genie_one_eval.generate.dashboard_semantics import dashboard_semantics
from genie_one_eval.generate.semantics_merge import merge_table
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

from . import test_wi_m3g_05_route as r5

T = "main.demo.orders"
DASH = "dash-ops-07"
COLUMNS = [{"name": "region", "type": "STRING"}, {"name": "status", "type": "STRING"},
           {"name": "order_date", "type": "DATE"}, {"name": "amount", "type": "DECIMAL(18,2)"}]
STAR = "SELECT * FROM orders"
SUM_BY_REGION = "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"


def _dataset(name, sql):
    return {"name": name, "displayName": name, "queryLines": [sql], "catalog": "main", "schema": "demo"}


def _widget(ds, *fields):
    return {"widget": {"queries": [{"query": {"datasetName": ds, "fields": [
        {"name": n, "expression": e} for n, e in fields]}}]}}


def _dashboard(*extra, fields=(("region", "`region`"), ("sum_amount", "SUM(`amount`)"),
                               ("avg_amount", "AVG(`amount`)"))):
    """d1 is the widget's input, SELECT *; the widget defines sum_amount and avg_amount over it. ``extra``: more
    datasets (name, sql), read by no widget."""
    return {"datasets": [_dataset("d1", STAR), *(_dataset(n, s) for n, s in extra)],
            "pages": [{"name": "p1", "layout": [_widget("d1", *fields)]}]}


class World:
    """One dashboard over one table, read as the scope reader, the semantics reader and the merge read it."""

    def __init__(self, dash):
        body = json.dumps(dash)
        self.curated = list(sc.dashboard_read(body, DASH).curated.sources)
        self.dash_sem = dashboard_semantics(DASH, body, {T: [c["name"] for c in COLUMNS]})
        self.record = merge_table(table_semantics(T, COLUMNS), dashboards=[self.dash_sem])
        self.sem = as_asset_semantics(self.record)
        self.resolution = {
            "assets": [
                {"ref": T, "kind": "table", "status": "ok", "certification": {"status": "none", "source": None},
                 "use_30d": 0, "included_because": [{"via": "dashboard", "ref": DASH}]},
                {"ref": DASH, "kind": "dashboard", "status": "ok",
                 "certification": {"status": "none", "source": None}, "use_30d": 0,
                 "included_because": [{"via": "found_from_table", "ref": T}]}],
            "curated": {"statements": [{"source": c.source, "ref": c.ref, "sql": c.sql} for c in self.curated]},
            "error": None}

    def cell(self, measure, group_by=("region",), filters=(), grain=None):
        base = copy.deepcopy(r5.FIX["cells"]["trusted"])
        return {**base, "asset_ref": T, "measure": measure, "group_by": list(group_by), "filters": list(filters),
                "time_grain": grain, "forecast_strength": "defined", "forecast_reason": None}

    def route(self, cell, writers=None):
        cell = {**cell, "forecast_strength": self.forecast(cell)[0]}  # the planned cell carries its forecast
        ex = r5.Executor()
        out = rt.route_cell(PlanCell.model_validate(cell), semantics={T: self.sem}, curated=self.curated, execute=ex,
                            writers=writers, run_as="app_sp", as_of=None, timezone=r5.TZ, certification="none",
                            tables={T: self.record}, standings=rt.curated_context(self.resolution, {T: self.sem})[
                                "standings"])
        return out, ex

    def forecast(self, cell):
        plan = {"cells": [cell]}
        (got,) = pl.forecast_cells(plan, self.resolution, [self.sem])["cells"]
        return got["forecast_strength"], got["forecast_reason"]


def test_db5_1_a_select_star_dataset_never_keys_a_widget_measure_the_table_builder_does_from_its_definition():
    w = World(_dashboard())
    assert dict(w.sem.sources)["sum_amount"].kind == "dashboard_field"  # the widget's field is the definition
    cell = w.cell("sum_amount")
    out, ex = w.route(cell)
    assert out.excluded is None and out.route.kind == "table_sql" and out.route.curated is None
    assert "SUM(`amount`) AS `sum_amount`" in out.route.sql and STAR not in [s for s, _ in ex.calls]
    assert out.key_strength == "defined"
    assert w.forecast(cell) == ("defined", "owner_definition")


def test_db5_2_a_statement_that_is_exactly_the_cells_aggregate_keys_it_curated_sql():
    w = World(_dashboard(("d2", SUM_BY_REGION)))
    cell = w.cell("sum_amount")
    out, _ = w.route(cell)
    assert out.excluded is None and out.route.kind == "curated_sql"
    assert out.route.curated.model_dump() == {"source": "dashboard_dataset", "ref": f"{DASH}/d2"}
    assert out.route.sql == "SELECT region, SUM(amount) AS total FROM `main`.`demo`.orders GROUP BY region"
    assert out.key_strength == "inferred"  # Found only from a table, not certified, not confirmed
    assert w.forecast(cell) == ("inferred", "owner_definition")


def test_db5_3_a_cell_with_another_measure_over_the_same_table_is_the_table_builders():
    w = World(_dashboard(("d2", SUM_BY_REGION)))
    cell = w.cell("avg_amount")
    out, _ = w.route(cell)
    assert out.route.kind == "table_sql" and "AVG(`amount`) AS `avg_amount`" in out.route.sql
    assert (out.key_strength, w.forecast(cell)) == ("defined", ("defined", "owner_definition"))


@pytest.mark.parametrize("change", [
    {"group_by": ["status"]},  # another grouping
    {"group_by": []},  # no grouping
    {"filters": [{"dimension": "status", "op": "eq", "values": ["open"]}]},  # a filter the statement lacks
    {"group_by": [], "grain": "month"},  # a time grain the statement lacks
])
def test_db5_4_a_statement_whose_grouping_filters_or_grain_differ_answers_no_cell(change):
    w = World(_dashboard(("d2", SUM_BY_REGION)))
    cell = w.cell("sum_amount", group_by=change.get("group_by", ["region"]), filters=change.get("filters", ()),
                  grain=change.get("grain"))
    out, _ = w.route(cell)
    assert out.excluded is None and out.route.kind == "table_sql"
    assert w.forecast(cell) == ("defined", "owner_definition")


def test_db5_5_filters_and_grain_the_statement_states_are_the_cells():
    sql = ("SELECT region, DATE_TRUNC('month', order_date) AS m, SUM(amount) FROM orders "
           "WHERE status = 'open' GROUP BY 1, 2")
    w = World(_dashboard(("d2", sql)))
    cell = w.cell("sum_amount", filters=[{"dimension": "status", "op": "eq", "values": ["open"]}], grain="month")
    out, _ = w.route(cell)
    assert out.route.kind == "curated_sql" and out.route.curated.ref == f"{DASH}/d2"
    assert (out.key_strength, w.forecast(cell)) == ("inferred", ("inferred", "owner_definition"))


def test_db5_6_two_datasets_over_one_table_the_planner_and_the_route_agree():
    # DB4's edge: one owner, two statements. Before 1.71 the planner forecast curated (one owner) and the route
    # refused AmbiguousCurated (two statements). Now both pick the one that answers, or both build.
    w = World(_dashboard(("d2", SUM_BY_REGION), ("d3", "SELECT region, status, amount FROM orders")))
    for measure, group_by, kind in (("sum_amount", ["region"], "curated_sql"), ("sum_amount", ["status"], "table_sql"),
                                    ("avg_amount", ["region"], "table_sql")):
        cell = w.cell(measure, group_by=group_by)
        out, _ = w.route(cell)
        assert (out.excluded, out.route.kind) == (None, kind), (measure, group_by)
        assert w.forecast(cell)[0] == out.key_strength, (measure, group_by)


def test_db5_7_two_statements_that_answer_a_cell_differently_are_ambiguous_never_a_silent_pick():
    # no owner definition of `amount` (the table's own candidate), so a statement naming its aggregate amount is
    # the statement's own measure; two that compute it differently are a conflict
    w = World(_dashboard(("d2", "SELECT region, SUM(amount) AS amount FROM orders GROUP BY region"),
                         ("d3", "SELECT region, AVG(amount) AS amount FROM orders GROUP BY region")))
    cell = w.cell("amount")
    out, ex = w.route(cell)
    assert out.excluded == "route_error:AmbiguousCurated" and ex.calls == []
    assert w.forecast(cell)[0] == out.key_strength


def test_db5_8_a_statement_naming_a_measure_with_no_owner_definition_keys_it():
    w = World(_dashboard(("d2", "SELECT region, SUM(amount) AS amount FROM orders GROUP BY region")))
    cell = w.cell("amount")
    out, _ = w.route(cell)
    assert out.route.kind == "curated_sql" and out.route.curated.ref == f"{DASH}/d2"
    assert w.forecast(cell) == (out.key_strength, "owner_definition")


def test_db5_9_with_no_answering_statement_and_no_owner_definition_the_cell_corroborates():
    w = World(_dashboard())  # d1 SELECT * only
    cell = w.cell("amount")
    out, ex = w.route(cell)
    assert out.excluded == "route_error:NoWriters" and ex.calls == []  # reached corroboration, not the dataset
    assert w.forecast(cell) == ("inferred", "no_owner_definition")
