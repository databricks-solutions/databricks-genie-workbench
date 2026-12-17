"""Cross-asset family 1 across tables (scope 1.26; the human's AU-3 "cross domain, cross table etc where possible"):
a cross cell pairs any two of a scope's metric views and tables that share a non-time dimension. A table is its own source
table for join evidence, its part is table_sql's statement over an owner-defined measure, and its level is the weakest
part's and the join's, as for a metric view. A pair across two schemas comes before a pair within one, then the score
order, and the cap stays CROSS_CELLS. Synthetic data only; the warehouse is the fake in crossfixture."""

import json
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.benchmark import GoldenRoute
from genie_one_eval.contracts.scope import (
    JoinEdge,
    JoinKey,
    PlanCell,
    SemanticSource,
    TableMeasure,
    TableSemantics,
)
from genie_one_eval.generate import cross_asset as X
from genie_one_eval.generate import join_evidence as je
from genie_one_eval.generate import levels
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import route as R
from genie_one_eval.generate import semantics_read as sr
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

from . import crossfixture as fx

DEFINITION = {"scope_id": "scope-cross-tables", "personas": [], "rubric_items": [],
              "cost_cap": {"asks": None, "model_calls": None}}
TBL, TBL2, TBL3, TBL4 = "main.demo.t_orders", "main.demo.t_returns", "main.demo.t_stores", "main.demo.t_shops"
TBL_OPS = "main.ops.t_stock"  # another schema
TBL_PLAIN = "main.demo.t_plain"  # no owner's definition: COUNT(*) only, so no cross part
TBL_SKUS = "main.demo.t_skus"  # no dimension in common with TBL
COLUMNS = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"},
           {"name": "order_id", "type": "STRING"}, {"name": "amount", "type": "DECIMAL(18,2)"}]
# SUM(amount) over the region: North 300, South 50, West 70 (TBL); North 40, West 10
TBL_ROWS = [{"region": "North", "product_line": "A", "order_id": "o1", "amount": 200},
            {"region": "North", "product_line": "B", "order_id": "o2", "amount": 100},
            {"region": "South", "product_line": "A", "order_id": "o3", "amount": 50},
            {"region": "West", "product_line": "A", "order_id": "o4", "amount": 70}]
TBL2_ROWS = [{"region": "North", "product_line": "A", "order_id": "r1", "amount": 40},
             {"region": "West", "product_line": "A", "order_id": "r2", "amount": 10}]
LINES_YAML = """
version: 1.1
source: main.demo.lines
dimensions:
  - name: product_line
    expr: product_line
measures:
  - name: line_total
    expr: SUM(amount)
"""
ALL_EVIDENCE = ["name_match", "uc_key"]


# Each owned table names its owned measure distinctly (two tables both measured "net_total" would make a ratio of a
# measure over itself, which the planner refuses). An unowned table here has dimensions only, so its measure is COUNT(*).
OWNED = {TBL: "net_total", TBL2: "net_returns", TBL3: "net_stores", TBL4: "net_shops"}
DIM_COLUMNS = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"},
               {"name": "order_id", "type": "STRING"}]


def table_record(ref, columns=COLUMNS, *, measure="owned", expr="SUM(amount)"):
    """A table's record as the table reader makes it, with one owner's definition (a Genie snippet) of ``measure``."""
    if measure == "owned":
        measure = OWNED.get(ref, "net_total")
    if measure is None:
        return table_semantics(ref, DIM_COLUMNS if columns is COLUMNS else columns)
    base = table_semantics(ref, columns)
    owned = TableMeasure(name=measure, type="DECIMAL(38,2)", expr=expr,
                         source=SemanticSource(kind="genie_snippet", id="space-demo/snippet-1"))
    return TableSemantics(**{**base.model_dump(), "measures": [*base.measures, owned]})


def table(ref, *, cert="none", use=4, record=None):
    """(the asset as resolution lists it, its semantics as the planner reads them)."""
    asset = {"ref": ref, "kind": "table", "status": "ok", "certification": {"status": cert}, "use_30d": use}
    return asset, as_asset_semantics(record if record is not None else table_record(ref))


def view(ref, yaml_text=fx.REVENUE_YAML, *, cert="certified", use=5, types=fx.REVENUE_TYPES):
    asset = {"ref": ref, "kind": "metric_view", "status": "ok", "certification": {"status": cert}, "use_30d": use}
    return asset, metric_view_semantics(ref, yaml_text, column_types=types)


def _scope(*entries):
    resolution = {"scope_version": 1, "error": None, "assets": [a for a, _ in entries]}
    return resolution, [s for _, s in entries]


def _plan(resolution, semantics, joins=None):
    return P.default_plan(DEFINITION, resolution, semantics, created_by="t", created_at="2026-12-07T00:00:00Z",
                          joins=joins).plan


def _cross(plan):
    return [c for c in plan["cells"] if c["route_type"] == "cross_asset"]


def _pair(cell):
    return frozenset({cell["asset_ref"], cell["cross"]["second"]})


def _fk(column, child, parent):
    return JoinKey(kind="foreign", columns=[column], parent_table=parent, parent_columns=[column],
                   source=SemanticSource(kind="table_columns", id=child))


def _edge(left, right):
    return JoinEdge(left_table=left, right_table=right, left_columns=["region"], right_columns=["region"],
                    source=SemanticSource(kind="genie_snippet", id="space-demo/agent-1"))


def _cross_cell(first, measure, second, second_measure, shared="region"):
    return PlanCell.model_validate({
        "cell_id": "c-0123456789abcdef", "asset_ref": first, "shape": "aggregation", "route_type": "cross_asset",
        "measure": measure, "group_by": [shared], "filters": [], "time_grain": None, "target_count": 1,
        "forecast_strength": "defined", "forecast_reason": "join_backed",
        "weight": {"use": 0.5, "centrality": 0.1, "centrality_source": "degree"}, "seeds": [],
        "cross": {"second": second, "second_measure": second_measure, "shared": shared}})


# --- the pairing -------------------------------------------------------------------------------------------------------

def test_two_tables_sharing_a_dimension_pair_in_one_cross_cell():
    resolution, semantics = _scope(table(TBL), table(TBL2))
    cells = _cross(_plan(resolution, semantics))
    assert len(cells) == 1
    assert _pair(cells[0]) == {TBL, TBL2}
    assert cells[0]["measure"] == "net_total" and cells[0]["cross"]["second_measure"] == "net_returns"
    assert cells[0]["cross"]["shared"] == "region" and cells[0]["group_by"] == ["region"]


def test_tables_with_no_shared_dimension_get_no_cross_cell():
    resolution, semantics = _scope(table(TBL), table(TBL_SKUS, record=table_record(
        TBL_SKUS, [{"name": "sku", "type": "STRING"}, {"name": "amount", "type": "DECIMAL(18,2)"}])))
    assert _cross(_plan(resolution, semantics)) == []


def test_an_unowned_table_with_no_measure_pairs_as_a_dimension_table():
    # G5 (was FD-10 follow-up): a table with no measure to sum (its COUNT(*) only) is a dimension table, so the pair is a
    # grouped_by: the fact's measure by the dimension table's attribute, with no second measure
    plain = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"}]
    resolution, semantics = _scope(table(TBL), table(TBL_PLAIN, record=table_record(TBL_PLAIN, plain, measure=None)))
    cells = _cross(_plan(resolution, semantics))
    assert len(cells) == 1 and _pair(cells[0]) == {TBL, TBL_PLAIN}
    assert (cells[0]["asset_ref"], cells[0]["measure"], cells[0]["cross"]["second_measure"]) == (TBL, "net_total", None)
    assert cells[0]["cross"]["kind"] == "grouped_by" and cells[0]["cross"]["shared"] == "region"
    assert cells[0]["group_by"] == ["product_line"]


def test_a_pair_across_two_schemas_comes_before_a_pair_within_one_schema():
    # A (highest score) shares only product_line with B; B shares region with C in another schema, so the first
    # pass pairs B with C, and A's pair with B (same schema) comes after, though A ranks first.
    a_yaml = LINES_YAML
    resolution, semantics = _scope(
        view("main.demo.mv_lines", a_yaml, use=9, types={"product_line": "STRING", "amount": "DECIMAL(18,2)"}),
        view(fx.REVENUE, use=5),
        table(TBL_OPS, use=1, record=table_record(TBL_OPS, [{"name": "region", "type": "STRING"},
                                                             {"name": "amount", "type": "DECIMAL(18,2)"}])))
    # Each pair is declared related (an owner's join edge between the source tables), so the order alone decides
    joins = JoinInputs(sources={"main.demo.mv_lines": "main.demo.lines", fx.REVENUE: fx.REVENUE_SOURCE, TBL_OPS: TBL_OPS},
                       edges=(_edge("main.demo.lines", fx.REVENUE_SOURCE), _edge(fx.REVENUE_SOURCE, TBL_OPS)))
    cells = _cross(_plan(resolution, semantics, joins=joins))
    assert [_pair(c) for c in cells] == [frozenset({fx.REVENUE, TBL_OPS}), frozenset({"main.demo.mv_lines", fx.REVENUE})]


def test_the_cap_is_three_for_tables_too():
    resolution, semantics = _scope(table(TBL), table(TBL2), table(TBL3), table(TBL4))
    cells = _cross(_plan(resolution, semantics))
    assert len(cells) == P.CROSS_CELLS == 3
    assert len({_pair(c) for c in cells}) == 3


def test_a_saved_table_cross_cell_whose_second_measure_is_not_owner_defined_is_refused():
    resolution, semantics = _scope(table(TBL), table(TBL2))
    plan = _plan(resolution, semantics)
    bad = [dict(c, cross={**c["cross"], "second_measure": "missing"}) if c["route_type"] == "cross_asset" else c
           for c in plan["cells"]]
    with pytest.raises(P.PlanRefused) as err:
        P.validate_plan({**plan, "cells": bad}, resolution, semantics)
    assert err.value.code == P.BRIEF_INVALID


# --- the forecast: a table part is defined, and the join's evidence sets the rest ---------------------------------------

@pytest.mark.parametrize("joins, level, reason", [
    (None, "inferred", "join_name_match"),
    (JoinInputs(sources={TBL: TBL, TBL2: TBL2}, constraints={TBL2: (_fk("region", TBL2, TBL),)}),
     "defined", "join_backed"),
    (JoinInputs(sources={TBL: TBL, TBL2: TBL2}, edges=(_edge(TBL, TBL2),)), "defined", "join_backed"),
])
def test_a_table_and_a_table_forecast_by_their_join_evidence(joins, level, reason):
    resolution, semantics = _scope(table(TBL), table(TBL2))
    cell = _cross(_plan(resolution, semantics, joins=joins))[0]
    assert (cell["forecast_strength"], cell["forecast_reason"]) == (level, reason)


@pytest.mark.parametrize("joins, level, reason", [
    # The view's source and the table are declared related (a foreign key on order_id), never on the shared region
    (JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, TBL: TBL}, constraints={TBL: (_fk("order_id", TBL, fx.REVENUE_SOURCE),)}),
     "inferred", "join_name_match"),
    (JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, TBL: TBL}, constraints={TBL: (_fk("region", TBL, fx.REVENUE_SOURCE),)}),
     "defined", "join_backed"),
    (JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, TBL: TBL}, edges=(_edge(fx.REVENUE_SOURCE, TBL),)),
     "defined", "join_backed"),
])
def test_a_certified_view_and_a_table_forecast_by_their_join_evidence(joins, level, reason):
    resolution, semantics = _scope(view(fx.REVENUE), table(TBL))
    cell = _cross(_plan(resolution, semantics, joins=joins))[0]
    assert _pair(cell) == {fx.REVENUE, TBL}
    assert (cell["forecast_strength"], cell["forecast_reason"]) == (level, reason)


def test_a_table_part_is_defined_or_inferred_as_its_owner_defines_its_measure():
    built = as_asset_semantics(table_record(TBL))
    unbuilt = as_asset_semantics(table_record(TBL_PLAIN, measure=None))
    assert levels.table_part_forecast(built, "net_total", "none") == ("defined", "owner_definition")
    assert levels.table_part_forecast(unbuilt, "COUNT(*)", "none") == ("inferred", "no_owner_definition")


def test_a_walk_like_scope_plans_cross_cells_that_reach_the_table_part():
    # three joinable tables and one certified metric view, as the lead's dev walk had (synthetic names)
    resolution, semantics = _scope(view(fx.REVENUE, use=9), table(TBL, use=4), table(TBL2, use=3),
                                   table(TBL3, use=2))
    plan = _plan(resolution, semantics)
    cells = _cross(plan)
    assert cells and any(TBL in _pair(c) or TBL2 in _pair(c) or TBL3 in _pair(c) for c in cells)
    P.validate_plan(plan, resolution, semantics)
    stripped = {**plan, "cells": [{k: v for k, v in c.items() if k not in ("forecast_strength", "forecast_reason")}
                                  for c in plan["cells"]]}
    recomputed = P.forecast_cells(stripped, resolution, semantics)
    assert [(c["forecast_strength"], c["forecast_reason"]) for c in recomputed["cells"]] == [
        (c["forecast_strength"], c["forecast_reason"]) for c in plan["cells"]]
    est = P.estimate(plan, DEFINITION, repeats=2, resolution=resolution, semantics=semantics)
    assert est["model_calls"]["corroboration"] == sum(
        2 * c["target_count"] for c in plan["cells"]
        if c["route_type"] != "cross_asset" and c["forecast_strength"] == "inferred")


# --- the route: a table part is table_sql's statement, joined on the shared column --------------------------------------

def _route(cell, records, *, evidence=ALL_EVIDENCE):
    semantics = {fx.REVENUE: metric_view_semantics(fx.REVENUE, fx.REVENUE_YAML, column_types=fx.REVENUE_TYPES),
                 **{ref: as_asset_semantics(rec) for ref, rec in records.items()}}
    certs = {fx.REVENUE: "certified", **{ref: "none" for ref in records}}
    fake = fx.FakeWarehouse(tables={fx.REVENUE: fx.REVENUE_ROWS, TBL: TBL_ROWS, TBL2: TBL2_ROWS})
    outcome = R.route_cross(cell, semantics=semantics, certification=certs, evidence=evidence, execute=fake,
                            run_as="app_sp", as_of=None, timezone=fx.TZ, tables=records)
    return outcome, fake


def test_a_table_part_is_the_table_builders_statement_joined_on_the_shared_column():
    outcome, fake = _route(_cross_cell(fx.REVENUE, "net_revenue", TBL, "net_total"), {TBL: table_record(TBL)})
    assert outcome.excluded is None and outcome.key is not None
    sql = fake.statements[0]
    assert "MEASURE(`net_revenue`)" in sql
    assert "SUM(amount) AS `net_total` FROM `main`.`demo`.`t_orders`" in sql
    assert "ON part_1.`region` = part_2.`region`" in sql
    assert outcome.key.row_count == 2  # North and South: West has no revenue row, East no table row
    assert [row[3] for row in outcome.key.rows_sample] == ["5.000000", "18.000000"]


def test_a_table_part_names_its_own_kind_and_level_on_the_route():
    outcome, _ = _route(_cross_cell(fx.REVENUE, "net_revenue", TBL, "net_total"), {TBL: table_record(TBL)})
    route = outcome.route
    assert [(a.kind, a.ref) for a in route.asset_refs] == [("metric_view", fx.REVENUE), ("table", TBL)]
    assert [(p.asset_ref, p.measure, p.level) for p in route.cross.parts] == [
        (fx.REVENUE, "net_revenue", "certified"), (TBL, "net_total", "defined")]
    assert (route.cross.join.evidence, route.cross.join.level) == ("uc_key", "defined")
    assert outcome.key_strength == "defined"
    assert isinstance(GoldenRoute.model_validate(route.model_dump(mode="json")), GoldenRoute)


def test_two_table_parts_each_read_their_own_table_and_forecast_by_the_join():
    records = {TBL: table_record(TBL), TBL2: table_record(TBL2)}
    cell = _cross_cell(TBL, "net_total", TBL2, "net_returns")
    outcome, fake = _route(cell, records)
    sql = fake.statements[0]
    assert "FROM `main`.`demo`.`t_orders`" in sql and "FROM `main`.`demo`.`t_returns`" in sql
    assert "MEASURE(" not in sql  # neither part is a metric view
    assert [(a.kind, a.ref) for a in outcome.route.asset_refs] == [("table", TBL), ("table", TBL2)]
    assert [row[3] for row in outcome.key.rows_sample] == ["7.500000", "7.000000"]
    assert outcome.key_strength == "defined"
    weak, _ = _route(cell, records, evidence=["name_match"])
    assert weak.key_strength == "inferred" and weak.route.cross.join.level == "inferred"


def test_an_unowned_table_part_with_no_writers_is_refused_before_any_statement():
    plain = table_record(TBL_PLAIN, measure=None)
    fake = fx.FakeWarehouse()
    spec = R.CrossSpec(fx.REVENUE, "net_revenue", TBL_PLAIN, "COUNT(*)", "region")
    semantics = {fx.REVENUE: metric_view_semantics(fx.REVENUE, fx.REVENUE_YAML, column_types=fx.REVENUE_TYPES),
                 TBL_PLAIN: as_asset_semantics(plain)}
    with pytest.raises(R.CrossKeyError) as err:
        R.cross_route(spec, semantics=semantics, certification={fx.REVENUE: "certified", TBL_PLAIN: "none"},
                      evidence=ALL_EVIDENCE, execute=fake, run_as="app_sp", as_of=None, timezone=fx.TZ,
                      tables={TBL_PLAIN: plain})
    assert err.value.args[0] == "part_no_writers"
    assert fake.statements == []


# --- the offline path: phrase, then the closed-plan round trip, then the stored item ---------------------------------

def test_a_table_cross_question_is_phrased_round_tripped_and_stored_as_a_cross_item():
    records = {TBL: table_record(TBL), TBL2: table_record(TBL2)}
    cell = _cross_cell(TBL, "net_total", TBL2, "net_returns")
    outcome, fake = _route(cell, records)
    spec = R.spec_of(cell)
    question = X.phrase_cross(spec, outcome.key, scope_timezone=fx.TZ, complete=fx.FakeModel(
        fx.phrase_reply("For each region, how much order value does each return bring in?")))
    reply = json.dumps({"numerator": {"asset": TBL, "measure": "net_total"},
                        "denominator": {"asset": TBL2, "measure": "net_returns"},
                        "group_by": ["region"], "filters": []})
    semantics = {ref: as_asset_semantics(rec) for ref, rec in records.items()}
    state, checks = X.qualify_cross(spec, outcome.key, question, semantics=semantics,
                                    certification={TBL: "none", TBL2: "none"}, evidence=ALL_EVIDENCE,
                                    execute=fake, run_as="app_sp", as_of=None, timezone=fx.TZ,
                                    round_trip_complete=fx.FakeModel(reply), tables=records)
    assert state == "qualified", [c.reason for c in checks if c.outcome != "pass"]
    item = X.cross_item(spec, outcome.route, outcome.key, outcome.key_strength, question, checks, state,
                        scope_id=DEFINITION["scope_id"], scope_version=1, benchmark_version=1, when=fx.NOW)
    assert item.golden_route.kind == "cross_asset"
    assert [a.kind for a in item.golden_route.asset_refs] == ["table", "table"]
    assert item.key_strength == "defined"


# --- the join evidence reads a table as its own source table -------------------------------------------------------------

class _Table:
    def __init__(self, columns=(), constraints=()):
        self.view_definition = None
        self.columns = [SimpleNamespace(name=n, type_text="STRING", type_json=None) for n in columns]
        self.table_constraints = list(constraints)


class _Tables:
    def __init__(self, tables):
        self.tables = tables

    def get(self, *, full_name):
        return self.tables[full_name]


def test_a_table_is_its_own_source_and_its_key_backs_the_join():
    fk = SimpleNamespace(child_columns=["region"], parent_table=TBL, parent_columns=["region"], name="fk_region")
    tables = _Tables({
        TBL: _Table(columns=["region", "product_line", "order_id", "amount"]),
        TBL2: _Table(columns=["region", "order_id", "amount"],
                     constraints=[SimpleNamespace(primary_key_constraint=None, foreign_key_constraint=fk,
                                                  named_table_constraint=None)]),
    })
    resolution = {"scope_version": 1, "error": None, "assets": [
        {"ref": TBL, "kind": "table", "status": "ok"}, {"ref": TBL2, "kind": "table", "status": "ok"}]}
    semantics = [as_asset_semantics(table_record(TBL)), as_asset_semantics(table_record(TBL2))]
    inputs = sr.read_join_inputs(SimpleNamespace(tables=tables), resolution, semantics)
    assert inputs.sources == {TBL: TBL, TBL2: TBL2}
    assert je.evidence(inputs, TBL, TBL2, "region") == ["uc_key", "name_match"]


# --- the generate job reads the table records a cross cell's table part is built from ---------------------------------

def test_the_job_reads_table_records_for_a_cross_cell_with_a_table_part_only(monkeypatch):
    from genie_one_eval.jobs import generate_entry as G

    reads = []
    monkeypatch.setattr(G, "read_table_semantics", lambda sp, resolution: reads.append("table") or [])
    monkeypatch.setattr(G, "read_agent_semantics", lambda *a: [])
    monkeypatch.setattr(G, "read_dashboard_semantics", lambda *a: [])
    semantics = {fx.REVENUE: metric_view_semantics(fx.REVENUE, fx.REVENUE_YAML, column_types=fx.REVENUE_TYPES),
                 fx.ORDERS: metric_view_semantics(fx.ORDERS, fx.ORDERS_YAML, column_types=fx.ORDERS_TYPES),
                 TBL: as_asset_semantics(table_record(TBL))}
    certs = {fx.REVENUE: "certified", fx.ORDERS: "certified", TBL: "none"}
    views_only = _cross_cell(fx.REVENUE, "net_revenue", fx.ORDERS, "order_count")
    with_table = _cross_cell(fx.REVENUE, "net_revenue", TBL, "net_total")
    assert G.table_records(None, {}, [views_only], semantics, certs) == {} and reads == []
    G.table_records(None, {}, [with_table], semantics, certs)
    assert reads == ["table"]


# --- FD-10 follow-up: a table with no owner's definition is an inferred part --------------------------------------------
# Its statement is the agreed key of two writers of different families, the table cell's corroborated rule (no owner's
# definition, so no table_sql statement). Its level is inferred; the cross cell's is the weakest part's, inferred.

TBL_A, TBL_B, TBL_C, TBL_D = "main.demo.t_a", "main.demo.t_b", "main.demo.t_c", "main.demo.t_d"
TBL_STOCK = "main.ops.t_stock"


def _unowned(ref, columns=None, use=4):
    """An unowned table: no owner's definition, so its candidate measure is its own numeric column (SUM, Inferred),
    named by the table, so two such tables never ratio one measure over itself. ``columns`` overrides it."""
    if columns is None:
        short = ref.rsplit(".", 1)[-1]
        columns = [*DIM_COLUMNS, {"name": f"amount_{short}", "type": "DECIMAL(18,2)"}]
    return table(ref, use=use, record=table_record(ref, columns, measure=None))


class Writer:
    """One of the two writers: its model's name, and an optional filter that makes its statement read other rows. Writes
    the statement over the table it is asked about, and counts its calls."""

    def __init__(self, model, where=None, alias="COUNT(*)"):
        self.model, self.where, self.alias, self.calls = model, where, alias, 0

    def __call__(self, prompt, payload):
        self.calls += 1
        table_ = "`" + "`.`".join(payload["asset"].split(".")) + "`"
        shared = payload["group_by"][0]
        clause = f" WHERE `{shared}` = '{self.where}'" if self.where else ""
        return f"SELECT `{shared}`, COUNT(*) AS `{self.alias}` FROM {table_}{clause} GROUP BY `{shared}`"


def _two_writers(where=None):
    return [Writer("claude-writer"), Writer("gpt-writer", where)]


def _route_unowned(cell, records, writers, inferred=None):
    semantics = {fx.REVENUE: metric_view_semantics(fx.REVENUE, fx.REVENUE_YAML, column_types=fx.REVENUE_TYPES),
                 **{ref: as_asset_semantics(rec) for ref, rec in records.items()}}
    certs = {fx.REVENUE: "certified", **{ref: "none" for ref in records}}
    fake = fx.FakeWarehouse(tables={fx.REVENUE: fx.REVENUE_ROWS, TBL_A: TBL_ROWS, TBL_B: TBL2_ROWS,
                                    TBL_C: TBL_ROWS})
    cache = {} if inferred is None else inferred
    outcome = R.route_cross(cell, semantics=semantics, certification=certs, evidence=ALL_EVIDENCE, execute=fake,
                            run_as="app_sp", as_of=None, timezone=fx.TZ, writers=writers, inferred=cache)
    return outcome, fake, cache


def test_an_unowned_table_part_is_the_agreed_statement_of_two_writers_joined_on_the_shared_column():
    records = {TBL_A: table_record(TBL_A, measure=None), TBL_B: table_record(TBL_B, measure=None)}
    writers = _two_writers()
    outcome, fake, _ = _route_unowned(_cross_cell(TBL_A, "COUNT(*)", TBL_B, "COUNT(*)"), records, writers)
    assert outcome.excluded is None and outcome.key is not None
    assert [w.calls for w in writers] == [2, 2]  # each writer asked once per part, the same call path as a table cell
    sql = fake.statements[-1]
    assert sql.startswith("WITH part_1 AS (") and "ON part_1.`region` = part_2.`region`" in sql
    assert "COUNT(*) AS `COUNT(*)` FROM `main`.`demo`.`t_a`" in sql
    assert [(a.kind, a.ref) for a in outcome.route.asset_refs] == [("table", TBL_A), ("table", TBL_B)]
    assert [(p.asset_ref, p.level) for p in outcome.route.cross.parts] == [(TBL_A, "inferred"), (TBL_B, "inferred")]
    assert outcome.key_strength == "inferred"


def test_a_writer_that_names_its_count_otherwise_is_kept_and_the_composed_statement_names_that_column():
    # G2 (dev 2026-12-07): carrier x carrier_financials was route_error:CrossKeyError because the writers' count was
    # aliased "n", not "COUNT(*)". The agreed rows are the same, so the part is kept and joined on the writer's column.
    records = {TBL_A: table_record(TBL_A, measure=None), TBL_B: table_record(TBL_B, measure=None)}
    writers = [Writer("claude-writer", alias="n"), Writer("gpt-writer", alias="n")]
    outcome, fake, _ = _route_unowned(_cross_cell(TBL_A, "COUNT(*)", TBL_B, "COUNT(*)"), records, writers)
    assert outcome.excluded is None and outcome.key is not None
    sql = fake.statements[-1]
    assert "part_1.`n`" in sql and "part_2.`n`" in sql and "ON part_1.`region` = part_2.`region`" in sql
    assert outcome.key_strength == "inferred"


def test_an_unowned_part_beside_a_certified_view_is_inferred_and_the_view_keeps_its_own_level():
    records = {TBL_A: table_record(TBL_A, measure=None)}
    outcome, _, _ = _route_unowned(_cross_cell(fx.REVENUE, "net_revenue", TBL_A, "COUNT(*)"), records, _two_writers())
    assert [(p.asset_ref, p.level) for p in outcome.route.cross.parts] == [(fx.REVENUE, "certified"), (TBL_A, "inferred")]
    assert outcome.key_strength == "inferred"


def test_the_agreed_statement_is_kept_so_the_round_trip_never_asks_the_models_again():
    records = {TBL_A: table_record(TBL_A, measure=None), TBL_B: table_record(TBL_B, measure=None)}
    writers, cache = _two_writers(), {}
    cell = _cross_cell(TBL_A, "COUNT(*)", TBL_B, "COUNT(*)")
    _route_unowned(cell, records, writers, inferred=cache)
    _route_unowned(cell, records, writers, inferred=cache)
    assert [w.calls for w in writers] == [2, 2] and len(cache) == 2


def test_writers_that_disagree_on_the_part_refuse_it_before_the_composed_statement():
    records = {TBL_A: table_record(TBL_A, measure=None), TBL_B: table_record(TBL_B, measure=None)}
    writers = _two_writers(where="North")  # the second writer's statement reads other rows: the keys don't agree
    fake = fx.FakeWarehouse(tables={TBL_A: TBL_ROWS, TBL_B: TBL2_ROWS})
    semantics = {ref: as_asset_semantics(rec) for ref, rec in records.items()}
    with pytest.raises(R.CrossKeyError) as err:
        R.cross_route(R.spec_of(_cross_cell(TBL_A, "COUNT(*)", TBL_B, "COUNT(*)")), semantics=semantics,
            certification={TBL_A: "none", TBL_B: "none"}, evidence=ALL_EVIDENCE, execute=fake, run_as="app_sp",
            as_of=None, timezone=fx.TZ, writers=writers, inferred={})
    assert err.value.args[0] == "part_disagree"
    assert not any(s.startswith("WITH part_1") for s in fake.statements)


def test_two_writers_of_one_family_refuse_the_part():
    records = {TBL_A: table_record(TBL_A, measure=None), TBL_B: table_record(TBL_B, measure=None)}
    writers = [Writer("claude-one"), Writer("claude-two")]
    fake = fx.FakeWarehouse(tables={TBL_A: TBL_ROWS, TBL_B: TBL2_ROWS})
    semantics = {ref: as_asset_semantics(rec) for ref, rec in records.items()}
    with pytest.raises(R.CrossKeyError) as err:
        R.cross_route(R.spec_of(_cross_cell(TBL_A, "COUNT(*)", TBL_B, "COUNT(*)")), semantics=semantics,
                      certification={TBL_A: "none", TBL_B: "none"}, evidence=ALL_EVIDENCE, execute=fake,
                      run_as="app_sp", as_of=None, timezone=fx.TZ, writers=writers, inferred={})
    assert err.value.args[0] == "part_not_inferred" and fake.statements == []


@pytest.mark.parametrize("joins", [
    None,
    JoinInputs(sources={TBL_A: TBL_A, TBL_B: TBL_B}, constraints={TBL_B: (_fk("region", TBL_B, TBL_A),)}),
    JoinInputs(sources={TBL_A: TBL_A, TBL_B: TBL_B}, edges=(_edge(TBL_A, TBL_B),)),
])
def test_an_unowned_table_pair_forecasts_inferred_whatever_the_join_evidence(joins):
    resolution, semantics = _scope(_unowned(TBL_A), _unowned(TBL_B))
    cell = _cross(_plan(resolution, semantics, joins=joins))[0]
    assert (cell["forecast_strength"], cell["forecast_reason"]) == ("inferred", "no_owner_definition")


def test_a_certified_view_with_an_unowned_table_is_inferred_by_the_table_part():
    joins = JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, TBL_A: TBL_A},
                       constraints={TBL_A: (_fk("region", TBL_A, fx.REVENUE_SOURCE),)})
    resolution, semantics = _scope(view(fx.REVENUE), _unowned(TBL_A))
    cell = _cross(_plan(resolution, semantics, joins=joins))[0]
    assert _pair(cell) == {fx.REVENUE, TBL_A}
    assert (cell["forecast_strength"], cell["forecast_reason"]) == ("inferred", "no_owner_definition")


def test_owner_defined_pairs_come_first_then_the_inferred_pairs():
    resolution, semantics = _scope(table(TBL, use=4), table(TBL2, use=4), _unowned(TBL_C))
    cells = _cross(_plan(resolution, semantics))
    assert len(cells) == P.CROSS_CELLS == 3
    assert _pair(cells[0]) == {TBL, TBL2}  # both parts owner-defined: the first tier
    assert all(TBL_C in _pair(c) for c in cells[1:])  # the unowned table's pairs follow, Inferred
    assert all(TBL_C in _pair(c) for c in cells[1:])


def test_across_schemas_comes_first_among_the_inferred_pairs():
    resolution, semantics = _scope(_unowned(TBL_A), _unowned(TBL_B), _unowned(TBL_STOCK))
    cells = _cross(_plan(resolution, semantics))
    assert _pair(cells[0]) == {TBL_A, TBL_STOCK}  # across: first, though TBL_A and TBL_B share a schema
    assert all(c["forecast_strength"] == "inferred" for c in cells)


def test_the_cap_holds_for_unowned_tables():
    resolution, semantics = _scope(_unowned(TBL_A), _unowned(TBL_B), _unowned(TBL_C), _unowned(TBL_D))
    cells = _cross(_plan(resolution, semantics))
    assert len(cells) == P.CROSS_CELLS == 3 and len({_pair(c) for c in cells}) == 3


def test_the_walk_like_scope_of_unowned_tables_and_a_certified_view_plans_cross_cells_and_costs_its_writers():
    resolution, semantics = _scope(view(fx.REVENUE, use=9), _unowned(TBL_A, use=4), _unowned(TBL_B, use=3),
                                   _unowned(TBL_C, use=2))
    plan = _plan(resolution, semantics)
    cells = _cross(plan)
    assert cells and all(c["forecast_strength"] == "inferred" for c in cells)  # each pair has an unowned table
    P.validate_plan(plan, resolution, semantics)
    unowned = {TBL_A, TBL_B, TBL_C}
    expected = sum(2 * c["target_count"] for c in plan["cells"]
                   if c["route_type"] != "cross_asset" and c["forecast_strength"] == "inferred") + sum(
        2 * c["target_count"] * sum(ref in unowned for ref in (c["asset_ref"], c["cross"]["second"]))
        for c in cells)
    est = P.estimate(plan, DEFINITION, repeats=2, resolution=resolution, semantics=semantics)
    assert est["model_calls"]["corroboration"] == expected and expected > 0
