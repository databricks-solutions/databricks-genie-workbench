"""AC-WI-M3G-26.2 wired (item 39; benchmark 1.22, scope 1.17): a table cell whose measure has
an owner's definition (a Genie snippet's, a metric view's or a dashboard field's) is built by ``table_sql()``, one
SELECT with no model call, ``table_lint`` checked, and its key is Defined. The plan forecasts the same rule, so its
Defined forecast is what generate builds; the estimate counts no corroboration for it.

Fail closed: a cell whose record the route doesn't hold, or holds differently from the plan's semantics, is excluded
``DefinitionUnread``, never corroborated in its place; a builder refusal is excluded with its class; COUNT(*) from the
table's columns, a lookup, and a table whose certification is unknown or deprecated corroborate as before.
"""

from __future__ import annotations

import copy
import dataclasses
import os
import random

import pytest

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts import scope as sc
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import levels
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.ported import concepts
from genie_one_eval.generate.table_semantics import COUNT_ALL, as_asset_semantics
from genie_one_eval.generate.table_sql import table_sql
from genie_one_eval.jobs import generate_entry as ge

from . import test_wi_m3g_05_route as r5
from . import test_wi_m3g_26_plan_wiring as pw
from .test_wi_m3g_26_table_sql import FIELD, ORDERS as RECORD, REF, SNIPPET, defined

VIEW_DEF = sc.SemanticSource(kind="metric_view", id="main.demo.mv_orders")
RECORD_ALL = defined(RECORD, "view_revenue", "SUM(`amount`)", VIEW_DEF)
SEM = as_asset_semantics(RECORD_ALL)
OWNER = ["net_revenue", "customers", "view_revenue"]  # a Genie snippet's, a dashboard field's, a metric view's
WRITTEN = f"SELECT `region`, COUNT(*) FROM {REF} GROUP BY `region`"
SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261116"))


def _cell(measure="net_revenue", **change):
    base = {**copy.deepcopy(r5.FIX["cells"]["table"]), "measure": measure, "group_by": ["region"], "filters": [],
            "shape": "comparison", "forecast_strength": "defined"}
    return PlanCell.model_validate({**base, **change})


def _route(c=None, *, tables="default", cert="none", cur=(), ws="default", sem=None, others=None):
    ex = r5.Executor()
    ws = r5.writers(a=WRITTEN, b=WRITTEN + " ORDER BY 1") if ws == "default" else ws
    tables = {REF: RECORD_ALL} if tables == "default" else tables
    out = rt.route_cell(c or _cell(), semantics={**(others or {}), REF: sem or SEM}, curated=list(cur), execute=ex,
                        writers=ws,
                        run_as="app_sp", as_of=None, timezone=r5.TZ, certification=cert, tables=tables)
    return out, ex, ws


# --- the rule ---------------------------------------------------------------------------------------------------
def test_wi_m3g_26_the_owners_definitions_are_the_definition_kinds_less_the_tables_columns():
    from genie_one_eval.generate import table_sql as ts
    assert set(levels.OWNER_DEFINITIONS) == set(ts.DEFINITION_KINDS) - {"table_columns"}
    assert set(levels.OWNER_DEFINITIONS) <= set(sc.SOURCE_KINDS) and "comment" not in levels.OWNER_DEFINITIONS


@pytest.mark.parametrize("cert", levels.CERTIFICATIONS)
def test_wi_m3g_26_a_table_cell_is_built_only_from_an_owners_definition_over_a_read_certification(cert):
    for measure in OWNER:
        assert levels.table_built(SEM, measure, cert) is levels.owner_defined(cert), (measure, cert)
    for measure in (COUNT_ALL, None, "not_a_measure"):
        assert levels.table_built(SEM, measure, cert) is False, (measure, cert)
    view = r5.semantics()["main.demo.mv_revenue"]
    assert levels.table_built(view, "net_revenue", cert) is False  # a metric view's record is never a table's
    assert levels.table_built(dataclasses.replace(SEM, kind="metric_view"), "net_revenue", cert) is False


@pytest.mark.parametrize("cert", ["certified", "none"])
def test_wi_m3g_26_a_built_tables_level_is_defined_whatever_its_certification(cert):
    assert levels.route_level("table_sql", cert) == "defined"


@pytest.mark.parametrize("cert", ["unknown", "deprecated"])
def test_wi_m3g_26_no_table_route_has_a_level_over_an_unread_or_deprecated_table(cert):
    with pytest.raises(ValueError):
        levels.route_level("table_sql", cert)


# --- the route --------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("measure", OWNER)
@pytest.mark.parametrize("cert", ["none", "certified"])
def test_wi_m3g_26_a_table_cell_with_an_owners_definition_is_built_with_no_model_call_and_is_defined(measure, cert):
    out, ex, ws = _route(_cell(measure), cert=cert)
    assert out.excluded is None and out.route.kind == "table_sql" and out.key_strength == "defined"
    assert out.route.sql == table_sql(RECORD_ALL, measure, group_by=["region"])
    assert ex.calls == [(out.route.sql, "app_sp")] and r5.calls(ws) == [[], []]
    assert [(a.kind, a.ref) for a in out.route.asset_refs] == [("table", REF)]
    assert out.definition_source == dict(SEM.sources)[measure]
    assert out.key_strength in bm.strengths_of("keyed", out.route)
    assert out.route.flags == [] and out.route.curated is None and out.route.corroboration is None
    bm.GoldenRoute.model_validate(out.route.model_dump())


def test_wi_m3g_26_the_same_cell_gives_byte_identical_sql_whatever_its_forecast_word():
    first, _, _ = _route()
    for word in ("inferred", "corroborated", "trusted", "governed", "certified"):
        again, _, _ = _route(_cell(forecast_strength=word))
        assert again.route.model_dump() == first.route.model_dump() and again.key == first.key, word


@pytest.mark.parametrize("measure", [COUNT_ALL, None])
def test_wi_m3g_26_count_star_and_a_lookup_have_no_owners_definition_and_corroborate(measure):
    """AC-WI-M3G-26.3 (review C P3-3): a cell whose measure has no owner's definition goes to the two writers. The
    table's own COUNT(*) is the engine's, not an owner's: its source is table_columns, which the builder never reads as
    a definition, even under a certified table (benchmark 1.22)."""
    assert not levels.table_built(SEM, measure, "certified")
    out, ex, ws = _route(_cell(measure, shape="lookup" if measure is None else "aggregation"))
    assert out.route.kind == "corroborated_sql" and [len(c) for c in r5.calls(ws)] == [1, 1]


@pytest.mark.parametrize("cert, flags", [("unknown", []), ("deprecated", ["deprecated_asset"])])
def test_wi_m3g_26_a_table_whose_certification_is_unread_or_deprecated_is_never_built(cert, flags):
    out, ex, ws = _route(cert=cert)
    assert out.route.kind == "corroborated_sql" and out.route.flags == flags
    assert [len(c) for c in r5.calls(ws)] == [1, 1] and table_sql(RECORD_ALL, "net_revenue", group_by=["region"]) \
        not in [s for s, _ in ex.calls]


@pytest.mark.parametrize("tables", [None, {}, {"main.demo.other": RECORD_ALL}])
def test_wi_m3g_26_a_record_the_route_doesnt_hold_excludes_the_cell_and_never_corroborates(tables):
    out, ex, ws = _route(tables=tables)
    assert out.route is None and out.key is None and out.excluded == "route_error:DefinitionUnread"
    assert ex.calls == [] and r5.calls(ws) == [[], []]


def test_wi_m3g_26_a_record_unlike_the_plans_semantics_excludes_the_cell():
    other = defined(RECORD_ALL, "net_revenue_2", "SUM(`amount`)", SNIPPET)  # read again, and it moved
    renamed = RECORD_ALL.model_copy(update={"asset_ref": "main.demo.orders_copy"})
    for record in (other, renamed):
        out, ex, ws = _route(tables={REF: record})
        assert out.excluded == "route_error:DefinitionUnread" and ex.calls == [] and r5.calls(ws) == [[], []]


def test_wi_m3g_26_a_builder_refusal_excludes_the_cell_with_its_class_and_runs_nothing():
    no_time = RECORD_ALL.model_copy(update={"time_dimensions": [], "dimensions": [
        d for d in RECORD_ALL.dimensions if d.name != "order_date"]})
    out, ex, ws = _route(_cell(time_grain="month", shape="time_filter", group_by=[]), tables={REF: no_time},
                         sem=as_asset_semantics(no_time))
    assert out.excluded == "route_error:MeasureSqlError" and ex.calls == [] and r5.calls(ws) == [[], []]


def test_wi_m3g_26_a_curated_statement_over_the_table_is_still_read_first():
    # DB5 (benchmark 1.71): read first when it answers the cell (net_revenue by region, the snippet's definition)
    cur = r5.curated(sql="SELECT region, SUM(amount) - SUM(refund) AS nr FROM main.demo.orders GROUP BY region")
    out, ex, _ = _route(cur=[cur], others=r5.semantics())
    assert out.route.kind == "curated_sql" and ex.calls == [(cur.sql, "app_sp")]
    # a statement over the table that answers another cell (amount by region) never keys this one: it is built
    out, ex, _ = _route(cur=[r5.curated()], others=r5.semantics())
    assert out.route.kind == "table_sql" and r5.curated().sql not in [s for s, _ in ex.calls]


def test_wi_m3g_26_a_built_table_routes_pattern_is_the_one_predicted_before_it_routes():
    for measure in OWNER:
        out, _, _ = _route(_cell(measure))
        predicted = ge.predicted_pattern_id(_cell(measure), "none")
        assert predicted is not None and concepts.pattern_id(out.route, "comparison") == predicted, measure


def test_wi_m3g_26_pr_ben_26_any_table_cell_is_built_exactly_when_the_rule_says():
    """Seeded: any measure the record lists or not, any certification, any record present or not: built table_sql
    exactly when ``levels.table_built`` and the record is the plan's; excluded DefinitionUnread when the rule holds
    and the record doesn't; otherwise never built."""
    seed = SEED
    measures = [COUNT_ALL, None, *OWNER, "paid_revenue"]
    for n in range(200):
        rng = random.Random(f"{seed}:table_route:{n}")
        measure, cert = rng.choice(measures), rng.choice(levels.CERTIFICATIONS)
        tables = rng.choice(["default", None, {}])
        c = _cell(measure, shape="lookup" if measure is None else "comparison")
        out, ex, ws = _route(c, cert=cert, tables=tables)
        rule = levels.table_built(SEM, measure, cert)
        where = f"seed {seed}, run {n}: {measure}, {cert}, {tables if tables != 'default' else 'record'}"
        if rule and tables == "default":
            assert out.route.kind == "table_sql" and out.key_strength == "defined", where
            assert r5.calls(ws) == [[], []], where
        elif rule:
            assert out.excluded == "route_error:DefinitionUnread" and ex.calls == [], where
        else:
            assert out.route is None or out.route.kind != "table_sql", where


# --- the plan and the estimate ----------------------------------------------------------------------------------
def _plan(cert="none"):
    resolution = pw._resolution(pw._asset(REF, "table", cert=cert))
    definition = {**pw._definition(), "assets": [{"kind": "table", "ref": REF}]}
    return pl.default_plan(definition, resolution, [SEM], created_by="demo-user", created_at=pw.NOW).plan


@pytest.mark.parametrize("cert", levels.CERTIFICATIONS)
def test_wi_m3g_26_the_plans_forecast_is_the_level_routing_builds(cert):
    """The Plan's Defined forecast matches what generate builds (the human's item 39): each table cell's forecast is
    the route's own level, routed with the record."""
    cells = [c for c in _plan(cert)["cells"] if c["route_type"] == "table_sql"]
    assert cells and any(c["measure"] in OWNER for c in cells)
    for c in cells:
        out, _, _ = _route(PlanCell.model_validate(c), cert=cert)
        built = out.route is not None and out.route.kind == "table_sql"
        assert built is levels.table_built(SEM, c["measure"], cert), c["cell_id"]
        assert (c["forecast_strength"] == "defined") is built, (c["cell_id"], c["forecast_strength"])
        if not built:
            assert c["forecast_strength"] == "inferred", c["cell_id"]


def test_wi_m3g_26_the_estimate_counts_no_corroboration_for_a_built_table_cell():
    plan = _plan("none")
    definition = {**pw._definition(), "assets": [{"kind": "table", "ref": REF}]}
    got = pl.estimate(plan, definition, repeats=1, resolution=pw._resolution(pw._asset(REF, "table", cert="none")),
                      semantics=[SEM])["model_calls"][
        "corroboration"]
    inferred = sum(c["target_count"] for c in plan["cells"] if levels.stored_level(c["forecast_strength"]) == "inferred")
    built = sum(c["target_count"] for c in plan["cells"] if c["forecast_strength"] == "defined")
    assert built > 0 and got == 2 * inferred


# --- the job's records ------------------------------------------------------------------------------------------
def test_wi_m3g_26_the_job_reads_table_records_only_for_a_cell_the_builder_builds(monkeypatch):
    reads = []

    def tables(_w, _res):
        reads.append("tables")
        return [RECORD_ALL]

    monkeypatch.setattr(ge, "read_table_semantics", tables)
    monkeypatch.setattr(ge, "read_agent_semantics", lambda _w, _res, _t: [])
    resolution = pw._resolution(pw._asset(REF, "table"))
    certs = {REF: "none"}
    built, count = _cell("net_revenue"), _cell(COUNT_ALL, shape="aggregation")
    assert ge.table_records(None, resolution, [count], {REF: SEM}, certs) == {} and reads == []
    assert ge.table_records(None, resolution, [count, _cell("net_revenue", target_count=0)], {REF: SEM}, certs) == {}
    assert ge.table_records(None, resolution, [count, built], {REF: SEM}, {REF: "deprecated"}) == {} and reads == []
    assert ge.table_records(None, resolution, [count, built], {REF: SEM}, certs) == {REF: RECORD_ALL}
    assert reads == ["tables"]


def test_wi_m3g_26_the_jobs_records_hold_each_agents_definitions_merged_as_the_plan_read_them(monkeypatch):
    agent = sc.AgentSemantics(agent_id="space-9", measures=[sc.AgentMeasure(
        asset_ref=REF, name="agent_revenue", expr="SUM(`amount`)",
        source=sc.SemanticSource(kind="genie_snippet", id="space-9/snippet-1"))],
        filters=[], dimensions=[], join_edges=[], commented_columns=[], skipped=[])
    monkeypatch.setattr(ge, "read_table_semantics", lambda _w, _res: [RECORD])
    monkeypatch.setattr(ge, "read_agent_semantics", lambda _w, _res, _t: [agent])
    resolution = pw._resolution(pw._asset(REF, "table"))
    records = ge.table_records(None, resolution, [_cell("net_revenue")], {REF: SEM}, {REF: "none"})
    assert "agent_revenue" in [m.name for m in records[REF].measures]
    assert as_asset_semantics(records[REF]) == as_asset_semantics(ge.merge_table(RECORD, [agent]))


def test_wi_m3g_26_the_route_phase_gives_each_cell_the_records_the_job_read(monkeypatch):
    from . import test_wi_m3g_10_phases as ph
    records, asked, seen = {REF: RECORD_ALL}, [], []
    monkeypatch.setattr(ge, "table_records", lambda *a: asked.append(a) or records)
    monkeypatch.setattr(ge, "route_cell", lambda cell, **kw: seen.append(kw["tables"]) or ge.excluded(
        cell, ge.KindNotBuilt()))
    _, store = ph._store()
    ph.through(ph.phases(), ph._run(store), "route")
    assert len(asked) == 1 and seen and all(t is records for t in seen)
