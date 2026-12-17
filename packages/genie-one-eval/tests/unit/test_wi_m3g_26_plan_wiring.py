"""The plan wiring. A table's semantics reach the planner (``semantics_missing``
is never the outcome for a scope that holds a table with readable columns), so a tables-only scope plans; its cells
route as table cells, each route recording its definition's source for the levels, and a statement
over a table that ``table_lint`` flags never runs.

The guard (the slices file's "Two leads"): a saved metric-view plan routes exactly as before, so 1.5's generate run
behaves as it would without this merge. ``read_semantics`` (what the generate job reads) is unchanged, and a
metric-view cell's route, key, strength and the statements run are pinned against a snapshot taken before the change.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml
from genie_one_eval.contracts import scope as sc
from genie_one_eval.generate import levels
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.generate.semantics_merge import merge_table
from genie_one_eval.generate.semantics_read import (
    read_plan_semantics,
    read_semantics,
)
from genie_one_eval.generate.table_semantics import (
    COUNT_ALL,
    as_asset_semantics,
    table_semantics,
)

from . import (
    test_wi_m3g_05_route as r05,
)

ROOT = Path(__file__).resolve().parents[4]
SCOPE = load_yaml(ROOT / "contracts/package/scope.yaml")
SNAPSHOT = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_26" /
                       "saved_mv_plan_routes.json").read_text())
ORDERS, EVENTS, MV = "main.demo.orders", "main.demo.events", "main.demo.mv_revenue"
NOW = "2026-11-12T10:00:00Z"


def _column(name, type_text):
    return SimpleNamespace(name=name, type_text=type_text, comment=None, type_json=None)


class _Tables:
    def __init__(self, infos):
        self.infos, self.calls = infos, []

    def get(self, *, full_name):
        self.calls.append(full_name)
        got = self.infos.get(full_name, PermissionError("not readable"))
        if isinstance(got, BaseException):
            raise got
        return got


def _sp(infos):
    return SimpleNamespace(tables=_Tables(infos))


TABLES = {
    ORDERS: SimpleNamespace(columns=[_column("order_id", "bigint"), _column("region", "string"),
                                     _column("channel", "string"), _column("order_date", "date"),
                                     _column("amount", "decimal(18,2)")], table_constraints=None),
    EVENTS: SimpleNamespace(columns=[_column("kind", "string"), _column("at", "timestamp")], table_constraints=None),
}


def _asset(ref, kind, status="ok", cert="none"):
    a = copy.deepcopy(SCOPE["examples"]["resolved_asset"])
    a.update({"ref": ref, "kind": kind, "status": status, "included_because": [{"via": "explicit", "ref": ref}],
              "certification": {"status": cert, "source": None if cert in ("none", "unknown") else "certified_tag"}})
    return a


def _resolution(*assets):
    return {"schema_version": 1, "scope_id": "demo-tables", "scope_version": 1, "resolved_at": NOW,
            "assets": list(assets), "excluded": [], "error": None}


def _definition():
    return {**copy.deepcopy(SCOPE["examples"]["scope_definition"]), "scope_id": "demo-tables", "personas": [],
            "assets": [{"kind": "table", "ref": ORDERS}, {"kind": "table", "ref": EVENTS}]}


# --- the reader the planner reads -------------------------------------------------------------------------
def test_wi_m3g_26_a_table_reaches_the_planner_as_its_semantics_with_their_sources():
    sem = as_asset_semantics(table_semantics(ORDERS, [{"name": c.name, "type": c.type_text}
                                                      for c in TABLES[ORDERS].columns]))
    assert sem.kind == "table" and sem.asset_ref == ORDERS
    # The table's numeric column is a candidate measure (Inferred), after COUNT(*)
    assert [(f.name, f.type) for f in sem.measures] == [(COUNT_ALL, "BIGINT"), ("amount", "decimal(18,2)")]
    assert [f.name for f in sem.dimensions] == ["region", "channel", "order_date"]
    assert [f.name for f in sem.time_dimensions] == ["order_date"]
    assert dict(sem.sources) == {COUNT_ALL: sc.SemanticSource(kind="table_columns", id=ORDERS),
                                 "amount": sc.SemanticSource(kind="table_columns", id=ORDERS)}


def test_wi_m3g_26_an_owners_definition_keeps_its_source_and_a_comment_never_reaches_the_planner():
    t = table_semantics(ORDERS, [{"name": "amount", "type": "decimal(18,2)"}, {"name": "region", "type": "string"}])
    snippet = sc.SemanticSource(kind="genie_snippet", id="space-1/snippet-7")
    t = t.model_copy(update={"measures": [*t.measures, sc.TableMeasure(name="revenue", type=None,
                                                                       expr="SUM(`amount`)", source=snippet)]})
    sem = as_asset_semantics(t)
    assert [(f.name, f.type) for f in sem.measures] == [(COUNT_ALL, "BIGINT"), ("amount", "decimal(18,2)"),
                                                        ("revenue", "UNTYPED")]
    assert dict(sem.sources)["revenue"] == snippet
    with pytest.raises(ValueError):
        as_asset_semantics(t.model_copy(update={"measures": [*t.measures, sc.TableMeasure(
            name="x", type=None, expr="SUM(`amount`)", source=sc.SemanticSource(kind="comment", id=ORDERS))]}))


@pytest.mark.parametrize("kind, ref", [("metric_view", MV), ("genie_snippet", "space-1/snippet-7"),
                                       ("dashboard_field", "dash-1/dataset-2/revenue")])
def test_wi_m3g_26_a_numeric_column_is_a_measure_through_each_owners_definition_the_merge_takes(kind, ref):
    """Through WI-M3G-33's merge, a metric view, a Genie snippet or a dashboard field each makes a
    numeric column a measure, keeping its source; a comment beside it defines nothing."""
    t = table_semantics(ORDERS, [{"name": "amount", "type": "decimal(18,2)"}, {"name": "region", "type": "string"}])
    assert [m.name for m in t.measures] == [COUNT_ALL, "amount"]  # Amount is an Inferred candidate until owned
    owner = sc.SemanticSource(kind=kind, id=ref)
    agent = sc.AgentSemantics(
        agent_id="01f0agent", filters=[], dimensions=[], join_edges=[], commented_columns=[], skipped=[],
        measures=[sc.AgentMeasure(asset_ref=ORDERS, name="revenue", expr="SUM(`amount`)", source=owner),
                  sc.AgentMeasure(asset_ref=ORDERS, name="margin", expr="SUM(`amount`) * 0.1",
                                  source=sc.SemanticSource(kind="comment", id=ORDERS))])
    sem = as_asset_semantics(merge_table(t, [agent]))
    assert [(f.name, f.type) for f in sem.measures] == [(COUNT_ALL, "BIGINT"), ("amount", "decimal(18,2)"),
                                                        ("revenue", "UNTYPED")]
    assert dict(sem.sources)["revenue"] == owner


def test_wi_m3g_26_the_plan_reader_adds_tables_and_leaves_the_metric_views_as_read_semantics_reads_them():
    mv_info = r05.semantics()[MV]  # the fixture's view, built directly as the generate job's reader builds it
    sp = _sp(TABLES)
    resolution = _resolution(_asset(ORDERS, "table"), _asset(EVENTS, "view"),
                             _asset("main.demo.hidden", "table", status="no_metadata_access"))
    got = read_plan_semantics(sp, resolution)
    assert [s.asset_ref for s in got] == [ORDERS, EVENTS] and {s.kind for s in got} == {"table"}
    assert read_semantics(_sp(TABLES), resolution) == []  # the generate job's reader: metric views only, as before
    assert mv_info.kind == "metric_view" and mv_info.sources == ()  # a view's record keeps its old shape and value


def test_wi_m3g_26_an_unreadable_table_is_unread_and_the_rest_plans():
    """Review C P2-4 (AC-26.7): a table whose read fails is listed unread at resolve, and the other table plans; a
    planner handed it still ok refuses naming it (scope 1.21; the round 2 re-review's P1)."""
    sp = _sp({ORDERS: TABLES[ORDERS], EVENTS: TimeoutError("slow")})
    resolution = _resolution(_asset(ORDERS, "table"), _asset(EVENTS, "table"))
    sem = read_plan_semantics(sp, resolution)
    marked = pl.without_unread(resolution, sem)
    assert {a["ref"]: a["status"] for a in marked["assets"]} == {ORDERS: "ok", EVENTS: "no_metadata_access"}
    result = pl.default_plan(_definition(), marked, sem, created_by="demo-user", created_at=NOW)
    assert {c["asset_ref"] for c in result.plan["cells"]} == {ORDERS}
    with pytest.raises(pl.PlanRefused) as e:
        pl.default_plan(_definition(), resolution, sem, created_by="demo-user", created_at=NOW)
    assert (e.value.code, e.value.detail) == ("semantics_missing", EVENTS)


# --- a tables-only scope plans ----------------------------------------------------------------------------
def test_wi_m3g_26_a_tables_only_scope_plans_table_cells():
    resolution = _resolution(_asset(ORDERS, "table"), _asset(EVENTS, "view"))
    result = pl.default_plan(_definition(), resolution, read_plan_semantics(_sp(TABLES), resolution),
                             created_by="demo-user", created_at=NOW)
    cells = [c for c in result.plan["cells"] if c["route_type"] not in ("out_of_scope", "ambiguous", "follow_up")]
    assert {c["asset_ref"] for c in cells} == {ORDERS, EVENTS}
    assert {c["route_type"] for c in cells} == {"table_sql"}
    assert {c["measure"] for c in cells} <= {None, COUNT_ALL, "amount"}  # amount: an Inferred candidate, never owned
    assert {c["forecast_strength"] for c in cells} == {"inferred"}  # Inferred: no owner's definition yet
    assert {"aggregation", "comparison", "top_n", "time_filter"} <= {c["shape"] for c in cells}
    assert "lookup" not in {c["shape"] for c in cells}  # GQ-5 D4 (scope 1.47): no lookup of a data asset
    total = sum(c["target_count"] for c in result.plan["cells"])
    # 1.27: one question per cell; a grid of fewer candidates than the default total is planned whole
    assert total == len(result.plan["cells"]) <= pl.DEFAULT_TOTAL
    for c in result.plan["cells"]:
        sc.PlanCell.model_validate(c)
    pl.validate_plan(result.plan, resolution, read_plan_semantics(_sp(TABLES), resolution))


def test_wi_m3g_26_a_mixed_scope_keeps_its_metric_view_cells_as_they_were():
    mv = r05.semantics()[MV]
    resolution = _resolution(_asset(MV, "metric_view", cert="certified"), _asset(ORDERS, "table"))
    tables = read_plan_semantics(_sp(TABLES), resolution)
    alone = pl.default_plan(_definition(), _resolution(_asset(MV, "metric_view", cert="certified")), [mv],
                            created_by="demo-user", created_at=NOW).plan["cells"]
    mixed = pl.default_plan(_definition(), resolution, [mv, *tables], created_by="demo-user",
                            created_at=NOW).plan["cells"]
    keep = ("cell_id", "asset_ref", "shape", "route_type", "measure", "group_by", "filters", "time_grain",
            "forecast_strength")
    assert ([{k: c[k] for k in keep} for c in mixed if c["asset_ref"] == MV and c["route_type"] == "metric_view"]
            == [{k: c[k] for k in keep} for c in alone if c["route_type"] == "metric_view"])
    assert {c["forecast_strength"] for c in mixed if c["route_type"] == "metric_view"} == {"certified"}
    # review C P3-4: the mixed plan keeps its table cells beside the view's (the tables-only test covers them alone)
    table_cells = [c for c in mixed if c["route_type"] == "table_sql"]
    assert table_cells and {c["asset_ref"] for c in table_cells} == {ORDERS}


# --- table cells route, recording their definition source -------------------------------------------------
def _table_sem():
    return as_asset_semantics(table_semantics(ORDERS, [{"name": "region", "type": "string"},
                                                       {"name": "status", "type": "string"},
                                                       {"name": "amount", "type": "decimal(18,2)"}]))


COUNT_SQL = "SELECT region, COUNT(*) AS n FROM main.demo.orders GROUP BY region"
COUNT_SQL_2 = "SELECT o.region, count(*) FROM main.demo.orders AS o GROUP BY 1"


def _table_cell(**change):
    return r05.cell("table", **{"measure": COUNT_ALL, "filters": [], "group_by": ["region"], **change})


def test_wi_m3g_26_a_table_cell_routes_through_the_two_writers_and_records_table_columns():
    out, _, ws = r05.route(c=_table_cell(), sem={ORDERS: _table_sem()}, ws=r05.writers(COUNT_SQL, COUNT_SQL_2))
    assert out.excluded is None and out.key_strength == "inferred" and out.route.kind == "corroborated_sql"
    assert out.definition_source == sc.SemanticSource(kind="table_columns", id=ORDERS)
    assert [w.calls[0][1]["kind"] for w in ws] == ["table", "table"]


def test_wi_m3g_26_a_table_lookup_records_the_tables_columns_as_its_source():
    sql = "SELECT region FROM main.demo.orders GROUP BY region"
    out, _, _ = r05.route(c=_table_cell(shape="lookup", measure=None), sem={ORDERS: _table_sem()},
                          ws=r05.writers(sql, sql))
    assert out.excluded is None and out.definition_source == sc.SemanticSource(kind="table_columns", id=ORDERS)


def test_wi_m3g_26_a_metric_view_route_records_the_view_and_an_exclusion_records_none():
    out, _, _ = r05.route("governed")
    assert out.definition_source == sc.SemanticSource(kind="metric_view", id=MV)
    refused, _, _ = r05.route(c=_table_cell(), sem={})
    assert refused.excluded.startswith("route_error:RouteRefused:") and refused.definition_source is None
    legacy, _, _ = r05.route("table")  # a table record the table reader didn't build: unknown, never the view's
    assert legacy.excluded is None and legacy.definition_source is None


def test_wi_m3g_26_a_metric_view_cell_over_a_tables_semantics_is_refused_before_any_call():
    ex = r05.Executor()
    out, _, ws = r05.route(c=r05.cell("governed", asset_ref=ORDERS, filters=[], group_by=["region"],
                                      measure=COUNT_ALL),
                           sem={ORDERS: _table_sem()}, ex=ex)
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [] and r05.calls(ws) == [[], []]


def test_wi_m3g_26_a_writers_statement_over_a_table_that_table_lint_flags_never_runs(monkeypatch):
    """table_lint runs after the route's field check, on what reaches it; a rule only the lint holds refuses."""
    monkeypatch.setattr(rt.table_lint, "lint", lambda sql, **kw: ("not_one_table",))
    ex = r05.Executor()
    out, _, _ = r05.route(c=_table_cell(), sem={ORDERS: _table_sem()}, ex=ex, ws=r05.writers(COUNT_SQL, COUNT_SQL_2))
    assert out.excluded == "route_error:TableMisuse" and ex.calls == []


def test_wi_m3g_26_a_metric_view_writers_statement_never_meets_table_lint(monkeypatch):
    monkeypatch.setattr(rt.table_lint, "lint", lambda sql, **kw: ("not_one_table",))
    out, _, _ = r05.route(c=_saved_mv_cells()["corroborated_mv"], ws=r05.writers(MV_SQL, MV_SQL), cert="unknown")
    assert out.excluded is None and out.key_strength == "inferred"


def test_wi_m3g_26_a_curated_statement_over_a_table_runs_as_written(monkeypatch):
    """F-141 step b: the owner's statement is the definition, run as written, so table_lint (a
    writer's rules) isn't its."""
    monkeypatch.setattr(rt.table_lint, "lint", lambda sql, **kw: ("not_one_table",))
    ex = r05.Executor()
    out, _, ws = r05.route(c=_table_cell(forecast_strength="trusted"), ex=ex, sem={ORDERS: _table_sem()},
                           cur=[r05.curated(sql=COUNT_SQL, ref="space/1")])
    assert out.excluded is None and out.route.kind == "curated_sql" and out.key_strength == "defined"
    assert ex.calls == [(COUNT_SQL, "app_sp")] and r05.calls(ws) == [[], []]


# --- the guard: a saved metric-view plan routes exactly as before --------------------------------------------
MV_SQL = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"


def _saved_mv_cells():
    return {"governed": r05.cell("governed"),
            "governed_lookup": r05.cell("governed", shape="lookup", measure=None, filters=[]),
            "trusted_mv": r05.cell("governed", forecast_strength="trusted", filters=[]),
            "corroborated_mv": r05.cell("governed", forecast_strength="corroborated", filters=[])}


def _routed(sem):
    out = {}
    for name, c in _saved_mv_cells().items():
        cur = [r05.curated(sql=r05.MV_CURATED, ref="space/1")] if name == "trusted_mv" else []
        o, ex, ws = r05.route(c=c, sem=sem, cur=cur, ws=r05.writers(MV_SQL, MV_SQL))
        out[name] = {"route": o.route.model_dump(mode="json") if o.route else None,
                     "key": o.key.model_dump(mode="json") if o.key else None,
                     "key_strength": o.key_strength, "excluded": o.excluded,
                     "executed": [s for s, _ in ex.calls], "writer_calls": [len(w.calls) for w in ws]}
    return out


def test_wi_m3g_26_a_saved_metric_view_plan_routes_exactly_as_before_the_merge():
    """Pinned before route.py's table hunks: governed and a governed lookup cell give the same route, key, strength,
    statements and writer calls, with or without tables beside them in the scope. F-141 step b changes the pin's
    other two by design (routing never reads the forecast word): a trusted or a corroborated cell
    over the certified view is built by measure_sql, the pin's own proof statement, with no curated statement or
    writer call."""
    with_tables = {**r05.semantics(), ORDERS: _table_sem()}
    built = SNAPSHOT["trusted_mv"]["executed"][1]
    for sem in (r05.semantics(), with_tables):
        got = _routed(sem)
        # benchmark 1.20: the pinned word compared as the level it reads as (section 1b)
        assert {k: {**got[k], "key_strength": levels.written(got[k]["key_strength"])}
                for k in ("governed", "governed_lookup")} == \
            {k: {**SNAPSHOT[k], "key_strength": levels.written(SNAPSHOT[k]["key_strength"])}
             for k in ("governed", "governed_lookup")}
        row = got["corroborated_mv"]
        assert (row["route"]["kind"], row["route"]["sql"], row["route"]["curated"], row["key_strength"],
                row["excluded"], row["executed"], row["writer_calls"]) == (
            "metric_view", built, None, "certified", None, [built], [0, 0]), "corroborated_mv"
        # The trusted cell's owner statement over the view is the proof: run after the MEASURE key,
        # equal to it, so the item is curated_sql and certified; no writer call either way
        row = got["trusted_mv"]
        assert (row["route"]["kind"], row["route"]["sql"], row["route"]["curated"]["ref"], row["key_strength"],
                row["excluded"], row["executed"], row["writer_calls"]) == (
            "curated_sql", r05.MV_CURATED, "space/1", "certified", None, [built, r05.MV_CURATED], [0, 0]), "trusted_mv"
    assert set(SNAPSHOT) == {"governed", "governed_lookup", "trusted_mv", "corroborated_mv"}
    assert {v["route"]["kind"] for v in SNAPSHOT.values()} == {"metric_view", "curated_sql", "corroborated_sql"}


def test_wi_m3g_26_the_definition_source_never_enters_a_stored_route():
    """The level reads it from the outcome; the stored GoldenRoute, and so qualify's input, item_id and
    pattern_id, hold the same fields as before."""
    out, _, _ = r05.route("governed")
    assert "definition_source" not in json.dumps(out.route.model_dump(mode="json"))
    assert set(out.route.model_dump()) == set(SNAPSHOT["governed"]["route"])


def test_wi_m3g_26_a_view_record_equals_one_built_before_the_new_fields():
    built = AssetSemantics(MV, (Field("net_revenue", "DECIMAL(18,2)"),), (Field("region", "STRING"),), ())
    assert built == AssetSemantics(MV, (Field("net_revenue", "DECIMAL(18,2)"),), (Field("region", "STRING"),), (),
                                   kind="metric_view", sources=())
