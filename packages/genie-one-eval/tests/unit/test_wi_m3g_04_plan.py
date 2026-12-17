"""The coverage planner, the brief call and the cost estimate.

``AssetSemantics`` is built by hand. The semantics class isn't on this branch's base, so
``Field`` and ``AssetSemantics`` below are stand-ins with exactly the same fields that the
planner reads.
"""

import copy
import json
import math
from dataclasses import dataclass
from pathlib import Path

import pytest

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.ported import pagerank

from . import test_wi_m3g_02_shapes as shapes

FIX = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_04" / "resolution.json").read_text())
# scope 1.49: the scope's registered personas (the personas table's rows), which the planner reads; the fixture's
# definition list is not read for planning.
PERSONAS = tuple(FIX["definition"]["personas"])
STAMP = {"created_by": "demo-user", "created_at": "2026-11-05T09:30:00Z"}


@dataclass(frozen=True)
class Field:
    name: str
    type: str | None


@dataclass(frozen=True)
class AssetSemantics:
    asset_ref: str
    measures: tuple[Field, ...]
    dimensions: tuple[Field, ...]
    time_dimensions: tuple[Field, ...]
    kind: str = "metric_view"  # Matches the real class's defaults
    sources: tuple = ()
    confirmed: tuple = ()  # Real class field with its default
    keys: tuple = ()  # A table's identifier-like columns (its join keys), the real class's field, with its default
    counts_all: tuple = ()  # Measures counting every row; real class field and default
    exprs: tuple = ()  # DB5 (benchmark 1.71): a table's measure expressions, the real class's field and default


def test_wi_m3g_04_the_stand_in_holds_the_real_classes_fields_and_defaults():
    import dataclasses

    from genie_one_eval.generate import semantics as real
    fields = lambda cls: [(f.name, f.default) for f in dataclasses.fields(cls)]  # noqa: E731
    assert fields(AssetSemantics) == fields(real.AssetSemantics)


def semantics(fix=FIX):
    out = []
    for ref, s in fix["semantics"].items():
        dims = tuple(Field(n, t) for n, t in s["dimensions"])
        out.append(AssetSemantics(ref, tuple(Field(n, t) for n, t in s["measures"]), dims,
                                  tuple(d for d in dims if d.name in s["time_dimensions"])))
    return out


def resolution(**changes):
    r = copy.deepcopy(FIX["resolution"])
    r.update(changes)
    return r


def definition(**changes):
    d = copy.deepcopy(FIX["definition"])
    d.update(changes)
    return d


# A ratio cross pairs only related facts. The revenue view is over the orders table (one source table, one grain).
JOINS = JoinInputs(sources={"main.demo.mv_revenue": "main.demo.orders", "main.demo.orders": "main.demo.orders"})


def default(**kw):
    args = {"edges": [tuple(e) for e in FIX["lineage"]], **STAMP, "joins": JOINS, **kw}
    return pl.default_plan(definition(), args.pop("res", resolution()), args.pop("sem", semantics()), **args)


def cells_of(result, ref):
    return [c for c in result.plan["cells"] if c["asset_ref"] == ref]


def test_wi_m3g_04_adr055_each_time_dimension_of_a_view_with_two_has_its_own_time_cell():
    """F4 and scope 1.27: a time_filter candidate for every grain each time dimension allows. The view's only time
    dimension needs no naming in group_by; with two or more, each candidate names its own, the one its grain truncates.
    The plan holds some of them (the picks), each naming one of the view's time dimensions."""
    def time_candidates(sem_list, ref):
        asset = next(a for a in FIX["resolution"]["assets"] if a["ref"] == ref)
        sem_of = next(x for x in sem_list if x.asset_ref == ref)
        return [c for c in pl.candidate_cells(ref, asset, sem_of) if c["shape"] == "time_filter"]

    ref = "main.demo.mv_revenue"
    assert [(c["group_by"], c["time_grain"]) for c in time_candidates(semantics(), ref)] == [
        ([], g) for g in bm.TIME_GRAINS]
    s = next(x for x in semantics() if x.asset_ref == ref)
    two = AssetSemantics(s.asset_ref, s.measures, (*s.dimensions, Field("ship_date", "DATE")),
                         (*s.time_dimensions, Field("ship_date", "DATE")))
    sem = [two if x.asset_ref == ref else x for x in semantics()]
    assert [(c["group_by"], c["time_grain"]) for c in time_candidates(sem, ref)] == [
        ([t.name], g) for t in two.time_dimensions for g in bm.TIME_GRAINS]
    planned = [c for c in cells_of(default(sem=sem), ref) if c["shape"] == "time_filter"]
    assert planned and all(c["group_by"] in [[t.name] for t in two.time_dimensions] for c in planned)
    assert len({c["cell_id"] for c in planned}) == len(planned)


def test_wi_m3g_04_default_plan_grid():
    r = default()
    assert shapes.problems(r.plan, shapes.SCOPE["plan"]) == []
    assert r.plan["source"] == "default" and r.plan["brief"] is None
    ok = {a["ref"] for a in FIX["resolution"]["assets"] if a["status"] == "ok"}
    # Plans one row per asset with measures. No lookup is planned, so assets with no measures get no cell.
    # The fixture's customers table has no measures, while a real table always has COUNT(*)
    measured = {ref for ref, s in FIX["semantics"].items() if s["measures"]}
    assert {c["asset_ref"] for c in r.plan["cells"]} == {a for a in ok if a in measured or a not in FIX["semantics"]}
    mv = {(c["shape"], c["route_type"]) for c in cells_of(r, "main.demo.mv_revenue")}
    assert {("aggregation", "metric_view"), ("comparison", "metric_view"),
            ("top_n", "metric_view"), ("time_filter", "metric_view"), ("aggregation", "follow_up"),
            ("lookup", "out_of_scope"), ("aggregation", "ambiguous"),  # scope 1.52: no persona cell
            ("aggregation", "cross_asset")} == mv  # FD-10 follow-up: the view pairs with a table that shares a dimension
    # a table's candidates are the same shapes as a view's (scope 1.27); which of them the plan holds is the picks'
    orders = {(c["shape"], c["route_type"]) for c in cells_of(r, "main.demo.orders")}
    assert orders and orders <= {("lookup", "table_sql"), ("aggregation", "table_sql"), ("comparison", "table_sql"),
                                 ("top_n", "table_sql"), ("time_filter", "table_sql")}
    assert [(c["shape"], c["route_type"], c["measure"]) for c in cells_of(r, "agent-finance-01")] == [
        ("lookup", "agent_handoff", None)]
    assert cells_of(r, "main.demo.customers") == []  # No measure means no cell is planned
    strength = {(c["asset_ref"], c["route_type"]): c["forecast_strength"] for c in r.plan["cells"]}
    assert strength[("main.demo.mv_revenue", "metric_view")] == "certified"  # benchmark 1.20: the level itself
    assert strength[("main.demo.orders", "table_sql")] == "inferred"
    assert set(strength.values()) <= set(bm.WRITTEN_STRENGTHS)
    assert strength[("agent-finance-01", "agent_handoff")] == "routing"
    assert strength[("main.demo.mv_revenue", "out_of_scope")] == "draft"
    # 1.27b: one question per cell, and no more cells than the grid's pattern keys hold (below the default total here)
    assert sum(c["target_count"] for c in r.plan["cells"]) == len(r.plan["cells"]) <= pl.DEFAULT_TOTAL
    assert len({c["cell_id"] for c in r.plan["cells"]}) == len(r.plan["cells"])
    assert all(c["cell_id"] == pl.cell_id(c) for c in r.plan["cells"])
    assert default().plan == r.plan  # deterministic
    trusted = default(trusted_refs={"main.demo.orders"})
    # an owner's statement over a table runs as written: defined
    assert {c["forecast_strength"] for c in cells_of(trusted, "main.demo.orders")} == {"defined"}
    for status, level in (("unknown", "inferred"), ("deprecated", "inferred"), ("none", "defined")):
        # never forecast above inferred unless the certification was read, curated SQL or not;
        # an uncertified view is built by measure_sql, so defined
        assets = [{**a, "certification": {"status": status, "source": None}} if a["ref"] == "main.demo.mv_revenue"
                  else a for a in FIX["resolution"]["assets"]]
        r2 = default(res=resolution(assets=assets), trusted_refs={"main.demo.mv_revenue"})
        assert {c["forecast_strength"] for c in cells_of(r2, "main.demo.mv_revenue")
                if c["route_type"] == "metric_view"} == {level}, status


def test_wi_m3g_04_never_plans_no_metadata_access():
    r = default()
    assert "main.demo.secret" not in {c["asset_ref"] for c in r.plan["cells"]}
    with pytest.raises(pl.PlanRefused) as e:
        pl.validate_plan({**r.plan, "cells": [{**r.plan["cells"][0], "asset_ref": "main.demo.secret"}]}, resolution(), semantics())
    assert e.value.code == "asset_outside_scope" and "main.demo.secret" in str(e.value)


def test_wi_m3g_04_an_unread_table_is_listed_at_resolve_and_the_rest_plans():
    """Review C P2-4 (AC-26.7, scope 1.21): resolve lists an ok asset whose semantics read nothing as
    no_metadata_access, and the other assets plan as before from that resolution."""
    sem = [s for s in semantics() if s.asset_ref != "main.demo.orders"]
    assert pl.unread(resolution(), sem) == ["main.demo.orders"]
    marked = pl.without_unread(resolution(), sem)
    assert {a["ref"]: a["status"] for a in marked["assets"]}["main.demo.orders"] == "no_metadata_access"
    r = default(res=marked, sem=sem)
    assert "main.demo.orders" not in {c["asset_ref"] for c in r.plan["cells"]}
    assert {c["asset_ref"] for c in r.plan["cells"]} >= {"main.demo.mv_revenue"}


def test_wi_m3g_04_a_planner_given_an_ok_asset_that_reads_nothing_refuses_naming_it():
    """Round 2 re-review P1 (scope 1.21): only resolve relabels. A planner handed an ok asset whose semantics read
    nothing (the plan read, a brief) refuses semantics_missing naming it, never planning without it unseen."""
    sem = [s for s in semantics() if s.asset_ref != "main.demo.orders"]
    with pytest.raises(pl.PlanRefused, match="semantics_missing: main.demo.orders"):
        default(sem=sem)
    with pytest.raises(pl.PlanRefused, match="semantics_missing: main.demo.orders"):
        pl.plan_from_brief("Revenue by region", definition(), resolution(), sem, lambda p, f: "{}", **STAMP)


def test_wi_m3g_04_a_saved_cell_on_an_unread_table_is_semantics_missing_naming_it():
    """Review A P2-1: a saved plan's cell on an asset whose semantics don't read is refused, naming it, never saved on
    what the stored resolution says."""
    orders = next(c for c in default().plan["cells"] if c["asset_ref"] == "main.demo.orders")
    with pytest.raises(pl.PlanRefused) as e:
        pl.validate_plan({**default().plan, "cells": [orders]}, resolution(),
                         [s for s in semantics() if s.asset_ref != "main.demo.orders"])
    assert e.value.code == "semantics_missing" and e.value.detail == "main.demo.orders"


def test_wi_m3g_04_over_cap_resolution_never_planned():
    """G-SCP-01: nothing generated."""
    res = resolution(assets=[], error={"code": "scope_too_large", "count": 905, "cap": 500})
    with pytest.raises(pl.PlanRefused, match="scope_too_large"):
        default(res=res)


def test_wi_m3g_04_weights_follow_use_and_centrality():
    r = default()
    w = {c["asset_ref"]: c["weight"] for c in r.plan["cells"]}
    assert w["main.demo.mv_revenue"] == {"use": 1.0, "centrality": 1.0, "centrality_source": "pagerank"}
    assert 0 < w["main.demo.orders"]["use"] < 1 and w["agent-finance-01"]["use"] == 0.0
    # an asset's weight is spread over its cells, so its total follows use and centrality
    total = {ref: sum(c["target_count"] for c in cells_of(r, ref))
             for ref in ("main.demo.mv_revenue", "main.demo.orders", "main.demo.customers")}
    assert total["main.demo.mv_revenue"] > total["main.demo.orders"] >= 1
    assert total["main.demo.customers"] == 0  # GQ-5 D4: no measure, so no lookup or other cell of its own
    flat = default(res=resolution(assets=[{**a, "use_30d": None} for a in FIX["resolution"]["assets"]]), edges=())
    assert {c["weight"]["use"] for c in flat.plan["cells"]} == {0.0}


@pytest.mark.parametrize("nodes, edges, want_top", [
    (["a", "b", "c"], [("a", "c"), ("b", "c")], "c"),
    (["a", "b", "c"], [("c", "a"), ("b", "a"), ("x", "b"), ("b", "b")], "a"),
])
def test_wi_m3g_04_pagerank_table(nodes, edges, want_top):
    scores, source = pagerank.centrality(nodes, edges)
    assert source == "pagerank" and max(scores, key=scores.get) == want_top and scores[want_top] == 1.0
    ranks = pagerank.pagerank(nodes, edges)
    assert abs(sum(ranks.values()) - 1.0) < 1e-9
    assert pagerank.centrality([], []) == ({}, "pagerank")
    assert pagerank.centrality(["a", "b"], []) == ({"a": 1.0, "b": 1.0}, "pagerank")
    deg, source = pagerank.centrality(nodes, edges, max_iter=1)  # no convergence: degrades to degree
    assert source == "degree" and deg[want_top] == 1.0


def seed(question, provenance="history", source_ref=None, **identity):
    """A seed naming a cell's complete identity; the default is orders' aggregation cell."""
    base = {"asset_ref": "main.demo.orders", "shape": "aggregation", "route_type": "table_sql", "measure": "amount",
            "group_by": [], "filters": [], "time_grain": None}
    return {"question": question, "provenance": provenance, "source_ref": source_ref, **base, **identity}


def _identity_of(cell):
    """A plan cell's complete seed identity (scope 1.27's SEED_IDENTITY), copied from the cell."""
    return {k: cell[k] for k in pl.SEED_IDENTITY}


MV_COMPARISON = {"asset_ref": "main.demo.mv_revenue", "shape": "comparison", "route_type": "metric_view",
                 "measure": "order_count", "group_by": ["region"]}
SEEDS = [
    # an equivalent spelling of the grouping still names the same (asset, field)
    seed("Net revenue by region last quarter?", **{**MV_COMPARISON, "group_by": ["`Main`.`Demo`.`MV_Revenue`.Region"]}),
    seed("How many orders shipped?", "agent_benchmark", "bench-7"),
    seed("Wrong number for EMEA", "feedback", "fb-3"),
]


def test_wi_m3g_04_seeds_fill_cells_first():
    bad = [seed("x", asset_ref="main.demo.secret", shape="lookup", measure=None),
           seed(""), seed("y", "rumour"),
           seed("z", shape="time_filter")]
    # the seeds name cells the grid holds (its picks decide which): taken from the default plan's own cells
    base = default()
    agg_base = next(c for c in cells_of(base, "main.demo.orders") if c["shape"] == "aggregation")
    cmp_base = next(c for c in cells_of(base, "main.demo.mv_revenue") if c["shape"] == "comparison")
    seeds = [
        {"question": "Net revenue by region last quarter?", "provenance": "history", "source_ref": None,
         **_identity_of(cmp_base), "group_by": [f"`Main`.`Demo`.`MV_Revenue`.{g}" for g in cmp_base["group_by"]]},
        {**seed("How many orders shipped?", "agent_benchmark", "bench-7"), **_identity_of(agg_base)},
        {**seed("Wrong number for EMEA", "feedback", "fb-3"), **_identity_of(agg_base)},
    ]
    r = default(seeds=seeds + bad)
    agg = next(c for c in cells_of(r, "main.demo.orders") if c["cell_id"] == agg_base["cell_id"])
    assert agg["seeds"] == [
        {"question": "How many orders shipped?", "provenance": "agent_benchmark", "source_ref": "bench-7"},
        {"question": "Wrong number for EMEA", "provenance": "feedback", "source_ref": "fb-3"}]
    assert agg["target_count"] >= 2
    cmp_ = next(c for c in cells_of(r, "main.demo.mv_revenue") if c["cell_id"] == cmp_base["cell_id"])
    assert [s["provenance"] for s in cmp_["seeds"]] == ["history"] and cmp_["target_count"] >= 1
    assert [reason for _, reason in r.unplaced] == ["asset_outside_scope", "invalid", "invalid", "no_matching_cell"]
    est = pl.estimate(r.plan, definition(), repeats=1, resolution=resolution(), semantics=semantics(), personas=PERSONAS)
    # scope 1.11: a hand-off cell makes one fallback call at most, and no round trip or quality call
    cells = [c for c in r.plan["cells"] if c["route_type"] != "agent_handoff"]
    agent_cells = [c for c in r.plan["cells"] if c["route_type"] == "agent_handoff" and c["target_count"]]
    questions = sum(c["target_count"] for c in cells)
    assert est["model_calls"]["phrasing"] == questions - 3 + len(agent_cells)  # seeds are never phrased
    # A seed replaces phrasing only; it is still routed, round-tripped when keyed, and judged
    assert est["model_calls"]["quality"] == questions
    assert est["model_calls"]["corroboration"] == 2 * sum(c["target_count"] for c in cells
                                                          if c["forecast_strength"] == "inferred")
    assert est["model_calls"]["round_trip"] == sum(c["target_count"] for c in cells
                                                   if c["route_type"] not in ("out_of_scope", "ambiguous"))
    # scope 1.13: a seeded question can be repaired as a phrased one can
    assert est["model_calls"]["repair"] == 2 * questions + est["model_calls"]["round_trip"]
    assert agg["forecast_strength"] == "inferred" and len(agg["seeds"]) == 2  # seeded and corroborated


def test_wi_m3g_04_seed_matches_the_full_identity_only():
    """A seed fills only the cell whose whole identity it names; never a loose first match."""
    near = [  # each differs from a cell in one part of its identity
        ("measure", seed("m", **{**MV_COMPARISON, "measure": "net_revenue"})),
        ("grouping", seed("g", **{**MV_COMPARISON, "group_by": ["fiscal_quarter"]})),
        ("no grouping", seed("n", **{**MV_COMPARISON, "group_by": []})),
        ("another asset's region", seed("o", **{**MV_COMPARISON, "group_by": ["main.demo.orders.region"]})),
        ("a filter", seed("f", filters=[{"dimension": "region", "op": "eq", "values": ["West"]}])),
        ("a grain", seed("t", time_grain="month")),
        ("a route type", seed("r", route_type="metric_view")),
    ]
    under = []
    for key in ("measure", "group_by", "filters", "time_grain", "route_type", "shape"):
        s = seed("u-" + key)
        del s[key]
        under.append(s)
    malformed = [seed("bad", group_by="region"), seed("bad", group_by=["region", "Region"]),
                 seed("bad", filters=[{"dimension": "region", "op": "like", "values": ["x"]}]),
                 seed("bad", group_by=["a.b.region"]), {**seed("extra"), "cell_id": "c-0000000000000000"}]
    r = default(seeds=[s for _, s in near] + under + malformed, total=4)
    assert all(c["seeds"] == [] for c in r.plan["cells"]), [c["cell_id"] for c in r.plan["cells"] if c["seeds"]]
    assert [reason for _, reason in r.unplaced] == (["no_matching_cell"] * len(near) + ["underspecified"] * len(under)
                                                    + ["invalid"] * len(malformed))
    assert {reason for _, reason in r.unplaced} <= set(pl.UNPLACED_REASONS)
    # and the exact identity, in any spelling, lands in exactly one cell
    comparison = next(c for c in cells_of(default(), "main.demo.mv_revenue") if c["shape"] == "comparison")
    one = default(seeds=[{"question": "same", "provenance": "history", "source_ref": None,
                          **_identity_of(comparison), "group_by": [g.upper() for g in comparison["group_by"]]}])
    assert [len(c["seeds"]) for c in one.plan["cells"]].count(1) == 1 and one.unplaced == ()


def test_wi_m3g_04_dimension_identity_not_spelling():
    """Test (asset, field) identity matching, with another asset's `region` as a control case."""
    def answer(group_by, filter_dim):
        return {"cells": [{"asset_ref": "main.demo.mv_revenue", "shape": "comparison", "route_type": "metric_view",
                           "measure": "net_revenue", "group_by": group_by,
                           "filters": [{"dimension": filter_dim, "op": "eq", "values": ["West"]}],
                           "time_grain": None, "target_count": 2}]}

    same = ["region", "Region", "`region`", "main.demo.mv_revenue.region", "`Main`.`Demo`.`MV_Revenue`.`REGION`"]
    for g in same:
        for f in same:  # the same (asset, field) in two spellings: never emitted
            with pytest.raises(pl.PlanRefused) as e:
                pl.plan_from_brief("Revenue by region", definition(), resolution(), semantics(),
                                   lambda p, x, g=g, f=f: json.dumps(answer([g], f)), **STAMP)
            assert e.value.code == "brief_invalid" and e.value.detail == "no cell left to emit", (g, f)
    # positive control: orders' region is a different dimension from the metric view's own
    try:
        r = pl.plan_from_brief("Revenue by region", definition(), resolution(), semantics(),
                               lambda p, x: json.dumps(answer(["main.demo.orders.region"], "region")), **STAMP)
    except pl.PlanRefused as exc:
        r = exc
    assert not isinstance(r, pl.PlanRefused), f"another asset's region was refused: {r}"
    (cell,) = r.plan["cells"]
    assert cell["group_by"] == ["main.demo.orders.region"] and cell["filters"][0]["dimension"] == "region"
    assert r.dropped == () and not pl.filtered_and_grouped(cell)
    # spellings are written back as one canonical form
    r = pl.plan_from_brief("Revenue by region", definition(), resolution(), semantics(),
                           lambda p, x: json.dumps(answer(["`Main`.`Demo`.`Orders`.REGION"], "Fiscal_Quarter")), **STAMP)
    assert r.plan["cells"][0]["group_by"] == ["main.demo.orders.region"]
    assert r.plan["cells"][0]["filters"][0]["dimension"] == "fiscal_quarter"
    # the saved-plan validator compares identities too
    bad = copy.deepcopy(r.plan)
    bad["cells"][0]["group_by"] = ["Main.Demo.MV_Revenue.Fiscal_Quarter"]
    bad["cells"][0]["cell_id"] = pl.cell_id(bad["cells"][0])
    with pytest.raises(pl.PlanRefused) as e:
        pl.validate_plan(bad, resolution(), semantics())
    assert e.value.code == "filtered_dimension_grouped"
    assert pl.dimension_key("main.demo.orders.region", "main.demo.mv_revenue") != pl.dimension_key(
        "region", "main.demo.mv_revenue")
    assert pl.dimension_key("a.b.region", "main.demo.mv_revenue") is None
    assert shapes.problems(r.plan, shapes.SCOPE["plan"]) == []


def test_wi_m3g_04_a_display_name_dimension_is_one_key_as_q09_allows():
    # Display name dimensions are keyed consistently: back-quotes stripped, case-folded, normalized
    mv = "main.demo.mv_revenue"
    got = {n: pl.dimension_key(n, mv) for n in ("Defect Status", "`defect status`", "Aircraft Age (Years)",
                                                 "main.demo.orders.`Defect Status`", "Straße")}
    assert got == {"Defect Status": (mv, "defect status"), "`defect status`": (mv, "defect status"),
                   "Aircraft Age (Years)": (mv, "aircraft age (years)"),
                   "main.demo.orders.`Defect Status`": ("main.demo.orders", "defect status"), "Straße": (mv, "strasse")}
    assert [pl.dimension_key(n, mv) for n in ("", "  ", "a\nb", "x\u200by", "a" * 256)] == [None] * 5


def test_wi_m3g_04_filtered_dimension_never_grouped():
    answer = {"cells": [
        {"asset_ref": "main.demo.mv_revenue", "shape": "comparison", "route_type": "metric_view",
         "measure": "net_revenue", "group_by": ["region"], "filters": [{"dimension": "region", "op": "eq", "values": ["West"]}],
         "time_grain": None, "target_count": 3},
        {"asset_ref": "main.demo.mv_revenue", "shape": "comparison", "route_type": "metric_view",
         "measure": "net_revenue", "group_by": ["region"],
         "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2", "2026-Q3"]}],
         "time_grain": "quarter", "target_count": 3}]}
    r = pl.plan_from_brief("Revenue by region, QoQ", definition(), resolution(), semantics(),
                           lambda p, x: json.dumps(answer), **STAMP)
    assert len(r.plan["cells"]) == 1 and not pl.filtered_and_grouped(r.plan["cells"][0])
    assert [code for _, code in r.dropped] == ["filtered_dimension_grouped"]
    assert not any(pl.filtered_and_grouped(c) for c in default().plan["cells"])
    bad = copy.deepcopy(r.plan)
    bad["cells"][0]["group_by"] = ["fiscal_quarter"]
    bad["cells"][0]["cell_id"] = pl.cell_id(bad["cells"][0])
    with pytest.raises(pl.PlanRefused) as e:
        pl.validate_plan(bad, resolution(), semantics())
    assert e.value.code == "filtered_dimension_grouped" and e.value.detail == bad["cells"][0]["cell_id"]


def _time_cell(group_by, filters, time_grain="month"):
    return {"asset_ref": "main.demo.mv_revenue", "shape": "time_filter", "route_type": "metric_view",
            "measure": "net_revenue", "group_by": group_by, "filters": filters, "time_grain": time_grain,
            "target_count": 3}


H1 = [{"dimension": "order_date", "op": "range", "values": ["2026-01-01", "2026-06-30"]}]


def test_wi_m3g_04_g_ben_01_a_grain_groups_by_the_only_time_dimension_so_filtering_it_is_never_planned():
    """A grain with no explicit time dimension truncates the view's only one, so filtering order_date would group
    by the filtered dimension. The planner avoids this by never emitting such cells. Other dimensions are grouped
    normally as filtered."""
    kept = _time_cell([], [{"dimension": "region", "op": "eq", "values": ["West"]}])
    answer = {"cells": [_time_cell([], H1), _time_cell([], [{**H1[0], "dimension": "`Order_Date`"}]), kept]}
    r = pl.plan_from_brief("Revenue per month in H1", definition(), resolution(), semantics(),
                           lambda p, x: json.dumps(answer), **STAMP)
    assert [code for _, code in r.dropped] == ["filtered_dimension_grouped"] * 2
    assert [(c["group_by"], c["filters"]) for c in r.plan["cells"]] == [([], kept["filters"])]
    no_grain = {"cells": [_time_cell([], H1, time_grain=None)]}
    r2 = pl.plan_from_brief("Revenue in H1", definition(), resolution(), semantics(),
                            lambda p, x: json.dumps(no_grain), **STAMP)
    assert r2.dropped == () and len(r2.plan["cells"]) == 1


def test_wi_m3g_04_g_ben_01_every_planned_cell_is_one_the_builder_accepts():
    """G-BEN-01's other half: the builder never sees such a cell. Every cell either planner emits over a metric
    view builds, so none is refused later as grouped_and_filtered."""
    from genie_one_eval.generate import semantics as real
    from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql

    answer = {"cells": [_time_cell([], H1), _time_cell(["region"], H1), _time_cell(["order_date"], []),
                        _time_cell([], [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2"]}])]}
    r = pl.plan_from_brief("Revenue per month", definition(), resolution(), semantics(),
                           lambda p, x: json.dumps(answer), **STAMP)

    def built(s):
        def f(x):
            return real.Field(x.name, x.type)

        dims = tuple(map(f, s.dimensions))
        return real.AssetSemantics(s.asset_ref, tuple(map(f, s.measures)), dims,
                                   tuple(d for d in dims if d.name in {t.name for t in s.time_dimensions}))

    sem = {s.asset_ref: built(s) for s in semantics()}
    for c in [*r.plan["cells"], *default().plan["cells"]]:
        if c["route_type"] != "metric_view" or c["measure"] is None:
            continue
        try:
            measure_sql(sem[c["asset_ref"]], c["measure"], group_by=c["group_by"], filters=c["filters"],
                        time_grain=c["time_grain"])
        except MeasureSqlError as e:
            refused = e.args[0]
        else:
            refused = None
        assert refused != "grouped_and_filtered", c  # outside the except: the failure is this assertion
    assert len(r.plan["cells"]) == 2


BRIEF_ANSWER = {"cells": [
    {"asset_ref": "main.demo.mv_revenue", "shape": "comparison", "route_type": "metric_view", "measure": "net_revenue",
     "group_by": ["region"], "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2", "2026-Q3"]}],
     "time_grain": "quarter", "target_count": 20},
    {"asset_ref": "agent-finance-01", "shape": "lookup", "route_type": "agent_handoff", "measure": None,
     "group_by": [], "filters": [], "time_grain": None, "target_count": 10}],
    "rubric_items": ["names the quarter"]}


class Completer:
    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def __call__(self, prompt, payload):
        self.calls.append((prompt, payload))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer if isinstance(self.answer, str) else json.dumps(self.answer)


def brief(text="30 questions on revenue, some through the Finance agent, include QoQ", answer=BRIEF_ANSWER, **kw):
    complete = Completer(answer)
    return pl.plan_from_brief(text, definition(), resolution(), semantics(), complete, **STAMP, **kw), complete


def test_wi_m3g_04_brief_one_call_same_grid():
    r, complete = brief()
    assert len(complete.calls) == 1
    prompt, payload = complete.calls[0]
    assert prompt is pl.PLAN_BRIEF  # lane BR2 (scope 1.59): plan_brief@2
    assert {a["ref"] for a in payload["assets"]} == {"agent-finance-01", "main.demo.customers", "main.demo.mv_revenue",
                                                     "main.demo.orders"}
    assert shapes.problems(r.plan, shapes.SCOPE["plan"]) == []
    assert r.plan["source"] == "brief" and r.plan["brief"].startswith("30 questions")
    assert set(r.plan["cells"][0]) == set(default().plan["cells"][0])  # the same grid shape
    assert [c["target_count"] for c in r.plan["cells"]] == [20, 10]
    assert [c["forecast_strength"] for c in r.plan["cells"]] == ["certified", "routing"]
    assert r.plan["rubric_items"] == ["must state the fiscal period", "names the quarter"]


def test_wi_m3g_04_plan_brief_prompt_pinned():
    assert pl.PLAN_BRIEF_V1.ref == "plan_brief@1"
    assert pl.PLAN_BRIEF_V1.sha256 == "0107ddaab65088dfd576dbfff7f09e4f262c8c7dc2ae95b15844695e01c3db77"


def test_wi_m3g_04_brief_outside_scope_refused():
    complete = Completer(BRIEF_ANSWER)
    for text, named in (("Compare main.demo.mv_revenue with main.demo.other_table", "main.demo.other_table"),
                        ("Use `Main`.`Demo`.`Secret` too", "main.demo.secret")):
        with pytest.raises(pl.PlanRefused) as e:
            pl.plan_from_brief(text, definition(), resolution(), semantics(), complete, **STAMP)
        assert e.value.code == "asset_outside_scope" and e.value.detail == named
    assert complete.calls == []  # refused before the call
    for ref in ("main.demo.other_table", "main.demo.secret", "agent-elsewhere"):
        answer = copy.deepcopy(BRIEF_ANSWER)
        answer["cells"][1]["asset_ref"] = ref
        try:
            brief(answer=answer)
            got = None
        except Exception as exc:  # noqa: BLE001 -- any other refusal or crash is the wrong outcome
            got = exc
        assert isinstance(got, pl.PlanRefused) and got.code == "asset_outside_scope" and got.detail == ref


def _cell_with(**change):
    answer = copy.deepcopy(BRIEF_ANSWER)
    answer["cells"][0].update(change)
    return answer


@pytest.mark.parametrize("answer, code", [
    (RuntimeError("gateway 503 with secret text"), "brief_call_failed"),
    (TimeoutError("slow"), "brief_call_failed"),
    ("not json", "brief_invalid"),
    ('{"cells": [', "brief_invalid"),
    ("[]", "brief_invalid"),
    ({"cells": []}, "brief_invalid"),
    ({"plan": []}, "brief_invalid"),
    # lane BR2 (scope 1.59): a key outside the answer's fields is not read; a field of the wrong kind is still refused
    ({"cells": BRIEF_ANSWER["cells"], "rubric_items": "names the quarter"}, "brief_invalid"),
    ({"cells": [{"asset_ref": "main.demo.mv_revenue"}]}, "brief_invalid"),
    (_cell_with(measure="gross_margin"), "brief_invalid"),
    (_cell_with(group_by=["planet"]), "brief_invalid"),
    (_cell_with(shape="pie"), "brief_invalid"),
    (_cell_with(time_grain="fortnight"), "brief_invalid"),
    (_cell_with(target_count=-1), "brief_invalid"),
    (_cell_with(target_count=True), "brief_invalid"),
    (_cell_with(filters=[{"dimension": "region", "op": "range", "values": ["a"]}]), "brief_invalid"),
    (_cell_with(filters=[{"dimension": "region", "op": "like", "values": ["a"]}]), "brief_invalid"),
    (_cell_with(filters=[{"dimension": "region", "op": "eq", "values": []}]), "brief_invalid"),
    (_cell_with(measure=None), "brief_invalid"),
    ({"cells": BRIEF_ANSWER["cells"], "rubric_items": [""]}, "brief_invalid"),
    (None, "brief_invalid"),
])
def test_wi_m3g_04_brief_answer_shape_fails_closed(answer, code):
    complete = Completer(answer) if answer is not None else (lambda p, x: None)
    with pytest.raises(pl.PlanRefused) as e:
        pl.plan_from_brief("Revenue by region", definition(), resolution(), semantics(), complete, **STAMP)
    assert e.value.code == code
    assert "secret" not in str(e.value) and e.value.__cause__ is None


def test_wi_m3g_04_cost_estimate_counts():
    r, _ = brief()
    est = pl.estimate(r.plan, definition(), repeats=3, resolution=resolution(), semantics=semantics(), personas=PERSONAS)
    assert shapes.problems(est, shapes.SCOPE["cost_estimate"]) == []
    # scope 1.52: each question is asked as base and once per persona: 30 x 3 x (1 + 2)
    assert (est["questions"], est["repeats"], est["personas"], est["asks"]) == (30, 3, 2, 270)
    # 20 metric view questions; the 10-question hand-off cell makes one fallback call (scope 1.11)
    # scope 1.13: the repair bound, quality x 2 + round_trip, none for the hand-off cell; rubric is per ask (270 x 2)
    assert est["model_calls"] == {"planning": 1, "phrasing": 21, "corroboration": 0, "round_trip": 20, "quality": 20,
                                  "repair": 60, "rubric": 540}
    assert list(est["model_calls"]) == list(shapes.SCOPE["cost_estimate"]["properties"]["model_calls"]["properties"])
    assert est["estimated_cost"] == {"amount": None, "unit": None, "label": "Proposed"} and est["over_cap"] is False
    priced = pl.estimate(r.plan, definition(), repeats=3, resolution=resolution(), semantics=semantics(),
                         price_per_call=(0.002, "USD"), personas=PERSONAS)
    assert priced["estimated_cost"] == {"amount": 1.324, "unit": "USD", "label": "Proposed"}  # 662 calls x 0.002
    d = default()
    est = pl.estimate(d.plan, definition(), repeats=1, resolution=resolution(), semantics=semantics(), personas=())
    corroborated = sum(c["target_count"] for c in d.plan["cells"] if c["forecast_strength"] == "inferred")
    keyed = sum(c["target_count"] for c in d.plan["cells"]
                if c["route_type"] not in ("out_of_scope", "ambiguous", "agent_handoff"))
    assert est["personas"] == 0 and est["asks"] == est["questions"] and est["model_calls"]["planning"] == 0  # base only
    assert est["model_calls"]["corroboration"] == 2 * corroborated and est["model_calls"]["round_trip"] == keyed
    with pytest.raises(ValueError):
        pl.estimate(d.plan, definition(), repeats=0, resolution=resolution(), semantics=semantics())


def test_wi_m3g_04_the_repair_bound_holds_on_qualifys_worst_case():
    """F-077 (scope 1.13): every question repaired, and its re-check failing again, is the most qualify can spend.
    Its calls never exceed the estimate's round_trip, quality and repair lines, and without the repair line they
    would."""
    from . import test_wi_m3g_08_gate_qualify as gq

    n = 4
    plan = {"scope_id": "s", "scope_version": 1, "plan_version": 1, "source": "default", "rubric_items": [],
            "cells": [{"asset_ref": "main.demo.mv_revenue", "measure": "net_revenue", "route_type": "metric_view",
                       "target_count": n, "seeds": [], "forecast_strength": "governed"}]}
    calls = pl.estimate(plan, {"personas": [], "cost_cap": {"asks": None, "model_calls": None}}, repeats=1,
                        resolution=resolution(), semantics=semantics())["model_calls"]
    rt, h = gq.round_tripper(), gq.helper()
    out = gq.run([gq.candidate(i) for i in range(1, n + 1)], warehouse=gq.Warehouse(answers={gq.RT_SQL: gq.MISS}),
                 rt=rt, repair=h)
    assert all(q.qualification.repair.attempted for q in out)  # every question took its one repair
    spent = len(rt.calls) + len(h.calls)
    assert spent == 5 * n  # two round trips, two quality calls and one repair call each
    assert spent <= calls["round_trip"] + calls["quality"] + calls["repair"]
    assert spent > calls["round_trip"] + calls["quality"]


@pytest.mark.parametrize("cap, over", [
    ({"asks": 269, "model_calls": None}, True), ({"asks": 270, "model_calls": None}, False),  # scope 1.52: 30 x 3 x 3
    ({"asks": None, "model_calls": 661}, True), ({"asks": None, "model_calls": 662}, False),
    ({"asks": None, "model_calls": None}, False),
])
def test_wi_m3g_04_over_cost_cap_refused_before_generation(cap, over):
    r, _ = brief()
    d = definition(cost_cap=cap)
    calls = []
    generate = lambda plan, est: calls.append(est) or "started"  # noqa: E731
    assert pl.estimate(r.plan, d, repeats=3, resolution=resolution(), semantics=semantics(),
                       personas=PERSONAS)["over_cap"] is over
    if over:
        with pytest.raises(pl.PlanRefused) as e:
            pl.start_generation(r.plan, d, resolution(), repeats=3, generate=generate, semantics=semantics(),
                                personas=PERSONAS)
        assert e.value.code == "over_cost_cap" and "asks 270" in e.value.detail and "model_calls 662" in e.value.detail
        assert calls == []
    else:
        assert pl.start_generation(r.plan, d, resolution(), repeats=3, generate=generate, semantics=semantics(),
                                   personas=PERSONAS) == "started"
        assert len(calls) == 1


def test_wi_m3g_04_saved_plan_cell_id_refused_with_a_contracted_code():
    """A stale or repeated cell_id is refused with scope 1.3's cell_id_invalid, detail '<cell_id> stale' or
    '<cell_id> repeated', never a new string (the stack's raise-site test, test_wi_m3g_01_refusal_codes)."""
    plan = default().plan
    stale = copy.deepcopy(plan)
    stale["cells"][0]["cell_id"] = "c-0000000000000000"
    twice = copy.deepcopy(plan)
    twice["cells"].append(copy.deepcopy(twice["cells"][0]))
    for bad, detail in ((stale, "c-0000000000000000 stale"), (twice, f"{plan['cells'][0]['cell_id']} repeated")):
        with pytest.raises(pl.PlanRefused) as e:
            pl.validate_plan(bad, resolution(), semantics())
        assert e.value.code == "cell_id_invalid" and e.value.detail == detail
    pl.validate_plan(plan, resolution(), semantics())  # the control: the plan as built passes


def test_wi_m3g_04_a_saved_grain_cell_filtering_its_implied_time_dimension_is_refused():
    """Review A P2-1 (AC-04.5): a saved cell whose grain groups by the implied time dimension, and filters on it, is
    refused as the planner refuses it: validate_plan reads the asset's semantics live, as plan and generate do."""
    cell = _time_cell([], H1)
    cell["cell_id"] = pl.cell_id(cell)
    with pytest.raises(pl.PlanRefused) as e:
        pl.validate_plan({**default().plan, "cells": [cell]}, resolution(), semantics())
    assert e.value.code == "filtered_dimension_grouped"


def test_wi_m3g_04_the_estimate_recomputes_the_forecast_and_never_trusts_a_saved_one():
    """Review A P2-2 (AC-04.4): forecast_strength is client-writable through a saved plan, so the corroboration term
    is the forecast from the cell's route, its asset's certification and the live semantics, whatever is saved."""
    clean = default().plan
    tampered = copy.deepcopy(clean)
    for c in tampered["cells"]:
        c["forecast_strength"] = "inferred"
    assert pl.estimate(tampered, definition(), repeats=1, resolution=resolution(), semantics=semantics())["model_calls"] == \
        pl.estimate(clean, definition(), repeats=1, resolution=resolution(), semantics=semantics())["model_calls"]


def test_wi_m3g_04_an_estimate_with_an_unread_table_cell_is_refused_never_stated():
    """Review A P2-2: a table cell whose semantics don't read has an Unknown forecast; the estimate is refused
    semantics_missing naming it, never a count of 0 or of the saved word."""
    plan = default().plan
    sem = [s for s in semantics() if s.asset_ref != "main.demo.orders"]
    with pytest.raises(pl.PlanRefused) as e:
        pl.estimate(plan, definition(), repeats=1, resolution=resolution(), semantics=sem)
    assert (e.value.code, e.value.detail) == ("semantics_missing", "main.demo.orders")


# scope.yaml 1.22: the default plan's allocation, head and tail (restated 2026-11-20).

def _grid(cell_counts, scores, total):
    """Cells as the default plan builds them (asset, then cell index), allocated by the head-and-tail rule."""
    cells = [{"asset_ref": ref, "n": i} for ref, k in cell_counts for i in range(k)]
    pl._allocate_head_tail(cells, scores, total)
    return cells


def _per_asset(cells):
    out: dict[str, int] = {}
    for c in cells:
        out[c["asset_ref"]] = out.get(c["asset_ref"], 0) + c["target_count"]
    return out


def _twenty(scale=1.0):
    refs = [f"a{i:02d}" for i in range(20)]
    return [(r, 1) for r in refs], {r: (20.0 - i) * scale for i, r in enumerate(refs)}


def test_wi_m3g_04_head_and_tail_split_on_twenty_assets_at_total_30():
    counts, scores = _twenty()
    per = _per_asset(_grid(counts, scores, 30))
    head = [f"a{i:02d}" for i in range(10)]
    tail = [f"a{i:02d}" for i in range(10, 20)]
    # the head's 20 questions by score, largest remainder (exact 4s/31 for scores 20..11)
    assert [per[r] for r in head] == [3, 2, 2, 2, 2, 2, 2, 2, 2, 1]
    assert sum(per[r] for r in head) == 20
    # the tail's 10 questions: one each, in score order, covering 20 assets in all
    assert [per[r] for r in tail] == [1] * 10
    assert len([r for r in per if per[r] > 0]) == 20


def test_wi_m3g_04_the_head_share_is_two_thirds_rounded_half_up_where_the_tail_does_not_absorb_it():
    counts, scores = _twenty()
    # round(2/3 x total) half up, read where the tail has no more questions than it has assets to give them to
    want = {1: 1, 2: 1, 4: 3, 5: 3, 10: 7, 20: 13, 29: 19}
    for total, head_share in want.items():
        per = _per_asset(_grid(counts, scores, total))
        assert sum(per[f"a{i:02d}"] for i in range(10)) == head_share, total
        assert sum(per.values()) == total


def test_wi_m3g_04_head_is_the_ten_highest_scored_and_the_tail_takes_the_rest_in_score_order():
    counts, scores = _twenty()
    scrambled = dict(reversed(list(scores.items())))  # the input's order never decides
    per = _per_asset(_grid(list(reversed(counts)), scrambled, 22))
    # 22 questions: the head gets 15 (round(2/3 of 22) = 15), the tail 7 in score order
    assert [per[f"a{i:02d}"] for i in range(10, 20)] == [1] * 7 + [0] * 3
    assert sum(per.values()) == 22


def test_wi_m3g_04_ties_are_broken_by_ref_at_the_head_and_the_tail_edge():
    refs = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"]  # 12 assets, all score 2.0
    counts = [(r, 1) for r in refs]
    per = _per_asset(_grid(counts, dict.fromkeys(refs, 2.0), 30))
    # the tail (k, l) takes 2 of its 10 questions, so the head gets 28 back: 2.8 each, the first eight by ref take 3
    assert [per[r] for r in refs] == [3] * 8 + [2, 2] + [1, 1]
    assert sum(per.values()) == 30
    # a remainder tie: four equal assets share 10, the two first by ref take the extra
    eq = _per_asset(_grid([(r, 1) for r in "abcd"], dict.fromkeys("abcd", 1.0), 10))
    assert eq == {"a": 3, "b": 3, "c": 2, "d": 2}


def test_wi_m3g_04_fewer_than_ten_assets_are_all_head_and_share_the_whole_total_by_score():
    per = _per_asset(_grid([("a", 1), ("b", 1), ("c", 1), ("d", 1)], {"a": 1.0, "b": 2.0, "c": 3.0, "d": 4.0}, 30))
    assert per == {"a": 3, "b": 6, "c": 9, "d": 12}  # no tail, so no two thirds: the whole 30 by score


def test_wi_m3g_04_total_smaller_than_the_head_share_gives_the_tail_its_question_first():
    counts, scores = _twenty()
    per = _per_asset(_grid(counts, scores, 3))  # head share round = 2; one tail question
    assert per["a10"] == 1 and sum(per[f"a{i:02d}"] for i in range(10, 20)) == 1
    assert per["a00"] == 1 and per["a01"] == 1  # the head's 2 by score
    assert sum(per.values()) == 3
    one = _per_asset(_grid(counts, scores, 1))  # round(2/3) is 1: the head's only question, the top asset
    assert one["a00"] == 1 and sum(one.values()) == 1


def test_wi_m3g_04_total_zero_plans_nothing():
    counts, scores = _twenty()
    assert set(_per_asset(_grid(counts, scores, 0)).values()) == {0}
    assert set(_per_asset(_grid([("a", 1), ("b", 2)], {"a": 1.0, "b": 2.0}, 0)).values()) == {0}


def test_wi_m3g_04_more_tail_assets_than_tail_questions_gives_them_to_the_highest_scored():
    counts, scores = _twenty()
    # 22: round(2/3 of 22) = 15 for the head, so 7 tail questions for a10..a16 and none for a17..a19
    per = _per_asset(_grid(counts, scores, 22))
    assert [per[f"a{i:02d}"] for i in range(10, 20)] == [1] * 7 + [0] * 3


def test_wi_m3g_04_tail_questions_beyond_the_tail_go_back_to_the_head_by_score():
    counts, scores = _twenty()
    # 40: the head's share is round(80/3) = 27, the tail takes its 10 assets once each, so the head gets 30
    per = _per_asset(_grid(counts, scores, 40))
    assert [per[f"a{i:02d}"] for i in range(10, 20)] == [1] * 10
    assert sum(per[f"a{i:02d}"] for i in range(10)) == 30
    assert sum(per.values()) == 40


def test_wi_m3g_04_a_tail_asset_with_no_cells_is_never_counted():
    refs = [f"a{i:02d}" for i in range(11)]
    scores = {r: 11.0 - i for i, r in enumerate(refs)}
    scores["ghost"] = 100.0  # scored, but no cell: it is neither head nor tail
    per = _per_asset(_grid([(r, 1) for r in refs], scores, 30))
    assert "ghost" not in per
    assert per["a10"] == 1  # the one tail asset with cells takes the tail question
    assert sum(per.values()) == 30


def test_wi_m3g_04_the_counts_always_sum_to_the_total_and_follow_the_cells_split_evenly():
    for n_assets in (0, 1, 3, 9, 10, 11, 20, 25):
        for total in range(0, 61, 7):
            counts = [(f"a{i:02d}", 1 + i % 3) for i in range(n_assets)]  # 1 to 3 cells an asset
            scores = {r: 1.0 + (i * 7 % 5) / 4 for i, (r, _) in enumerate(counts)}
            cells = _grid(counts, scores, total)
            if counts:
                assert sum(c["target_count"] for c in cells) == total, (n_assets, total)
            for ref, k in counts:
                mine = [c["target_count"] for c in cells if c["asset_ref"] == ref]
                assert len(mine) == k and max(mine) - min(mine) <= 1  # the split over the cells is even
                assert mine == sorted(mine, reverse=True)  # the extra one goes to the first cells


def test_wi_m3g_04_the_allocation_is_deterministic_and_independent_of_cell_order():
    counts, scores = _twenty(scale=0.37)
    first = _per_asset(_grid(counts, scores, 30))
    assert _per_asset(_grid(counts, scores, 30)) == first
    assert _per_asset(_grid(list(reversed(counts)), scores, 30)) == first


def test_wi_m3g_04_default_plan_on_twenty_assets_gives_the_tail_one_question_each():
    refs = [f"main.demo.v{i:02d}" for i in range(20)]
    assets = [{"ref": r, "kind": "metric_view", "included_because": [],
               "certification": {"status": "none", "source": None}, "has_comment": True,
               "use_30d": 20 - i, "status": "ok", "read_as": "app_sp"} for i, r in enumerate(refs)]
    sem = [AssetSemantics(r, (Field("revenue", "DOUBLE"),), (Field("region", "STRING"),), ()) for r in refs]
    cells = default(res=resolution(assets=assets), sem=sem, edges=()).plan["cells"]
    per = _per_asset(cells)
    # 1.27b: the always-planned cells (scope-wide and cross) take their targets first; the rest is the head and tail
    always = [c for c in cells if c["route_type"] in ("follow_up", "persona", "out_of_scope", "ambiguous", "cross_asset")]
    rest = pl.DEFAULT_TOTAL - len(always)
    head = math.floor(rest * pl.HEAD_SHARE + 0.5)
    assert sum(per.values()) == pl.DEFAULT_TOTAL
    assert sum(per.get(r, 0) for r in refs[:10]) == len(always) + head  # the head: two thirds of the rest, by score
    tail = rest - head  # the tail: one question each, in score order, from the rest
    assert {r: per.get(r, 0) for r in refs[10:]} == {r: 1 if i < tail else 0 for i, r in enumerate(refs[10:])}
