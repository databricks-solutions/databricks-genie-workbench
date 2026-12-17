"""Cross-asset family 1, the wiring (benchmark 1.31, scope 1.26 and 1.26a; the human's
decisions of 2026-11-22). Generate routes, phrases, qualifies and stores a cross cell through the cross modules; an
owner's join edge is join evidence (never a route); a cross cell's cell_id hashes its cross object, and every other
cell's ID is unchanged. Synthetic data only: the warehouse and the models are the crossfixture fakes."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.benchmark import strength_of
from genie_one_eval.contracts.scope import JoinEdge, PlanCell
from genie_one_eval.generate import cross_asset as ca
from genie_one_eval.generate import join_evidence as je
from genie_one_eval.generate import levels
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import route as R
from genie_one_eval.generate import semantics_read as sr
from genie_one_eval.generate import store as S
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers.ai import ModelCalls

from . import crossfixture as fx
from . import test_wi_m3g_10_phases as p10

REV_SOURCE, ORD_SOURCE = fx.REVENUE_SOURCE, fx.ORDERS_SOURCE
CERTIFIED_VIEWS = SimpleNamespace(assets=[SimpleNamespace(ref=ref, kind="metric_view",
                                                          certification=SimpleNamespace(status="certified"))
                                          for ref in (fx.REVENUE, fx.ORDERS)])


def _cell_dict(**over) -> dict:
    base = {"asset_ref": fx.REVENUE, "shape": "aggregation", "route_type": "metric_view", "measure": "net_revenue",
            "group_by": ["region"], "filters": [], "time_grain": None}
    return {**base, **over}


def _cross_dict(second=fx.ORDERS, shared="region", **over) -> dict:
    return _cell_dict(route_type="cross_asset",
                      cross={"second": second, "second_measure": "order_count", "shared": shared}, **over)


def _cross_cell(cell_id="c-0123456789abcdef", **over) -> PlanCell:
    return PlanCell.model_validate({
        **_cross_dict(**over), "cell_id": cell_id, "target_count": 1, "forecast_strength": "inferred",
        "forecast_reason": "join_name_match", "weight": {"use": 0.5, "centrality": 0.1, "centrality_source": "degree"},
        "seeds": []})


def _edge(left: str, right: str, left_columns, right_columns) -> JoinEdge:
    return JoinEdge.model_validate({"left_table": left, "right_table": right, "left_columns": left_columns,
                                    "right_columns": right_columns,
                                    "source": {"kind": "genie_snippet", "id": "agent-1/join-1"}})


SOURCES = {fx.REVENUE: REV_SOURCE, fx.ORDERS: ORD_SOURCE}


# --- item 4: cell_id hashes the cross object, and nothing else moves ----------------------------------------------
def test_wi_cross_05_4_two_cross_cells_over_one_first_view_get_different_ids():
    to_orders = _cross_dict(second=fx.ORDERS)
    to_other = _cross_dict(second="main.demo.mv_other")
    assert P.cell_id(to_orders) != P.cell_id(to_other)


def test_wi_cross_05_4_every_non_cross_cell_id_is_unchanged():
    # the IDs the non-cross cells had before cross joined the identity (a fixture: the values never move)
    cells = {
        "aggregation": _cell_dict(),
        "grouped": _cell_dict(shape="comparison", group_by=["region", "product_line"]),
        "time": _cell_dict(route_type="table_sql", time_grain="month", group_by=["order_date"]),
    }
    # the IDs the code gave before cross joined the identity (captured on the lane's base commit 664fbe20d)
    pinned = {"aggregation": "c-3796b590c02d8e03", "grouped": "c-d7e9ed5ce6691556", "time": "c-9d77cc09ce9856b5"}
    assert {name: P.cell_id(cell) for name, cell in cells.items()} == pinned


def test_wi_cross_05_4_a_cross_cells_id_is_the_same_on_every_run():
    cell = _cross_dict()
    assert P.cell_id(cell) == P.cell_id(dict(cell))


# --- item 3: an owner's join edge is join evidence, and is never a route -------------------------------------------
def test_wi_cross_05_3_an_owner_join_edge_between_the_source_tables_is_join_evidence():
    inputs = JoinInputs(sources=SOURCES, edges=[_edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])])
    assert je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region") == ["owner_join_edge", "name_match"]


def test_wi_cross_05_3_an_owner_join_edge_backs_the_join_in_either_orientation():
    inputs = JoinInputs(sources=SOURCES, edges=[_edge(ORD_SOURCE, REV_SOURCE, ["region"], ["region"])])
    assert "owner_join_edge" in je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region")


def test_wi_cross_05_3_an_owner_join_edge_makes_the_cross_join_defined_and_the_cross_defined():
    inputs = JoinInputs(sources=SOURCES, edges=[_edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])])
    evidence = je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region")
    parts = [levels.part_forecast("certified"), levels.part_forecast("certified")]
    assert levels.cross_forecast(parts, evidence) == ("defined", "join_backed")


def test_wi_cross_05_3_an_edge_on_other_tables_or_without_the_shared_column_backs_nothing():
    other_table = _edge("main.demo.elsewhere", ORD_SOURCE, ["region"], ["region"])
    no_shared = _edge(REV_SOURCE, ORD_SOURCE, ["product_line"], ["product_line"])
    for edge in (other_table, no_shared):
        inputs = JoinInputs(sources=SOURCES, edges=[edge])
        assert je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region") == ["name_match"]


def test_wi_cross_05_3_the_read_passes_the_owners_join_edges_into_the_join_inputs(monkeypatch):
    edge = _edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])
    agent = SimpleNamespace(join_edges=[edge])
    monkeypatch.setattr(sr, "read_agent_semantics", lambda sp, resolution, tables: [agent])
    tables = SimpleNamespace(get=lambda full_name: SimpleNamespace(
        view_definition=f"source: {SOURCES.get(full_name, full_name)}\n" if full_name in SOURCES else None,
        columns=[SimpleNamespace(name="region", type_text="STRING")], table_constraints=None))
    sp = SimpleNamespace(tables=tables)
    resolution = {"assets": [{"ref": ref, "status": "ok", "kind": "metric_view"} for ref in (fx.REVENUE, fx.ORDERS)]}
    semantics = list(fx.semantics().values())
    joins = sr.read_join_inputs(sp, resolution, semantics)
    assert [e.left_table for e in joins.edges] == [REV_SOURCE]
    assert je.evidence(joins, fx.REVENUE, fx.ORDERS, "region") == ["owner_join_edge", "name_match"]


# --- item 1: generate routes, phrases, qualifies and stores a cross cell -------------------------------------------
def test_wi_cross_05_1_a_cross_cell_is_routed_through_route_cross_not_kind_not_built(monkeypatch):
    engine, store = p10._store()
    cell = _cross_cell()
    seen = []

    def route_cross(cell_arg, **kw):
        seen.append((cell_arg.cell_id, kw["evidence"]))
        return R.RouteOutcome(cell_arg.cell_id, None, None, "inferred", "route_error:CrossKeyError")

    monkeypatch.setattr(rg, "route_cross", route_cross)
    run = p10.through(p10.phases(), p10._run(store), "plan")
    run.plan = run.plan.model_copy(update={"cells": [cell]})
    outcomes = p10.phases().route(run)
    assert seen == [(cell.cell_id, ["name_match"])]
    assert [o.excluded for o in outcomes] == ["route_error:CrossKeyError"]


def _phases():
    """The phases with the warehouse fake as the job's executor (the cross key and its re-run need no store)."""
    ph = rg.GeneratePhases(SimpleNamespace())
    ph.executor = lambda run: fx.FakeWarehouse()
    return ph


def _cross_run(evidence_joins: JoinInputs) -> tuple:
    run = rg.Run(params=rg.parse_params(p10.ARGS), store=None,
                 completers=rg.Completers(phrase=fx.FakeModel(fx.phrase_reply()), writers=None,
                                          round_trip=fx.FakeModel(fx.round_trip_plan()), repair=None, quality=None),
                 calls=ModelCalls())
    run.definition = SimpleNamespace(user_timezone=fx.TZ)
    run.semantics = fx.semantics()
    run.resolution = CERTIFIED_VIEWS
    run.joins = evidence_joins
    cell = _cross_cell()
    run.plan = SimpleNamespace(cells=[cell])
    return run, cell


def test_wi_cross_05_1_a_cross_cell_is_routed_phrased_qualified_and_stored_at_its_level():
    joins = JoinInputs(sources=SOURCES, edges=[_edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])])
    run, cell = _cross_run(joins)
    ph = _phases()
    certs = {fx.REVENUE: "certified", fx.ORDERS: "certified"}
    outcome = ph._cross_outcome(run, cell, certs, fx.FakeWarehouse(), fx.TZ)
    assert outcome.excluded is None and outcome.route.kind == "cross_asset"
    assert outcome.key_strength == "defined"  # the owner's join edge backs the join: defined, never certified
    run.routes = [outcome]
    run.candidates = ph.phrase(run)
    assert [c.route.kind for c in run.candidates] == ["cross_asset"]
    assert run.candidates[0].key_strength == "defined"
    run.qualified = ph.qualify(run)
    (q,) = run.qualified
    assert q.qualification.state == "qualified", q.qualification.reasons
    assert q.candidate.key_strength == strength_of("keyed", q.candidate.route)  # the stored word is its route's level
    item = rg.item_from_qualified(q, scope_id="finance-revenue", scope_version=3, version=4)
    assert item.key_strength == "defined" and item.pattern_id == ca.pattern_of(
        fx.REVENUE, "net_revenue", fx.ORDERS, "order_count")


def test_wi_cross_05_1_a_stored_cross_item_round_trips_through_benchmark_items_with_its_level():
    joins = JoinInputs(sources=SOURCES, edges=[_edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])])
    run, cell = _cross_run(joins)
    ph = _phases()
    outcome = ph._cross_outcome(run, cell, {fx.REVENUE: "certified", fx.ORDERS: "certified"}, fx.FakeWarehouse(), fx.TZ)
    run.routes = [outcome]
    run.candidates = ph.phrase(run)
    run.qualified = ph.qualify(run)
    item =rg.item_from_qualified(run.qualified[0], scope_id="finance-revenue", scope_version=3, version=4)
    back = S.item_from_row(S.item_row(item, version=4, holdout=False))
    assert back.key_strength == strength_of("keyed", back.golden_route) == "defined"
    assert back.golden_route.kind == "cross_asset" and back.golden_route.cross is not None


def test_wi_cross_05_1_a_cross_question_that_does_not_reproduce_is_an_ambiguity_test_stored_as_a_draft():
    run, cell = _cross_run(JoinInputs())
    # the reader swaps numerator and denominator: it re-keys to other rows, so the key doesn't reproduce
    run.completers = rg.Completers(phrase=run.completers.phrase, writers=None, repair=None, quality=None,
                                   round_trip=fx.FakeModel(fx.round_trip_plan(
                                       numerator=fx.ORDERS, num_measure="order_count", denominator=fx.REVENUE,
                                       den_measure="net_revenue")))
    ph = _phases()
    outcome = ph._cross_outcome(run, cell, {fx.REVENUE: "certified", fx.ORDERS: "certified"}, fx.FakeWarehouse(), fx.TZ)
    run.routes = [outcome]
    run.candidates = ph.phrase(run)
    run.qualified = ph.qualify(run)
    q = run.qualified[0]
    assert q.qualification.state == "ambiguity_test"
    assert q.candidate.item_kind == "ambiguous" and q.candidate.key_strength == "draft"


def test_wi_cross_05_1_the_cross_pattern_is_the_same_from_the_cell_and_from_the_route():
    cell_spec = R.spec_of(_cross_cell())
    run, cell = _cross_run(JoinInputs())
    outcome = _phases()._cross_outcome(
        run, cell, {fx.REVENUE: "certified", fx.ORDERS: "certified"}, fx.FakeWarehouse(), fx.TZ)
    assert ca.pattern_of_spec(cell_spec) == ca.pattern_of_route(outcome.route)
