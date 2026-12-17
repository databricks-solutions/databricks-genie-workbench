"""Cross-asset family 1 in the planner (scope 1.26): the planner proposes cross cells for
pairs of resolved metric views that share a non-time dimension. A scope gets at most ``CROSS_CELLS`` of them: the top
``HEAD_ASSETS`` metric views by score, in rank order, each paired with its best unused partner. Each cross cell forecasts
by the weakest-part rule (levels.cross_forecast) with join_backed or join_name_match, and the cost estimate counts its
calls with no corroboration writers. Synthetic data only."""

import pytest
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import plan as P
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.semantics import metric_view_semantics

from . import crossfixture as fx

RETURNS = "main.demo.mv_returns"
RETURNS_SOURCE = "main.demo.returns"
RETURNS_YAML = f"""
version: 1.1
source: {RETURNS_SOURCE}
dimensions:
  - name: region
    expr: region
measures:
  - name: return_count
    expr: COUNT(*)
"""
PRODUCTS = "main.demo.mv_products"
PRODUCTS_YAML = """
version: 1.1
source: main.demo.products
dimensions:
  - name: sku
    expr: sku
measures:
  - name: sku_count
    expr: COUNT(*)
"""
DEFINITION = {"scope_id": "scope-cross", "personas": [], "rubric_items": [],
              "cost_cap": {"asks": None, "model_calls": None}}


def _view(ref, yaml_text, cert, use):
    return ({"ref": ref, "kind": "metric_view", "status": "ok", "certification": {"status": cert}, "use_30d": use},
            metric_view_semantics(ref, yaml_text, column_types={"region": "STRING", "product_line": "STRING"}))


def _scope(views):
    """views: (ref, yaml, cert, use) each; the resolution and the semantics list."""
    built = [_view(*v) for v in views]
    resolution = {"scope_version": 1, "error": None, "assets": [a for a, _ in built]}
    return resolution, [s for _, s in built]


def _two_views(certs=("certified", "certified")):
    return _scope([(fx.REVENUE, fx.REVENUE_YAML, certs[0], 9), (fx.ORDERS, fx.ORDERS_YAML, certs[1], 5)])


def _three_views():
    return _scope([(fx.REVENUE, fx.REVENUE_YAML, "certified", 9), (fx.ORDERS, fx.ORDERS_YAML, "certified", 7),
                   (RETURNS, RETURNS_YAML, "certified", 3)])


_RELATED = object()  # the default: the module's related sources (RELATED, defined below)


def _plan(resolution, semantics, joins=_RELATED):
    return P.default_plan(DEFINITION, resolution, semantics, created_by="t", created_at="2026-11-22T00:00:00Z",
                          joins=RELATED if joins is _RELATED else joins).plan


def _cross(plan):
    return [c for c in plan["cells"] if c["route_type"] == "cross_asset"]


def test_a_pair_of_views_sharing_a_dimension_gets_one_cross_cell():
    cells = _cross(_plan(*_two_views()))
    assert len(cells) == 1
    assert (cells[0]["asset_ref"], cells[0]["measure"]) == (fx.REVENUE, "net_revenue")
    assert cells[0]["cross"] == {"second": fx.ORDERS, "second_measure": "order_count", "shared": "region",
                                 "kind": "ratio"}  # Two facts with meaningful measures stay a ratio


def test_a_scope_gets_at_most_three_cross_cells_one_per_pair():
    resolution, semantics = _three_views()
    cells = _cross(_plan(resolution, semantics))
    pairs = {frozenset({c["asset_ref"], c["cross"]["second"]}) for c in cells}
    assert len(cells) == 3 == len(pairs)  # three views make three pairs, each once


def test_the_cap_is_three_however_many_views_share_a_dimension():
    views = [(fx.REVENUE, fx.REVENUE_YAML, "certified", 9), (fx.ORDERS, fx.ORDERS_YAML, "certified", 7),
             (RETURNS, RETURNS_YAML, "certified", 3), ("main.demo.mv_extra", fx.REVENUE_YAML, "certified", 2)]
    assert len(_cross(_plan(*_scope(views)))) == P.CROSS_CELLS == 3


def test_views_with_no_shared_dimension_get_no_cross_cell():
    resolution, semantics = _scope([(fx.REVENUE, fx.REVENUE_YAML, "certified", 9),
                                    (PRODUCTS, PRODUCTS_YAML, "certified", 4)])
    assert _cross(_plan(resolution, semantics)) == []


def test_the_pick_is_deterministic():
    resolution, semantics = _three_views()
    assert _plan(resolution, semantics) == _plan(resolution, semantics)


def test_a_cross_cell_is_a_cell_the_scope_contract_reads():
    plan = _plan(*_two_views())
    for c in _cross(plan):
        cell = PlanCell.model_validate({k: v for k, v in c.items() if k != "cell_id"} | {"cell_id": c["cell_id"]})
        assert cell.cross is not None and cell.group_by == ["region"] and cell.filters == []
        assert cell.time_grain is None


@pytest.mark.parametrize("related, evidence, level, reason", [
    ("fk", ["name_match"], "inferred", "join_name_match"),
    ("edge", ["name_match"], "inferred", "join_name_match"),
])
def test_a_join_with_no_backing_forecasts_inferred_by_name(related, evidence, level, reason):
    # The views relate on order_id (a foreign key, or an owner's edge), never on the shared region: the join is by name
    joins = RELATED if related == "fk" else JoinInputs(
        sources=SOURCES, edges=(_edge(fx.REVENUE_SOURCE, fx.ORDERS_SOURCE, "order_id"),))
    cell = _cross(_plan(*_two_views(), joins=joins))[0]
    assert (cell["forecast_strength"], cell["forecast_reason"]) == (level, reason)


def test_a_uc_key_backed_join_of_certified_views_forecasts_defined_join_backed():
    inputs = JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE},
                        constraints={fx.ORDERS_SOURCE: (_fk("region"),)})
    cell = _cross(_plan(*_two_views(), joins=inputs))[0]
    assert (cell["forecast_strength"], cell["forecast_reason"]) == ("defined", "join_backed")


def test_a_cross_cell_over_an_unknown_part_forecasts_that_parts_reason():
    inputs = JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE},
                        constraints={fx.ORDERS_SOURCE: (_fk("region"),)})
    cell = _cross(_plan(*_two_views(certs=("unknown", "certified")), joins=inputs))[0]
    assert (cell["forecast_strength"], cell["forecast_reason"]) == ("inferred", "certification_unknown")


def test_a_cross_cell_forecasts_as_the_shared_forecast_function_does_on_recompute():
    resolution, semantics = _two_views()
    joins = JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE},
                       constraints={fx.ORDERS_SOURCE: (_fk("region"),)})
    plan = _plan(resolution, semantics, joins=joins)
    stripped = {**plan, "cells": [{k: v for k, v in c.items() if k not in ("forecast_strength", "forecast_reason")}
                                  for c in plan["cells"]]}
    recomputed = P.forecast_cells(stripped, resolution, semantics, joins=joins)
    assert [(c["forecast_strength"], c["forecast_reason"]) for c in recomputed["cells"]] == [
        (c["forecast_strength"], c["forecast_reason"]) for c in plan["cells"]]


def test_the_estimate_counts_no_corroboration_for_a_cross_cell():
    # an unknown-certified view's own cells are inferred and corroborated (2 calls per item); a cross cell is not
    resolution, semantics = _two_views(certs=("unknown", "certified"))
    plan = _plan(resolution, semantics)
    est = P.estimate(plan, DEFINITION, repeats=2, resolution=resolution, semantics=semantics)
    assert _cross(plan) and all(c["forecast_strength"] == "inferred" for c in _cross(plan))
    assert est["model_calls"]["corroboration"] == sum(
        2 * c["target_count"] for c in plan["cells"]
        if c["route_type"] != "cross_asset" and c["forecast_strength"] == "inferred")


def test_a_cross_question_costs_a_phrase_a_round_trip_and_a_judgement():
    resolution, semantics = _two_views()
    plan = _plan(resolution, semantics)
    cross_targets = sum(c["target_count"] for c in _cross(plan))
    est = P.estimate(plan, DEFINITION, repeats=2, resolution=resolution, semantics=semantics)
    assert cross_targets >= 1
    assert est["model_calls"]["round_trip"] >= cross_targets
    assert est["model_calls"]["quality"] >= cross_targets


def test_a_brief_never_proposes_a_cross_cell():
    resolution, semantics = _two_views()
    brief = '{"cells": [{"asset_ref": "%s", "shape": "aggregation", "route_type": "cross_asset", "measure": "net_revenue", ' \
            '"group_by": ["region"], "filters": [], "time_grain": null, "target_count": 1}], "rubric_items": []}' % fx.REVENUE
    with pytest.raises(P.PlanRefused) as err:
        P.plan_from_brief("per region", DEFINITION, resolution, semantics, lambda prompt, payload: brief,
                          created_by="t", created_at="2026-11-22T00:00:00Z")
    assert err.value.code == P.BRIEF_INVALID


def test_a_cross_cell_naming_a_view_outside_the_scope_is_refused():
    resolution, semantics = _two_views()
    plan = _plan(resolution, semantics)
    bad = [dict(c, cross={**c["cross"], "second": "main.demo.elsewhere"}) if c["route_type"] == "cross_asset" else c
           for c in plan["cells"]]
    with pytest.raises(P.PlanRefused) as err:
        P.validate_plan({**plan, "cells": bad}, resolution, semantics)
    assert err.value.code == P.ASSET_OUTSIDE_SCOPE


def test_a_cross_cell_whose_shared_dimension_is_filtered_is_refused():
    resolution, semantics = _two_views()
    plan = _plan(resolution, semantics)
    bad = [dict(c, filters=[{"dimension": "region", "op": "eq", "values": ["North"]}])
           if c["route_type"] == "cross_asset" else c for c in plan["cells"]]
    with pytest.raises(P.PlanRefused) as err:
        P.validate_plan({**plan, "cells": bad}, resolution, semantics)
    assert err.value.code == P.FILTERED_DIMENSION_GROUPED


def _fk(column, parent=fx.REVENUE_SOURCE, child=fx.ORDERS_SOURCE):
    from genie_one_eval.contracts.scope import JoinKey, SemanticSource
    return JoinKey(kind="foreign", columns=[column], parent_table=parent, parent_columns=[column],
                   source=SemanticSource(kind="table_columns", id=child))


def _edge(a, b, column):
    from genie_one_eval.contracts.scope import JoinEdge, SemanticSource
    return JoinEdge(left_table=a, right_table=b, left_columns=[column], right_columns=[column],
                    source=SemanticSource(kind="table_columns", id=a))


# A ratio is planned only between related facts. The views' source tables are declared related on order_id (not the
# shared region), so each pair is related and its join is still a name match on region (Inferred).
SOURCES = {fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE, RETURNS: RETURNS_SOURCE,
           "main.demo.mv_extra": fx.REVENUE_SOURCE}
RELATED = JoinInputs(sources=SOURCES, constraints={
    fx.REVENUE_SOURCE: (_fk("order_id", parent=fx.ORDERS_SOURCE, child=fx.REVENUE_SOURCE),),
    RETURNS_SOURCE: (_fk("order_id", parent=fx.ORDERS_SOURCE, child=RETURNS_SOURCE),
                     _fk("line_id", parent=fx.REVENUE_SOURCE, child=RETURNS_SOURCE))})
