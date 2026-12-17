"""W6 (scope 1.24, the human's walk notes 2026-11-21, decisions 2 and 3): each plan cell's ``forecast_reason`` says why its
forecast is what it is, computed by the same function as ``forecast_strength`` (generate/plan.py ``_forecast``), never a
second derivation. An asset's certification in Unity Catalog never raises a level on its own. Fakes only."""

from __future__ import annotations

import pytest
from genie_one_eval.contracts import scope as sc
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate.semantics import AssetSemantics, Field

from . import test_wi_m3g_04_plan as P

MV, ORDERS = "main.demo.mv_revenue", "main.demo.orders"
COUNT = "COUNT(*)"


def asset(ref, kind="metric_view", cert="certified"):
    return {"ref": ref, "kind": kind, "status": "ok", "certification": {"status": cert, "source": None},
            "use_30d": 1}


def table_sem(*measures, owner=()):
    """An orders table with COUNT(*) and ``measures``; ``owner`` names the measures an owner defined (a Genie snippet)."""
    fields = (Field(COUNT, "BIGINT"), *(Field(m, "DECIMAL(18,2)") for m in measures))
    sources = tuple((m, sc.SemanticSource(kind="genie_snippet", id="space-1/snippet-7")) for m in owner)
    return AssetSemantics(ORDERS, fields, (Field("region", "STRING"),), (), kind="table", sources=sources)


@pytest.mark.parametrize("asset_, route, sem, measure, want", [
    (asset(MV), "metric_view", None, None, ("certified", "certified_metric_view")),
    (asset(MV, cert="none"), "metric_view", None, None, ("defined", "uncertified_metric_view")),
    (asset(MV, cert="deprecated"), "metric_view", None, None, ("inferred", "deprecated_asset")),
    (asset(MV, cert="unknown"), "metric_view", None, None, ("inferred", "certification_unknown")),
    # decision 3: a certified table with no owner's definition of the measure is Inferred, and says so
    (asset(ORDERS, "table", cert="certified"), "table_sql", table_sem("net"), "net",
     ("inferred", "no_owner_definition")),
    (asset(ORDERS, "table", cert="certified"), "table_sql", table_sem("net", owner=["net"]), "net",
     ("defined", "owner_definition")),
    (asset(ORDERS, "table", cert="deprecated"), "table_sql", table_sem("net", owner=["net"]), "net",
     ("inferred", "deprecated_asset")),
    (asset(ORDERS, "table", cert="none"), "agent_handoff", None, None, ("routing", "handoff")),
])
def test_w6_forecast_reason_says_why_the_strength_is_what_it_is(asset_, route, sem, measure, want):
    assert pl._forecast(asset_, route, (), sem, measure) == want


def test_w6_a_cross_asset_cell_is_never_forecast_as_one_asset():
    # scope 1.26: a cross cell forecasts by the weakest-part rule and its join (plan._cross_forecast), never the blanket
    # no_owner_definition this function used to give it
    with pytest.raises(ValueError):
        pl._forecast(asset(ORDERS, "table", cert="certified"), "cross_asset", (), table_sem("net", owner=["net"]), "net")


@pytest.mark.parametrize("route", ["out_of_scope", "ambiguous"])
def test_w6_a_draft_cell_has_no_reason_the_contract_names(route):
    assert pl._forecast(asset(MV), route, (), None, None) == ("draft", None)


@pytest.mark.parametrize("cert", ["certified", "none"])
def test_w6_certification_alone_never_raises_a_table_cell(cert):
    """Decision 3: the certification in Unity Catalog never raises a level; only an owner's definition does."""
    assert pl._forecast(asset(ORDERS, "table", cert=cert), "table_sql", (), table_sem("net"), "net") \
        == ("inferred", "no_owner_definition")


def test_w6_a_curated_statement_of_an_owner_is_defined_with_its_own_reason():
    assert pl._forecast(asset(ORDERS, "table", cert="certified"), "table_sql", (ORDERS,), table_sem("net"), "net") \
        == ("defined", "owner_definition")


def test_w6_strength_is_the_first_part_of_the_one_derivation():
    """``_strength`` is ``_forecast``'s strength, so the two can't drift apart."""
    cases = [
        (asset(MV), "metric_view", (), None, None),
        (asset(MV, cert="none"), "metric_view", (), None, None),
        (asset(ORDERS, "table"), "table_sql", (), table_sem("net", owner=["net"]), "net"),
        (asset(ORDERS, "table"), "table_sql", (ORDERS,), table_sem("net"), "net"),
    ]
    for args in cases:
        assert pl._strength(*args) == pl._forecast(*args)[0]


def test_w6_every_planned_cell_carries_a_reason_that_matches_its_strength():
    cells = P.default().plan["cells"]
    assert cells
    reason_of = {
        "certified": {"certified_metric_view"},
        "defined": {"uncertified_metric_view", "owner_definition"},
        "inferred": {"no_owner_definition", "certification_unknown", "deprecated_asset"},
        "routing": {"handoff"},
        "draft": set(),
    }
    for c in cells:
        assert c["forecast_reason"] in reason_of[c["forecast_strength"]] | {None}
        if c["forecast_strength"] in ("draft",):
            assert c["forecast_reason"] is None
        else:
            assert c["forecast_reason"] in sc.FORECAST_REASONS
    assert {c["forecast_reason"] for c in cells} - {None}  # the default plan's cells name a reason
