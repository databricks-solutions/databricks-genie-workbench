"""AC-WI-M3G-34.9 (package/benchmark.yaml 1.36): a key routed through a Genie Agent's or a
dashboard's curated statement is levelled by its source's standing, computed by levels.route_level alone.

Domain standing (the source is in the scope's domain) is Defined. A source found only from a table, and not certified,
is Defined only when a second independent source confirms the same definition with no conflict, otherwise Inferred.
A certified source is Defined (no certification signal is readable for an agent or dashboard today; the spike).
"""

import pytest

from genie_one_eval.generate import levels as lv


@pytest.mark.parametrize("standing, confirmed, certified, level", [
    ("domain", False, False, "defined"),
    ("domain", True, False, "defined"),
    ("found_from_table", False, False, "inferred"),
    ("found_from_table", True, False, "defined"),
    ("found_from_table", False, True, "defined"),
])
def test_wi_m3g_34_9_a_source_levels_by_its_standing_and_confirmation(standing, confirmed, certified, level):
    assert lv.route_level("curated_sql", "none", standing=standing, confirmed=confirmed,
                          source_certified=certified) == level


def test_wi_m3g_34_9_a_found_from_table_source_is_never_certified_whatever_it_confirms():
    # Certified is a metric view's MEASURE() or a proven curated statement over a certified view, never an agent's source.
    for confirmed in (False, True):
        assert lv.route_level("curated_sql", "certified", standing="found_from_table", confirmed=confirmed) != "certified"


def test_wi_m3g_34_9_an_unknown_standing_is_refused_naming_it():
    with pytest.raises(ValueError, match="standing"):
        lv.route_level("curated_sql", "none", standing="guessed")


def test_wi_m3g_34_9_a_standing_applies_to_a_curated_statement_only():
    with pytest.raises(ValueError):
        lv.route_level("metric_view", "none", standing="domain")
    with pytest.raises(ValueError):
        lv.route_level("table_sql", "none", standing="found_from_table", confirmed=True)


def test_wi_m3g_34_9_no_standing_keeps_the_owners_level_unchanged():
    # Only a curated statement from an agent or dashboard carries a standing; every other key is levelled as before.
    assert lv.route_level("curated_sql", "none") == "defined"
    assert lv.route_level("curated_sql", "certified", proven=True) == "certified"
    assert lv.route_level("metric_view", "none") == "defined"


def test_wi_m3g_34_9_a_conflict_is_never_confirmation():
    # The generator passes confirmed only when a second source agrees with no conflict (F-140's more_sources);
    # a conflicting second source is not a confirmation, so the level stays Inferred.
    assert lv.source_level("found_from_table", confirmed=False) == "inferred"


def _resolution():
    # a synthetic resolution: one domain table, one agent found from it, one agent reached by a domain tag, one agent
    # reached both ways (the domain wins), one explicit agent (no standing recorded)
    def asset(ref, kind, via):
        return {"ref": ref, "kind": kind, "status": "ok", "included_because": via}
    return {"assets": [
        asset("main.fin.sales", "table", [{"via": "domain", "ref": "finance"}]),
        asset("agent-found", "genie_agent", [{"via": "found_from_table", "ref": "main.fin.sales"}]),
        asset("agent-domain", "genie_agent", [{"via": "domain", "ref": "finance"}]),
        asset("agent-both", "genie_agent", [{"via": "found_from_table", "ref": "main.fin.sales"},
                                             {"via": "domain", "ref": "finance"}]),
        asset("agent-explicit", "genie_agent", [{"via": "explicit", "ref": "agent-explicit"}]),
    ]}


def test_wi_m3g_34_9_the_generator_records_each_agents_standing_from_the_resolution():
    from genie_one_eval.generate import levels as rt

    # D7 ("same rule as found"): a directly named agent has a standing too: explicit
    assert rt.source_standings(_resolution()) == {
        "agent-found": "found_from_table", "agent-domain": "domain", "agent-both": "domain",
        "agent-explicit": "explicit"}


def test_wi_m3g_34_9_a_curated_key_is_levelled_by_its_owners_recorded_standing():
    from genie_one_eval.generate import levels as rt

    standings = {"agent-found": "found_from_table", "agent-domain": "domain", "agent-explicit": "explicit"}
    assert rt.curated_level("none", "agent-found", standings) == "inferred"
    assert rt.curated_level("none", "agent-domain", standings) == "defined"
    # D7 (restated 2026-12-02, was "keeps the owner's level"): a directly named agent is Inferred unless confirmed
    assert rt.curated_level("none", "agent-explicit", standings) == "inferred"
    assert rt.curated_level("none", "agent-explicit", standings, confirmed=True) == "defined"


def test_wi_m3g_34_12_a_directly_named_agent_is_defined_only_when_confirmed_never_by_being_picked():
    # One rule for every agent or dashboard; picking it by hand doesn't
    # raise its standing
    from genie_one_eval.generate import levels as rt

    standings = rt.source_standings(_resolution())
    assert rt.curated_level("none", "agent-explicit", standings) == "inferred"
    assert rt.curated_level("none", "agent-explicit", standings, confirmed=True) == "defined"


def test_wi_m3g_34_12_a_directly_named_dashboard_has_the_same_standing_as_its_agent_would():
    from genie_one_eval.generate import levels as rt

    res = _resolution()
    res["assets"].append({"ref": "main.fin.sales", "kind": "table", "status": "ok",
                          "included_because": [{"via": "dashboard", "ref": "dash-explicit"}]})
    standings = rt.source_standings(res)
    assert standings["dash-explicit"] == "explicit"
    assert rt.curated_level("none", "dash-explicit", standings) == "inferred"


STANDINGS = {"agent-found": "found_from_table"}


def test_wi_m3g_34_10_a_found_from_table_source_confirmed_by_a_second_source_is_defined():
    # AC-WI-M3G-34.10 (the charter's item 2): a second independent source confirms the definition with no conflict
    assert lv.curated_level("none", "agent-found", STANDINGS, confirmed=True) == "defined"
    assert lv.curated_level("none", "agent-found", STANDINGS, confirmed=False) == "inferred"


def test_wi_m3g_34_10_a_measure_is_confirmed_only_by_a_second_source_with_no_conflict():
    from types import SimpleNamespace as NS

    agreed = NS(measures=[NS(name="revenue", more_sources=[NS()])], conflicts=[])
    assert lv.measure_confirmed(agreed, "revenue") is True
    assert lv.measure_confirmed(agreed, "orders") is False  # another measure's confirmation is not this one's
    alone = NS(measures=[NS(name="revenue", more_sources=[])], conflicts=[])
    assert lv.measure_confirmed(alone, "revenue") is False
    conflicted = NS(measures=[NS(name="revenue", more_sources=[NS()])], conflicts=[NS(name="revenue")])
    assert lv.measure_confirmed(conflicted, "revenue") is False  # a conflict stays shown and never confirms
    assert lv.measure_confirmed(None, "revenue") is False


def _production_chain(confirmed: bool):
    """resolve (the engine's real resolver, on fakes) -> the saved plan's forecast (forecast_cells, the production entry
    that reads the resolution and the semantics) -> the generate route (route_cell, with the standings and the merged
    records generate passes). A found-from-table agent owns the one curated statement over the table."""
    from dataclasses import replace
    from types import SimpleNamespace as NS

    from genie_one_eval.generate import levels as lv
    from genie_one_eval.generate import plan as pl
    from genie_one_eval.generate import route as rt
    from genie_one_eval.generate import scope as sc
    from genie_one_eval.generate.curated_sql import CuratedRead
    from genie_one_eval.generate.scope import AgentRead

    from . import test_wi_m3g_05_route as r5
    from .test_wi_m3g_22_reverse_reach import Sp

    cell, stmt = r5.cell("trusted"), r5.curated()
    owner = stmt.ref.split("/", 1)[0]

    class User:
        def agent(self, agent_id, *, statements=True):
            return AgentRead(assets=(("table", cell.asset_ref),), curated=CuratedRead((stmt,), ()))

        def dashboard(self, dashboard_id):
            raise PermissionError(dashboard_id)

    definition = {"schema_version": 1, "scope_id": "scope-s8", "version": 1, "name": "S8", "domains": [],
                  "assets": [{"kind": "table", "ref": cell.asset_ref}], "excludes": [], "asset_cap": 10}
    from datetime import datetime, timezone

    resolved = sc.resolve(definition, Sp([]), User(), now=datetime(2026, 12, 1, tzinfo=timezone.utc),
                          candidates={"genie_agent": [owner]})
    resolution = resolved.resolution
    tables = {cell.asset_ref: NS(measures=[NS(name=cell.measure, more_sources=[NS()] if confirmed else [])],
                                 conflicts=[])}
    sems = r5.semantics()
    # the planner's semantics carry the same confirmation the merged record gives (as_asset_semantics sets it in production)
    plan_sems = [replace(s, confirmed=(cell.measure,)) if confirmed and s.asset_ref == cell.asset_ref else s
                 for s in (list(sems.values()) if isinstance(sems, dict) else list(sems))]
    # the planned cell whole (benchmark 1.71: which statement keys a cell reads its grouping, filters and grain)
    plan_out = pl.forecast_cells({"cells": [{"asset_ref": cell.asset_ref, "route_type": "table_sql",
                                             "measure": cell.measure, "group_by": list(cell.group_by),
                                             "filters": [], "time_grain": cell.time_grain}]}, resolution, plan_sems)
    route_out = rt.route_cell(cell, semantics=sems, curated=[stmt], execute=r5.Executor(), writers=r5.writers(),
                              run_as="app_sp", as_of=None, timezone=r5.TZ, certification="none",
                              standings=lv.source_standings(resolution), tables=tables)
    return plan_out["cells"][0]["forecast_strength"], route_out.key_strength


@pytest.mark.parametrize("confirmed, level", [(False, "inferred"), (True, "defined")])
def test_wi_m3g_34_11_the_production_plan_and_route_key_a_found_agents_statement_the_same_way(confirmed, level):
    # AC-WI-M3G-34.10/34.11 (the lead's gap 2): the plan's forecast and the route's level are one rule with the production
    # inputs (the standing from the resolution, the confirmation from the merged records, the owner's statement)
    plan_level, route_level = _production_chain(confirmed)
    assert plan_level == route_level == level


def test_wi_m3g_34_9_a_route_keys_a_found_from_table_agents_curated_statement_by_its_standing():
    # the route, through route_cell: an owner's statement over a table, found from that table, is Inferred; in the domain,
    # Defined (the same levels.curated_level the planner calls)
    from genie_one_eval.generate import route as rt
    from . import test_wi_m3g_05_route as r5

    owner = r5.curated().ref.split("/", 1)[0]

    def keyed(standing):
        return rt.route_cell(r5.cell("trusted"), semantics=r5.semantics(), curated=[r5.curated()],
                             execute=r5.Executor(), writers=r5.writers(), run_as="app_sp", as_of=None,
                             timezone=r5.TZ, certification="none", standings={owner: standing}).key_strength

    assert keyed("found_from_table") == "inferred"
    assert keyed("domain") == "defined"


def test_wi_m3g_34_10_the_plan_forecasts_a_curated_key_by_the_same_level_as_the_route():
    # one source of truth: the planner's forecast and the route's level are the same function, with the
    # same standing and the same confirmation, so they cannot disagree
    from genie_one_eval.generate import plan as pl

    asset = {"ref": "main.fin.sales", "kind": "table", "certification": {"status": "none"}}
    forecast = pl._forecast(asset, "table_sql", {"main.fin.sales"}, None, "revenue",
                            curated_owner="agent-found", standings=STANDINGS, confirmed=True)
    assert forecast == ("defined", "owner_definition")
    assert forecast[0] == lv.curated_level("none", "agent-found", STANDINGS, confirmed=True)
    unconfirmed = pl._forecast(asset, "table_sql", {"main.fin.sales"}, None, "revenue",
                               curated_owner="agent-found", standings=STANDINGS, confirmed=False)
    assert unconfirmed == ("inferred", "owner_definition")
