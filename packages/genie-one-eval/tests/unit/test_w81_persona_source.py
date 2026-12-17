"""W81 (scope.yaml 1.49), restated by L5 (scope 1.52, the human's persona model): a scope's personas are its
personas table's rows, and they never shape the plan. The planner's persona cell is retired: a default plan carries no
persona cell, and the estimate's persona factor counts the base beside the registered personas (asks = questions x
repeats x (1 + personas)), so a persona is asked per question as its asking group, not planned as a cell."""

from __future__ import annotations

from types import SimpleNamespace as NS

from genie_one_eval.generate import plan as pl

SCOPE = "finance-revenue"
MV = "main.demo.mv_revenue"
T0 = "2026-12-10T09:00:00Z"


def _resolution() -> dict:
    return {"scope_id": SCOPE, "scope_version": 3, "error": None,
            "assets": [{"ref": MV, "kind": "metric_view", "status": "ok", "use_30d": 10,
                        "certification": {"status": "certified"}}]}


def _semantics(measures=("net",), counts_all=()) -> NS:
    return NS(asset_ref=MV, kind="metric_view", measures=tuple(NS(name=m) for m in measures),
              dimensions=(NS(name="region"),), time_dimensions=(), sources=(), keys=(),
              counts_all=frozenset(counts_all), confirmed=())


def _definition(personas=()) -> dict:
    return {"scope_id": SCOPE, "version": 3, "personas": list(personas), "rubric_items": [],
            "cost_cap": {"asks": None, "model_calls": None}}


def _persona_cells(plan: dict) -> list[dict]:
    return [c for c in plan["cells"] if c["route_type"] == "persona"]


def test_w81_the_persona_cell_is_retired_so_registered_personas_plan_no_cell():
    # scope 1.52: no persona route type, and the planner takes no personas: they shape no cell
    import inspect

    assert "persona" not in pl.ROUTE_TYPES
    assert "personas" not in inspect.signature(pl.default_plan).parameters
    sem = _semantics()
    plan = pl.default_plan(_definition(), _resolution(), [sem], created_by="demo-user", created_at=T0).plan
    assert _persona_cells(plan) == []


def test_w81_the_estimate_counts_the_base_beside_the_registered_personas():
    # scope 1.52: each question is asked as base and once per persona, so the asks carry 1 + personas
    personas = pl.registered_personas([{"persona_id": "ops-lead"}, {"persona_id": "finance-analyst"}])
    sem = _semantics()
    plan = pl.default_plan(_definition(), _resolution(), [sem], created_by="demo-user", created_at=T0).plan
    est = pl.estimate(plan, _definition(), repeats=2, resolution=_resolution(), semantics=[sem], personas=personas)
    assert est["personas"] == 2
    assert est["asks"] == est["questions"] * 2 * (1 + 2)


def test_w81_the_definitions_personas_list_is_not_read_for_planning():
    sem = _semantics()
    plan = pl.default_plan(_definition(["finance-analyst"]), _resolution(), [sem], created_by="demo-user",
                           created_at=T0).plan
    assert _persona_cells(plan) == []
    est = pl.estimate(plan, _definition(["finance-analyst"]), repeats=2, resolution=_resolution(), semantics=[sem],
                      personas=())
    assert est["personas"] == 0  # no registered personas: the base alone is asked
    assert est["asks"] == est["questions"] * 2 * 1


def test_w82_a_stored_persona_cell_is_stale_under_the_retired_planner():
    # a plan saved under 5 may hold a persona cell; the retired planner reads it as stale
    stored = {"planner_version": 5, "cells": [{"route_type": "persona"}]}
    assert pl.planner_changed(stored) is True
