"""The pilot never expands the requested size, even if a saved plan changes."""

import pytest
from genie_one_eval.jobs import execution_limits
from genie_one_eval.jobs import generate_entry as gen
from genie_one_eval.scorers import ai

from . import test_wi_m3g_10_entry as cases
from .test_wi_m3g_10_entry import mlf  # noqa: F401


@pytest.fixture(autouse=True)
def restricted(monkeypatch):
    monkeypatch.setattr(execution_limits, "single_attempt", lambda: True)
    # Isolate the plan gate from the separate MLflow compatibility gate.
    monkeypatch.setattr(gen, "require_judge_support", lambda: None)
    monkeypatch.setattr(ai, "require_judge_support", lambda: None)


def fresh(n):
    plan, estimate = cases._plan((1,) * n)
    cells = [c.model_copy(update={"seeds": [], "route_type": "table_sql", "shape": "comparison"})
             for c in plan.cells]
    return plan.model_copy(update={"source": "edited", "cells": cells}), estimate


@pytest.mark.parametrize("n", [2, 3])
def test_exact_saved_plan_reaches_routing(mlf, n):  # noqa: F811
    plan, estimate = fresh(n)
    _, store = cases._store(plan_json=plan.model_dump_json())
    phases = cases.FakePhases(store, plan=(plan, estimate))
    cases._main(store, phases)
    assert "route" in phases.calls


@pytest.mark.parametrize("fault", ["small", "large", "count", "duplicate", "brief", "rubric", "agent",
                                   "missing", "changed", "registered", "unpriced_count", "resumed", "assigned"])
def test_refusal_precedes_any_route_or_inference(mlf, fault):  # noqa: F811
    plan, estimate = fresh({"small": 1, "large": 4}.get(fault, 2))
    if fault == "count":
        plan.cells[0] = plan.cells[0].model_copy(update={"target_count": 2})
    if fault == "duplicate":
        plan.cells[0] = plan.cells[1]
    if fault == "brief":
        plan = plan.model_copy(update={"brief": "synthetic"})
    if fault == "rubric":
        plan.rubric_items.append("synthetic")
    if fault == "agent":
        plan = plan.model_copy(update={"cells": [c.model_copy(update={"route_type": "agent_handoff"}) for c in plan.cells]})
    if fault == "registered":
        estimate = estimate.model_copy(update={"personas": 1})
    if fault == "unpriced_count":
        estimate = estimate.model_copy(update={"questions": 1})
    record = plan.model_dump_json()
    if fault == "changed":
        plan = plan.model_copy(update={"cells": list(reversed(plan.cells))})
    _, store = cases._store(plan_json=None if fault == "missing" else record,
                            status="running" if fault == "resumed" else "queued",
                            benchmark_version=1 if fault == "assigned" else None)
    phases = cases.FakePhases(store, plan=(plan, estimate))
    assert cases._main(store, phases) == 1
    assert not set(phases.calls) & {"route", "phrase", "qualify"}
