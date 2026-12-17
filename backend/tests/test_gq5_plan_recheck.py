"""GQ-5 D1 (scope 1.46, api 1.191): dev generate 9 ran from a plan the 20 Nov planner built, which
knew one dimension per view, while today's planner plans them all, and qualified 3 of 41. A plan records the planner
that built it; one an older planner built reads needs_recheck with recheck_reason planner_changed, and generate refuses
it until it's saved again. A stored default plan (no person shaped it) is replaced by today's default on read. The
scopes rig; synthetic data only."""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from genie_one_eval.generate import plan as engine_plan


def _stored(rig) -> dict:
    [row] = rig.scope_rows()
    return json.loads(row["plan_json"])


def _body(plan: dict, source: str = "edited") -> dict:
    return {"source": source, "brief": None, "cells": plan["cells"], "rubric_items": plan["rubric_items"]}


@pytest.fixture
def newer_planner(monkeypatch):
    """The planner moves on after a plan is saved: the stored plan is an older planner's."""
    def bump():
        monkeypatch.setattr(engine_plan, "PLANNER_VERSION", engine_plan.PLANNER_VERSION + 1)
    return bump


def test_gq5_a_saved_plan_records_the_planner_that_built_it(rig):
    saved = rig.saved_plan()
    assert saved["planner_version"] == engine_plan.PLANNER_VERSION == _stored(rig)["planner_version"]
    assert "recheck_reason" not in saved and saved.get("needs_recheck", False) is False


def test_gq5_a_plan_an_older_planner_built_reads_planner_changed_and_generate_refuses_it(rig, newer_planner):
    rig.saved_plan()
    newer_planner()

    plan = rig.get(f"/scopes/{SCOPE}/plan")
    assert plan.status_code == 200, plan.text
    validate_against(contract("api/openapi.yaml"), "Plan", plan.json())
    assert (plan.json()["needs_recheck"], plan.json()["recheck_reason"], plan.json()["plan_version"]) == (
        True, "planner_changed", 1)
    scope_plan = rig.get(f"/scopes/{SCOPE}").json()["plan"]
    assert (scope_plan["needs_recheck"], scope_plan["recheck_reason"]) == (True, "planner_changed")
    assert "needs_recheck" not in _stored(rig)  # derived at each read, never stored

    refused = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert refused.status_code == 409, refused.text
    assert refused.json()["code"] == "plan_needs_recheck"
    assert "planner" in refused.json()["detail"]
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_gq5_saving_the_plan_again_is_the_recheck(rig, newer_planner):
    rig.saved_plan()
    newer_planner()
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()

    saved = rig.put(f"/scopes/{SCOPE}/plan", json=_body(plan))

    assert saved.status_code == 200, saved.text
    assert saved.json()["planner_version"] == engine_plan.PLANNER_VERSION
    assert rig.get(f"/scopes/{SCOPE}/plan").json().get("needs_recheck", False) is False
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": saved.json()["plan_version"]}).status_code == 202


def test_gq5_a_stored_default_plan_an_older_planner_built_reads_as_todays_default(rig, newer_planner):
    rig.resolved()
    default = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert rig.put(f"/scopes/{SCOPE}/plan", json=_body(default, source="default")).status_code == 200
    newer_planner()

    plan = rig.get(f"/scopes/{SCOPE}/plan").json()

    assert plan["source"] == "default" and plan["plan_version"] is None  # today's default, not stored
    assert plan["planner_version"] == engine_plan.PLANNER_VERSION
    assert plan.get("needs_recheck", False) is False
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).json()["code"] == "plan_needs_recheck"


def test_w76_the_scope_and_its_plan_agree_on_a_stale_default_plan(rig, newer_planner):
    """A stale default plan read as today's default from GET /plan (unsaved,
    plan_version null), while GET /scopes/{id} still reported the stored plan_version 1; the Plan step, which adopts a
    plan only when the two agree, read "This scope changed since you opened it" on every load. One rule (served_plan)
    decides the plan both reads serve: a stale default is no saved plan, in both."""
    rig.resolved()
    default = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert rig.put(f"/scopes/{SCOPE}/plan", json=_body(default, source="default")).status_code == 200
    newer_planner()

    scope = rig.get(f"/scopes/{SCOPE}").json()
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()

    assert scope["plan"] is None  # no saved plan to adopt: the Plan step takes today's default
    assert plan["plan_version"] is None and plan["source"] == "default"


def test_gq5_a_resolve_that_changed_the_resolution_reads_resolution_changed(rig):
    rig.saved_plan()
    rig.user.spaces = []  # the Genie Agent found from the metric view is gone: the reach changed
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200

    plan = rig.get(f"/scopes/{SCOPE}/plan").json()

    assert (plan["needs_recheck"], plan["recheck_reason"]) == (True, "resolution_changed")
