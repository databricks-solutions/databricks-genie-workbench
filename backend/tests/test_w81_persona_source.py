"""W81 (scope.yaml 1.49): the scope's persona IDs come from the personas table's rows, and a new persona marks a saved
plan needs_recheck (the existing stored flag). A known persona_id marks nothing: the planner reads only the IDs."""

from __future__ import annotations

import json
from types import SimpleNamespace as NS

from backend.services import genie_one_eval_scopes as scopes

SETTINGS = NS(catalog="main", schema="genie_one_eval", table=lambda name: f"main.genie_one_eval.{name}")


def test_w81_registered_personas_of_reads_the_personas_rows(monkeypatch):
    seen = []

    def rows_or_empty(settings, sql, params):
        seen.append((sql, params))
        return [{"persona_id": "ops-lead"}, {"persona_id": "finance-analyst"}]

    monkeypatch.setattr(scopes.store, "_rows_or_empty", rows_or_empty)
    assert scopes.registered_personas_of(SETTINGS, "finance-revenue") == ("finance-analyst", "ops-lead")
    assert "main.genie_one_eval.personas" in seen[0][0] and seen[0][1] == {"scope_id": "finance-revenue"}


def test_w81_a_new_persona_marks_the_saved_plan_needs_recheck(monkeypatch):
    plan = {"scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2, "source": "default", "cells": []}
    updates = []
    monkeypatch.setattr(scopes, "_rows", lambda settings, where, params: [
        {"version": 3, "plan_json": json.dumps(plan)}])
    monkeypatch.setattr(scopes, "_update_in_place", lambda settings, scope_id, version, columns: updates.append(
        (scope_id, version, columns)))
    scopes.mark_plan_recheck(SETTINGS, "finance-revenue")
    assert updates == [("finance-revenue", 3, {"plan_json": {**plan, "needs_recheck": True}})]


def test_w81_no_saved_plan_or_one_already_marked_is_left_alone(monkeypatch):
    updates = []
    monkeypatch.setattr(scopes, "_update_in_place", lambda *a: updates.append(a))
    monkeypatch.setattr(scopes, "_rows", lambda settings, where, params: [{"version": 3, "plan_json": None}])
    scopes.mark_plan_recheck(SETTINGS, "finance-revenue")
    monkeypatch.setattr(scopes, "_rows", lambda settings, where, params: [
        {"version": 3, "plan_json": json.dumps({"needs_recheck": True})}])
    scopes.mark_plan_recheck(SETTINGS, "finance-revenue")
    assert updates == []
