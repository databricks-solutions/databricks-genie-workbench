"""'s plan half (1.7i part 2; api 1.43, package/scope.yaml 1.10): a plan save may send imported sets.

The save stores them as sent and returns them, a save without them stores a plan without the field, and sets off
the shape are 422 with no row written, so the Plan step's picks save instead of failing on an unknown field.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import g1e  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401

TARGET = {"kind": "target", "file": "q4-finance.yaml", "ref": "/Volumes/c/s/question_sets/q4-finance.yaml",
          "version": "b" * 64, "question_count": 12}
SETS = {"target": TARGET, "must_never_break": None}


def _body(rig, **extra) -> dict:  # noqa: F811
    rig.resolved()
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    return {"source": "edited", "brief": None, "cells": plan["cells"], "rubric_items": plan["rubric_items"], **extra}


def _stored_plan(rig) -> dict:  # noqa: F811
    return json.loads(rig.scope_rows()[-1]["plan_json"])


def test_wi_ux2_13_a_plan_save_with_imported_sets_stores_and_returns_them(rig):  # noqa: F811
    response = rig.put(f"/scopes/{SCOPE}/plan", json=_body(rig, imported_sets=SETS))
    assert response.status_code == 200, response.text
    assert response.json()["imported_sets"] == SETS
    assert _stored_plan(rig)["imported_sets"] == SETS
    assert rig.get(f"/scopes/{SCOPE}/plan").json()["imported_sets"] == SETS


def test_wi_ux2_13_a_plan_save_without_imported_sets_stores_a_plan_without_the_field(rig):  # noqa: F811
    response = rig.put(f"/scopes/{SCOPE}/plan", json=_body(rig))
    assert response.status_code == 200, response.text
    assert "imported_sets" not in response.json()
    assert "imported_sets" not in _stored_plan(rig)


def test_wi_ux2_13_a_plan_save_with_a_set_under_the_other_kind_is_422_and_writes_nothing(rig):  # noqa: F811
    body = _body(rig, imported_sets={"target": None, "must_never_break": TARGET})
    before = len(rig.scope_rows())
    response = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert response.status_code == 422
    assert len(rig.scope_rows()) == before
