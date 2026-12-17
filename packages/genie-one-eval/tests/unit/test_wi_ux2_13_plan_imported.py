"""AC-WI-UX2-13.5's plan half (1.7i part 2; package/scope.yaml 1.10, benchmark 1.17 §10): imported sets on the plan.

A plan may name, beside its cells, at most one imported question set per kind, picked on the Plan step. Generate
copies them, as stored, into the version's ``GenerateSummary.imported_sets``. A plan saved without them is read and
stored as before, and its version has none.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from genie_one_eval.contracts import scope as sc
from genie_one_eval.contracts.benchmark import GenerateSummary

from .test_wi_m3g_10_entry import (  # noqa: F401 - mlf is a fixture
    FakePhases,
    _main,
    _plan,
    _row,
    _store,
    mlf,
)

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "scope.yaml"
needs_contracts = pytest.mark.skipif(not CONTRACT.exists(), reason="the contracts aren't in this tree")

TARGET = {"kind": "target", "file": "q4-finance.yaml", "ref": "/Volumes/c/s/question_sets/q4-finance.yaml",
          "version": "b" * 64, "question_count": 12}
MNB = {"kind": "must_never_break", "file": "mnb-finance.yaml", "ref": "/Volumes/c/s/question_sets/mnb-finance.yaml",
       "version": "a" * 64, "question_count": 10}
SETS = {"target": TARGET, "must_never_break": None}


def _plan_doc(**extra) -> dict:
    plan, _ = _plan()
    return {**plan.model_dump(mode="json"), **extra}


def test_wi_ux2_13_a_plan_saved_without_imported_sets_reads_as_none_and_is_stored_as_before():
    doc = _plan_doc()
    doc.pop("imported_sets", None)
    plan = sc.parse_plan(doc)
    assert plan.imported_sets is None
    assert plan.model_dump(mode="json") == doc


@pytest.mark.parametrize("sets", [SETS, {"target": TARGET, "must_never_break": MNB},
                                  {"target": None, "must_never_break": MNB}])
def test_wi_ux2_13_a_plan_holds_at_most_one_set_per_kind_and_stores_it_as_sent(sets):
    plan = sc.parse_plan(_plan_doc(imported_sets=sets))
    assert plan.model_dump(mode="json")["imported_sets"] == sets


def test_wi_ux2_13_a_plan_whose_imported_sets_are_null_is_stored_as_one_without():
    assert "imported_sets" not in sc.parse_plan(_plan_doc(imported_sets=None)).model_dump(mode="json")


@pytest.mark.parametrize("sets, match", [
    ({"target": MNB, "must_never_break": None}, "target holds a must_never_break set"),
    ({"target": TARGET}, "must_never_break"),
    ({**SETS, "extra": None}, "imported_sets"),
    ({"target": {**TARGET, "question_count": 0}, "must_never_break": None}, "question_count"),
    ([TARGET], "imported_sets"),
])
def test_wi_ux2_13_a_plans_imported_sets_off_the_shape_fail_closed(sets, match):
    with pytest.raises(sc.ScopeError, match=match):
        sc.parse_plan(_plan_doc(imported_sets=sets))


@needs_contracts
def test_wi_ux2_13_scope_yaml_lists_the_plans_imported_sets_as_optional():
    doc = load_yaml(CONTRACT)
    plan = doc["plan"]
    assert "imported_sets" in plan["properties"] and "imported_sets" not in plan["required"]
    assert set(plan["properties"]) == set(sc.Plan.model_fields)


class PlanPhases(FakePhases):
    def __init__(self, store, sets, **kw):
        plan, estimate = _plan()
        if sets is not None:
            plan = sc.parse_plan({**plan.model_dump(mode="json"), "imported_sets": sets})
        super().__init__(store, plan=(plan, estimate), **kw)


def _summary_json(sets) -> dict:
    _, store = _store()
    assert _main(store, PlanPhases(store, sets)) == 0
    return json.loads(_row(store)["summary_json"])


def test_wi_ux2_13_generate_copies_the_plans_imported_sets_into_the_versions_summary(mlf):  # noqa: F811
    summary = _summary_json({"target": TARGET, "must_never_break": MNB})
    assert summary.get("imported_sets") == {"target": TARGET, "must_never_break": MNB}
    parsed = GenerateSummary.model_validate(summary)
    assert parsed.imported_sets.target.question_count == 12
    assert parsed.planned == 5  # counted apart: the sets add to no count (benchmark §10)


def test_wi_ux2_13_a_plan_without_imported_sets_writes_a_summary_without_them(mlf):  # noqa: F811
    assert "imported_sets" not in _summary_json(None)


def test_wi_ux2_13_a_plan_with_neither_set_writes_a_summary_without_them(mlf):  # noqa: F811
    assert "imported_sets" not in _summary_json({"target": None, "must_never_break": None})
