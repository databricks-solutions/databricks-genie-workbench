"""Lane BR2 (the lead's dev re-walk, build 644cfe3f6): on a 20-metric-view scope's Plan step, the brief
"Focus more on work orders and defects; fewer questions on reliability." ran ~3 minutes and failed brief_invalid
("Couldn't turn that brief into a plan.").

The root cause: plan_brief@1 asked the model to write the whole grid from nothing (it never saw the plan the person
sees), and the answer was read as an exact allow-list: one bare JSON object, every cell exactly eight keys, the exact
ref and measure spelling, string filter values. An ordinary steer is a change of weight between the current cells, and
the model's ordinary ways of writing JSON (a code fence, a note beside the cells, a year as a number) were each refused,
with no second try. plan_brief@2 gives the model the current plan's cells by cell_id and asks for new targets, reads
the harmless variants, and makes at most one repair call carrying the rule that failed. The rules that must refuse
still do (an asset outside the scope, a cross cell, a measure the asset doesn't hold), and each names its rule.
Synthetic data only; no model call.
"""

from __future__ import annotations

import copy
import json

import pytest

from genie_one_eval.generate import plan as pl
from genie_one_eval.generate.semantics import AssetSemantics, Field

from . import test_wi_m3g_02_shapes as shapes
from .test_wi_m3g_28_tokens import replies  # noqa: F401 (the fixture)

SCHEMA = "main.plant_ops"
NAMES = ("work_orders", "defects", "reliability", "downtime", "inventory", "spare_parts", "energy", "scrap",
         "throughput", "labor_hours", "safety_incidents", "inspections", "calibrations", "suppliers", "shipments",
         "quality_holds", "changeovers", "maintenance_costs", "asset_health", "line_yield")
REFS = tuple(f"{SCHEMA}.mv_{n}" for n in NAMES)
WORK_ORDERS, DEFECTS, RELIABILITY = REFS[0], REFS[1], REFS[2]
BRIEF = "Focus more on work orders and defects; fewer questions on reliability."
STAMP = {"created_by": "planner@example.com", "created_at": "2026-12-12T10:00:00Z"}
DEFINITION = {"scope_id": "plant-ops", "rubric_items": []}


def _sem(ref: str, name: str) -> AssetSemantics:
    dims = (Field("plant", "string"), Field("line", "string"), Field("event_date", "date"))
    return AssetSemantics(ref, (Field(f"total_{name}", "bigint"), Field(f"avg_{name}_hours", "double")), dims,
                          (dims[2],))


SEMANTICS = [_sem(r, n) for r, n in zip(REFS, NAMES)]
RESOLUTION = {
    "schema_version": 1, "scope_id": "plant-ops", "scope_version": 1, "resolved_at": "2026-12-12T09:00:00Z",
    "assets": [{"ref": r, "kind": "metric_view", "included_because": [{"via": "explicit", "ref": r}],
                "certification": {"status": "none", "source": None}, "has_comment": True, "use_30d": 20 - i,
                "status": "ok", "read_as": "app_sp"} for i, r in enumerate(REFS)],
    "excluded": [], "error": None}


def current():
    return pl.default_plan(DEFINITION, RESOLUTION, SEMANTICS, **STAMP).plan


class Model:
    """The model, faked: each call takes the next answer (the last repeats); an Exception is raised."""

    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def __call__(self, prompt, payload):
        self.calls.append((prompt, copy.deepcopy(payload)))
        answer = self.answers[min(len(self.calls), len(self.answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer if isinstance(answer, str) else json.dumps(answer)


def propose(model, brief=BRIEF, base="current"):
    return pl.plan_from_brief(brief, DEFINITION, RESOLUTION, SEMANTICS, model, **STAMP,
                              current=current() if base == "current" else base)


def _ids(plan, ref):
    return [c["cell_id"] for c in plan["cells"] if c["asset_ref"] == ref]


def _fenced(obj) -> str:
    return "Here is the updated plan:\n```json\n" + json.dumps(obj, indent=2) + "\n```\n"


def steer_answer(plan):
    """The realistic answer to the brief: more on work orders and defects, none on reliability, in a code fence with a
    line of prose, as models write JSON."""
    targets = {cid: 3 for ref in (WORK_ORDERS, DEFECTS) for cid in _ids(plan, ref)}
    targets.update({cid: 0 for cid in _ids(plan, RELIABILITY)})
    return _fenced({"targets": targets, "cells": [], "rubric_items": []})


def full_grid_answer():
    """The other realistic answer: the model rewrites the grid (no targets) the way plan_brief@1 asked, naming a view by
    its last name part, a measure in another case, a year as a number, leaving out an empty filters list, and adding
    its reasons."""
    return {
        "cells": [
            {"asset_ref": "mv_work_orders", "shape": "aggregation", "route_type": "metric_view",
             "measure": "Total_Work_Orders", "group_by": ["plant"], "time_grain": None, "target_count": 6,
             "rationale": "the brief asks for more on work orders"},
            {"asset_ref": DEFECTS, "shape": "comparison", "route_type": "metric_view", "measure": "total_defects",
             "group_by": ["plant"], "filters": [{"dimension": "line", "op": "eq", "values": [3]}],
             "time_grain": None, "target_count": 6, "rationale": "defects on line 3, plant by plant"},
            {"asset_ref": RELIABILITY, "shape": "aggregation", "route_type": "metric_view",
             "measure": "total_reliability", "group_by": ["line"], "filters": [], "time_grain": None,
             "target_count": 1},
        ],
        "rubric_items": [],
        "notes": "Shifted weight from reliability to work orders and defects.",
    }


# ── the realistic answers yield a plan ──────────────────────────────────────────────────────────────────────────────

def test_br2_the_steer_edits_the_current_plans_targets_in_one_call():
    base = current()
    model = Model(steer_answer(base))
    result = propose(model)
    assert len(model.calls) == 1
    prompt, payload = model.calls[0]
    assert prompt is pl.PLAN_BRIEF and prompt.ref == "plan_brief@2"
    # the model is given the plan the person sees, by cell_id, and the scope's own refs
    assert [c["cell_id"] for c in payload["current_plan"]["cells"]] == [c["cell_id"] for c in base["cells"]]
    assert {a["ref"] for a in payload["assets"]} == set(REFS)
    plan = result.plan
    assert shapes.problems(plan, shapes.SCOPE["plan"]) == []
    assert plan["source"] == "brief" and plan["brief"] == BRIEF
    assert [c["cell_id"] for c in plan["cells"]] == [c["cell_id"] for c in base["cells"]]  # the same cells
    count = {c["cell_id"]: c["target_count"] for c in plan["cells"]}
    before = {c["cell_id"]: c["target_count"] for c in base["cells"]}
    assert all(count[cid] == 3 for ref in (WORK_ORDERS, DEFECTS) for cid in _ids(base, ref))
    assert all(count[cid] == 0 for cid in _ids(base, RELIABILITY))
    others = [cid for cid in before if cid not in set(_ids(base, WORK_ORDERS) + _ids(base, DEFECTS)
                                                       + _ids(base, RELIABILITY))]
    assert others and all(count[cid] == before[cid] for cid in others)  # a cell the answer doesn't name keeps its count


def test_br2_a_full_grid_in_the_models_own_spelling_is_read_as_the_plan():
    model = Model(full_grid_answer())
    result = propose(model)
    assert len(model.calls) == 1
    plan = result.plan
    assert shapes.problems(plan, shapes.SCOPE["plan"]) == []
    assert [(c["asset_ref"], c["measure"], c["target_count"]) for c in plan["cells"]] == [
        (WORK_ORDERS, "total_work_orders", 6), (DEFECTS, "total_defects", 6), (RELIABILITY, "total_reliability", 1)]
    assert plan["cells"][0]["filters"] == [] and plan["cells"][1]["filters"][0]["values"] == ["3"]


def test_br2_a_new_cell_beside_the_targets_is_added_and_one_equal_to_a_current_cell_sets_its_count():
    base = current()
    same = next(c for c in base["cells"] if c["asset_ref"] == DEFECTS)
    copy_of_current = {k: same[k] for k in ("asset_ref", "shape", "route_type", "measure", "group_by", "filters",
                                            "time_grain")} | {"target_count": 4}
    new = {"asset_ref": WORK_ORDERS, "shape": "top_n", "route_type": "metric_view", "measure": "avg_work_orders_hours",
           "group_by": ["line"], "filters": [], "time_grain": None, "target_count": 2}
    model = Model({"targets": {}, "cells": [copy_of_current, new]})
    plan = propose(model).plan
    assert len(plan["cells"]) == len(base["cells"]) + 1
    assert {c["cell_id"]: c["target_count"] for c in plan["cells"]}[same["cell_id"]] == 4
    assert plan["cells"][-1]["measure"] == "avg_work_orders_hours"


# ── a refused answer gets one repair call, carrying the rule that failed ────────────────────────────────────────────

def test_br2_one_repair_call_carries_the_rule_and_its_second_answer_is_the_plan():
    base = current()
    bad = {"targets": {}, "cells": [{"asset_ref": WORK_ORDERS, "shape": "aggregation", "route_type": "metric_view",
                                     "measure": "work_order_backlog", "group_by": [], "filters": [],
                                     "time_grain": None, "target_count": 3}]}
    model = Model(bad, steer_answer(base))
    plan = propose(model).plan
    assert len(model.calls) == 2
    repair = model.calls[1][1]
    assert repair["problem"] == {"rule": "measure", "part": f"measure 'work_order_backlog' on {WORK_ORDERS}"}
    assert repair["previous_answer"] == json.dumps(bad)
    assert {c["target_count"] for c in plan["cells"] if c["asset_ref"] == RELIABILITY} == {0}


def test_br2_the_repair_is_the_only_second_call_and_a_failed_repair_keeps_the_first_refusal():
    model = Model("not json", RuntimeError("gateway text"))
    with pytest.raises(pl.PlanRefused) as e:
        propose(model)
    assert len(model.calls) == 2 and (e.value.code, e.value.rule) == ("brief_invalid", "answer_not_json")
    model = Model(RuntimeError("gateway text"))
    with pytest.raises(pl.PlanRefused) as e:
        propose(model)
    assert len(model.calls) == 2 and e.value.code == "brief_call_failed"  # two calls at most, whatever fails


# ── the refused shapes name their rule ──────────────────────────────────────────────────────────────────────────────

def _cell(**change):
    cell = {"asset_ref": WORK_ORDERS, "shape": "aggregation", "route_type": "metric_view",
            "measure": "total_work_orders", "group_by": [], "filters": [], "time_grain": None, "target_count": 2}
    return {"targets": {}, "cells": [{**cell, **change}]}


@pytest.mark.parametrize("answer, code, rule, detail", [
    (_cell(asset_ref="main.hr.mv_payroll"), "asset_outside_scope", "answer_names_outside_asset", "main.hr.mv_payroll"),
    (_cell(asset_ref="Payroll"), "asset_outside_scope", "answer_names_outside_asset", "Payroll"),
    (_cell(route_type="cross_asset"), "brief_invalid", "cross_asset", "cross_asset: the planner proposes it"),
    (_cell(cross={"second": DEFECTS, "shared": "plant"}), "brief_invalid", "cross_asset",
     "cross_asset: the planner proposes it"),
    (_cell(measure="mtbf"), "brief_invalid", "measure", f"measure 'mtbf' on {WORK_ORDERS}"),
    (_cell(group_by=["region"]), "brief_invalid", "group_by", f"group_by on {WORK_ORDERS}"),
    (_cell(filters=[{"dimension": "plant", "op": "like", "values": ["a"]}]), "brief_invalid", "filter",
     f"a filter on {WORK_ORDERS}"),
    (_cell(shape="pie"), "brief_invalid", "shape_or_route_type", "shape or route_type"),
    (_cell(time_grain="fortnight"), "brief_invalid", "time_grain", "time_grain"),
    (_cell(target_count=-1), "brief_invalid", "target_count", "target_count"),
    ({"targets": {"c-0000000000000000": 5}}, "brief_invalid", "unknown_cell", "a target's cell_id"),
    ({"targets": {"x": "many"}}, "brief_invalid", "unknown_cell", "a target's cell_id"),
    ("Sorry, I can't help with that.", "brief_invalid", "answer_not_json", "not one JSON object with cells"),
    ({"plan": []}, "brief_invalid", "answer_shape", "not one JSON object with cells"),
    ({"cells": []}, "brief_invalid", "no_cells", "no cells"),
    ({"cells": [{"asset_ref": WORK_ORDERS}]}, "brief_invalid", "cell_fields", "a cell's fields"),
    ({"targets": {}, "rubric_items": [""]}, "brief_invalid", "rubric_items", "rubric_items"),
])
def test_br2_each_refused_shape_names_its_rule(answer, code, rule, detail):
    model = Model(answer)
    with pytest.raises(pl.PlanRefused) as e:
        propose(model)
    assert (e.value.code, e.value.rule, e.value.detail) == (code, rule, detail)
    assert len(model.calls) == 2  # one repair, then the refusal
    assert model.calls[1][1]["problem"] == {"rule": rule, "part": detail}
    assert rule in pl.BRIEF_RULES


def test_br2_no_questions_left_is_refused_naming_its_rule():
    base = current()
    model = Model({"targets": {c["cell_id"]: 0 for c in base["cells"]}})
    with pytest.raises(pl.PlanRefused) as e:
        propose(model)
    assert (e.value.code, e.value.rule) == ("brief_invalid", "no_questions")


def test_br2_a_brief_naming_an_outside_asset_or_empty_is_refused_before_any_call_naming_its_rule():
    model = Model(steer_answer(current()))
    with pytest.raises(pl.PlanRefused) as e:
        propose(model, brief="More on main.hr.mv_payroll")
    assert (e.value.code, e.value.rule, e.value.detail) == ("asset_outside_scope", "brief_names_outside_asset",
                                                            "main.hr.mv_payroll")
    with pytest.raises(pl.PlanRefused) as e:
        propose(model, brief="  ")
    assert (e.value.code, e.value.rule) == ("brief_invalid", "brief_empty")
    assert model.calls == []


def test_br2_a_completer_bounded_to_one_attempt_sends_one_request(replies):  # noqa: F811
    from genie_one_eval.scorers.ai import GenerateCallError, GenerateCompleter, ModelCalls
    from genie_one_eval.scorers.prompts.registry import fake_registry

    from .test_wi_m3g_28_gateway_tags import _W, RUN

    replies(RuntimeError("transport"), RuntimeError("transport"))
    calls = ModelCalls()
    with pytest.raises(GenerateCallError):
        GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_plan", calls=calls, run_id=RUN,
                          attempts=1)(pl.PLAN_BRIEF, {})
    assert calls.take() == {"generate_plan": 1}  # the brief's repair is its retry, so the route is asked once


def test_br2_the_rules_are_the_contracts():
    assert pl.BRIEF_RULES == tuple(shapes.SCOPE["brief_rules"])
    assert pl.BRIEF_REPAIRS == 1


def test_br2_the_prompt_states_the_output_contract():
    text = pl.PLAN_BRIEF.text
    for part in ('"targets"', "cell_id", "current_plan", "cross_asset", "exactly", "problem"):
        assert part in text, part
    assert pl.PLAN_BRIEF.ref == "plan_brief@2"
