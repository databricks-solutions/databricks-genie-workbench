""" : the brief "Focus more on work orders and defects;
fewer questions on reliability." ran ~3 minutes in the background and failed brief_invalid.

The app now gives the brief's model the plan the person sees (the saved plan, else the default) by cell_id, so an
ordinary steer is new targets for the current cells (plan_brief@2, scope 1.59). The completer makes one request per
call, and the planner makes at most one repair call, started only while it can still finish inside the budget, so a
brief makes at most two requests of at most TIMEOUT_S each. A refusal carries its rule (api 1.213 BriefFailure.rule), a
fixed code the screen can say in words; never the model's text. Synthetic data only; no model call.
"""

from __future__ import annotations

import json
import time

import httpx
import openai
import pytest
from genie_one_eval.scorers.ai import GenerateCallError

from backend.services import genie_one_eval_brief_proposals as proposals
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, SCOPE, SECRET, rig  # noqa: F401
from backend.tests.test_wi_m3g_19_resolve_and_plan import FakeCompleter, gateway  # noqa: F401

API = "api/openapi.yaml"
PROPOSALS = f"/scopes/{SCOPE}/plan/brief/proposals"
BRIEF = "Focus more on revenue by region; fewer questions on everything else."


@pytest.fixture(autouse=True)
def _fresh():
    proposals.clear()
    yield
    proposals.clear()


def _settled(rig, proposal_id: str) -> dict:  # noqa: F811
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        body = rig.get(f"{PROPOSALS}/{proposal_id}").json()
        if body["status"] != "proposing":
            validate_against(contract(API), "BriefProposal", body)
            return body
        time.sleep(0.02)
    raise AssertionError("the proposal never settled")


def _propose(rig, brief=BRIEF) -> dict:  # noqa: F811
    response = rig.post(PROPOSALS, json={"brief": brief})
    assert response.status_code == 202, response.text
    return _settled(rig, response.json()["proposal_id"])


@pytest.fixture
def steer(gateway, monkeypatch):  # noqa: F811
    """The model, faked from what it is sent: every current cell on MV to 4, the rest to 0, in a code fence."""
    def answer(self, prompt, fields):
        FakeCompleter.prompts.append(fields)
        cells = fields["current_plan"]["cells"]
        targets = {c["cell_id"]: (4 if c["asset_ref"] == MV else 0) for c in cells}
        return "Here is the change:\n```json\n" + json.dumps({"targets": targets, "cells": []}) + "\n```"

    monkeypatch.setattr(FakeCompleter, "__call__", answer)
    return gateway


def test_br2_the_steer_edits_the_plan_the_person_sees(rig, steer):  # noqa: F811
    rig.resolved()
    shown = rig.get(f"/scopes/{SCOPE}/plan").json()
    body = _propose(rig)
    assert body["status"] == "proposed", body["failure"]
    sent = steer.prompts[0]["current_plan"]["cells"]
    assert [c["cell_id"] for c in sent] == [c["cell_id"] for c in shown["cells"]]
    plan = body["plan"]
    assert [c["cell_id"] for c in plan["cells"]] == [c["cell_id"] for c in shown["cells"]]
    assert {c["target_count"] for c in plan["cells"] if c["asset_ref"] == MV} == {4}
    assert {c["target_count"] for c in plan["cells"] if c["asset_ref"] != MV} <= {0}
    assert (plan["source"], plan["brief"], plan["plan_version"]) == ("brief", BRIEF, None)
    assert len(steer.prompts) == 1
    assert steer.built[-1]["attempts"] == 1  # one request per call: the planner's repair is its retry


@pytest.mark.parametrize(("cell", "code", "rule", "asset", "detail"), [
    ({"asset_ref": "main.hr.mv_payroll"}, "asset_outside_scope", "answer_names_outside_asset", "main.hr.mv_payroll",
     "asset_outside_scope: main.hr.mv_payroll"),
    ({"measure": f"{SECRET} backlog"}, "brief_invalid", "measure", None, f"brief_invalid: measure on {MV}"),
    ({"route_type": "cross_asset"}, "brief_invalid", "cross_asset", None, "brief_invalid: cross_asset: the planner proposes it"),
])
def test_br2_a_refused_answer_names_its_rule_after_one_repair(rig, gateway, cell, code, rule, asset, detail):  # noqa: F811
    rig.resolved()
    gateway.answer = json.dumps({"cells": [{"asset_ref": MV, "shape": "aggregation", "route_type": "metric_view",
                                            "measure": "net_revenue", "group_by": [], "filters": [],
                                            "time_grain": None, "target_count": 2, **cell}]})
    body = _propose(rig)
    assert body["status"] == "failed"
    assert body["failure"] == {"code": code, "detail": detail, "asset": asset, "cell_id": None, "rule": rule}
    assert len(gateway.prompts) == 2 and gateway.prompts[1]["problem"]["rule"] == rule
    assert SECRET not in json.dumps(body)


def test_br2_a_failure_that_isnt_a_refusal_has_no_rule(rig, gateway):  # noqa: F811
    rig.resolved()
    error = GenerateCallError("exhausted")
    error.cause = openai.APITimeoutError(request=httpx.Request("POST", "https://gateway.example/chat"))
    gateway.answer = error
    body = _propose(rig)
    assert (body["failure"]["code"], body["failure"]["rule"]) == ("model_timeout", None)
    assert len(gateway.prompts) == 2  # a raising call is tried once more, within the two


def test_br2_no_repair_starts_past_the_budget_and_the_refusal_stands(rig, gateway, monkeypatch):  # noqa: F811
    rig.resolved()
    monkeypatch.setattr(scopes, "BRIEF_BUDGET_S", 0.0)  # any second call would end past it
    gateway.answer = "Sorry, I can't help with that."
    body = _propose(rig)
    assert (body["failure"]["code"], body["failure"]["rule"]) == ("brief_invalid", "answer_not_json")
    assert len(gateway.prompts) == 1


def test_br2_the_api_rules_are_the_engines():
    import typing

    from genie_one_eval.generate.plan import BRIEF_RULES

    from backend.models import BriefRule

    assert typing.get_args(BriefRule) == BRIEF_RULES
    rules = contract(API)["components"]["schemas"]["BriefFailure"]["properties"]["rule"]["oneOf"][0]["enum"]
    assert tuple(rules) == BRIEF_RULES


def test_br2_the_bound_sits_well_inside_the_proposal_deadline():
    from genie_one_eval.scorers.ai import TIMEOUT_S

    # the second call starts only when it can end by BRIEF_BUDGET_S; the reads before the first are the plan read's
    assert scopes.BRIEF_BUDGET_S + TIMEOUT_S <= proposals.DEADLINE_S
    assert scopes.BRIEF_BUDGET_S >= 2 * TIMEOUT_S
