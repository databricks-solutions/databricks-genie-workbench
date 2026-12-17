"""The retest plan says what it asks and whether it can give a verdict, from the engine's planner: the control
(the before run's failing questions the fix doesn't target, not held out, not Inferred), the held-out line (the questions
held out whose before-run cause is the fix's), the decisive counts (keys that aren't Inferred), and the verdict claim
with its reason. Synthetic rows only; the retest API rig."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_retest_plan as retest_plan
from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_ux2_19_api import (  # noqa: F401 - fx, ux and g1e are fixtures
    R1,
    _applied,
    add_score,
    day,
    fix,
    fx,
    g1e,
    target_run,
    ux,
)

URL = "/recommendations/retest/plan"
MIN_READ = 4


def _question(wh, run_id: str, qid: str, key: str | None = None, holdout: bool = False) -> None:
    expectations = {"schema_version": 1, "reference_sql": "SELECT 1"}
    if key is not None:
        expectations["key_strength"] = key
    if holdout:
        expectations["holdout"] = True
    wh.insert("questions", run_id=run_id, question_id=qid, kind="target", question=f"Question {qid}?",
              persona="default", expectations_json=json.dumps(expectations))


def _diagnosis(wh, run_id: str, qid: str, category: str, asset: str) -> None:
    wh.insert("diagnoses", run_id=run_id, question_id=qid, step=2, category=category, owner_role="curator",
              asset_ref=asset, reason="synthetic", confidence="Likely", provisional=0, inconsistent=0,
              secondary_json=None, persona=None)


def _before(wh, keys: dict[str, str | None], failing: set[str], holdouts: dict[str, bool] | None = None) -> None:
    """The before run: its questions with their keys (q9-style holdouts flagged), failing ones scored rows_match fail."""
    target_run(wh, R1, ids=(), finished=day(1))
    for qid, key in keys.items():
        _question(wh, R1, qid, key, holdout=(holdouts or {}).get(qid, False))
        add_score(wh, R1, qid, "fail" if qid in failing else "pass")


def _plan(fx, rec: str):  # noqa: F811
    response = fx.post(URL, json={"recommendation_ids": [rec]})
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RetestPlanView", response.json())
    return response.json()


def test_a_fix_with_decisive_keys_and_a_full_control_can_give_a_verdict(fx):  # noqa: F811
    keys = {"q1": "certified", "q2": "certified", "q3": "certified", "q4": "certified",
            "q5": "defined", "q6": "defined", "q7": "defined", "q8": "defined", "q9": "defined"}
    _before(fx.warehouse, keys, failing={"q1", "q2", "q5", "q6", "q7", "q8", "q9"}, holdouts={"q9": True})
    _diagnosis(fx.warehouse, R1, "q1", "missing_context", "page:p1")
    _diagnosis(fx.warehouse, R1, "q9", "missing_context", "page:p1")
    rec = fix(fx.warehouse, R1, question_ids=("q1", "q2", "q3", "q4"))
    _applied(fx, rec)

    body = _plan(fx, rec)

    assert body["control"] == {"count": 4}  # q5..q8: failing, not targeted, not held out, not Inferred (q9 is held out)
    assert body["held_out"] == {"count": 1}  # q9: held out, its before-run cause is the fix's
    assert body["decisive"] == {"fix": 4, "control": 4}
    assert body["can_verdict"] is True and body["verdict_reason"] is None
    assert body["reachable"] == ["verified", "no_effect", "regressed"]  # W68 (api 1.188)


def test_a_fix_whose_questions_are_all_inferred_cannot_give_a_verdict(fx):  # noqa: F811
    keys = {"q1": "inferred", "q2": "inferred", "q3": "inferred", "q4": "inferred",
            "q5": "defined", "q6": "defined", "q7": "defined", "q8": "defined"}
    _before(fx.warehouse, keys, failing={"q5", "q6", "q7", "q8"})
    rec = fix(fx.warehouse, R1, question_ids=("q1", "q2", "q3", "q4"))
    _applied(fx, rec)

    body = _plan(fx, rec)

    assert body["decisive"] == {"fix": 0, "control": 0}
    assert body["can_verdict"] is False and body["verdict_reason"] == "fix_all_inferred"
    assert body["reachable"] == []  # No counted fix question and no must-never-break run, so no verdict at all


def test_a_control_under_min_read_cannot_give_a_verdict(fx):  # noqa: F811
    keys = {"q1": "certified", "q2": "certified", "q3": "certified", "q4": "certified", "q5": "defined"}
    _before(fx.warehouse, keys, failing={"q5"})  # only one failing question the fix doesn't target
    rec = fix(fx.warehouse, R1, question_ids=("q1", "q2", "q3", "q4"))
    _applied(fx, rec)

    body = _plan(fx, rec)

    assert body["control"] == {"count": 1}
    assert body["decisive"] == {"fix": 4, "control": 1}
    assert body["can_verdict"] is False and body["verdict_reason"] == "control_below_min_read"
    assert body["reachable"] == ["no_effect", "regressed"]  # Four of four regressed is Worse by the sign test


def test_a_fix_under_min_read_cannot_give_a_verdict_whatever_the_control(fx):  # noqa: F811
    keys = {"q1": "certified", "q2": "certified", "q5": "defined", "q6": "defined", "q7": "defined", "q8": "defined"}
    _before(fx.warehouse, keys, failing={"q5", "q6", "q7", "q8"})
    rec = fix(fx.warehouse, R1, question_ids=("q1", "q2"))
    _applied(fx, rec)

    body = _plan(fx, rec)

    assert body["decisive"]["fix"] == 2
    assert body["can_verdict"] is False and body["verdict_reason"] == "fix_below_min_read"
    # W68 (the walk: "can't give a verdict", then "No effect · 0 of 1 changed"): it can't verify, but can show No effect.
    assert body["reachable"] == ["no_effect"]


def test_the_planner_uses_the_engines_min_read():
    from genie_one_eval.verify.verdict import MIN_READ as ENGINE_MIN_READ

    assert ENGINE_MIN_READ == MIN_READ  # the floor the planner's reasons are stated against


@pytest.mark.parametrize("fix_decisive, control_decisive, expected", [
    (4, 4, None), (3, 9, retest_plan.FIX_BELOW_MIN_READ), (0, 4, retest_plan.FIX_ALL_INFERRED),
    (4, 3, retest_plan.CONTROL_BELOW_MIN_READ),
])
def test_the_reason_is_the_first_part_that_fails(fix_decisive, control_decisive, expected):
    reason = retest_plan._reason({"run_id": R1}, fix_decisive, control_decisive, 4 if fix_decisive else 2)
    assert reason == expected


def test_a_missing_before_run_says_so():
    assert retest_plan._reason({}, 4, 4, 4) == retest_plan.NO_BEFORE_RUN
