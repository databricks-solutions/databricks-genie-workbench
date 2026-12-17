"""(the pre-walk review's 1.1; api 1.144 planRetest): the retest dialog reads the retest's plan from the
server, the run it compares with and the must-never-break run it asks again, never from the capped runs list. The plan
takes the same checks as a start and writes nothing. The rig is test_wi_ux2_19_api's. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_ux2_19_api import (  # noqa: F401 - fx, ux and g1e are fixtures
    R1, R2, _applied, day, fix, fx, g1e, guard_run, nothing_started, target_run, ux,
)

URL = "/recommendations/retest/plan"


def test_m24d_the_plan_names_the_before_run_the_guard_run_and_the_questions_and_starts_nothing(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    guard_run(fx.warehouse, R2, finished=day(2))
    rec = fix(fx.warehouse, R1, question_ids=("q2", "q1"))
    _applied(fx, rec)
    runs = len(fx.warehouse.rows("runs"))

    response = fx.post(URL, json={"recommendation_ids": [rec, rec]})

    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RetestPlanView", response.json())
    # The before run's one failing question the fix doesn't target is the control; two decisive fix
    # questions, under MIN_READ, so the retest can't verify the fix. W68 (api 1.188): it can still show No effect, and
    # Worse through a break of the must-never-break run it asks again.
    assert response.json() == {"recommendation_ids": [rec], "question_ids": ["q1", "q2"], "before_run_id": R1,
                               "must_never_break_run_id": R2, "control": {"count": 1}, "held_out": {"count": 0},
                               "decisive": {"fix": 2, "control": 1}, "can_verdict": False,
                               "verdict_reason": "fix_below_min_read", "reachable": ["no_effect", "regressed"]}
    assert nothing_started(fx, runs) and fx.ws.run_now_calls == []


def test_m24d_a_set_with_no_must_never_break_run_plans_none(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    assert fx.post(URL, json={"recommendation_ids": [rec]}).json()["must_never_break_run_id"] is None


def test_m24d_the_plan_refuses_as_a_start_does(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    response = fx.post(URL, json={"recommendation_ids": [rec]})  # never marked applied
    assert response.status_code == 409, response.text
    assert "isn't marked applied" in response.json()["detail"]
    assert fx.post(URL, json={"recommendation_ids": ["c" * 64]}).status_code == 404
