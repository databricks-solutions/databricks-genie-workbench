"""(the pre-walk review's 1.8, 1.9, 1.13; api 1.149): Mark applied keeps the run the fix was proposed from
unless the person chooses another, refuses a benchmark fix on the server, and a retest's going-check and its runs row
are one claim. The rig is test_wi_ux2_19_api's (fake warehouse, fake jobs). Synthetic data only."""

from __future__ import annotations

from backend.services import genie_one_eval_fixes as fixes
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_m2_fixtures import insert_recommendation
from backend.tests.test_wi_ux2_19_api import (  # noqa: F401 - fx, ux and g1e are fixtures
    R1, R2, R3, applications, day, fix, fx, g1e, guard_run, nothing_started, run_row, target_run, ux,
)


def test_m24i_mark_applied_again_keeps_the_run_the_fix_was_proposed_from(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    assert fx.post(f"/recommendations/{rec}/applied").json()["applied"]["before_run_id"] == R1
    target_run(fx.warehouse, R2, finished=day(2))  # a newer run of the set lands
    assert fx.post(f"/recommendations/{rec}/applied").json()["applied"]["before_run_id"] == R1


def test_m24i_the_person_may_choose_another_finished_run_of_the_set(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    target_run(fx.warehouse, R2, finished=day(2))
    rec = fix(fx.warehouse, R1)
    response = fx.post(f"/recommendations/{rec}/applied", json={"before_run_id": R2})
    assert response.status_code == 200, response.text
    assert response.json()["applied"]["before_run_id"] == R2


def test_m24i_a_chosen_run_of_another_set_or_still_going_is_422_and_writes_nothing(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    guard_run(fx.warehouse, R2, finished=day(2))
    target_run(fx.warehouse, R3, status="running")
    rec = fix(fx.warehouse, R1)
    for bad in (R2, R3, "0" * 32):
        assert fx.post(f"/recommendations/{rec}/applied", json={"before_run_id": bad}).status_code == 422, bad
    assert applications(fx) == []


def test_m24i_a_benchmark_fix_is_refused_on_the_server_and_nothing_is_written(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = insert_recommendation(fx.warehouse, R1, lever="benchmark_fix", action="fix_reference", target_ref="question:q1",
                                category="key_wrong", owner_role="question_set_author", owner_ref="author",
                                question_ids=["q1"])
    response = fx.post(f"/recommendations/{rec}/applied")
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == fixes.BENCHMARK_FIX_NOT_MARKED
    assert applications(fx) == []

    # An unknown action must stop even earlier, when reading the proposal.
    rec = insert_recommendation(fx.warehouse, R1, lever="benchmark_fix", action="retire_item", target_ref="item:q1",
                                category="key_wrong", owner_role="question_set_author", owner_ref="author",
                                question_ids=["q1"])
    assert fx.post(f"/recommendations/{rec}/applied").status_code == 502
    assert applications(fx) == []


def test_m24i_a_retest_that_loses_the_identity_claim_starts_no_job(fx, monkeypatch):
    """Two retests start together: both pass the read-only going check, then a run of the identity lands before this
    one's row; the row's claim refuses it in the same statement, so no second job starts."""
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    fx.post(f"/recommendations/{rec}/applied")
    real_going = store.runs_going

    def going_then_a_rival_lands(settings, identity):
        seen = real_going(settings, identity)
        run_row(fx.warehouse, R3, status="queued", identity=identity)  # the rival's row, written after our check
        return seen

    monkeypatch.setattr(store, "runs_going", going_then_a_rival_lands)
    runs = len(fx.warehouse.rows("runs")) + 1  # the rival's row
    response = fx.post(f"/recommendations/{rec}/retest")
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == fixes.RUN_GOING
    assert nothing_started(fx, runs)
