"""Verify after apply, the API side (api 1.22, uc 1.20), against the fake
warehouse and Jobs API.

Given a fix, then anyone require_eval_access lets in can mark it applied; the
row defaults to its finished source run, falling back to the set's last finished run (api 1.149).

Given an applied fix, then a retest is one run asking the fix's questions from
the before run's pinned dataset and the set's must-never-break questions, as the before run's
identity, with its repeats and history cleared; another run going for the identity is 409.

Given a fix, then its state is proposed until it is marked applied, then the
newest verdict written after its newest application, else retesting while a retest records
it, else applied.

Given a retest request, then a fix with no questions, or one its before run
didn't ask, is refused with 422 before any row or job.
"""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import MEMBER, OTHER, contract, validate_against
from backend.tests._g1e_m2_fixtures import insert_recommendation
from backend.tests.test_wi_ux2_18_api import (  # noqa: F401 - ux and g1e are fixtures
    CALLER,
    R1,
    R2,
    R3,
    R4,
    REF,
    V1,
    V2,
    _observation,
    add_questions,
    add_score,
    day,
    g1e,
    ux,
)

GUARD_REF = f"{REF}__must_never_break"
FOLDER = "/Workspace/Shared/g1e-experiments"
NOW = "2099-01-01T00:00:00+00:00"
# A run that asks as a group records eval_identity 'group' and its group's ID as the principal.
GROUP_CONFIG = {"schema_version": 1, "eval_principal": "fictional-group-id", "eval_principal_name": "fictional-group"}


def run_row(wh, run_id: str, *, ref: str = REF, status: str = "succeeded", finished: str | None = None,
            started: str | None = None, identity: str = "app", version: str = V1, repeats: int = 2,
            config: dict | None = None, scope: str = "finance-revenue") -> None:
    wh.insert("runs", run_id=run_id, scope=scope, question_set_ref=ref, question_set_version=version,
              status=status, phase="publish", triggered_by=CALLER, eval_identity=identity,
              repeats=repeats, config_json=json.dumps(config or {"schema_version": 1}), job_run_id=None,
              started_at=started or finished or day(9), finished_at=finished, cost_json=None, error=None)


def target_run(wh, run_id: str, ids=("q1", "q2", "q3"), **run) -> None:
    """A run of the target set that asked as a group, the only kind a retest compares with (unless a test says so)."""
    run.setdefault("identity", "group")
    run.setdefault("config", GROUP_CONFIG)
    run_row(wh, run_id, **run)
    add_questions(wh, run_id, ids)
    for qid in ids:
        add_score(wh, run_id, qid, "fail")


def guard_run(wh, run_id: str, ids=("g1", "g2"), **run) -> None:
    run_row(wh, run_id, ref=GUARD_REF, **run)
    add_questions(wh, run_id, ids, kind="must_never_break")


def fix(wh, run_id: str = R1, question_ids=("q1", "q2"), target: str = "page:p1") -> str:
    return insert_recommendation(wh, run_id, lever="page", action="update_page", target_ref=target,
                                 category="missing_context", owner_role="curator", owner_ref="team",
                                 question_ids=list(question_ids))


@pytest.fixture
def fx(ux):  # noqa: F811 - shared pytest fixture
    """installed with an experiment folder, so a retest can start."""
    ux.ws.declare_m2()
    ux.ws.job_parameters.append("clear_history")
    ux.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", FOLDER)
    return ux


def applications(rig) -> list[dict]:
    return rig.warehouse.rows("fix_applications")


def retest_rows(rig) -> list[dict]:
    return [r for r in rig.warehouse.rows("runs") if "retest" in json.loads(r["config_json"] or "{}")]


def nothing_started(rig, before_runs: int) -> bool:
    return rig.ws.run_now_calls == [] and len(rig.warehouse.rows("runs")) == before_runs


# ── mark applied ─────────────────────────────────────────────

@pytest.mark.parametrize("status,expected", [("succeeded", R1), ("running", R2)], ids=["source", "fallback"])
def test_wi_ux2_19_applied_names_the_last_finished_run_of_the_set_and_appends(fx, status, expected):
    target_run(fx.warehouse, R1, status=status, finished=day(1) if status == "succeeded" else None)
    # A member needs a complete citation read for each affected question of the source run.
    for qid in ("q1", "q2"):
        for repeat in (1, 2):
            _observation(fx.warehouse, qid, repeat, identity=GROUP_CONFIG["eval_principal"],
                         run_as=GROUP_CONFIG["eval_principal_name"])
    target_run(fx.warehouse, R2, finished=day(2))
    guard_run(fx.warehouse, R3, finished=day(3))  # another kind: never a target fix's before run
    run_row(fx.warehouse, R4, finished=day(4), config={"schema_version": 1, "retest": {"x": 1}})
    add_questions(fx.warehouse, R4, ["q1"])  # a retest: never a before run either
    rec = fix(fx.warehouse, R1)
    fx.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # a member, not only an admin

    first = fx.post(f"/recommendations/{rec}/applied", headers=MEMBER)
    second = fx.post(f"/recommendations/{rec}/applied")

    assert first.status_code == 200, first.text
    body = first.json()
    validate_against(contract("api/openapi.yaml"), "Recommendation", body)
    # Only an unfinished R1 takes the fallback. R3 finished more recently than R2 but is of the other kind.
    assert (body["fix_state"], body["applied"]["before_run_id"], body["verification"]) == ("applied", expected, None)
    assert second.status_code == 200
    assert [(a["recommendation_id"], a["before_run_id"]) for a in applications(fx)] == [(rec, expected)] * 2


def test_wi_ux2_19_applied_with_no_finished_run_before_records_none(fx):
    target_run(fx.warehouse, R1, status="running")
    rec = fix(fx.warehouse, R1)

    response = fx.post(f"/recommendations/{rec}/applied")

    assert response.status_code == 200, response.text
    assert response.json()["applied"]["before_run_id"] is None


def test_wi_ux2_19_applied_unknown_is_404_and_writes_nothing(fx):
    response = fx.post(f"/recommendations/{'c' * 64}/applied")

    assert response.status_code == 404
    assert applications(fx) == []


def test_wi_ux2_19_fixes_waiting_counts_only_fixes_never_applied(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    fix(fx.warehouse, R1, target="page:p2")
    assert fx.get(f"/runs/{R1}").json()["run"]["fixes_waiting"] == {"curator": 2}

    fx.post(f"/recommendations/{rec}/applied")

    assert fx.get(f"/runs/{R1}").json()["run"]["fixes_waiting"] == {"curator": 1}


# ── the retest run ───────────────────────────────────────────

def _applied(rig, rec: str) -> dict:
    response = rig.post(f"/recommendations/{rec}/applied")
    assert response.status_code == 200, response.text
    return response.json()["applied"]


def test_wi_ux2_19_retest_is_one_run_with_the_before_runs_dataset_repeats_and_the_guard(fx):
    target_run(fx.warehouse, R1, finished=day(1), repeats=3)
    guard_run(fx.warehouse, R2, finished=day(2))
    rec = fix(fx.warehouse, R1, question_ids=("q2", "q1"))
    applied = _applied(fx, rec)

    response = fx.post(f"/recommendations/{rec}/retest")

    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "StartRunResponse", response.json())
    [call] = fx.ws.run_now_calls
    params = call["job_parameters"]
    assert (params["question_set_ref"], params["repeats"]) == (REF, "3")
    assert "eval_identity" not in params  # job_params 1.6
    assert (params["experiment_folder"], params["clear_history"]) == (FOLDER, "true")
    [row] = retest_rows(fx)
    assert row["run_id"] == response.json()["run_id"] == params["run_id"]
    assert (row["question_set_ref"], row["repeats"], row["status"]) == (REF, 3, "queued")
    assert json.loads(row["config_json"])["retest"] == {
        "schema_version": 1, "recommendation_ids": [rec], "question_ids": ["q1", "q2"],
        "fixes": [{"recommendation_id": rec, "question_ids": ["q1", "q2"], "before_run_id": R1,
                   "applied_at": applied["applied_at"].replace("Z", "+00:00")}],
        "target_version": V1, "must_never_break_ref": GUARD_REF}


def test_wi_ux2_19_retest_with_no_guard_run_records_none(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)

    response = fx.post(f"/recommendations/{rec}/retest")

    assert response.status_code == 200, response.text
    assert json.loads(retest_rows(fx)[0]["config_json"])["retest"]["must_never_break_ref"] is None


def _refused(rig, url: str, status: int, *, json_body=None) -> dict:
    runs = len(rig.warehouse.rows("runs"))
    response = rig.post(url, json=json_body) if json_body is not None else rig.post(url)
    assert response.status_code == status, response.text
    assert nothing_started(rig, runs)
    return response.json()


def test_wi_ux2_19_retest_refusals_start_nothing(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    assert _refused(fx, f"/recommendations/{'c' * 64}/retest", 404)["detail"] == "Not Found"
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_APPLIED

    _applied(fx, rec)
    run_row(fx.warehouse, R2, status="running", identity="group", config=GROUP_CONFIG)
    fx.warehouse.statements.clear()
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.RUN_GOING
    assert not any(sql.startswith("INSERT INTO") for sql in fx.warehouse.statements)


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_ux2_19_retest_refuses_a_rival_that_arrives_at_the_write(fx, status):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse)
    _applied(fx, rec)
    claim = store.insert_run_claimed

    def claim_after_rival(settings, row, identity):
        # Preflight saw no other run. The conditional insert must protect the same identity on its own.
        run_row(fx.warehouse, R2, status=status, identity="group", config=GROUP_CONFIG)
        return claim(settings, row, identity)

    fx.monkeypatch.setattr(store, "insert_run_claimed", claim_after_rival)
    response = fx.post(f"/recommendations/{rec}/retest")
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == fixes.RUN_GOING
    assert {row["run_id"] for row in fx.warehouse.rows("runs")} == {R1, R2}
    assert nothing_started(fx, 2)


@pytest.mark.parametrize("batch", [False, True])
def test_wi_ux2_19_retest_checks_grants_fresh_and_a_missing_one_is_409(fx, batch):
    """Like POST /runs: the retest probes past GET /config's cache, so a stale page can't
    start a run that fails for a grant it lost."""
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    assert fx.get("/config").json()["can_start"] is True  # fills the cache
    fx.ws.schema_privileges.discard("MODIFY")

    body = (_refused(fx, "/recommendations/retest", 409, json_body={"recommendation_ids": [rec]})
            if batch else _refused(fx, f"/recommendations/{rec}/retest", 409))

    assert "app_sp.engine_schema.read_write" in body.get("missing_grants", []), body
    validate_against(contract("api/openapi.yaml"), "MissingGrantsError", body)
    assert "code" not in body
    assert retest_rows(fx) == []
    fx.ws.schema_privileges.add("MODIFY")
    assert fx.post(f"/recommendations/{rec}/retest").status_code == 200  # the grant was the only refusal


@pytest.mark.parametrize("source", ["retest", "must_never_break"])
def test_wi_ux2_19_retest_of_a_fix_from_a_run_that_isnt_of_a_target_set_says_so(fx, source):
    """Applied or not, no run of target questions compares with it, so the refusal names that,
    never a missing before run or dataset."""
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    if source == "retest":
        _retest_run(fx, R2, fix(fx.warehouse, R1))
        rec = fix(fx.warehouse, R2, question_ids=("q1",))
    else:
        guard_run(fx.warehouse, R2, finished=day(2))
        rec = fix(fx.warehouse, R2, question_ids=("g1",))
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_FROM_TARGET

    _applied(fx, rec)

    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_FROM_TARGET
    batch = {"recommendation_ids": [rec]}
    assert _refused(fx, "/recommendations/retest", 409, json_body=batch)["detail"] == fixes.NOT_FROM_TARGET


def test_wi_ux2_19_retest_of_a_fix_applied_before_any_finished_run_is_409(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, status="running")
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    fx.warehouse.rows("runs")[0]["status"] = "succeeded"

    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NO_BEFORE_RUN


@pytest.mark.parametrize("identity", ["app", "eval_sp"])
def test_wi_ux2_19_retest_needs_a_pinned_dataset_and_the_same_identity(fx, identity):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1), ref="/Volumes/main/genie_one_eval/question_sets/f.yaml")
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_PINNED

    # Only a group run is a before run of a retest now; an app or eval_sp run is refused as another identity.
    target_run(fx.warehouse, R2, finished=day(2), identity=identity,
               config={"schema_version": 1, "eval_principal": "fictional-sp"})
    other = fix(fx.warehouse, R2)
    _applied(fx, other)
    assert _refused(fx, f"/recommendations/{other}/retest", 409)["detail"] == fixes.OTHER_IDENTITY


def test_wi_ux2_19_retest_needs_the_experiment_folder(ux):  # noqa: F811 - shared pytest fixture
    from backend.services import genie_one_eval_fixes as fixes

    target_run(ux.warehouse, R1, finished=day(1))
    rec = fix(ux.warehouse, R1)
    _applied(ux, rec)

    assert _refused(ux, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NO_FOLDER


def test_wi_ux2_19_retest_with_a_guard_run_that_pinned_no_dataset_is_409(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    guard_run(fx.warehouse, R2, finished=day(2), config={"schema_version": 1,
              "dataset_ref": f"{REF}__v{'d' * 8}"})  # a target dataset under a must-never-break run
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)

    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.GUARD_NOT_PINNED


# ── the fix's questions ──────────────────────────────────────

@pytest.mark.parametrize(("question_ids", "detail"), [
    ((), "NO_QUESTIONS"), (("q1", "q9"), "QUESTION_NOT_IN_SET")])
def test_wi_ux2_19_retest_of_a_fix_with_no_or_unasked_questions_is_422(fx, question_ids, detail):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1, question_ids=question_ids)
    if question_ids:
        _applied(fx, rec)
    else:
        assert _refused(fx, f"/recommendations/{rec}/applied", 422)["detail"] == fixes.NO_QUESTIONS
        assert not applications(fx)
        # Even an application saved by an older client cannot start a retest.
        fx.warehouse.insert("fix_applications", recommendation_id=rec, applied_by=CALLER,
                            applied_at=day(2), before_run_id=R1)

    assert _refused(fx, f"/recommendations/{rec}/retest", 422)["detail"] == getattr(fixes, detail)


def test_wi_ux2_19_retest_planner_refuses_an_empty_effect_even_after_application(fx):
    """The API already rejects empty effects while reading the fix. Check the planner independently."""
    from backend.services import genie_one_eval_fixes as fixes
    from backend.services import genie_one_eval_results as results
    from backend.services.genie_one_eval_settings import load_settings

    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse)
    _applied(fx, rec)
    settings = load_settings()
    proposal = results.recommendation_model(store.recommendation(settings, rec), None)
    record, _ = fixes.plan_retest(settings, {rec: proposal}, "group")
    assert record["question_ids"] == ["q1", "q2"]

    proposal.expected_effect["question_ids"] = []
    refusal = None
    try:
        fixes.plan_retest(settings, {rec: proposal}, "group")
    except fixes.FixRefused as exc:
        refusal = exc.status, exc.detail
    assert refusal == (422, fixes.NO_QUESTIONS)
    assert nothing_started(fx, 1)


def test_wi_ux2_19_a_guard_question_named_by_a_fix_is_not_among_the_target_questions(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    guard_run(fx.warehouse, R2, finished=day(2))  # asks g1, as a must-never-break question
    rec = fix(fx.warehouse, R1, question_ids=("q1", "g1"))
    _applied(fx, rec)

    assert _refused(fx, f"/recommendations/{rec}/retest", 422)["detail"] == fixes.QUESTION_NOT_IN_SET


# ── several fixes in one run ─────────────────────────────────

def test_wi_ux2_19_batch_retest_unions_the_questions_and_counts_an_id_once(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    a = fix(fx.warehouse, R1, question_ids=("q1",))
    b = fix(fx.warehouse, R1, question_ids=("q1", "q3"), target="page:p2")
    _applied(fx, a)
    _applied(fx, b)

    response = fx.post("/recommendations/retest", json={"recommendation_ids": [b, a, b]})

    assert response.status_code == 200, response.text
    record = json.loads(retest_rows(fx)[0]["config_json"])["retest"]
    assert record["recommendation_ids"] == sorted([a, b])
    assert record["question_ids"] == ["q1", "q3"]
    assert [f["before_run_id"] for f in record["fixes"]] == [R1, R1]


def test_wi_ux2_19_batch_retest_over_befores_of_other_versions_is_409(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    a = fix(fx.warehouse, R1)
    _applied(fx, a)
    target_run(fx.warehouse, R2, finished=day(2), version=V2)
    b = fix(fx.warehouse, R2, target="page:p2")
    _applied(fx, b)

    body = _refused(fx, "/recommendations/retest", 409, json_body={"recommendation_ids": [a, b]})

    assert body["detail"] == fixes.BEFORES_DIFFER


# ── a retest is no set's run ─────────────────────────────────────────────────

def _retest_run(rig, run_id: str, rec: str, *, status: str = "succeeded", finished: str | None = day(3),
                guard: bool = True, started: str | None = None) -> None:
    record = {"schema_version": 1, "recommendation_ids": [rec], "question_ids": ["q1"],
              "fixes": [{"recommendation_id": rec, "question_ids": ["q1"], "before_run_id": R1,
                         "applied_at": day(2)}], "target_version": V1,
              "must_never_break_ref": GUARD_REF if guard else None}
    run_row(rig.warehouse, run_id, status=status, finished=finished, started=started,
            config={"schema_version": 1, "retest": record})
    add_questions(rig.warehouse, run_id, ["q1"])
    if guard:
        add_questions(rig.warehouse, run_id, ["g1"], kind="must_never_break")


def test_wi_ux2_19_a_retest_has_no_set_kind_names_its_fixes_and_is_never_a_baseline(fx):
    # With no must-never-break set its rows are all target, so only the retest rule refuses it.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, guard=False)

    summary = fx.get(f"/runs/{R2}").json()["run"]
    baseline = fx.post(f"/runs/{R2}/baseline")

    assert (summary.get("set_kind"), summary["retest_of"]) == (None, [rec])
    assert baseline.status_code == 409
    assert fx.warehouse.rows("baselines") == []
    assert fx.get(f"/runs/{R1}").json()["run"]["baseline"]["run_id"] == R1


def test_l3_51_a_retest_names_the_run_before_its_fixes_and_any_other_run_names_none(fx):
    # Walk 3 (api 1.147): the Summary compares a retest with the run its fixes were applied against.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, guard=False)

    retest = fx.get(f"/runs/{R2}").json()["run"]
    before = fx.get(f"/runs/{R1}").json()["run"]
    listed = {r["run_id"]: r for r in fx.get("/runs").json()}

    assert retest["retest_before_run_id"] == R1
    assert before.get("retest_before_run_id") is None
    assert listed[R2]["retest_before_run_id"] == R1


def test_l3_55_a_retest_carries_when_its_before_run_started_from_one_read(fx):
    # Walk 3 (api 1.148): the retest card names the run it compares with by its date, read with the runs.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, guard=False)
    started = next(r["started_at"] for r in fx.get("/runs").json() if r["run_id"] == R1)

    retest = fx.get(f"/runs/{R2}").json()["run"]
    listed = {r["run_id"]: r for r in fx.get("/runs").json()}
    assert started is not None
    assert retest["retest_before_started_at"] == started
    assert listed[R2]["retest_before_started_at"] == started
    assert listed[R1].get("retest_before_started_at") is None


def test_l3_51_a_retest_whose_fixes_name_two_before_runs_names_none():
    from backend.services.genie_one_eval_results import retest_before_run_id

    def row(fixes):
        return {"is_retest": 1, "retest_fixes": json.dumps(fixes)}
    one = [{"recommendation_id": "a", "before_run_id": R1}, {"recommendation_id": "b", "before_run_id": R1}]
    two = [{"recommendation_id": "a", "before_run_id": R1}, {"recommendation_id": "b", "before_run_id": R2}]
    assert retest_before_run_id(row(one)) == R1
    assert retest_before_run_id(row(two)) is None
    assert retest_before_run_id({"is_retest": 1, "retest_fixes": "not json"}) is None
    assert retest_before_run_id({"is_retest": 0, "retest_fixes": json.dumps(one)}) is None


def test_wi_ux2_19_a_run_whose_config_isnt_an_object_is_never_a_before_run(fx):
    # It parses but holds no keys, so it can't show it isn't a retest.
    target_run(fx.warehouse, R1, finished=day(1))
    run_row(fx.warehouse, R2, finished=day(2), config=["schema_version", 1])
    add_questions(fx.warehouse, R2, ["q1"])
    target_run(fx.warehouse, R3, status="running")  # force the last-finished fallback
    rec = fix(fx.warehouse, R3)

    assert _applied(fx, rec)["before_run_id"] == R1
    assert [a["before_run_id"] for a in applications(fx)] == [R1]


def test_wi_ux2_19_a_retest_is_never_a_before_run(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    _retest_run(fx, R2, fix(fx.warehouse), guard=False)  # all target rows: only the retest rule leaves it out
    target_run(fx.warehouse, R3, status="running")  # force the last-finished fallback
    rec = fix(fx.warehouse, R3)

    assert _applied(fx, rec)["before_run_id"] == R1
    assert [a["before_run_id"] for a in applications(fx)] == [R1]


def test_wi_ux2_19_question_sets_count_no_retest(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, finished=day(5))

    datasets = [d for d in fx.get("/question-sets").json() if d["ref"] == REF]

    assert [d.get("question_count") for d in datasets] == [3]


# ── fix_state ────────────────────────────────────────────────

def _verification(rig, rec: str, *, verified_at: str, result: str = "verified", status: str = "checked",
                  retest: str = R2) -> None:
    rig.warehouse.insert(
        "verifications", recommendation_id=rec, retest_run_id=retest, before_run_id=R1, improved=4,
        regressed=0, changed=4, p_value=0.0625, result=result, verified_at=verified_at,
        must_never_break_breaks=json.dumps({"schema_version": 1, "question_ids": [], "status": status,
                                            "unproven_ids": []}))


def _state(rig, rec: str, run_id: str = R1) -> dict:
    response = rig.get(f"/runs/{run_id}/recommendations")
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", response.json())
    recs = [r for g in response.json()["groups"] for lv in g["levers"] for r in lv["recommendations"]]
    return next(r for r in recs if r["recommendation_id"] == rec)


def test_wi_ux2_19_fix_state_from_proposed_through_retesting_to_the_verdict(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    assert _state(fx, rec)["fix_state"] == "proposed"

    _applied(fx, rec)
    assert _state(fx, rec)["fix_state"] == "applied"

    _retest_run(fx, R2, rec, status="running", finished=None, started=NOW)
    assert _state(fx, rec)["fix_state"] == "retesting"

    _verification(fx, rec, verified_at=NOW, status="no_set")
    got = _state(fx, rec)
    assert (got["fix_state"], (got["verification"] or {}).get("must_never_break")) == ("verified", "no_set")


def test_review_opt_in_preserves_applied_and_retest_states(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)

    def check(expected):
        response = fx.get(f"/runs/{R1}/recommendations?include_review=true")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["review"] is not None
        (item,) = body["groups"][0]["levers"][0]["recommendations"]
        assert item == _state(fx, rec)
        assert item["fix_state"] == expected
        if expected != "verified":
            assert not body["review"]["clean_confirmed"]

    check("proposed")
    _applied(fx, rec)
    check("applied")
    _retest_run(fx, R2, rec, status="running", finished=None, started=NOW)
    check("retesting")
    _verification(fx, rec, verified_at=NOW, status="no_set")
    check("verified")


def test_wi_ux2_19_a_verdict_before_the_newest_application_does_not_count(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, started=day(2))
    _verification(fx, rec, verified_at=day(2))
    _applied(fx, rec)

    got = _state(fx, rec)

    assert (got["fix_state"], got["verification"]) == ("applied", None)


def test_wi_ux2_19_a_retest_started_before_the_newest_application_never_speaks_for_it(fx):
    # It asked without the application, so neither its run nor its verdict, written after, counts.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, status="running", finished=None, started=day(2))
    _applied(fx, rec)
    assert _state(fx, rec)["fix_state"] == "applied"

    _verification(fx, rec, verified_at=NOW)
    got = _state(fx, rec)

    assert (got["fix_state"], got["verification"]) == ("applied", None)


def test_wi_ux2_19_the_verdict_is_the_newest_started_retests_not_the_newest_written(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _retest_run(fx, R2, rec, started=day(2))
    _applied(fx, rec)
    _retest_run(fx, R3, rec, started=NOW)
    _verification(fx, rec, verified_at=NOW, retest=R3)
    _verification(fx, rec, verified_at="2099-06-01T00:00:00+00:00", result="regressed", retest=R2)

    got = _state(fx, rec)

    assert (got["fix_state"], (got["verification"] or {}).get("retest_run_id")) == ("verified", R3)


LATER = "2099-02-01T00:00:00+00:00"


def test_wi_ux2_19_a_retest_going_that_started_after_the_verdicts_makes_it_retesting(fx):
    # api 1.24: the newest-started retest decides, and it has no verdict yet.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _retest_run(fx, R2, rec, started=NOW)
    _verification(fx, rec, verified_at=NOW, result="regressed", retest=R2)
    _retest_run(fx, R3, rec, status="queued", finished=None, started=LATER)

    got = _state(fx, rec)

    assert (got["fix_state"], got["verification"]) == ("retesting", None)


def test_wi_ux2_19_a_retest_going_that_started_before_the_verdicts_does_not_hide_it(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _retest_run(fx, R2, rec, status="running", finished=None, started="2098-12-01T00:00:00+00:00")
    _retest_run(fx, R3, rec, started=NOW)
    _verification(fx, rec, verified_at=LATER, retest=R3)

    got = _state(fx, rec)

    assert (got["fix_state"], (got["verification"] or {}).get("retest_run_id")) == ("verified", R3)


def test_wi_ux2_19_the_verdicts_own_retest_still_running_keeps_its_verdict(fx):
    # Publish writes the verdict before the run's status changes.
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _retest_run(fx, R2, rec, status="running", finished=None, started=NOW)
    _verification(fx, rec, verified_at=LATER, retest=R2)

    assert _state(fx, rec)["fix_state"] == "verified"


def test_wi_ux2_19_a_verdict_whose_retest_run_is_gone_does_not_count(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _verification(fx, rec, verified_at=NOW, retest=R4)

    got = _state(fx, rec)

    assert (got["fix_state"], got["verification"]) == ("applied", None)


def test_wi_ux2_19_a_verification_of_another_shape_is_502_not_a_state(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _verification(fx, rec, verified_at=NOW, status="held")

    assert fx.get(f"/runs/{R1}/recommendations").status_code == 502


def test_wi_ux2_19_the_routes_need_eval_access(fx):
    rec = "c" * 64
    for path in (f"/recommendations/{rec}/applied", f"/recommendations/{rec}/retest"):
        assert fx.post(path, headers=OTHER).status_code == 403
    assert fx.post("/recommendations/retest", headers=OTHER, json={"recommendation_ids": [rec]}).status_code == 403
    assert applications(fx) == [] and fx.ws.run_now_calls == []
