"""The API under UX v2's screens (api 1.21, uc 1.19), against the fake
warehouse and Jobs API.

Given a question set with no baseline, then its first run that succeeded (not
partial) becomes the baseline, recorded as chosen by the first run. After that the baseline
changes only when someone sets it. Every run read names the set's baseline.

Given a run and a baseline that asked as different identities, then the
comparison is "not comparable" with the reason `other_identity`, and no change is counted.
Runs on different set versions compare on the questions both share, and say how many.

Given a run, then its headline carries: Answer accuracy's right and evaluable
counts; the not-evaluable count, by reason; whether the run was partial. With nothing
evaluable, the value is null with the reason, never 0.

Given a run and its baseline, then What changed counts improved, regressed and
unchanged over the questions evaluable in both, and lists the question IDs behind each count.

Given a question, then the route strip has six stages, each with a status: ok,
miss, unknown or not applicable. The statuses come from the observation's path and the
diagnosis's step (1 Understood, 2 Found sources, 3 Routed, 4 Queried, 5 Answered). A stage
with no observed event is unknown, never ok.

Given a run, then consistency is reported as `{n}` of `{evaluable}`, and the
runs list carries each run's accuracy with its denominator, its change from the baseline and
whether it is comparable.

Given `POST /runs/{run_id}/cancel` on a running run, then the job run is
cancelled and the run reads cancelled. On a finished run, the call is refused with 409.

Given the openapi document at 1.21 and the storage contract at 1.19, then
every new field is additive, and the Pydantic models and TypeScript mirrors change in the
same commit.
"""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from backend import models
from tests.contract.g1e.contract_yaml import load_yaml
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CATALOG,
    CONTRACTS,
    MEMBER,
    OTHER,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)

PREFIX = "/api/genie-one-eval"
REF = f"{CATALOG}.{SCHEMA}.dataset_finance_revenue"
V1, V2 = "a" * 64, "b" * 64
CALLER = ADMIN["X-Forwarded-Email"]
JOB_RUN = 987654321


def rid(n: int) -> str:
    """A fictional run ID: the digit n repeated in the UUID layout."""
    d = str(n)
    return f"{d * 8}-{d * 4}-4{d * 3}-8{d * 3}-{d * 12}"


R1, R2, R3, R4, R5 = (rid(n) for n in range(1, 6))


def day(n: int) -> str:
    return f"2026-11-0{n}T10:00:00+00:00"


def add_run(wh, run_id: str, *, status: str = "succeeded", finished: str | None = None,
            started: str | None = None, identity: str = "app", principal: str | None = None,
            scope: str | None = "finance-revenue", version: str = V1,
            job_run_id: int | None = None) -> None:
    config = {"schema_version": 1}
    if principal is not None:
        config["eval_principal"] = principal
    wh.insert("runs", run_id=run_id, scope=scope, question_set_ref=REF,
              question_set_version=version, status=status, phase="publish",
              triggered_by=CALLER, eval_identity=identity, repeats=2,
              config_json=json.dumps(config), job_run_id=job_run_id,
              started_at=started or finished or day(9), finished_at=finished, cost_json=None,
              error=None)


def add_questions(wh, run_id: str, ids, kind: str = "target") -> None:
    # CD2f: these questions are graded by rows_match (add_score writes rows_match rows), so each carries reference SQL;
    # the answer rule names rows_match for it. A question with no expectations counts in no figure, by the rule.
    for qid in ids:
        wh.insert("questions", run_id=run_id, question_id=qid, kind=kind,
                  question=f"Question {qid}?", persona="default",
                  expectations_json='{"schema_version": 1, "reference_sql": "SELECT 1"}')


def add_score(wh, run_id: str, qid: str, outcome: str, *, check: str = "rows_match",
              repeat: int = 0, reason: str | None = None) -> None:
    wh.insert("scores", run_id=run_id, question_id=qid, repeat=repeat, check_id=check,
              outcome=outcome, reason=reason, grader_kind="exact", probability=None,
              grader_ref=f"exact.{check}@1", evidence_json=None, trace_id=None)


def answered(wh, run_id: str, verdicts: dict[str, str], **run) -> None:
    """A run whose questions are the verdicts' keys, each with that rows_match verdict."""
    add_run(wh, run_id, **run)
    add_questions(wh, run_id, verdicts)
    for qid, outcome in verdicts.items():
        add_score(wh, run_id, qid, outcome)


@pytest.fixture
def ux(g1e):
    g1e.warehouse.create_contract_tables()
    return g1e


def runs_by_id(rig) -> dict[str, dict]:
    response = rig.get("/runs")
    assert response.status_code == 200, response.text
    return {r["run_id"]: r for r in response.json()}


def writes(rig) -> list[str]:
    return [s for s in rig.warehouse.statements if not s.startswith("SELECT ")]


# ── the baseline ─────────────────────────────────────────────

def test_wi_ux2_18_first_succeeded_run_is_the_baseline_read_never_written(ux):
    """G-JDG-06."""
    answered(ux.warehouse, R1, {"q1": "pass"}, status="partial", finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2))
    answered(ux.warehouse, R3, {"q1": "fail"}, finished=day(3))

    runs = runs_by_id(ux)
    detail = ux.get(f"/runs/{R3}").json()["run"]

    expected = {"run_id": R2, "chosen_by": "first_run", "set_by": None, "set_at": None}
    assert {r: runs[r]["baseline"] for r in runs} == {R1: expected, R2: expected, R3: expected}
    assert detail["baseline"] == expected
    assert writes(ux) == []
    assert ux.warehouse.rows("baselines") == []


def test_wi_ux2_18_a_partial_run_is_never_the_default(ux):
    """G-JDG-06."""
    answered(ux.warehouse, R1, {"q1": "pass"}, status="partial", finished=day(1))

    run = runs_by_id(ux)[R1]

    assert run["baseline"] is None
    assert run["vs_baseline"]["reason"] == "no_baseline"
    assert run["vs_baseline"]["comparable"] is False


def test_wi_ux2_18_setting_a_baseline_appends_a_row_and_the_newest_wins(ux):
    """G-JDG-06."""
    answered(ux.warehouse, R1, {"q1": "pass"}, status="partial", finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2))
    answered(ux.warehouse, R3, {"q1": "fail"}, finished=day(3))

    first = ux.post(f"/runs/{R3}/baseline")
    second = ux.post(f"/runs/{R1}/baseline")  # a partial run, set explicitly

    assert first.status_code == 200 and second.status_code == 200, (first.text, second.text)
    assert first.json()["chosen_by"] == "person" and first.json()["set_by"] == CALLER
    validate_against(contract("api/openapi.yaml"), "RunBaseline", second.json())
    rows = ux.warehouse.rows("baselines")
    assert [(r["question_set_key"], r["set_kind"], r["run_id"]) for r in rows] == [
        ("finance_revenue", "target", R3), ("finance_revenue", "target", R1)]
    assert {r["baseline"]["run_id"] for r in runs_by_id(ux).values()} == {R1}


def test_wi_ux2_18_a_tie_on_set_at_goes_to_the_larger_run_id(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2))
    for run_id in (R2, R1):
        ux.warehouse.insert("baselines", question_set_key="finance_revenue", set_kind="target",
                            run_id=run_id, set_by=CALLER, set_at=day(5))

    assert runs_by_id(ux)[R1]["baseline"]["run_id"] == R2


def test_wi_ux2_18_a_repair_that_moves_finished_at_keeps_the_first_run_the_baseline(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, started=day(1), finished=day(7))  # repaired
    answered(ux.warehouse, R2, {"q1": "pass"}, started=day(2), finished=day(3))

    assert {r["baseline"]["run_id"] for r in runs_by_id(ux).values()} == {R1}


def test_wi_ux2_18_while_the_first_run_is_repaired_the_default_is_the_next(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, status="running", started=day(1))
    answered(ux.warehouse, R2, {"q1": "pass"}, started=day(2), finished=day(3))

    assert runs_by_id(ux)[R2]["baseline"]["run_id"] == R2


def test_wi_ux2_18_the_scope_forms_of_one_key_are_one_set(ux):
    answered(ux.warehouse, R1, {"q1": "fail"}, finished=day(1), scope="finance_revenue")
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2), scope="finance-revenue")

    run = runs_by_id(ux)[R2]

    assert run["baseline"]["run_id"] == R1
    assert (run["vs_baseline"]["comparable"], run["vs_baseline"]["improved"]) == (True, 1)


def test_wi_ux2_18_baseline_reads_only_the_sets_on_the_page(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, finished=day(1))

    ux.get(f"/runs/{R1}/changes")

    reads = [s for s in ux.warehouse.statements if "baselines" in s or "ROW_NUMBER" in s]
    assert reads and all("IN (:k0)" in s for s in reads)


def test_wi_ux2_18_baseline_is_bootstrapped_when_its_table_is_missing(g1e):
    g1e.warehouse.create_contract_tables("runs", "questions", "scores", "recommendations")
    answered(g1e.warehouse, R1, {"q1": "pass"}, finished=day(1))

    assert runs_by_id(g1e)[R1]["baseline"]["chosen_by"] == "first_run"  # no table reads as none
    response = g1e.post(f"/runs/{R1}/baseline")

    assert response.status_code == 200, response.text
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS baselines") for s in g1e.warehouse.statements)
    assert len(g1e.warehouse.rows("baselines")) == 1


@pytest.mark.parametrize("status", ["queued", "running", "failed", "cancelled"])
def test_wi_ux2_18_baseline_refuses_a_run_that_did_not_finish_and_writes_nothing(ux, status):
    answered(ux.warehouse, R1, {"q1": "pass"}, status=status)

    response = ux.post(f"/runs/{R1}/baseline")

    assert response.status_code == 409
    assert response.json() == {"detail": "Only a run that finished can be the baseline"}
    assert writes(ux) == []


def test_wi_ux2_18_baseline_refuses_a_run_whose_set_is_unknown(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, finished=day(1), scope=None)

    response = ux.post(f"/runs/{R1}/baseline")

    assert response.status_code == 409
    assert writes(ux) == []


def test_wi_ux2_18_baseline_of_an_unknown_run_is_404(ux):
    assert ux.post(f"/runs/{R1}/baseline").status_code == 404
    assert writes(ux) == []


# ── the identity rule ────────────────────────────────────────

@pytest.mark.parametrize(("base", "run", "reason"), [
    (dict(identity="app"), dict(identity="eval_sp", principal="eval-reader"), "other_identity"),
    (dict(identity="eval_sp", principal="eval-reader"), dict(identity="eval_sp", principal="eval-writer"),
     "other_identity"),
    (dict(identity="eval_sp"), dict(identity="eval_sp", principal="eval-reader"), "identity_unknown"),
    (dict(identity="eval_sp"), dict(identity="eval_sp"), "identity_unknown"),
    (dict(identity="app"), dict(identity="eval_sp"), "other_identity"),
])
def test_wi_ux2_18_runs_that_asked_as_different_identities_are_not_compared(ux, base, run, reason):
    """G-JDG-04."""
    answered(ux.warehouse, R1, {"q1": "fail", "q2": "pass"}, finished=day(1), **base)
    answered(ux.warehouse, R2, {"q1": "pass", "q2": "fail"}, finished=day(2), **run)

    body = ux.get(f"/runs/{R2}/changes").json()

    assert body["summary"] == {
        "with_run_id": R1, "comparable": False, "reason": reason, "versions_differ": False,
        "shared_questions": None, "evaluable_in_both": None, "improved": None, "regressed": None,
        "unchanged": None, "delta_pts": None}
    assert [body[k] for k in ("improved_ids", "regressed_ids", "unchanged_ids", "new_ids",
                              "retired_ids")] == [None] * 5
    assert runs_by_id(ux)[R2]["vs_baseline"] == body["summary"]


# The same table as genie-one-eval-v2.test.ts's G-JDG-24 case: [name, eval_identity, eval_principal].
IDENTITY_CASES = [
    ("a", "app", None), ("b", "app", "ignored"), ("c", "eval_sp", "eval-sp-fixture"),
    ("d", "eval_sp", " EVAL-SP-FIXTURE "), ("e", "eval_sp", "another-sp"), ("f", "eval_sp", ""),
    ("g", "eval_sp", None), ("h", "eval_sp", "   "), ("i", None, "eval-sp-fixture"), ("j", "other", "eval-sp-fixture"),
]


def test_wi_ux2_18_identity_key_pairs_the_runs_the_frontend_pairs():
    """G-JDG-24: the frontend's ``identityKeyOf`` is tested on this table for the same pairs."""
    from backend.services.genie_one_eval_results import identity_key

    keys = [(n, identity_key({"eval_identity": i, "eval_principal": p})) for n, i, p in IDENTITY_CASES]
    pairs = [f"{n} {m}" for at, (n, k) in enumerate(keys) for m, j in keys[at + 1:] if k is not None and k == j]
    assert pairs == ["a b", "c d"]
    assert [n for n, k in keys if k is None] == ["f", "g", "h", "i", "j"]


def test_wi_ux2_18_the_same_pinned_principal_compares_whatever_its_case(ux):
    answered(ux.warehouse, R1, {"q1": "fail"}, finished=day(1), identity="eval_sp",
             principal="Eval-Reader")
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2), identity="eval_sp",
             principal="eval-reader")

    summary = ux.get(f"/runs/{R2}/changes").json()["summary"]

    assert (summary["comparable"], summary["improved"]) == (True, 1)
    assert runs_by_id(ux)[R2]["eval_principal"] == "eval-reader"


def test_wi_ux2_18_different_versions_compare_on_the_shared_questions(ux):
    answered(ux.warehouse, R1, {"q1": "pass", "q2": "fail", "q3": "pass"}, finished=day(1),
             version=V1)
    answered(ux.warehouse, R2, {"q2": "pass", "q3": "pass", "q4": "fail"}, finished=day(2),
             version=V2)

    body = ux.get(f"/runs/{R2}/changes").json()

    assert body["summary"]["comparable"] is True
    assert body["summary"]["versions_differ"] is True
    assert body["summary"]["shared_questions"] == 2
    assert (body["new_ids"], body["retired_ids"]) == (["q4"], ["q1"])
    assert (body["improved_ids"], body["unchanged_ids"]) == (["q2"], ["q3"])


# ── the headline ─────────────────────────────────────────────

def test_wi_ux2_18_headline_counts_right_evaluable_and_not_evaluable_by_reason(ux):
    """G-JDG-03."""
    add_run(ux.warehouse, R1, finished=day(1))
    add_questions(ux.warehouse, R1, ["q1", "q2", "q3", "q4", "q5"])
    add_score(ux.warehouse, R1, "q1", "pass")
    add_score(ux.warehouse, R1, "q2", "fail")
    add_score(ux.warehouse, R1, "q3", "not_evaluable", reason="reference_failed")
    add_score(ux.warehouse, R1, "q4", "uncalibrated")
    add_score(ux.warehouse, R1, "q5", "pass", check="citation_match")  # no answer check
    for qid, outcome in (("q1", "pass"), ("q2", "fail"), ("q3", "not_evaluable")):
        add_score(ux.warehouse, R1, qid, outcome, check="consistency")

    headline = runs_by_id(ux)[R1]["headline"]

    assert headline == {
        "right": 1, "evaluable": 2, "total": 5, "value": 0.5, "reason": None,
        "not_evaluable": 3,
        # JUDGE-1: q4's older uncalibrated row has no verdict in its evidence, so it reads not_evaluable (no reason)
        "not_evaluable_by_reason": {"not_graded": 1, "reference_failed": 1, "not_evaluable": 1},
        "partial": False, "consistent": 1, "consistency_evaluable": 2,
        "wrong_question_ids": ["q2"]}  # api 1.140: its own wrong answers
    validate_against(contract("api/openapi.yaml"), "RunHeadline", headline)


def test_wi_ux2_18_a_run_missing_scored_question_rows_keeps_its_breakdown_within_not_evaluable(ux):
    """G-JDG-27: prepare writes every question row (a retest's must-never-break ones too) before any
    ask, and ask and grade read only those rows, so on an undamaged run every scored question has
    one. Here three rows are gone after grading: total still counts every scored question, so the
    breakdown sums to not_evaluable."""
    add_run(ux.warehouse, R1, finished=day(1))
    add_questions(ux.warehouse, R1, ["q1", "q2"])
    add_score(ux.warehouse, R1, "q1", "pass")
    add_score(ux.warehouse, R1, "q2", "fail")
    add_score(ux.warehouse, R1, "q3", "not_evaluable", reason="reference_failed")
    add_score(ux.warehouse, R1, "q4", "uncalibrated")
    add_score(ux.warehouse, R1, "q5", "not_evaluable", reason="repeat_error")

    headline = runs_by_id(ux)[R1]["headline"]

    assert sum(headline["not_evaluable_by_reason"].values()) == headline["not_evaluable"]
    assert headline["total"] >= 5


def test_wi_ux2_18_nothing_evaluable_is_null_with_the_reason_never_0(ux):
    """G-JDG-03."""
    add_run(ux.warehouse, R1, status="partial", finished=day(1))
    add_questions(ux.warehouse, R1, ["q1", "q2"])
    add_score(ux.warehouse, R1, "q1", "not_evaluable", reason="repeat_error")

    headline = ux.get(f"/runs/{R1}").json()["run"]["headline"]

    assert (headline["right"], headline["value"], headline["reason"]) == (None, None,
                                                                         "nothing_evaluable")
    assert (headline["evaluable"], headline["not_evaluable"], headline["partial"]) == (0, 2, True)
    assert headline["consistent"] is None
    assert headline["not_evaluable_by_reason"] == {"not_graded": 1, "repeat_error": 1}


@pytest.mark.parametrize("status", ["queued", "running", "failed", "cancelled"])
def test_wi_ux2_18_headline_is_null_until_the_run_is_ready(ux, status):
    answered(ux.warehouse, R1, {"q1": "pass"}, status=status)

    run = runs_by_id(ux)[R1]

    assert run["headline"] is None
    assert run["fixes_waiting"] is None


# ── what changed ─────────────────────────────────────────────

def test_wi_ux2_18_what_changed_counts_over_the_questions_evaluable_in_both(ux):
    """G-JDG-05."""
    answered(ux.warehouse, R1, {"q1": "fail", "q2": "pass", "q3": "pass", "q4": "not_evaluable",
                                "q5": "fail", "q6": "pass"}, finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass", "q2": "fail", "q3": "pass", "q4": "pass",
                                "q5": "not_evaluable", "q6": "pass"}, finished=day(2))

    body = ux.get(f"/runs/{R2}/changes").json()

    assert body["baseline"]["run_id"] == R1
    assert body["summary"] == {
        "with_run_id": R1, "comparable": True, "reason": None, "versions_differ": False,
        "shared_questions": 6, "evaluable_in_both": 4, "improved": 1, "regressed": 1,
        "unchanged": 2, "delta_pts": 0.0}
    assert (body["improved_ids"], body["regressed_ids"], body["unchanged_ids"]) == (
        ["q1"], ["q2"], ["q3", "q6"])
    assert (body["new_ids"], body["retired_ids"]) == ([], [])
    validate_against(contract("api/openapi.yaml"), "RunChanges", body)


def test_wi_ux2_18_delta_is_null_when_nothing_is_evaluable_in_both(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, finished=day(1))
    answered(ux.warehouse, R2, {"q1": "not_evaluable"}, finished=day(2))

    summary = ux.get(f"/runs/{R2}/changes").json()["summary"]

    assert (summary["comparable"], summary["evaluable_in_both"], summary["delta_pts"]) == (True, 0, None)


@pytest.mark.parametrize(("base", "delta"), [("fail", 6.3), ("pass", -6.3)])
def test_wi_ux2_18_delta_rounds_half_away_from_zero(ux, base, delta):
    ids = [f"q{n:02d}" for n in range(16)]
    flipped = {"fail": "pass", "pass": "fail"}[base]
    answered(ux.warehouse, R1, {q: "pass" for q in ids} | {"q00": base}, finished=day(1))
    answered(ux.warehouse, R2, {q: "pass" for q in ids} | {"q00": flipped}, finished=day(2))

    summary = ux.get(f"/runs/{R2}/changes").json()["summary"]

    assert (summary["evaluable_in_both"], summary["delta_pts"]) == (16, delta)  # 1/16 = 6.25


def test_wi_ux2_18_changes_with_another_run_and_the_refusals(ux):
    answered(ux.warehouse, R1, {"q1": "fail"}, finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass"}, finished=day(2))
    answered(ux.warehouse, R3, {"q1": "pass"}, finished=day(3))
    answered(ux.warehouse, R4, {"q1": "pass"}, finished=day(4), scope="ops-volume")
    answered(ux.warehouse, R5, {"q1": "pass"}, status="running")

    def summary(run_id, with_=None):
        query = f"?with={with_}" if with_ else ""
        return ux.get(f"/runs/{run_id}/changes{query}").json()["summary"]

    assert (summary(R3, R2)["with_run_id"], summary(R3, R2)["unchanged"]) == (R2, 1)
    assert summary(R1)["reason"] == "is_baseline"
    assert summary(R4)["reason"] == "is_baseline"  # the first run of its own set
    assert summary(R3, R4)["reason"] == "other_set"
    assert summary(R3, R5)["reason"] == "not_ready"
    assert summary(R5)["reason"] == "not_ready"
    assert ux.get(f"/runs/{R3}/changes?with={R3}").status_code == 422
    assert ux.get(f"/runs/{R3}/changes?with=not-a-uuid").status_code == 422
    assert ux.get(f"/runs/{R3}/changes?with={rid(6)}").status_code == 404
    assert ux.get(f"/runs/{rid(6)}/changes").status_code == 404


def test_wi_ux2_18_nothing_shared_is_not_comparable(ux):
    answered(ux.warehouse, R1, {"q1": "pass"}, finished=day(1))
    answered(ux.warehouse, R2, {"q2": "pass"}, finished=day(2))

    assert ux.get(f"/runs/{R2}/changes").json()["summary"]["reason"] == "nothing_shared"


# ── the route strip ──────────────────────────────────────────

def _observation(wh, qid: str, repeat: int, *, status: str = "completed", path=(), **doc) -> None:
    body = {"schema_version": 1, "status": status, "asked_at": "2026-11-01T10:01:00Z",
            "run_id": R1, "question_id": qid, "repeat": repeat,
            "citations": [], "query_items": [], "path": list(path), "missing": [],
            "path_reasons": [], **doc}
    wh.insert("observations", run_id=R1, question_id=qid, repeat=repeat, status=status, run_as=body.get("run_as"),
              latency_ms=1000, observation=json.dumps(body), created_at="2026-11-01T10:01:00+00:00")


def _event(seq: int, kind: str, label: str) -> dict:
    return {"seq": seq, "kind": kind, "ref": None, "label": label, "at": None}


def _cite_event(seq: int, kind: str, ref: str, label: str) -> dict:
    """A citation's path event, as the producer writes it: its ref is ``kind:ref``."""
    return {"seq": seq, "kind": "citation", "ref": f"{kind}:{ref}", "label": label, "at": None}


def _diagnose(wh, qid: str, step: int) -> None:
    wh.insert("diagnoses", run_id=R1, question_id=qid, step=step, category="missing_context",
              owner_role="curator", asset_ref=None, reason="Why.", confidence="exact",
              provisional=True, inconsistent=False, secondary_json=None)


def _strip(rig, qid: str) -> tuple[list[list[dict]], str | None]:
    body = rig.get(f"/runs/{R1}/questions/{qid}").json()
    return ([{s["stage"]: (s["status"], s["labels"]) for s in r["route"]} for r in body["repeats"]],
            body["miss_stage"])


@pytest.fixture
def strip_run(ux):
    add_run(ux.warehouse, R1, finished=day(1))
    add_questions(ux.warehouse, R1, ["q1", "q2", "q3", "q4", "q5"])
    return ux


def test_wi_ux2_18_every_observed_stage_is_ok_with_its_labels(strip_run):
    wh = strip_run.warehouse
    _observation(wh, "q1", 1, citations=[{"kind": "page", "ref": "p1", "label": "Revenue Page", "url": ""}],
                 path=[_event(1, "step", "Reading the question"), _cite_event(2, "page", "p1", "Revenue Page"),
                       _event(3, "handoff", "Genie Agent"), _event(4, "sql_table", "main.finance.orders"),
                       _event(5, "answer", "Answered")],
                 handoff={"status": "matched", "agent_id": "finance-agent",
                          "question_as_handed_off": None, "sql": None, "statement_id": None})
    add_score(wh, R1, "q1", "pass", repeat=1)
    add_score(wh, R1, "q1", "pass")

    (stages,), miss = _strip(strip_run, "q1")

    assert stages == {
        "question": ("ok", []), "understood": ("ok", []),
        "found_sources": ("ok", ["Revenue Page"]), "routed": ("ok", ["a Genie Agent"]),
        "queried": ("ok", ["main.finance.orders"]), "answered": ("ok", [])}
    assert miss is None


def test_wi_ux2_18_a_stage_with_no_observed_event_is_unknown_never_ok(strip_run):
    wh = strip_run.warehouse
    _observation(wh, "q2", 1)  # an M1-shaped repeat: no path, no citations
    _observation(wh, "q2", 2, status="error")

    first, second = _strip(strip_run, "q2")[0]

    assert {k: v[0] for k, v in first.items()} == {
        "question": "ok", "understood": "unknown", "found_sources": "unknown",
        "routed": "unknown", "queried": "unknown", "answered": "unknown"}
    assert set(v[0] for v in second.values()) == {"unknown"}


def test_wi_ux2_18_the_diagnosis_step_marks_its_stage_a_miss(strip_run):
    wh = strip_run.warehouse
    _observation(wh, "q3", 1, path=[_event(1, "citation", "Revenue Page")])
    _observation(wh, "q3", 2, path=[_event(1, "citation", "Revenue Page")])
    add_score(wh, R1, "q3", "fail", repeat=1)
    add_score(wh, R1, "q3", "pass", repeat=2)
    add_score(wh, R1, "q3", "fail")
    _diagnose(wh, "q3", 2)

    (first, second), miss = _strip(strip_run, "q3")

    assert (first["found_sources"][0], first["answered"][0]) == ("miss", "miss")
    assert (second["found_sources"][0], second["answered"][0]) == ("ok", "ok")  # that repeat passed
    assert miss == "found_sources"


def test_wi_ux2_18_routed_is_not_applicable_when_genie_one_answered_itself(strip_run):
    wh = strip_run.warehouse
    _observation(wh, "q4", 1, path=[_event(1, "step", "Thinking"), _event(2, "answer", "Answered")])
    _observation(wh, "q4", 2, path=[_event(1, "answer", "Answered")],
                 path_reasons=["no_access:app_sp.system_table_lineage.select"])

    (first, second), _ = _strip(strip_run, "q4")

    assert first["routed"][0] == "not_applicable"
    assert second["routed"][0] == "unknown"  # a hand-off was looked for and couldn't be read


def test_wi_ux2_18_stages_read_from_citations_query_items_and_a_matched_handoff(strip_run):
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q6"])
    _observation(wh, "q6", 1,
                 citations=[{"kind": "page", "ref": "page:p1", "label": "Revenue Page", "url": ""},
                            {"kind": "agent", "ref": "finance-agent", "label": "Finance agent", "url": ""}],
                 query_items=[{"item_id": "i1", "sql": "SELECT 1", "source": "handoff"}],
                 handoff={"status": "matched", "agent_id": "finance-agent",
                          "question_as_handed_off": None, "sql": None, "statement_id": None})

    (stages,), _ = _strip(strip_run, "q6")

    assert stages["found_sources"] == ("ok", ["Revenue Page", "Finance agent"])
    assert stages["queried"] == ("ok", [])
    assert stages["routed"] == ("ok", ["Finance agent"])
    assert stages["understood"][0] == "unknown"


def test_wi_ux2_18_understood_carries_no_labels_even_when_genie_one_wrote_steps(strip_run):
    # Parity P1 1: Genie One's own steps (thinking, SQL, HTML comment markup) are never shown.
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q9"])
    _observation(wh, "q9", 1, path=[
        _event(1, "step", "<!-- planner: think -->Reading the question"),
        _event(2, "step", "SELECT region FROM main.sales.orders")])
    add_score(wh, R1, "q9", "pass")

    (stages,), _ = _strip(strip_run, "q9")

    assert stages["understood"] == ("ok", [])


def test_wi_ux2_18_found_sources_name_only_citations_that_name_a_source(strip_run):
    # Parity P1 1: a query result is Genie One's step, never a source. : a snippet is one.
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q10"])
    citations = [
        {"kind": "query_result", "ref": "item-7", "label": "Query Result", "url": ""},
        {"kind": "snippet", "ref": "snip-3", "label": "Knowledge snippet", "url": ""},
        {"kind": "page", "ref": "p1", "label": "Revenue Page", "url": ""}]
    _observation(wh, "q10", 1, citations=citations, path=[
        _cite_event(1, "query_result", "item-7", "Query Result"),
        _cite_event(2, "snippet", "snip-3", "Knowledge snippet"),
        _cite_event(3, "page", "p1", "Revenue Page")])
    add_score(wh, R1, "q10", "pass")

    (stages,), _ = _strip(strip_run, "q10")

    assert stages["found_sources"] == ("ok", ["Knowledge snippet", "Revenue Page"])


def test_wi_ux2_18_routed_names_the_agent_and_never_shows_its_id(strip_run):
    # Parity P1 1: the agent's cited name, else "a Genie Agent"; the ID is never a label.
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q11", "q12"])
    handoff = {"status": "matched", "agent_id": "agent-sx-01", "question_as_handed_off": None,
               "sql": None, "statement_id": None}
    _observation(wh, "q11", 1, handoff=handoff,
                 citations=[{"kind": "agent", "ref": "agent-sx-01", "label": "Finance agent", "url": ""}])
    _observation(wh, "q12", 1, handoff=handoff)  # no cited name for the agent

    named, = _strip(strip_run, "q11")[0]
    unnamed, = _strip(strip_run, "q12")[0]

    assert named["routed"] == ("ok", ["Finance agent"])
    assert unnamed["routed"] == ("ok", ["a Genie Agent"])


def test_wi_ux2_18_an_ambiguous_handoff_leaves_routed_unknown(strip_run):
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q7"])
    _observation(wh, "q7", 1, path=[_event(1, "answer", "Answered")],
                 handoff={"status": "ambiguous", "agent_id": "finance-agent",
                          "question_as_handed_off": None, "sql": None, "statement_id": None})

    (stages,), _ = _strip(strip_run, "q7")

    assert stages["routed"] == ("unknown", [])


@pytest.mark.parametrize(("claim", "routed"), [
    ("matched", ("ok", ["Finance agent"])),
    ("ambiguous", ("unknown", [])),
    ("incomplete", ("unknown", [])),
])
def test_wi_ux2_18_a_handoff_event_is_routed_ok_only_when_the_claim_is_matched(strip_run, claim, routed):
# Review A/B P1: the same repeat, with only its hand-off claim varied. A "handoff" path
    # event alone is an observed hand-off, not an observed route to a known agent.
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q13"])
    _observation(wh, "q13", 1,
                 citations=[{"kind": "agent", "ref": "agent-sx-01", "label": "Finance agent", "url": ""}],
                 path=[_event(1, "handoff", "Genie Agent"), _event(2, "answer", "Answered")],
                 handoff={"status": claim, "agent_id": "agent-sx-01",
                          "question_as_handed_off": None, "sql": None, "statement_id": None})

    (stages,), _ = _strip(strip_run, "q13")

    assert stages["routed"] == routed


@pytest.mark.parametrize(("status", "outcome"), [("completed", "not_evaluable"), ("error", None)])
def test_wi_ux2_18_the_diagnosis_stage_is_a_miss_unless_that_repeat_passed(strip_run, status, outcome):
    wh = strip_run.warehouse
    add_questions(wh, R1, ["q8"])
    _observation(wh, "q8", 1, status=status)
    if outcome:
        add_score(wh, R1, "q8", outcome, repeat=1)
    _diagnose(wh, "q8", 4)

    (stages,), miss = _strip(strip_run, "q8")

    assert (stages["queried"][0], miss) == ("miss", "queried")
    assert stages["answered"][0] == "unknown"


def test_wi_ux2_18_step_6_has_no_stage(strip_run):
    wh = strip_run.warehouse
    _observation(wh, "q5", 1)
    _diagnose(wh, "q5", 6)

    (stages,), miss = _strip(strip_run, "q5")

    assert miss is None
    assert "miss" not in {v[0] for v in stages.values()}


# ── consistency and the runs list ────────────────────────────

def test_wi_ux2_18_runs_list_carries_accuracy_change_and_fixes_waiting(ux):
    from backend.tests._g1e_m2_fixtures import insert_recommendation

    answered(ux.warehouse, R1, {"q1": "fail", "q2": "fail"}, finished=day(1))
    answered(ux.warehouse, R2, {"q1": "pass", "q2": "fail"}, finished=day(2))
    for target, role in (("table:main.finance.orders", "curator"),
                         ("page:p1", "curator"), ("agent:a1", "agent_author")):
        insert_recommendation(ux.warehouse, R2, lever="comment", action="extend_comment",
                              target_ref=target, category="vague_context", owner_role=role,
                              owner_ref="team", question_ids=["q2"])

    run = runs_by_id(ux)[R2]

    assert (run["headline"]["right"], run["headline"]["evaluable"]) == (1, 2)
    assert (run["vs_baseline"]["comparable"], run["vs_baseline"]["delta_pts"]) == (True, 50.0)
    assert run["fixes_waiting"] == {"agent_author": 1, "curator": 2}
    assert runs_by_id(ux)[R1]["fixes_waiting"] == {}
    validate_against(contract("api/openapi.yaml"), "RunSummary", run)


def test_wi_ux2_18_a_partial_run_has_its_fixes_waiting_and_is_tagged_partial(ux):
    from backend.tests._g1e_m2_fixtures import insert_recommendation

    answered(ux.warehouse, R1, {"q1": "fail"}, status="partial", finished=day(1))
    insert_recommendation(ux.warehouse, R1, lever="page", action="add_definition",
                          target_ref="page:p1", category="missing_context", owner_role="curator",
                          owner_ref="team", question_ids=["q1"])

    run = runs_by_id(ux)[R1]

    assert run["fixes_waiting"] == {"curator": 1}
    assert run["headline"]["partial"] is True


# ── cancel ───────────────────────────────────────────────────

def _status(rig, run_id: str) -> dict:
    return next(r for r in rig.warehouse.rows("runs") if r["run_id"] == run_id)


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_ux2_18_cancel_cancels_the_job_run_and_the_run_reads_cancelled(ux, status):
    add_run(ux.warehouse, R1, status=status, job_run_id=JOB_RUN)

    response = ux.post(f"/runs/{R1}/cancel")

    assert response.status_code == 200, response.text
    assert response.json() == {"run_id": R1, "status": "cancelled"}
    assert ux.ws.cancel_run_calls == [JOB_RUN]
    row = _status(ux, R1)
    assert (row["status"], row["error"]) == ("cancelled", f"cancel: {CALLER}")
    assert row["finished_at"] is not None
    assert ux.get(f"/runs/{R1}").json()["run"]["status"] == "cancelled"


@pytest.mark.parametrize("status", ["succeeded", "partial", "failed", "cancelled"])
def test_wi_ux2_18_cancel_refuses_a_finished_run_and_touches_nothing(ux, status):
    add_run(ux.warehouse, R1, status=status, finished=day(1), job_run_id=JOB_RUN)

    response = ux.post(f"/runs/{R1}/cancel")

    assert response.status_code == 409
    assert response.json() == {"detail": "This run has finished, so there's nothing to cancel"}
    assert ux.ws.cancel_run_calls == []
    assert writes(ux) == []


def test_wi_ux2_18_cancel_refuses_a_run_whose_job_has_not_started(ux):
    add_run(ux.warehouse, R1, status="queued")

    assert ux.post(f"/runs/{R1}/cancel").status_code == 409
    assert ux.ws.cancel_run_calls == []
    assert writes(ux) == []


def test_wi_ux2_18_a_failed_jobs_call_is_502_and_changes_nothing(ux):
    add_run(ux.warehouse, R1, status="running", job_run_id=JOB_RUN)
    ux.ws.fail.add("cancel_run")

    assert ux.post(f"/runs/{R1}/cancel").status_code == 502
    assert _status(ux, R1)["status"] == "running"
    assert writes(ux) == []


def test_wi_ux2_18_a_run_that_finished_first_keeps_its_status(ux):
    add_run(ux.warehouse, R1, status="running", job_run_id=JOB_RUN)
    ux.ws.on_cancel = lambda _: ux.warehouse.db.execute(
        "UPDATE runs SET status = 'succeeded' WHERE run_id = ?", (R1,))

    response = ux.post(f"/runs/{R1}/cancel")

    assert response.status_code == 409
    assert _status(ux, R1)["status"] == "succeeded"


def test_wi_ux2_18_the_stopped_tasks_failure_write_landing_first_still_reads_cancelled(ux):
    add_run(ux.warehouse, R1, status="running", job_run_id=JOB_RUN)
    ux.ws.on_cancel = lambda _: ux.warehouse.db.execute(
        "UPDATE runs SET status = 'failed', error = 'ask: KeyboardInterrupt: ' WHERE run_id = ?",
        (R1,))

    response = ux.post(f"/runs/{R1}/cancel")

    assert response.status_code == 200, response.text
    row = _status(ux, R1)
    assert (row["status"], row["error"]) == (
        "cancelled", f"cancel: {CALLER} (after ask: KeyboardInterrupt: )")


def test_wi_ux2_18_a_failed_write_after_the_jobs_cancel_is_502_and_a_retry_marks_it(ux):
    from backend.services import genie_one_eval_store as store

    add_run(ux.warehouse, R1, status="running", job_run_id=JOB_RUN)
    real = store.mark_run_cancelled

    def fail_once(*args, **kwargs):
        ux.monkeypatch.setattr(store, "mark_run_cancelled", real)
        raise store.StatementError("FAILED: warehouse unavailable")

    ux.monkeypatch.setattr(store, "mark_run_cancelled", fail_once)

    first = ux.post(f"/runs/{R1}/cancel")
    assert first.status_code == 502
    assert _status(ux, R1)["status"] == "running"

    second = ux.post(f"/runs/{R1}/cancel")
    assert second.status_code == 200, second.text
    assert ux.ws.cancel_run_calls == [JOB_RUN, JOB_RUN]
    assert _status(ux, R1)["status"] == "cancelled"


def test_wi_ux2_18_cancel_of_an_unknown_run_is_404(ux):
    assert ux.post(f"/runs/{R1}/cancel").status_code == 404
    assert ux.ws.cancel_run_calls == []


# ── additive, mirrored, declared ─────────────────────────────

# Read at collection for the parameter lists; empty (and every test skips through
# contract) when is stripped, as before an upstream pull request.
_OPENAPI = CONTRACTS / "api" / "openapi.yaml"
_DOC = load_yaml(_OPENAPI) if _OPENAPI.is_file() else {}
UX2_ROUTES = sorted((method, path) for path, ops in _DOC.get("paths", {}).items()
                    for method, op in ops.items()
                    if str(op.get("x-filled-by", "")).startswith("WI-UX2-"))
UX2_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p in UX2_ROUTES]
PATH_VALUES = {"{run_id}": R1, "{recommendation_id}": "a" * 64}
BODIES = {"/recommendations/retest": {"recommendation_ids": ["a" * 64]},
          "/recommendations/retest/plan": {"recommendation_ids": ["a" * 64]}}  # (review 1.1)

NEW_FIELDS = {
    "RunSummary": {"headline", "baseline", "vs_baseline", "eval_principal", "eval_principal_name", "fixes_waiting",
                   "retest_of"},
    "ObservationView": {"route"},
    "QuestionDetail": {"miss_stage", "reference"},
    "Recommendation": {"fix_state", "applied", "verification"},
    # api 1.24.
    "RunProgress": {"history", "error", "recent"},
    "GenieOneEvalConfig": {"not_used"},
    # api 1.35; 1.40 adds certification.
    "ScopeAssetOption": {"use_30d", "child_count", "certification"},
    # api 1.38.
    "GenerateSummary": {"imported_sets"},
    # api 1.43.
    "Plan": {"imported_sets", "values_unread"},
    "SavePlanRequest": {"imported_sets"},
    # api 1.44.
    "CostEstimate": {"estimated_minutes"},
    # api 1.45.
    "GoldenRoute": {"flags"},
}


def _url(path: str) -> str:
    url = path.removeprefix(PREFIX)
    for name, value in PATH_VALUES.items():
        url = url.replace(name, value)
    return url


def _call(rig, method: str, path: str, headers):
    return rig.client.request(method.upper(), f"{PREFIX}{_url(path)}", headers=headers,
                              json=BODIES.get(path.removeprefix(PREFIX)))


@pytest.fixture
def untouchable(g1e):
    """Every service a route could reach records and raises if touched."""
    hits: list[str] = []

    def trip(name):
        def call(*args, **kwargs):
            hits.append(name)
            raise AssertionError(f"{name} ran")
        return call

    for target in (
        "backend.services.genie_one_eval_store.execute",
        "backend.services.genie_one_eval_grants.get_service_principal_client",
        "backend.services.genie_one_eval_jobs.get_service_principal_client",
        "backend.services.genie_one_eval_question_sets.get_service_principal_client",
    ):
        g1e.monkeypatch.setattr(target, trip(target))
    g1e.hits = hits
    return g1e


def test_wi_ux2_18_contract_versions_and_every_new_field_is_optional():
    api, uc = contract("api/openapi.yaml"), contract("uc/genie_one_eval.yaml")
    # A floor, not an exact pin: each contract's own tests pin what it adds, so a later bump never edits this line.
    def at_least(v: str, floor: str) -> bool:
        return tuple(map(int, v.split("."))) >= tuple(map(int, floor.split(".")))

    assert at_least(api["info"]["version"], "1.93") and at_least(uc["version"], "1.44")
    schemas = api["components"]["schemas"]
    for name, fields in NEW_FIELDS.items():
        assert fields <= set(schemas[name]["properties"]), name
        assert not fields & set(schemas[name].get("required", [])), name
        model = getattr(models, name).model_fields
        assert fields <= set(model), name
        assert not [f for f in fields if model[f].is_required()], name
    # api 1.39: GoldenRoute.agent is inline, so its two new fields are read here.
    agent = schemas["GoldenRoute"]["properties"]["agent"]
    new = {"question_source", "question_fallback"}
    assert new <= set(agent["properties"]) and not new & set(agent["required"])
    assert not [f for f in new if models.GoldenRouteAgent.model_fields[f].is_required()]
    # api 1.47: CostEstimate.model_calls is inline too.
    calls = schemas["CostEstimate"]["properties"]["model_calls"]
    assert "repair" in calls["properties"] and "repair" not in calls["required"]
    assert not models.ModelCallEstimate.model_fields["repair"].is_required()
    assert set(calls["properties"]) == set(models.ModelCallEstimate.model_fields)
    counts = dict.fromkeys(("planning", "phrasing", "corroboration", "round_trip", "quality", "rubric"), 0)
    with pytest.raises(ValidationError, match="must not be null"):  # omitted, never null
        models.ModelCallEstimate(**counts, repair=None)
    # api 1.48: the headline's share, optional on Readiness, never null; a row resolved before it still reads
    readiness = schemas["Readiness"]
    assert "forecast_certified_or_defined_share" in readiness["properties"]
    assert "forecast_certified_or_defined_share" not in readiness["required"]
    assert not models.Readiness.model_fields["forecast_certified_or_defined_share"].is_required()
    old = {"schema_version": 1, "scope_id": "s", "scope_version": 1, "assets": 1, "no_metadata_access": 0,
           "certified_metric_views": 1, "tables_with_comments": 0, "pages": None, "agents": 0, "curated_sql": 0,
           "forecast_governed_or_trusted_share": {"value": 0.5, "label": "Proposed"}}
    assert "forecast_certified_or_defined_share" not in models.Readiness(**old).model_dump(mode="json")
    with pytest.raises(ValidationError, match="must not be null"):
        models.Readiness(**old, forecast_certified_or_defined_share=None)


def test_wi_ux2_18_the_uc_tables_match_the_engine_ddl():
    from genie_one_eval.store.ddl import BASELINES, FIX_APPLICATIONS, TABLES, VERIFICATIONS

    tables = {t["name"]: t for t in contract("uc/genie_one_eval.yaml")["tables"]}
    for table in (BASELINES, FIX_APPLICATIONS, VERIFICATIONS):
        assert table in TABLES
        spec = tables[table.name]
        assert [(c["name"], c["type"], c["nullable"]) for c in spec["columns"]] == [
            (c.name, c.type, c.nullable) for c in table.columns], table.name
        assert tuple(spec["primary_key"]) == tuple(table.primary_key), table.name


def test_wi_ux2_18_the_new_routes_are_the_contract_routes():
    contract("api/openapi.yaml")  # skips without the contracts
    assert UX2_IDS == sorted([
        "get /runs/{run_id}/changes", "post /runs/{run_id}/baseline",
        "post /runs/{run_id}/cancel", "post /recommendations/{recommendation_id}/applied",
        "post /recommendations/{recommendation_id}/retest", "post /recommendations/retest",
        "post /recommendations/retest/plan"])  # (the pre-walk review's 1.1)


def _resolved_parameters(document: dict, operation: dict) -> set[tuple]:
    out = set()
    for parameter in operation.get("parameters", []):
        if "$ref" in parameter:
            parameter = document["components"]["parameters"][parameter["$ref"].rsplit("/", 1)[-1]]
        out.add((parameter["name"], parameter["in"], parameter.get("required", False),
                 parameter["schema"].get("pattern")
                 or next((s.get("pattern") for s in parameter["schema"].get("anyOf", [])
                          if s.get("pattern")), None)))
    return out


@pytest.mark.parametrize(("method", "path"), UX2_ROUTES, ids=UX2_IDS)
def test_wi_ux2_18_each_new_route_declares_the_contract_parameters_responses_and_body(method, path):
    from backend.main import app

    document = contract("api/openapi.yaml")
    ours = app.openapi()["paths"][path][method]
    theirs = document["paths"][path][method]

    assert theirs["x-milestone"] == "M2"
    assert _resolved_parameters(app.openapi(), ours) == _resolved_parameters(document, theirs)
    assert set(ours["responses"]) == set(theirs["responses"])
    name = theirs["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
    assert ours["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].rsplit(
        "/", 1)[-1] == name.rsplit("/", 1)[-1]
    body = theirs.get("requestBody", {}).get("content", {}).get("application/json", {})
    ours_body = ours.get("requestBody", {}).get("content", {}).get("application/json", {})
    assert ours_body.get("schema", {}).get("$ref", "").rsplit("/", 1)[-1] == body.get(
        "schema", {}).get("$ref", "").rsplit("/", 1)[-1]


@pytest.mark.parametrize("flag", [None, "false", ""])
@pytest.mark.parametrize(("method", "path"), UX2_ROUTES, ids=UX2_IDS)
def test_wi_ux2_18_new_routes_return_404_with_the_flag_off(untouchable, method, path, flag):
    if flag is None:
        untouchable.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)

    assert _call(untouchable, method, path, ADMIN).status_code == 404
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), UX2_ROUTES, ids=UX2_IDS)
def test_wi_ux2_18_new_routes_refuse_outside_the_group_before_reading(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    assert _call(untouchable, method, path, OTHER).status_code == 403
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), UX2_ROUTES, ids=UX2_IDS)
def test_wi_ux2_18_a_group_member_reaches_each_new_route(g1e, method, path):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    assert _call(g1e, method, path, MEMBER).status_code == 404  # not 403; api 1.22 has no 501 here


@pytest.mark.parametrize(("method", "path"), [
    (m, p) for m, p in UX2_ROUTES
    if _DOC["paths"][p][m].get("x-filled-by", "").startswith("WI-UX2-19")])
def test_wi_ux2_18_the_wi_ux2_19_routes_are_built_and_a_failed_call_starts_nothing(untouchable, method, path):
    # api 1.22: no 501 any more; with every Databricks call failing, each is a 502 and no job starts.
    started = []
    untouchable.monkeypatch.setattr("backend.services.genie_one_eval_jobs.start_run",
                                    lambda *a, **k: started.append(a))
    response = _call(untouchable, method, path, ADMIN)

    assert response.status_code == 502
    validate_against(contract("api/openapi.yaml"), "ErrorResponse", response.json())
    assert "backend.services.genie_one_eval_store.execute" in untouchable.hits
    assert started == []


@pytest.mark.parametrize(("method", "url", "body"), [
    ("GET", "/runs/not-a-uuid/changes", None),
    ("GET", f"/runs/{rid(1)}/changes?with=not-a-uuid", None),
    ("POST", "/runs/not-a-uuid/baseline", None),
    ("POST", "/runs/not-a-uuid/cancel", None),
    ("POST", f"/recommendations/{'A' * 64}/applied", None),
    ("POST", f"/recommendations/{'a' * 63}/retest", None),
    ("POST", "/recommendations/retest", {}),
    ("POST", "/recommendations/retest", {"recommendation_ids": []}),
    ("POST", "/recommendations/retest", {"recommendation_ids": ["A" * 64]}),
    ("POST", "/recommendations/retest", {"recommendation_ids": ["a" * 64], "extra": 1}),
])
def test_wi_ux2_18_new_routes_validate_their_parameters_and_body_first(untouchable, method, url, body):
    response = untouchable.client.request(method, f"{PREFIX}{url}", headers=ADMIN, json=body)

    assert response.status_code == 422
    assert untouchable.hits == []

