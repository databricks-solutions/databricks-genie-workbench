"""Task 3: publication-aware, permission-filtered & performance-safe backend review read model tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from genie_one_eval.rules.published_results import (
    POLICY_VERSION,
    PUBLICATION_SCHEMA_VERSION,
    build_publication,
)
from genie_one_eval.scorers.prompts import CORRECTNESS, GROUNDEDNESS, REFERENCE_WRONG
from genie_one_eval.store.publication import commit_publication, stage_and_verify_publication

from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import (  # noqa: F401
    ADMIN,
    MEMBER,
    RUN_A,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import (
    insert_questions,
    insert_recommendation,
    insert_run,
    insert_score,
)
from backend.tests.test_cv2_turn_sources_and_errors import AGENT_CITED, _score

TABLE_CITED_OK = {
    "kind": "table_or_metric_view",
    "ref": "main.demo.flights_schedule",
    "label": "flights_schedule",
    "url": "/explore/data/main/demo/flights_schedule",
}
TABLE_CITED_SECRET = {
    "kind": "table_or_metric_view",
    "ref": "main.secret.restricted_table",
    "label": "restricted_table",
    "url": "/explore/data/main/secret/restricted_table",
}


def _obs_doc(
    run_id: str,
    qid: str,
    repeat: int,
    *,
    status: str = "completed",
    final_answer: str | None = "42",
    citations: list[dict] | None = None,
    trace_id: str | None = None,
    trace_status: str | None = "ok",
    error: dict | None = None,
    persona: str | None = None,
    turn: int | None = None,
    result: list[dict] | None = None,
) -> dict:
    doc: dict = {
        "schema_version": 1,
        "run_id": run_id,
        "question_id": qid,
        "repeat": repeat,
        "identity": "eval-id",
        "status": status,
        "asked_at": "2026-12-14T10:00:00+00:00",
        "polls": 1,
        "final_answer": final_answer,
        "citations": [] if citations is None else citations,
        "trace_id": trace_id if trace_id is not None else (f"trace-{qid}-{repeat}" if status == "completed" else None),
        "trace_status": trace_status if status == "completed" else None,
        "error": error,
        "persona": persona,
        "turn": turn,
    }
    if result is not None:
        doc["result"] = result
    return doc


def _insert_obs(
    wh,
    run_id: str,
    qid: str,
    repeat: int,
    doc: dict,
    *,
    persona: str = "base",
    turn: int = 0,
    run_as: str | None = None,
) -> None:
    wh.insert(
        "observations",
        run_id=run_id,
        question_id=qid,
        repeat=repeat,
        status=doc["status"],
        latency_ms=100,
        observation=json.dumps(doc),
        created_at="2026-12-14T10:00:00+00:00",
        persona=persona,
        run_as=run_as,
        turn=turn,
    )


def _insert_run(wh, run_id: str = RUN_A, *, repeats: int = 2) -> None:
    insert_run(wh, run_id)
    if repeats != 2:
        wh.db.execute("UPDATE runs SET repeats = ? WHERE run_id = ?", (repeats, run_id))


def _seed_clean_legacy_run(wh, run_id: str = RUN_A, qids: list[str] | None = None) -> None:
    qids = qids or ["q1", "q2"]
    _insert_run(wh, run_id, repeats=2)
    for qid in qids:
        wh.insert(
            "questions",
            run_id=run_id,
            question_id=qid,
            kind="target",
            question=f"What is metric for {qid}?",
            persona="base",
            expectations_json=json.dumps({"expected_facts": ["42"], "expected_answer": "42"}),
        )
        wh.insert("scores", **(_score(qid, "facts_match", "not_evaluable", reason="values_found") | {"run_id": run_id}))
        wh.insert("scores", **(_score(
            qid, "correctness", "pass",
            evidence={"schema_version": 1, "verdict": "pass", "verdicts": {"1": "pass", "2": "pass"},
                      "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
        ) | {"run_id": run_id, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
        for rep in (1, 2):
            _insert_obs(wh, run_id, qid, rep, _obs_doc(run_id, qid, rep, citations=[TABLE_CITED_OK]))
            wh.insert("scores", **(_score(qid, "facts_match", "not_evaluable", repeat=rep, reason="values_found") | {"run_id": run_id}))
            wh.insert("scores", **(_score(
                qid, "correctness", "pass", repeat=rep,
                evidence={"schema_version": 1, "verdict": "pass", "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
            ) | {"run_id": run_id, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))


def _commit_warehouse_publication(wh, run_id: str = RUN_A, *, status: str = "succeeded") -> str:
    """Build and commit a real Task 2A publication into the FakeWarehouse SQLite tables."""
    run = next(r for r in wh.rows("runs") if r["run_id"] == run_id)
    questions = [r for r in wh.rows("questions") if r["run_id"] == run_id]
    scores = [r for r in wh.rows("scores") if r["run_id"] == run_id]
    obs = [json.loads(r["observation"]) for r in wh.rows("observations") if r["run_id"] == run_id]
    diagnoses = [r for r in wh.rows("diagnoses") if r["run_id"] == run_id]
    recs = [r for r in wh.rows("recommendations") if r["run_id"] == run_id]

    batch = build_publication(
        run=run,
        status=status,
        questions=questions,
        scores=scores,
        observations=obs,
        diagnoses=diagnoses,
        recommendations=recs,
        published_at=datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC),
    )

    class _WarehouseStore:
        def get_run(self, rid):
            return next((r for r in wh.rows("runs") if r["run_id"] == rid), None)

        def stage_question_results(self, rows):
            for r in rows:
                wh.insert("question_evaluation_results", **{
                    k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()
                })

        def stage_run_measures(self, rows):
            for r in rows:
                wh.insert("run_evaluation_results", **{
                    k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()
                })

        def question_evaluation_results(self, rid, *, publication_id):
            rows = [
                r for r in wh.rows("question_evaluation_results")
                if r["run_id"] == rid and r["publication_id"] == publication_id
            ]
            for r in rows:
                for k in ("counts_in_accuracy", "incomplete", "blocked", "held_out"):
                    r[k] = bool(r[k])
            return rows

        def run_evaluation_results(self, rid, *, publication_id):
            return [
                r for r in wh.rows("run_evaluation_results")
                if r["run_id"] == rid and r["publication_id"] == publication_id
            ]

        def update_run(self, rid, *, expected_publication_id=None, **cols):
            if expected_publication_id is not None:
                cur = wh.db.execute("SELECT publication_id FROM runs WHERE run_id = ?", (rid,)).fetchone()
                if cur is None or cur[0] != expected_publication_id:
                    return 0
            assignments = ", ".join(f"{k} = ?" for k in cols)
            wh.db.execute(f"UPDATE runs SET {assignments} WHERE run_id = ?", (*cols.values(), rid))
            wh.db.commit()
            return 1

    wh.db.execute(
        "UPDATE runs SET publication_required_version = ? WHERE run_id = ?",
        (PUBLICATION_SCHEMA_VERSION, run_id),
    )
    wh.db.commit()
    st = _WarehouseStore()
    commit_fields = stage_and_verify_publication(st, batch)
    commit_publication(st, run_id, commit_fields)
    return batch.publication_id


# ── 1. Authoritative publication routing & fail-closed integrity ──────────────────────────────────


def test_published_run_routes_authoritatively_across_all_surfaces_without_legacy_review_scans(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1", "q2"])
    # Make q1 fail correctness in the committed publication.
    wh.db.execute("DELETE FROM scores WHERE question_id = 'q1'")
    wh.insert("scores", **(_score("q1", "facts_match", "not_evaluable", reason="values_found") | {"run_id": RUN_A}))
    wh.insert("scores", **(_score(
        "q1", "correctness", "fail",
        evidence={"schema_version": 1, "verdict": "fail", "verdicts": {"1": "fail", "2": "fail"},
                  "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
    ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
    for rep in (1, 2):
        wh.insert("scores", **(_score("q1", "facts_match", "not_evaluable", repeat=rep, reason="values_found") | {"run_id": RUN_A}))
        wh.insert("scores", **(_score(
            "q1", "correctness", "fail", repeat=rep,
            evidence={"schema_version": 1, "verdict": "fail", "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
        ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))

    pub_id = _commit_warehouse_publication(wh, RUN_A)

    # Drift raw scores AFTER publication commit: published tables must win on all surfaces!
    wh.db.execute("UPDATE scores SET outcome = 'pass' WHERE question_id = 'q1' AND check_id = 'correctness'")

    wh.statements.clear()
    recs_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN)
    assert recs_resp.status_code == 200, recs_resp.text
    recs_body = recs_resp.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", recs_body)
    assert recs_body["publication"] == {"source": "published", "publication_id": pub_id, "policy_version": POLICY_VERSION, "reason": None}
    assert recs_body["review"]["derived_legacy"] is False
    assert recs_body["review"]["state"] == "complete"
    assert recs_body["review"]["clean_confirmed"] is False
    assert recs_body["review"]["question_count"] == 1
    assert recs_body["review"]["incomplete_count"] == 0
    assert recs_body["review"]["items"][0]["question_id"] == "q1"
    assert [r["code"] for r in recs_body["review"]["items"][0]["reasons"]] == ["check_answer_difference"]
    # Committed published read must NOT scan raw `scores` table!
    assert not any("FROM `c`.`s`.`scores`" in stmt for stmt in wh.statements), wh.statements

    # Scorecard uses committed published accuracy (1/2 = 0.5, NOT drifted 2/2 = 1.0!).
    sc_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/scorecard", headers=ADMIN)
    assert sc_resp.status_code == 200
    sc_body = sc_resp.json()
    validate_against(contract("api/openapi.yaml"), "Scorecard", sc_body)
    assert sc_body["publication"]["source"] == "published"
    acc = next(m for m in sc_body["measures"] if m["id"] == "answer_accuracy")
    assert (acc["evaluable"], acc["total"], acc["value"], acc["failed_question_ids"]) == (2, 2, 0.5, ["q1"])

    # RunDetail & QuestionDetail agree with committed publication.
    rd_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}", headers=ADMIN)
    assert rd_resp.status_code == 200
    rd_body = rd_resp.json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", rd_body)
    assert rd_body["publication"]["source"] == "published"
    q1_summary = next(q for q in rd_body["questions"] if q["question_id"] == "q1")
    assert q1_summary["answer_outcome"] == "fail"

    qd_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q1", headers=ADMIN)
    assert qd_resp.status_code == 200
    qd_body = qd_resp.json()
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", qd_body)
    assert qd_body["publication"]["source"] == "published"
    assert qd_body["answer_outcome"] == "fail"
    assert [r["code"] for r in qd_body["review_findings"]] == ["check_answer_difference"]


def test_required_missing_and_tampered_publications_fail_closed_never_fall_back_to_legacy(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1"])

    # Case A: publication_required_version set, publication_id NULL on terminal run -> publication_missing.
    wh.db.execute("UPDATE runs SET publication_required_version = ?, publication_id = NULL WHERE run_id = ?",
                  (PUBLICATION_SCHEMA_VERSION, RUN_A))
    wh.db.commit()
    for path in (
        f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true",
        f"/api/genie-one-eval/runs/{RUN_A}/scorecard",
        f"/api/genie-one-eval/runs/{RUN_A}/questions/q1",
    ):
        resp = g1e.client.get(path, headers=ADMIN)
        assert resp.status_code == 200
        body = resp.json()
        assert body["publication"]["source"] == "unavailable"
        assert body["publication"]["reason"] == "publication_missing"

    recs_body = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    assert recs_body["review"]["state"] == "unavailable"
    assert recs_body["review"]["clean_confirmed"] is False
    assert recs_body["review"]["question_count"] is None
    assert recs_body["review"]["incomplete_count"] is None
    assert recs_body["review"]["items"] == []

    sc_body = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/scorecard", headers=ADMIN).json()
    assert sc_body["ready"] is False and sc_body["measures"] == []

    qd_body = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q1", headers=ADMIN).json()
    assert "review_findings" not in qd_body
    assert qd_body["answer_outcome"] is None

    # Case B: committed publication tampered after commit -> integrity_digest_mismatch, fail closed!
    _commit_warehouse_publication(wh, RUN_A)
    wh.db.execute(
        "UPDATE question_evaluation_results SET findings_json = ? WHERE run_id = ? AND question_id = 'q1'",
        (json.dumps([{"direction": "investigate", "code": "verify_claims"}]), RUN_A),
    )
    recs_tampered = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    assert recs_tampered["publication"]["source"] == "unavailable"
    assert recs_tampered["publication"]["reason"] == "integrity_digest_mismatch"
    assert recs_tampered["review"]["state"] == "unavailable"
    assert recs_tampered["review"]["clean_confirmed"] is False
    assert recs_tampered["review"]["items"] == []


# ── 2. Opt-in zero-overhead include_review=false & O batched legacy cost ───────────────────────


def test_include_review_default_off_omits_review_and_adds_zero_queries_and_legacy_is_batched(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, [f"q{i}" for i in range(1, 11)])

    wh.statements.clear()
    default_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations", headers=ADMIN)
    assert default_resp.status_code == 200
    default_body = default_resp.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", default_body)
    assert "review" not in default_body
    assert "publication" not in default_body
    default_stmts = len(wh.statements)

    wh.statements.clear()
    review_resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN)
    assert review_resp.status_code == 200
    review_body = review_resp.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", review_body)
    assert review_body["publication"]["source"] == "legacy"
    assert review_body["review"]["derived_legacy"] is True
    assert review_body["review"]["state"] == "complete"
    assert review_body["review"]["clean_confirmed"] is True
    assert review_body["review"]["question_count"] == 0
    assert review_body["review"]["incomplete_count"] == 0
    # Batched O overhead across 10 questions: MUST NOT loop per question!
    assert len(wh.statements) - default_stmts <= 4, wh.statements


# ── 3. reference_wrong@5 parity between run_recommendations & question_detail ─────────────────────


@pytest.mark.parametrize("pick,second,expected_code", [
    ("genie_one_correct", {}, "review_expectation"),
    ("both_right", {}, "clarify_question"),
    ("reference_right", {}, "check_calculation"),
    ("genie_one_correct", {"trace_id": "trace-q-1"}, "check_calculation"),  # duplicate trace
    ("both_right", {"trace_status": "failed"}, "check_calculation"),
    ("both_right", {"question_id": "other"}, "check_calculation"),
    ("both_right", {"repeat": 1}, "check_calculation"),
])
def test_reference_wrong_parity_between_recommendations_and_question_detail(g1e, pick, second, expected_code):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    wh.insert(
        "questions", run_id=RUN_A, question_id="q", kind="target", question="Total?", persona="base",
        expectations_json=json.dumps({"reference_sql": "SELECT 42"}),
    )
    insert_score(wh, RUN_A, "q", "rows_match", "fail", reason="rows_differ")
    for rep in (1, 2):
        doc = _obs_doc(RUN_A, "q", rep, citations=[AGENT_CITED], trace_id=f"trace-q-{rep}")
        if rep == 2:
            doc.update(second)
        _insert_obs(wh, RUN_A, "q", rep, doc)
        wh.insert("scores", **(_score("q", "rows_match", "fail", repeat=rep, reason="rows_differ") | {"run_id": RUN_A}))
        wh.insert("scores", **(_score(
            "q", "reference_wrong", "pass", repeat=rep,
            evidence={"schema_version": 1, "pick": pick, "prompt": REFERENCE_WRONG.ref,
                      "prompt_hash": REFERENCE_WRONG.sha256, "rows_match": "rows_differ"},
        ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": REFERENCE_WRONG.ref, "trace_id": doc["trace_id"]}))

    qd = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q", headers=ADMIN).json()
    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    qd_codes = [r["code"] for r in qd["review_findings"]]
    recs_codes = [r["code"] for r in recs["review"]["items"][0]["reasons"]]
    assert qd_codes == recs_codes == [expected_code]
    assert [s["evidence"] for r in qd["repeats"] for s in r["scores"]
            if s["check_id"] == "reference_wrong"] == [{"pick": pick}] * 2


@pytest.mark.parametrize("pick", ["reference_wrong", "both_right", "unrecognized opinion", {"note": "unreviewed"}])
def test_authorized_detail_keeps_only_closed_judge_evidence(g1e, pick):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q"])
    note = "unreviewed judge commentary"
    for check, kind in (("reference_wrong", "ai"), ("context_sufficiency", "ai"),
                        ("rubric:one", "ai"), ("future_judge", "ai"), ("personal", "human"),
                        ("groundedness", "exact"), ("unexpected_note", "decision")):
        evidence = {"pick": pick, "rationale": note, "extra": {"message": note}}
        if check == "groundedness":  # An inconsistent kind must not clear an unrecognized reviewer payload.
            evidence = {"extra": {"message": note}}
        wh.insert("scores", **(_score("q", check, "fail", repeat=1, evidence=evidence) | {"grader_kind": kind}))
    response = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q", headers=ADMIN)
    assert response.status_code == 200
    detail = response.json()
    assert not detail.get("redaction") and detail["answer_outcome"] == "pass"
    assert note not in response.text
    scores = {s["check_id"]: s for s in detail["repeats"][0]["scores"]}
    assert scores["reference_wrong"]["evidence"] == (
        {"pick": pick} if pick in ("reference_wrong", "both_right") else None
    )
    for check in ("context_sufficiency", "rubric:one", "future_judge", "personal", "groundedness", "unexpected_note"):
        assert scores[check]["outcome"] == "fail" and scores[check]["evidence"] is None


# ── 4. Viewer redaction vs incomplete-observation separation ──────────────────────────────────────


def test_authorized_incomplete_ask_is_not_falsely_redacted_for_non_owner(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    for qid in ("q_ok", "q_err"):
        wh.insert(
            "questions", run_id=RUN_A, question_id=qid, kind="target", question=f"Q {qid}?", persona="base",
            expectations_json=json.dumps({"expected_facts": ["42"], "expected_answer": "42"}),
        )
    # q_ok fails correctness with readable citation; q_err has repeat 1 completed + repeat 2 errored (readable citations).
    wh.insert("scores", **(_score("q_ok", "facts_match", "fail") | {"run_id": RUN_A}))
    for rep in (1, 2):
        _insert_obs(wh, RUN_A, "q_ok", rep, _obs_doc(RUN_A, "q_ok", rep, citations=[TABLE_CITED_OK]))
        wh.insert("scores", **(_score("q_ok", "facts_match", "fail", repeat=rep) | {"run_id": RUN_A}))

    wh.insert("scores", **(_score("q_err", "facts_match", "pass") | {"run_id": RUN_A}))
    _insert_obs(wh, RUN_A, "q_err", 1, _obs_doc(RUN_A, "q_err", 1, citations=[TABLE_CITED_OK]))
    _insert_obs(wh, RUN_A, "q_err", 2, _obs_doc(
        RUN_A, "q_err", 2, status="error", final_answer=None, citations=[],
        error={"code": "timeout", "message": "timed out", "retryable": True},
    ))
    wh.insert("scores", **(_score("q_err", "facts_match", "pass", repeat=1) | {"run_id": RUN_A}))

    # Add a recommendation touching q_err: _visible_fix_questions MUST still withhold executable fix!
    rec_id = insert_recommendation(
        wh, RUN_A, lever="page", action="create_page", category="vague_context",
        target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["q_err"],
    )

    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, True))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref == TABLE_CITED_OK["ref"])

    resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=MEMBER)
    assert resp.status_code == 200
    body = resp.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", body)

    # Review: NOT withheld! q_err is counted as authorized incomplete, q_ok finding stays visible with known count.
    review = body["review"]
    assert review["state"] == "partial"
    assert review["clean_confirmed"] is False
    assert review["incomplete_count"] == 1
    assert review["question_count"] == 1
    assert [item["question_id"] for item in review["items"]] == ["q_ok"]

    # Executable fix on q_err MUST remain withheld (and its artifact/applied/retest blocked!).
    fix_rec = body["groups"][0]["levers"][0]["recommendations"][0]
    assert fix_rec["recommendation_id"] == rec_id
    assert fix_rec["proposed_content"] == redaction.WITHHELD_ARTIFACT
    art = g1e.client.get(f"/api/genie-one-eval/recommendations/{rec_id}/artifact", headers=MEMBER)
    assert art.status_code == 403


def test_withheld_question_hides_ids_counts_reasons_and_strips_question_detail_findings(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    for qid in ("q_public", "q_secret"):
        wh.insert(
            "questions", run_id=RUN_A, question_id=qid, kind="target", question=f"Q {qid}?", persona="base",
            expectations_json=json.dumps({"expected_facts": ["42"], "expected_answer": "42"}),
        )
        wh.insert("scores", **(_score(
            qid, "facts_match", "not_evaluable", reason="values_found",
        ) | {"run_id": RUN_A}))
        wh.insert("scores", **(_score(
            qid, "correctness", "fail",
            evidence={"schema_version": 1, "verdict": "fail", "rationale": f"secret rationale for {qid}",
                      "verdicts": {"1": "fail", "2": "fail"},
                      "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
        ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
        cited = TABLE_CITED_OK if qid == "q_public" else TABLE_CITED_SECRET
        for rep in (1, 2):
            _insert_obs(wh, RUN_A, qid, rep, _obs_doc(RUN_A, qid, rep, citations=[cited]))
            wh.insert("scores", **(_score(
                qid, "correctness", "fail", repeat=rep,
                evidence={"schema_version": 1, "verdict": "fail", "rationale": f"secret rationale for {qid}",
                          "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
            ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))

    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, True))
    readable = {TABLE_CITED_OK["ref"]}
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref in readable)

    resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=MEMBER)
    assert resp.status_code == 200
    body = resp.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", body)

    review = body["review"]
    assert review["state"] == "partial"
    assert review["clean_confirmed"] is False
    assert review["question_count"] is None  # never exposes restricted total by subtraction
    assert review["incomplete_count"] == 0
    assert [item["question_id"] for item in review["items"]] == ["q_public"]
    assert "q_secret" not in json.dumps(review)

    # QuestionDetail on q_secret strips review_findings, review_step, and evidence (including rationale).
    qd_secret = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q_secret", headers=MEMBER).json()
    assert qd_secret["redaction"] is not None
    assert "review_findings" not in qd_secret
    assert "review_step" not in qd_secret
    assert "secret rationale" not in json.dumps(qd_secret)
    assert all(s["evidence"] is None for r in qd_secret["repeats"] for s in r["scores"])

    # Revoke permission on q_public too -> ALL questions withheld -> state="unavailable", no items, no counts.
    readable.clear()
    resp2 = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=MEMBER)
    rev2 = resp2.json()["review"]
    assert rev2["state"] == "unavailable"
    assert rev2["clean_confirmed"] is False
    assert rev2["question_count"] is None
    assert rev2["incomplete_count"] is None
    assert rev2["items"] == []


def test_read_check_failure_and_missing_detail_fail_closed(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1"])

    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, True))

    def _boom(kind, ref):
        raise RuntimeError("UC timeout")

    monkeypatch.setattr(redaction, "viewer_can_read", _boom)
    resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=MEMBER)
    rev = resp.json()["review"]
    assert rev["state"] == "unavailable"
    assert rev["clean_confirmed"] is False
    assert rev["question_count"] is None
    assert rev["incomplete_count"] is None
    assert rev["items"] == []

    # Direct Redactor.recommendations with detail=None fails closed!
    settings = load_settings()
    raw_recs = results.run_recommendations(settings, RUN_A, include_review=True)
    redacted = redaction.Redactor(settings, RUN_A, None).recommendations(raw_recs, None)
    assert redacted.review is not None
    assert redacted.review.state == "unavailable"
    assert redacted.review.clean_confirmed is False
    assert redacted.review.question_count is None
    assert redacted.review.incomplete_count is None
    assert redacted.review.items == []


def test_conversation_turn_unreadable_citation_withholds_review_and_wrong_turns_emits_turn(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    wh.insert(
        "questions", run_id=RUN_A, question_id="conv1", kind="target", question="Start chat", persona="base",
        expectations_json=json.dumps({
            "turns": [
                {"turn": 1, "question": "Turn 1?", "expected_answer": "A"},
                {"turn": 2, "question": "Turn 2?", "expected_answer": "B"},
            ],
        }),
    )
    wh.insert("scores", **(_score(
        "conv1", "conversation", "fail",
        evidence={"schema_version": 1, "graded_turns": [1, 2], "wrong_turns": [2]},
    ) | {"run_id": RUN_A}))
    _insert_obs(wh, RUN_A, "conv1", 1, _obs_doc(RUN_A, "conv1", 1, turn=1, citations=[TABLE_CITED_OK]), turn=1)
    _insert_obs(wh, RUN_A, "conv1", 1, _obs_doc(RUN_A, "conv1", 1, turn=2, citations=[TABLE_CITED_SECRET]), turn=2)
    wh.insert("scores", **(_score("conv1", "correctness", "pass", repeat=0, turn=1) | {"run_id": RUN_A}))
    wh.insert("scores", **(_score("conv1", "correctness", "fail", repeat=0, turn=2) | {"run_id": RUN_A}))

    # Admin sees turn=2 failure on both question_detail and run_recommendations.
    admin_recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    admin_qd = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/conv1", headers=ADMIN).json()
    assert admin_recs["review"]["items"][0]["reasons"] == [{
        "direction": "investigate", "code": "review_failed_check", "check_id": "conversation",
        "asker_ref": "base", "repeat": None, "turn": 2, "answer_passed": None,
    }]
    assert admin_qd["review_findings"] == admin_recs["review"]["items"][0]["reasons"]

    # Non-owner who cannot read turn 2's secret citation gets conv1 withheld!
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, True))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref == TABLE_CITED_OK["ref"])
    member_recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=MEMBER).json()
    assert member_recs["review"]["state"] == "unavailable"
    assert member_recs["review"]["clean_confirmed"] is False
    assert member_recs["review"]["items"] == []
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: True)
    url = f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true"
    assert g1e.client.get(url, headers=MEMBER).json()["review"] == admin_recs["review"]


# ── 5. Holdout isolation, persona isolation, and positive-proof clean_confirmed ───────────────────


@pytest.mark.parametrize("published", [False, True])
def test_holdout_isolation_and_clean_confirmed_positive_proof(g1e, published):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    wh.insert(
        "questions", run_id=RUN_A, question_id="q_pub", kind="target", question="Public Q?", persona="base",
        expectations_json=json.dumps({"expected_facts": ["42"], "expected_answer": "42"}),
    )
    wh.insert(
        "questions", run_id=RUN_A, question_id="q_hold_inv", kind="target", question="Held-out Q1?", persona="base",
        expectations_json=json.dumps({"expected_facts": ["42"], "expected_answer": "42", "holdout": True}),
    )
    wh.insert(
        "questions", run_id=RUN_A, question_id="q_hold_bench", kind="target", question="Held-out Q2?", persona="base",
        expectations_json=json.dumps({"holdout": True}),
    )
    # q_pub passes; q_hold_inv fails answer (investigate -> suppressed in Fixes queue); q_hold_bench missing expectation (improve_benchmark -> allowed).
    wh.insert("scores", **(_score("q_pub", "facts_match", "pass") | {"run_id": RUN_A}))
    wh.insert("scores", **(_score("q_hold_inv", "facts_match", "fail") | {"run_id": RUN_A}))
    wh.insert("scores", **(_score("q_hold_bench", "facts_match", "not_evaluable", reason="no_expected_facts") | {"run_id": RUN_A}))
    for qid in ("q_pub", "q_hold_inv", "q_hold_bench"):
        for rep in (1, 2):
            _insert_obs(wh, RUN_A, qid, rep, _obs_doc(RUN_A, qid, rep, citations=[TABLE_CITED_OK]))
    if published:
        _commit_warehouse_publication(wh)

    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    rev = recs["review"]
    assert rev["derived_legacy"] is not published
    assert rev["holdout_present"] is True
    assert rev["clean_confirmed"] is False
    # Held-out investigate finding MUST NOT leak into Fixes queue; improve_benchmark is allowed.
    assert [item["question_id"] for item in rev["items"]] == ["q_hold_bench"]
    assert [r["code"] for r in rev["items"][0]["reasons"]] == ["add_expectation"]
    assert "question_label" not in rev["items"][0]
    assert "Held-out Q" not in json.dumps(recs)


def test_unresolved_proposal_blocks_clean_confirmed_even_with_zero_review_items(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1"])
    insert_recommendation(
        wh, RUN_A, lever="page", action="create_page", category="vague_context",
        target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["q1"],
    )
    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    assert recs["review"]["state"] == "complete"
    assert recs["review"]["items"] == []
    assert recs["review"]["clean_confirmed"] is False


def test_persona_isolation_surfaces_persona_failure_without_flipping_base(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    wh.insert(
        "questions", run_id=RUN_A, question_id="q1", kind="target", question="Revenue?", persona="base",
        expectations_json=json.dumps({"expected_facts": ["42"]}),
    )
    # base passes; persona:analyst fails!
    wh.insert("scores", **(_score("q1", "facts_match", "not_evaluable", reason="values_found") | {"run_id": RUN_A, "persona": "base"}))
    wh.insert("scores", **(_score(
        "q1", "correctness", "pass",
        evidence={"schema_version": 1, "verdict": "pass", "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256},
    ) | {"run_id": RUN_A, "persona": "base", "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
    _insert_obs(wh, RUN_A, "q1", 1, _obs_doc(RUN_A, "q1", 1, citations=[TABLE_CITED_OK], persona=None), persona="base")
    wh.insert("scores", **(_score("q1", "facts_match", "fail") | {"run_id": RUN_A, "persona": "analyst"}))
    _insert_obs(wh, RUN_A, "q1", 1, _obs_doc(RUN_A, "q1", 1, citations=[TABLE_CITED_OK], persona="analyst"), persona="analyst")

    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    rev = recs["review"]
    assert rev["clean_confirmed"] is False
    assert rev["items"] == [{
        "question_id": "q1",
        "question_label": "Revenue?",
        "primary": "investigate",
        "reasons": [{
            "direction": "investigate",
            "code": "check_answer_difference",
            "check_id": "facts_match",
            "asker_ref": "persona:analyst",
            "repeat": None,
            "turn": None,
            "answer_passed": None,
        }],
    }]
    # Base question detail stays pass!
    qd = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/q1", headers=ADMIN).json()
    assert qd["answer_outcome"] == "pass"
    assert qd["review_findings"] == []


@pytest.mark.parametrize("published", [False, True])
def test_review_requires_every_contributing_personas_citations(g1e, monkeypatch, published):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Revenue?",
              persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 42"}))
    for persona, outcome, citation in [("base", "pass", TABLE_CITED_OK), ("analyst", "fail", TABLE_CITED_SECRET)]:
        wh.insert("scores", **(_score("q1", "rows_match", outcome) | {"persona": persona}))
        obs = _obs_doc(RUN_A, "q1", 1, citations=[citation], persona=persona)
        _insert_obs(wh, RUN_A, "q1", 1, obs, persona=persona)
        second = _obs_doc(RUN_A, "q1", 2, citations=[TABLE_CITED_OK], persona=persona)
        _insert_obs(wh, RUN_A, "q1", 2, second, persona=persona)
    if published:
        _commit_warehouse_publication(wh)
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, True))
    url = f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true"
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: True)
    visible = g1e.client.get(url, headers=MEMBER).json()["review"]
    assert visible["question_count"] == 1 and "persona:analyst" in json.dumps(visible)
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref == TABLE_CITED_OK["ref"])
    hidden = g1e.client.get(url, headers=MEMBER).json()["review"]
    assert hidden["state"] == "unavailable" and not hidden["clean_confirmed"]
    assert hidden["items"] == [] and hidden["question_count"] is None and hidden["incomplete_count"] is None
    read = results.store.linked_asks
    monkeypatch.setattr(results.store, "linked_asks", lambda *a, **kw: [
        row for row in read(*a, **kw) if (row["persona"], row["repeat"]) != ("analyst", 1)
    ])
    assert g1e.client.get(url, headers=MEMBER).json()["review"] == hidden


@pytest.mark.parametrize("published", [False, True])
def test_passing_conversation_keeps_secondary_citation_failure_on_its_turn(g1e, published):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    turns = [{"turn": n, "question": f"Turn {n}?", "expected_answer": "42"} for n in (1, 2)]
    turns[1]["expected_sources"] = [{"kind": "agent", "ref": AGENT_CITED["ref"]}]
    wh.insert("questions", run_id=RUN_A, question_id="c1", kind="conversation", question="Start", persona="base",
              expectations_json=json.dumps({"turns": turns}))
    wh.insert("scores", **_score("c1", "conversation", "pass",
                                 evidence={"schema_version": 1, "graded_turns": [1, 2], "wrong_turns": []}))
    for n in (1, 2):
        _insert_obs(wh, RUN_A, "c1", 1, _obs_doc(RUN_A, "c1", 1, turn=n, citations=[TABLE_CITED_OK]), turn=n)
        for repeat in (0, 1):
            wh.insert("scores", **_score("c1", "correctness", "pass", turn=n, repeat=repeat))
    for repeat in (0, 1):
        wh.insert("scores", **_score("c1", "citation_match", "fail", turn=2, repeat=repeat))
    if published:
        _commit_warehouse_publication(wh)
    url = f"/api/genie-one-eval/runs/{RUN_A}"
    review = g1e.client.get(url + "/recommendations?include_review=true", headers=ADMIN).json()["review"]
    detail = g1e.client.get(url + "/questions/c1", headers=ADMIN).json()
    assert detail["conversation"]["outcome"] == "pass"
    assert not review["clean_confirmed"] and review["question_count"] == 1
    assert review["items"][0]["reasons"] == detail["review_findings"]
    assert [(r["turn"], r["check_id"]) for r in detail["review_findings"]] == [(2, "citation_match")]
    if not published:
        wh.db.execute("DELETE FROM scores WHERE check_id='citation_match' AND repeat=0")
        wh.db.execute("UPDATE scores SET trace_id='different-attempt' WHERE check_id='citation_match'")
        wh.db.commit()
        queue = g1e.client.get(url + "/recommendations?include_review=true", headers=ADMIN).json()["review"]
        detail = g1e.client.get(url + "/questions/c1", headers=ADMIN).json()
        assert not queue["clean_confirmed"] and not queue["items"]
        assert not detail.get("review_findings")


def test_post_commit_insertion_cannot_create_an_official_proposal_or_question_link(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1"])
    _commit_warehouse_publication(wh)
    rec = insert_recommendation(
        wh, RUN_A, lever="page", action="create_page", category="vague_context",
        target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["q1"],
    )
    url = f"/api/genie-one-eval/runs/{RUN_A}"
    for suffix in ("", "?include_review=true"):
        body = g1e.client.get(url + "/recommendations" + suffix, headers=ADMIN).json()
        assert body["groups"] == [] and rec not in json.dumps(body)
    assert g1e.client.get(url, headers=ADMIN).json()["run"]["fixes_waiting"] == {}
    assert g1e.client.get("/api/genie-one-eval/runs", headers=ADMIN).json()[0]["fixes_waiting"] == {}
    assert g1e.client.get(url + "/questions/q1", headers=ADMIN).json()["recommendation_ids"] == []
    proposal = f"/api/genie-one-eval/recommendations/{rec}"
    assert g1e.client.get(proposal + "/artifact", headers=ADMIN).status_code == 404
    assert g1e.client.post(proposal + "/applied", headers=ADMIN).status_code == 404
    assert wh.rows("fix_applications") == []


def test_published_proposal_id_does_not_authorize_replaced_content(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_A, ["q1"])
    rec = insert_recommendation(
        wh, RUN_A, lever="page", action="create_page", category="vague_context",
        target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["q1"],
    )
    _commit_warehouse_publication(wh)
    assert rec in json.loads(wh.rows("question_evaluation_results")[0]["proposal_ids_json"])
    wh.db.execute("UPDATE recommendations SET proposed_content='late replacement'")
    wh.db.commit()
    url = f"/api/genie-one-eval/runs/{RUN_A}"
    body = g1e.client.get(url + "/recommendations?include_review=true", headers=ADMIN).json()
    assert not body["ready"] and not body["review"]["clean_confirmed"] and body["groups"] == []
    assert g1e.client.get(url, headers=ADMIN).json()["run"]["fixes_waiting"] is None
    assert g1e.client.get("/api/genie-one-eval/runs", headers=ADMIN).json()[0]["fixes_waiting"] is None
    assert g1e.client.get(url + "/questions/q1", headers=ADMIN).json()["recommendation_ids"] == []


# ── 6. End-to-end Flight Year 1 & Year 2 review projection over HTTP ──────────────────────────────


@pytest.mark.parametrize("repeat_proof", [True, False])
def test_flight_year_1_and_2_surface_both_review_items_without_masking(g1e, repeat_proof):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=2)
    wh.insert(
        "questions", run_id=RUN_A, question_id="flight_year_1", kind="target",
        question="How many flights operated in the first year?", persona="base",
        expectations_json=json.dumps({
            "expected_facts": ["8"],
            "expected_answer": "Eight flights operated in the first year (8). 12 total scheduled.",
            "expected_sources": [{"kind": "agent", "ref": AGENT_CITED["ref"]}],
        }),
    )
    wh.insert(
        "questions", run_id=RUN_A, question_id="flight_year_2", kind="target",
        question="How many flights operated in the second year?", persona="base",
        expectations_json=json.dumps({}),
    )
    # Facts_match values_found, correctness fail, citation_match fail -> BOTH check_answer_difference AND compare_sources!
    wh.insert("scores", **(_score("flight_year_1", "facts_match", "not_evaluable", reason="values_found") | {"run_id": RUN_A}))
    wh.insert("scores", **(_score(
        "flight_year_1", "correctness", "fail",
        evidence={"schema_version": 1, "verdict": "fail", "prompt": CORRECTNESS.ref, "prompt_hash": CORRECTNESS.sha256,
                  **({"verdicts": {"1": "fail", "2": "fail"}} if repeat_proof else {})},
    ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
    wh.insert("scores", **(_score(
        "flight_year_1", "citation_match", "fail", reason="expected_source_not_cited",
    ) | {"run_id": RUN_A}))
    # No ground truth + groundedness fail -> BOTH add_expectation AND verify_claims!
    wh.insert("scores", **(_score("flight_year_2", "facts_match", "not_evaluable", reason="no_expected_facts") | {"run_id": RUN_A}))
    wh.insert("scores", **(_score("flight_year_2", "correctness", "not_evaluable", reason="no_expected_facts") | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": CORRECTNESS.ref}))
    wh.insert("scores", **(_score(
        "flight_year_2", "groundedness", "fail",
        evidence={"schema_version": 1, "verdict": "fail", "prompt": GROUNDEDNESS.ref, "prompt_hash": GROUNDEDNESS.sha256},
    ) | {"run_id": RUN_A, "grader_kind": "ai", "grader_ref": GROUNDEDNESS.ref}))
    for qid in ("flight_year_1", "flight_year_2"):
        for rep in (1, 2):
            _insert_obs(wh, RUN_A, qid, rep, _obs_doc(RUN_A, qid, rep, citations=[TABLE_CITED_OK]))

    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}/recommendations?include_review=true", headers=ADMIN).json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", recs)
    assert recs["groups"] == []
    assert recs["review"]["state"] == ("complete" if repeat_proof else "partial")
    assert recs["review"]["incomplete_count"] == (0 if repeat_proof else 1)
    assert recs["review"]["clean_confirmed"] is False
    assert recs["review"]["question_count"] == 2
    by_q = {item["question_id"]: item for item in recs["review"]["items"]}
    assert [r["code"] for r in by_q["flight_year_1"]["reasons"]] == ["check_answer_difference", "compare_sources"]
    assert by_q["flight_year_1"]["reasons"][1]["answer_passed"] is False
    assert by_q["flight_year_2"]["primary"] == "improve_benchmark"
    assert [r["code"] for r in by_q["flight_year_2"]["reasons"]] == ["add_expectation", "verify_claims"]
