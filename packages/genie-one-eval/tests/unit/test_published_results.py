"""Unit and offline pipeline tests for authoritative evaluation publication (Task 2A).

Covers:
- Pure builder `rules/published_results.py::build_publication` and `verify_publication_integrity`
- Flight Year 1 + Flight Year 2 through the real offline `grade -> publish` pipeline
- Every answer basis (`rows_match`, `facts_match`, `correctness`, `conversation`, `persona_outcome`, `None`)
- Inclusion & cohort boundaries (`overall`, `level:*`, `holdout`, `must_never_break`, `control`, `persona:<id>`)
- Unknown-is-never-zero invariant (`denominator == 0 => value is None` with explicit `unknown_reason`)
- Leak-free guarantee (no raw judge text, personal feedback, or hidden examples in published rows)
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.recommendation import (
    Evidence,
    ExpectedEffect,
    Prerequisites,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.pipeline import RunConfig, Services, build_services, run_phase
from genie_one_eval.rules.published_results import (
    NO_PROPOSAL_REASONS,
    POLICY_VERSION,
    PUBLICATION_SCHEMA_VERSION,
    build_publication,
    verify_publication_integrity,
)
from genie_one_eval.rules.review import REVIEW_HASH, REVIEW_REF
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import QUESTIONS
from genie_one_eval.store.fake import FakeFiles, FakeSqlEngine
from genie_one_eval.store.publication import read_committed_publication

from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401

T0 = datetime(2026, 12, 14, 10, 0, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 14, 11, 0, 0, tzinfo=timezone.utc)


def _run(run_id: str = "run-1", *, status: str = "succeeded", repeats: int = 2, config: dict | None = None) -> dict:
    return {
        "run_id": run_id,
        "scope": "demo-airline",
        "scope_id": "demo-airline",
        "scope_version": 1,
        "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/demo.yaml",
        "question_set_version": "a" * 64,
        "benchmark_version": 1,
        "status": status,
        "phase": "publish",
        "triggered_by": "tester@example.com",
        "eval_identity": "group",
        "repeats": repeats,
        "started_at": T0,
        "finished_at": T0,
        "config_json": json.dumps({"schema_version": 1, **(config or {})}),
    }


def _q(run_id: str, qid: str, expectations: dict | None = None, *, kind: str = "target", text: str = "Q?") -> dict:
    return {
        "run_id": run_id,
        "question_id": qid,
        "kind": kind,
        "question": text,
        "expectations_json": json.dumps({"schema_version": 1, **expectations}) if expectations is not None else None,
        "persona": "default",
    }


def _obs(run_id: str, qid: str, repeat: int = 1, *, status: str = "completed",
         persona: str | None = None, turn: int | None = None, error: ObservationError | None = None,
         trace_id: str | None = None) -> Observation:
    return Observation(
        run_id=run_id, question_id=qid, repeat=repeat, identity="group", status=status, polls=1,
        final_answer="answer" if status == "completed" else None,
        error=error, asked_at=T0, persona=persona, turn=turn,
        trace_id=trace_id, trace_status="ok" if trace_id else None,
    )


def _measure(published, cohort: str, measure_id: str = "answer_accuracy", asker_ref: str = "base") -> dict:
    matches = [
        r for r in published.measure_rows
        if r["cohort"] == cohort and r["measure_id"] == measure_id and r["asker_ref"] == asker_ref
    ]
    assert len(matches) == 1, f"expected 1 measure for ({cohort}, {asker_ref}, {measure_id}), got {matches}"
    return matches[0]


def _qrow(published, qid: str, asker_ref: str = "base") -> dict:
    matches = [r for r in published.question_rows if r["question_id"] == qid and r["asker_ref"] == asker_ref]
    assert len(matches) == 1, f"expected 1 row for ({qid}, {asker_ref}), got {matches}"
    return matches[0]


# --- Pure builder & edge cases ----------------------------------------------


def test_build_publication_flight_year_1_and_year_2_decisions_and_leak_freedom():
    run_id = "run-flight"
    run = _run(run_id)
    questions = [
        _q(run_id, "q-y1", {
            "expected_facts": ["Year 1 revenue $12.4M"],
            "expected_sources": ["table:main.airline.flights"],
        }, text="Flight Year 1 revenue?"),
        _q(run_id, "q-y2", {}, text="Flight Year 2 revenue?"),
    ]
    observations = [_obs(run_id, q, r, trace_id=f"tr-{q}-{r}") for q in ("q-y1", "q-y2") for r in (1, 2)]
    scores = [
        Score(run_id=run_id, question_id="q-y1", repeat=0, check_id="facts_match", outcome="fail",
              reason="facts_missing", rationale="JUDGE_SECRET_Y1", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-y1", repeat=1, check_id="facts_match", outcome="fail",
              reason="facts_missing", trace_id="tr-q-y1-1", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-y1", repeat=2, check_id="facts_match", outcome="fail",
              reason="facts_missing", trace_id="tr-q-y1-2", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-y1", repeat=0, check_id="citation_match", outcome="fail",
              reason="missing_expected_source", grader_kind="exact", grader_ref="exact.citation_match@1"),
        Score(run_id=run_id, question_id="q-y2", repeat=0, check_id="groundedness", outcome="fail",
              reason="unsupported_claim", rationale="JUDGE_SECRET_Y2", grader_kind="ai", grader_ref="ai.groundedness@1"),
    ]
    diagnoses = [
        Diagnosis(
            run_id=run_id,
            question_id="q-y2",
            step=6,
            category="unsupported_claim",
            owner_role="source_owner",
            asset_ref=None,
            reason="PERSONAL_FEEDBACK_DO_NOT_PUBLISH",
            confidence="ai",
            provisional=True,
            inconsistent=False,
            secondary=[],
        ),
    ]

    unplaced = {(run_id, "q-y1", "base"): "no_rule"}
    pub = build_publication(
        run=run, questions=questions, scores=scores, observations=observations,
        diagnoses=diagnoses, recommendations=[], published_at=T0, status="succeeded", unplaced=unplaced,
    )

    assert pub.policy_version == POLICY_VERSION
    assert pub.schema_version == PUBLICATION_SCHEMA_VERSION
    assert len(pub.publication_id) == 64

    y1 = _qrow(pub, "q-y1")
    assert y1["answer_basis"] == "facts_match"
    assert y1["answer_outcome"] == "fail"
    assert y1["counts_in_accuracy"] is True
    assert y1["non_verdict_reason"] is None
    assert y1["inclusion_reason"] == "included"
    assert y1["all_checks_outcome"] == "fail"
    assert y1["primary_review"] == "investigate"
    assert y1["no_proposal_reason"] == "no_rule"

    y2 = _qrow(pub, "q-y2")
    assert y2["answer_basis"] is None
    assert y2["answer_outcome"] is None
    assert y2["counts_in_accuracy"] is False
    assert y2["non_verdict_reason"] == "no_expectation"
    assert y2["inclusion_reason"] == "included"
    assert y2["all_checks_outcome"] == "fail"
    assert y2["primary_review"] == "improve_benchmark"
    assert y2["no_proposal_reason"] == "refused_unsupported_target"

    acc = _measure(pub, "overall", "answer_accuracy")
    assert (acc["status"], acc["numerator"], acc["denominator"], acc["total"], acc["value"]) == (
        "computed", 0, 1, 2, 0.0,
    )
    assert json.loads(acc["member_question_ids_json"]) == ["q-y1", "q-y2"]

    # Deterministic across published_at timestamps
    pub_later = build_publication(
        run=run, questions=questions, scores=scores, observations=observations,
        diagnoses=diagnoses, recommendations=[], published_at=T1, status="succeeded", unplaced=unplaced,
    )
    assert pub_later.publication_id == pub.publication_id
    assert pub_later.integrity_digest == pub.integrity_digest

    # Zero leaks of raw judge text or personal feedback
    serialized = json.dumps(list(pub.question_rows) + list(pub.measure_rows), default=str) + pub.meta_json
    assert "JUDGE_SECRET" not in serialized
    assert "PERSONAL_FEEDBACK" not in serialized

    # Self-integrity passes
    ok, reason = verify_publication_integrity(
        {**run, "publication_id": pub.publication_id, "publication_meta_json": pub.meta_json,
         "publication_required_version": pub.schema_version},
        pub.question_rows,
        pub.measure_rows,
    )
    assert (ok, reason) == (True, None)


def test_build_publication_cohorts_answer_bases_and_inclusions():
    run_id = "run-cohorts"
    run = _run(
        run_id,
        config={
            "contaminated": [{"question_id": "q-contam", "asset_ref": "table:main.s.t"}],
            "retest": {"schema_version": 1, "question_ids": ["q-cert", "q-conv"]},
        },
    )
    questions = [
        # Certified pass with missing citation (answer pass, all_checks fail)
        _q(run_id, "q-cert", {"reference_sql": "SELECT 1", "key_strength": "certified",
                              "expected_sources": ["table:main.s.t"]}),
        # Defined facts_match -> values_found -> correctness pass
        _q(run_id, "q-def", {"expected_facts": ["42"], "key_strength": "defined"}),
        # Multi-turn conversation fail
        _q(run_id, "q-conv", {"turns": [{"turn": 1, "question": "Follow up", "reference_sql": "SELECT 2"}],
                              "key_strength": "inferred"}, kind="conversation"),
        # Disputed rows_match reference -> improve_benchmark + disputed_reference
        _q(run_id, "q-disputed", {"reference_sql": "SELECT 3", "key_strength": "certified"}),
        # Contaminated question -> excluded from overall & level:*
        _q(run_id, "q-contam", {"reference_sql": "SELECT 4", "key_strength": "certified"}),
        # Held-out question -> excluded from overall & level:*, placed in holdout cohort
        _q(run_id, "q-holdout", {"reference_sql": "SELECT 5", "key_strength": "certified", "holdout": True}),
        # Draft / not_scored -> excluded from overall, placed in level:not_scored with value=None
        _q(run_id, "q-draft", {"expected_facts": ["draft"], "key_strength": "draft"}),
        # Must-never-break guard question -> excluded from overall, placed in must_never_break cohort
        _q(run_id, "q-mnb", {"reference_sql": "SELECT 6"}, kind="must_never_break"),
    ]
    observations = []
    for q in questions:
        qid = q["question_id"]
        if q["kind"] == "conversation":
            for r in (1, 2):
                observations.append(_obs(run_id, qid, r, turn=1, trace_id=f"tr-{qid}-{r}"))
        else:
            for r in (1, 2):
                observations.append(_obs(run_id, qid, r, trace_id=f"tr-{qid}-{r}"))
    # Persona asker observations on q-cert
    for r in (1, 2):
        observations.append(_obs(run_id, "q-cert", r, persona="analyst", trace_id=f"tr-p-{r}"))

    scores = [
        # q-cert: rows_match pass, citation_match fail
        Score(run_id=run_id, question_id="q-cert", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-cert", repeat=0, check_id="citation_match", outcome="fail",
              reason="missing_expected_source", grader_kind="exact", grader_ref="exact.citation_match@1"),
        # q-def: facts_match not_evaluable/values_found -> correctness pass
        Score(run_id=run_id, question_id="q-def", repeat=0, check_id="facts_match", outcome="not_evaluable",
              reason="values_found", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-def", repeat=0, check_id="correctness", outcome="pass",
              evidence={"verdicts": {"1": "pass", "2": "pass"}},
              grader_kind="ai", grader_ref="ai.correctness@1"),
        # q-conv: conversation fail
        Score(run_id=run_id, question_id="q-conv", repeat=0, check_id="conversation", outcome="fail",
              reason="turn_failed", grader_kind="exact", grader_ref="exact.conversation@2"),
        # q-disputed: rows_match fail + reference_wrong judge says reference_wrong
        Score(run_id=run_id, question_id="q-disputed", repeat=0, check_id="rows_match", outcome="fail",
              reason="rows_differ", grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-disputed", repeat=1, check_id="rows_match", outcome="fail",
              reason="rows_differ", trace_id="tr-q-disputed-1", grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-disputed", repeat=2, check_id="rows_match", outcome="fail",
              reason="rows_differ", trace_id="tr-q-disputed-2", grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-disputed", repeat=1, check_id="reference_wrong",
              outcome=judged_outcome("reference_wrong", pick="reference_wrong"),
              reason="reference_wrong", trace_id="tr-q-disputed-1",
              evidence={"schema_version": 1, "pick": "reference_wrong", "rows_match": "rows_differ",
                        "prompt": REVIEW_REF, "prompt_hash": REVIEW_HASH},
              grader_kind="ai", grader_ref=REVIEW_REF),
        Score(run_id=run_id, question_id="q-disputed", repeat=2, check_id="reference_wrong",
              outcome=judged_outcome("reference_wrong", pick="reference_wrong"),
              reason="reference_wrong", trace_id="tr-q-disputed-2",
              evidence={"schema_version": 1, "pick": "reference_wrong", "rows_match": "rows_differ",
                        "prompt": REVIEW_REF, "prompt_hash": REVIEW_HASH},
              grader_kind="ai", grader_ref=REVIEW_REF),
        # q-contam, q-holdout, q-mnb
        Score(run_id=run_id, question_id="q-contam", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-holdout", repeat=0, check_id="rows_match", outcome="fail",
              reason="rows_differ", grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-mnb", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
        # Persona asker score on q-cert
        Score(run_id=run_id, question_id="q-cert", repeat=0, check_id="persona_outcome", outcome="pass",
              persona="analyst", grader_kind="exact", grader_ref="exact.persona_outcome@1"),
    ]
    diagnoses = [
        Diagnosis(
            run_id=run_id,
            question_id="q-holdout",
            step=2,
            category="missing_context",
            owner_role="source_owner",
            asset_ref="table:main.s.t",
            reason="missing table context",
            confidence="exact",
            provisional=False,
            inconsistent=False,
            secondary=[],
        ),
    ]

    pub = build_publication(
        run=run, questions=questions, scores=scores, observations=observations,
        diagnoses=diagnoses, recommendations=[], published_at=T0, status="succeeded",
    )

    # Pass with missing citation separates answer_outcome from all_checks_outcome
    cert = _qrow(pub, "q-cert")
    assert (cert["answer_outcome"], cert["all_checks_outcome"], cert["counts_in_accuracy"]) == ("pass", "fail", True)

    # facts_match handoff to correctness
    qdef = _qrow(pub, "q-def")
    assert (qdef["answer_basis"], qdef["answer_outcome"], qdef["counts_in_accuracy"]) == ("facts_match", "pass", True)

    # Conversation
    conv = _qrow(pub, "q-conv")
    assert (conv["answer_basis"], conv["answer_outcome"], conv["counts_in_accuracy"]) == ("conversation", "fail", True)

    # Disputed reference
    disp = _qrow(pub, "q-disputed")
    assert disp["primary_review"] == "improve_benchmark"
    assert disp["no_proposal_reason"] == "disputed_reference"

    # Exclusions
    contam = _qrow(pub, "q-contam")
    assert (contam["inclusion_reason"], contam["counts_in_accuracy"], contam["non_verdict_reason"]) == (
        "excluded_contaminated", False, "contaminated",
    )
    holdout = _qrow(pub, "q-holdout")
    assert (holdout["inclusion_reason"], holdout["held_out"], holdout["counts_in_accuracy"], holdout["no_proposal_reason"]) == (
        "excluded_holdout", True, False, "held_out",
    )
    draft = _qrow(pub, "q-draft")
    assert (draft["inclusion_reason"], draft["counts_in_accuracy"], draft["non_verdict_reason"]) == (
        "excluded_not_scored", False, "not_scored_draft",
    )
    mnb = _qrow(pub, "q-mnb")
    assert (mnb["inclusion_reason"], mnb["counts_in_accuracy"], mnb["answer_outcome"]) == (
        "excluded_must_never_break", False, "pass",
    )
    persona_row = _qrow(pub, "q-cert", asker_ref="persona:analyst")
    assert (persona_row["answer_basis"], persona_row["answer_outcome"],
            persona_row["inclusion_reason"], persona_row["counts_in_accuracy"]) == (
        "persona_outcome", "pass", "excluded_persona", False,
    )

    # Distinct cohorts & exact question counts (never averaged percentages!)
    # overall included: q-cert (pass), q-def (pass), q-conv (fail), q-disputed (fail) -> 2/4 = 0.5
    overall = _measure(pub, "overall")
    assert (overall["numerator"], overall["denominator"], overall["total"], overall["value"]) == (2, 4, 4, 0.5)
    assert json.loads(overall["member_question_ids_json"]) == ["q-cert", "q-conv", "q-def", "q-disputed"]

    # level:certified: q-cert (pass), q-disputed (fail) -> 1/2 (contam & holdout excluded!)
    l_cert = _measure(pub, "level:certified")
    assert (l_cert["numerator"], l_cert["denominator"], l_cert["total"], l_cert["value"]) == (1, 2, 2, 0.5)

    # level:not_scored: q-draft -> 0 evaluable, value is None (unknown is NEVER 0!)
    l_draft = _measure(pub, "level:not_scored")
    assert (l_draft["status"], l_draft["numerator"], l_draft["denominator"], l_draft["value"]) == (
        "no_evaluable", None, 0, None,
    )
    assert l_draft["unknown_reason"] == "not_scored_draft"

    # holdout cohort
    m_holdout = _measure(pub, "holdout")
    assert (m_holdout["numerator"], m_holdout["denominator"], m_holdout["total"], m_holdout["value"]) == (0, 1, 1, 0.0)

    # must_never_break cohort
    m_mnb = _measure(pub, "must_never_break")
    assert (m_mnb["numerator"], m_mnb["denominator"], m_mnb["total"], m_mnb["value"]) == (1, 1, 1, 1.0)

    # control cohort (retest companions not in retest.question_ids: q-def, q-disputed -> 1/2)
    m_ctl = _measure(pub, "control")
    assert (m_ctl["numerator"], m_ctl["denominator"], m_ctl["total"], m_ctl["value"]) == (1, 2, 2, 0.5)
    assert json.loads(m_ctl["member_question_ids_json"]) == ["q-def", "q-disputed"]

    # persona cohort
    m_persona = _measure(pub, "persona:analyst", asker_ref="persona:analyst")
    assert (m_persona["numerator"], m_persona["denominator"], m_persona["total"], m_persona["value"]) == (1, 1, 1, 1.0)

    # Every no_proposal_reason is in closed set
    for row in pub.question_rows:
        assert row["no_proposal_reason"] is None or row["no_proposal_reason"] in NO_PROPOSAL_REASONS


def test_build_publication_zero_denominator_and_failed_run_never_publish_zero():
    run_id = "run-failed"
    run = _run(run_id, status="failed")
    questions = [_q(run_id, "q1", {"reference_sql": "SELECT 1"})]
    err = ObservationError(code="timeout", message="timed out", retryable=True)
    observations = [_obs(run_id, "q1", 1, status="error", error=err), _obs(run_id, "q1", 2, status="error", error=err)]

    pub = build_publication(
        run=run, questions=questions, scores=[], observations=observations,
        diagnoses=[], recommendations=[], published_at=T0, status="failed",
    )

    q1 = _qrow(pub, "q1")
    assert q1["answer_outcome"] is None
    assert q1["counts_in_accuracy"] is False
    assert q1["non_verdict_reason"] == "repeat_error"
    assert q1["incomplete"] is True
    assert q1["no_proposal_reason"] == "incomplete_evidence"

    acc = _measure(pub, "overall", "answer_accuracy")
    assert acc["status"] == "no_evaluable"
    assert acc["numerator"] is None
    assert acc["denominator"] == 0
    assert acc["value"] is None  # NEVER 0.0!
    assert acc["coverage"] == "unavailable"
    assert acc["unknown_reason"] == "all_repeats_errored"


def test_build_publication_links_proposal_ids_and_clears_no_proposal_reason():
    run_id = "run-rec"
    run = _run(run_id)
    questions = [_q(run_id, "q1", {"reference_sql": "SELECT 1"})]
    observations = [_obs(run_id, "q1", 1), _obs(run_id, "q1", 2)]
    scores = [
        Score(run_id=run_id, question_id="q1", repeat=0, check_id="rows_match", outcome="fail",
              reason="rows_differ", grader_kind="exact", grader_ref="exact.rows_match@1"),
    ]
    diagnoses = [
        Diagnosis(
            run_id=run_id,
            question_id="q1",
            step=2,
            category="missing_context",
            owner_role="source_owner",
            asset_ref="table:main.s.t",
            reason="missing table context",
            confidence="exact",
            provisional=False,
            inconsistent=False,
            secondary=[],
        ),
    ]
    rec_id = recommendation_id(run_id, "comment", "table:main.s.t", "missing_context")
    rec = Recommendation(
        recommendation_id=rec_id,
        run_id=run_id,
        category="missing_context",
        lever="comment",
        action="add_comment",
        target_ref="table:main.s.t",
        owner_role="source_owner",
        owner_ref="owner@example.com",
        proposed_content="COMMENT ON TABLE main.s.t IS 'Sales';",
        evidence=Evidence(category="missing_context", step=2, question_ids=["q1"], items=[]),
        expected_effect=ExpectedEffect(question_ids=["q1"]),
        reach="asset",
        prerequisites=Prerequisites(items=[]),
        confidence="Likely",
        verification_status="pending",
    )

    pub = build_publication(
        run=run, questions=questions, scores=scores, observations=observations,
        diagnoses=diagnoses, recommendations=[rec], published_at=T0, status="succeeded",
    )

    q1 = _qrow(pub, "q1")
    assert json.loads(q1["proposal_ids_json"]) == [rec_id]
    assert q1["no_proposal_reason"] is None

    fix_conf = _measure(pub, "overall", "fix_confidence")
    assert (fix_conf["status"], fix_conf["numerator"], fix_conf["denominator"], fix_conf["value"]) == (
        "computed", 1, 1, 1.0,
    )


def test_verify_publication_integrity_detects_tampering_and_invalid_invariants():
    run_id = "run-verify"
    run = _run(run_id)
    pub = build_publication(
        run=run,
        questions=[_q(run_id, "q1", {"reference_sql": "SELECT 1"})],
        scores=[Score(run_id=run_id, question_id="q1", repeat=0, check_id="rows_match", outcome="pass",
                      grader_kind="exact", grader_ref="exact.rows_match@1")],
        observations=[_obs(run_id, "q1", 1), _obs(run_id, "q1", 2)],
        diagnoses=[], recommendations=[], published_at=T0, status="succeeded",
    )
    committed_run = {**run, "publication_id": pub.publication_id, "publication_meta_json": pub.meta_json,
                     "publication_required_version": pub.schema_version}

    assert verify_publication_integrity(committed_run, pub.question_rows, pub.measure_rows) == (True, None)

    # Missing publication_id
    ok, reason = verify_publication_integrity({**committed_run, "publication_id": None}, pub.question_rows, pub.measure_rows)
    assert not ok and reason == "publication_id_missing"

    # Missing row -> count mismatch
    ok, reason = verify_publication_integrity(committed_run, (), pub.measure_rows)
    assert not ok and reason == "question_row_count_mismatch"

    # Tampered answer_outcome -> integrity digest mismatch
    tampered_q = ({**pub.question_rows[0], "answer_outcome": "fail"},)
    ok, reason = verify_publication_integrity(committed_run, tampered_q, pub.measure_rows)
    assert not ok and reason == "integrity_digest_mismatch"

    # Zero denominator with value=0.0 -> rejected
    bad_m = tuple(
        ({**m, "value": 0.0} if m["denominator"] == 0 else m)
        for m in pub.measure_rows
    )
    ok, reason = verify_publication_integrity(committed_run, pub.question_rows, bad_m)
    assert not ok and reason == "invalid_zero_denominator_value"

    # Unsupported schema_version -> rejected
    bad_meta = json.dumps({**json.loads(pub.meta_json), "schema_version": 99})
    ok, reason = verify_publication_integrity({**committed_run, "publication_meta_json": bad_meta},
                                              pub.question_rows, pub.measure_rows)
    assert not ok and reason == "unsupported_schema_version"


# --- Real offline pipeline: Flight Year 1 + Year 2 through grade -> publish ---


def test_offline_pipeline_grade_and_publish_flight_fixture_commits_authoritative_results():
    """End-to-end offline pipeline test: real `grade` + `publish` through SchemaGuard & CountingExecutor."""
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/flight.yaml",
                    repeats=2, llm_endpoint=None)
    files = FakeFiles()
    setup_store = Store(engine, "main", "genie_one_eval", files=files)
    run_id = "11111111-2222-4333-8444-555555555555"

    # Seed a prepared run marked with the current writer version.
    setup_store.create_run(
        run_id=run_id,
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/flight.yaml",
        triggered_by="tester@example.com",
        eval_identity="app",
        repeats=2,
        started_at=T0,
        config_json=json.dumps({"schema_version": 1}),
    )
    setup_store.update_run(run_id, scope="demo-airline", question_set_version="a" * 64,
                           publication_required_version=PUBLICATION_SCHEMA_VERSION)

    # Seed Flight Year 1 (expected facts + source) & Flight Year 2 (no expectations)
    setup_store.merge(QUESTIONS, [
        _q(run_id, "q-flight-y1", {
            "expected_facts": ["12400000"],
            "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.airline.flights_y1"}],
        }, text="Total flight revenue in Year 1?"),
        _q(run_id, "q-flight-y2", {}, text="Total flight revenue in Year 2?"),
    ])
    for qid, ans in (("q-flight-y1", "Total revenue was 9100000"), ("q-flight-y2", "Total revenue was 15000000")):
        for rep in (1, 2):
            setup_store.upsert_observation(
                Observation(run_id=run_id, question_id=qid, repeat=rep, identity="app", status="completed",
                            polls=1, final_answer=ans, asked_at=T0),
                created_at=T0,
            )

    before_stmts = len(engine.statements)
    services = build_services(engine, files, cfg)
    services.now = lambda: T1
    store = services.store
    # Run real grade, then real publish (guarded by SchemaGuard and counted by CountingExecutor)
    run_phase("grade", run_id, cfg, services)
    run_phase("publish", run_id, cfg, services)

    run_row = setup_store.get_run(run_id)
    assert run_row["status"] == "succeeded"
    assert run_row["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    assert run_row["publication_id"] and len(run_row["publication_id"]) == 64

    # Verify exact statement-count accounting (publish counted every statement including staging!)
    stored_stmts = json.loads(run_row["cost_json"])["warehouse_statements"]
    assert stored_stmts == len(engine.statements) - before_stmts - 1  # minus the setup_store.get_run read above

    # Read via committed publication reader
    committed = read_committed_publication(setup_store, run_id)
    assert committed.source == "published"
    assert committed.publication_id == run_row["publication_id"]
    assert committed.policy_version == POLICY_VERSION

    by_q = {r["question_id"]: r for r in committed.question_rows}
    assert set(by_q) == {"q-flight-y1", "q-flight-y2"}
    assert by_q["q-flight-y1"]["answer_basis"] == "facts_match"
    assert by_q["q-flight-y1"]["answer_outcome"] == "fail"
    assert by_q["q-flight-y1"]["counts_in_accuracy"] is True
    assert by_q["q-flight-y1"]["primary_review"] == "investigate"
    assert by_q["q-flight-y2"]["answer_basis"] is None
    assert by_q["q-flight-y2"]["answer_outcome"] is None
    assert by_q["q-flight-y2"]["counts_in_accuracy"] is False
    assert by_q["q-flight-y2"]["non_verdict_reason"] == "no_expectation"
    assert by_q["q-flight-y2"]["primary_review"] == "improve_benchmark"

    acc = next(m for m in committed.measure_rows if m["cohort"] == "overall" and m["measure_id"] == "answer_accuracy")
    assert (acc["status"], acc["numerator"], acc["denominator"], acc["total"], acc["value"]) == (
        "computed", 0, 1, 2, 0.0,
    )


def test_offline_pipeline_flight_with_fake_judge_matches_expected_findings_and_accuracy(local_mlflow):  # noqa: F811
    """Flight Q1 + Q2 through real offline grade -> publish with local_mlflow & Judge + MLflow parity."""
    from types import SimpleNamespace
    import mlflow
    import mlflow.genai
    from genie_one_eval.contracts.observation import Citation, Observation
    from genie_one_eval.contracts.question_set import ExpectedSource, Question
    from genie_one_eval.datasets.mlflow_uc import record
    from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta
    from genie_one_eval.scorers.ai import Judge
    from genie_one_eval.scorers.prompts import GROUNDEDNESS
    from genie_one_eval.scorers.prompts.registry import fake_registry
    from .test_s005_wiring import _link_experiment
    from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _config, _question_set, _start, _workspace

    q1 = Question(
        id="flight_year_1",
        question="Total flight revenue in Year 1?",
        expected_facts=["12400000"],
        expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.airline.flights_y1")],
    )
    q2 = Question(id="flight_year_2", question="Total flight revenue in Year 2?")
    w = _workspace()
    w.fake_files.files[QS_PATH] = _question_set(
        questions=[q1.model_dump(exclude_defaults=True), q2.model_dump(exclude_defaults=True)]
    )
    cfg = _config(repeats=1, llm_endpoint="synthetic")
    ensure_tables(w.engine, cfg.catalog, cfg.schema)  # explicit migration before the first marked run
    services = _start(w, config=cfg)
    store = services.store
    run_id = RUN_1
    store.create_run(
        run_id=run_id,
        question_set_ref=QS_PATH,
        triggered_by="tester@example.com",
        eval_identity="app",
        repeats=1,
        started_at=T0,
        config_json=json.dumps({"schema_version": 1}),
    )
    store.update_run(
        run_id,
        scope="demo-airline",
        question_set_version="b" * 64,
        publication_required_version=PUBLICATION_SCHEMA_VERSION,
    )
    store.upsert_questions(run_id, "target", [q1, q2])
    dataset = mlflow.genai.create_dataset(name="g1e_flight_eval", experiment_id=local_mlflow)
    _link_experiment(
        local_mlflow, store, dataset.merge_records([record(q1, "target"), record(q2, "target")]),
    )
    store.upsert_observation(
        Observation(
            run_id=run_id, question_id="flight_year_1", repeat=1, identity="app", status="completed",
            polls=1, final_answer="Total revenue was 9100000",
            citations=[Citation(kind="table_or_metric_view", ref="main.airline.other_table", label="other", url="")],
            asked_at=T0, completed_at=T1, elapsed_ms=100,
        ),
        created_at=T0,
    )
    store.upsert_observation(
        Observation(
            run_id=run_id, question_id="flight_year_2", repeat=1, identity="app", status="completed",
            polls=1, final_answer="Total revenue was 15000000 based on an unsupported guess",
            citations=[Citation(kind="table_or_metric_view", ref="main.airline.flights_y2", label="flights_y2", url="")],
            asked_at=T0, completed_at=T1, elapsed_ms=100,
        ),
        created_at=T0,
    )

    def _build_judge(client, model, prompt, text, *, run_id):
        def _eval(inputs):
            raw = str(inputs or "")
            if prompt == GROUNDEDNESS and "Year 2" in raw:
                return SimpleNamespace(
                    value="no", error=None, rationale="INTERNAL_JUDGE_RATIONALE_DO_NOT_LEAK",
                )
            return SimpleNamespace(value="yes", error=None, rationale="OK")
        return _eval

    services.now = lambda: T1
    services.metadata = FakeMetadataReader(
        tables={
            "main.airline.other_table": TableMeta(
                full_name="main.airline.other_table", kind="table", comment="Other airline table",
            ),
            "main.airline.flights_y2": TableMeta(
                full_name="main.airline.flights_y2", kind="table", comment="Year 2 flights table",
            ),
        }
    )
    services.judge = Judge(None, cfg.llm_endpoint, fake_registry(), build=_build_judge)
    run_phase("grade", run_id, cfg, services)
    run_phase("publish", run_id, cfg, services)

    committed = read_committed_publication(store, run_id)
    assert committed.source == "published"
    by_q = {r["question_id"]: r for r in committed.question_rows}
    q1_codes = [f["code"] for f in json.loads(by_q["flight_year_1"]["findings_json"])]
    q2_codes = [f["code"] for f in json.loads(by_q["flight_year_2"]["findings_json"])]
    assert "check_answer_difference" in q1_codes
    assert "compare_sources" in q1_codes
    assert "add_expectation" in q2_codes
    assert "verify_claims" in q2_codes
    assert all(json.loads(r["proposal_ids_json"]) == [] for r in committed.question_rows)
    assert "INTERNAL_JUDGE_RATIONALE_DO_NOT_LEAK" not in json.dumps(committed.question_rows, default=str)

    # Verify MLflow attempt-level trace parity: every trace_id in evidence_refs exists in MLflow
    for q_row in committed.question_rows:
        ev = json.loads(q_row["evidence_refs_json"])
        assert ev["traces"]
        for trace_id in ev["traces"]:
            trace = mlflow.get_trace(trace_id)
            assert trace is not None and trace.info.assessments

    acc = next(m for m in committed.measure_rows if m["cohort"] == "overall" and m["measure_id"] == "answer_accuracy")
    assert (acc["numerator"], acc["denominator"], acc["total"], acc["value"]) == (0, 1, 2, 0.0)


def test_offline_pipeline_conversation_scripted_turns_published_end_to_end():
    """Real run_phase('publish') on a kind='conversation' question forwards scripted_turns to build_publication."""
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/conv.yaml",
                    repeats=1, llm_endpoint=None)
    files = FakeFiles()
    setup_store = Store(engine, "main", "genie_one_eval", files=files)
    run_id = "11111111-2222-4333-8444-777777777777"
    setup_store.create_run(
        run_id=run_id, question_set_ref=cfg.question_set_ref, triggered_by="tester@example.com",
        eval_identity="app", repeats=1, started_at=T0, config_json=json.dumps({"schema_version": 1}),
    )
    setup_store.update_run(run_id, publication_required_version=PUBLICATION_SCHEMA_VERSION)
    setup_store.merge(QUESTIONS, [
        _q(run_id, "conv-1", {
            "expected_facts": ["100"],
            "turns": [{"ask": "Follow-up?", "expected_facts": ["200"]}],
        }, kind="conversation", text="First turn?"),
    ])
    setup_store.upsert_observation(
        Observation(
            run_id=run_id, question_id="conv-1", repeat=1, turn=1, identity="app", status="completed",
            polls=1, final_answer="100", asked_at=T0, trace_id="tr-conv-t1", trace_status="ok",
        ),
        created_at=T0,
    )
    setup_store.upsert_observation(
        Observation(
            run_id=run_id, question_id="conv-1", repeat=1, turn=2, identity="app", status="completed",
            polls=1, final_answer="999", asked_at=T0, trace_id="tr-conv-t2", trace_status="ok",
        ),
        created_at=T0,
    )
    setup_store.upsert_scores([
        Score(run_id=run_id, question_id="conv-1", repeat=0, check_id="conversation", outcome="fail",
              grader_kind="exact", grader_ref="exact.conversation@1", reason="turn_failed",
              evidence={"wrong_turns": [2]}),
        Score(run_id=run_id, question_id="conv-1", repeat=1, turn=1, check_id="facts_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.facts_match@1", trace_id="tr-conv-t1"),
        Score(run_id=run_id, question_id="conv-1", repeat=1, turn=2, check_id="facts_match", outcome="fail",
              grader_kind="exact", grader_ref="exact.facts_match@1", reason="missing_expected_facts",
              trace_id="tr-conv-t2"),
    ])

    services = build_services(engine, files, cfg)
    services.now = lambda: T1
    run_phase("publish", run_id, cfg, services)

    committed = read_committed_publication(setup_store, run_id)
    assert committed.source == "published"
    (q_row,) = committed.question_rows
    ev = json.loads(q_row["evidence_refs_json"])
    assert ev["turns"] == [1, 2]
    assert set(ev["traces"]) == {"tr-conv-t1", "tr-conv-t2"}
    assert len(ev["attempts"]) == 2
    findings = json.loads(q_row["findings_json"])
    wt = [f for f in findings if f["code"] == "review_failed_check" and f.get("check_id") == "conversation"]
    assert wt and [f.get("turn") for f in wt] == [2]


def test_build_publication_routing_cohort_unreadable_input_partial_and_persona_holdout():
    run_id = "run-edge-routing-0001"
    run = {"run_id": run_id, "repeats": 2, "config_json": json.dumps({"schema_version": 1})}
    questions = [
        _q(run_id, "q-routing", {"key_strength": "routing", "expected_facts": ["42"]}),
        _q(run_id, "q-draft", {"key_strength": "draft"}),
        {"run_id": run_id, "question_id": "q-bad-json", "kind": "target", "question": "?",
         "expectations_json": "{not-valid-json", "persona": None},
        _q(run_id, "q-holdout-persona", {"reference_sql": "SELECT 1", "holdout": True}),
    ]
    scores = [
        Score(run_id=run_id, question_id="q-routing", repeat=0, check_id="facts_match", outcome="fail",
              grader_kind="exact", grader_ref="exact.facts_match@1", reason="missing_expected_facts"),
        Score(run_id=run_id, question_id="q-holdout-persona", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q-holdout-persona", repeat=0, persona="analyst",
              check_id="persona_outcome", outcome="pass", grader_kind="exact", grader_ref="exact.persona_outcome@1"),
    ]
    observations = [
        _obs(run_id, "q-routing", 1),
        _obs(run_id, "q-routing", 2, status="error"),
        _obs(run_id, "q-holdout-persona", 1),
        _obs(run_id, "q-holdout-persona", 2),
        _obs(run_id, "q-holdout-persona", 1, persona="analyst"),
        _obs(run_id, "q-holdout-persona", 2, persona="analyst"),
    ]
    pub = build_publication(
        run=run, questions=questions, scores=scores, observations=observations,
        diagnoses=[Diagnosis(
            run_id=run_id, question_id="q-routing", step=4, category="missing_context",
            owner_role="source_owner", asset_ref=None, reason="missing", confidence="exact",
            provisional=False, inconsistent=False, secondary=[],
        )],
        recommendations=[], published_at=T0, status="partial",
    )
    meta = json.loads(pub.meta_json)
    assert meta["publication_status"] == "partial"

    by_pair = {(r["question_id"], r["asker_ref"]): r for r in pub.question_rows}
    # Routing is scored, NOT draft/not_scored!
    assert by_pair[("q-routing", "base")]["inclusion_reason"] == "included"
    assert by_pair[("q-routing", "base")]["answer_basis"] == "facts_match"
    assert by_pair[("q-routing", "base")]["answer_outcome"] == "fail"
    # Repeat 2 errored -> incomplete_evidence takes precedence; verify missing_context with asset_ref=None
    # maps to no_rule (not refused_unsupported_target) when evidence is complete!
    assert by_pair[("q-routing", "base")]["no_proposal_reason"] == "incomplete_evidence"
    pub_complete = build_publication(
        run=run,
        questions=[_q(run_id, "q-routing", {"key_strength": "routing", "expected_facts": ["42"]})],
        scores=[scores[0]],
        observations=[_obs(run_id, "q-routing", 1), _obs(run_id, "q-routing", 2)],
        diagnoses=[Diagnosis(
            run_id=run_id, question_id="q-routing", step=4, category="missing_context",
            owner_role="source_owner", asset_ref=None, reason="missing", confidence="exact",
            provisional=False, inconsistent=False, secondary=[],
        )],
        recommendations=[], published_at=T0, status="succeeded",
    )
    assert pub_complete.question_rows[0]["no_proposal_reason"] == "reason_unavailable"
    assert pub_complete.question_rows[0]["no_proposal_reason"] != "refused_unsupported_target"
    # Draft stays excluded_not_scored
    assert by_pair[("q-draft", "base")]["inclusion_reason"] == "excluded_not_scored"
    # Malformed expectations_json -> excluded_unreadable_input + unreadable_input incomplete reason
    bad_row = by_pair[("q-bad-json", "base")]
    assert bad_row["inclusion_reason"] == "excluded_unreadable_input"
    assert bad_row["non_verdict_reason"] == "unreadable_input"
    assert bad_row["incomplete"] is True
    assert "unreadable_input" in json.loads(bad_row["evidence_refs_json"])["incomplete_reasons"]

    cohorts = {(m["cohort"], m["measure_id"]): m for m in pub.measure_rows}
    assert ("level:routing", "answer_accuracy") in cohorts
    assert cohorts[("level:routing", "answer_accuracy")]["denominator"] == 1
    assert ("level:not_scored", "answer_accuracy") in cohorts
    assert cohorts[("level:not_scored", "answer_accuracy")]["denominator"] == 0
    # Holdout persona row is excluded from persona:analyst accuracy cohort
    assert ("persona:analyst", "answer_accuracy") not in cohorts
