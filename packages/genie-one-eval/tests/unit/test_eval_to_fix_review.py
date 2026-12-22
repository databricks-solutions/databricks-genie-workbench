"""Read-only review paths. A judge's binary result isn't the side it picked."""

from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.review import (
    CHOICES,
    IMPROVE_CODES,
    INVESTIGATE_CODES,
    REVIEW_HASH,
    REVIEW_REF,
    QuestionReview,
    ReviewReason,
    compare_scalar_claim,
    extract_scalar_claim,
    headline_matches_scalar_result,
    is_clean_confirmed,
    project_queue_review,
    review_findings,
    review_step,
)
from genie_one_eval.scorers.prompts import REFERENCE_WRONG

from .test_eval_to_fix import CASES, replay


def _scores(pick):
    return replay(CASES["responsible_query_unobserved"]["given"], pick).scores


def test_supported_review_version_tracks_the_actual_registered_prompt():
    assert (REVIEW_REF, REVIEW_HASH, CHOICES) == (REFERENCE_WRONG.ref, REFERENCE_WRONG.sha256, REFERENCE_WRONG.choices)


def test_saved_reviewer_choice_needs_trace_and_versioned_evidence():
    scores = _scores("both_right")
    reviewer, = [s for s in scores if s.repeat and s.check_id == "reference_wrong"]
    others = [s for s in scores if s is not reviewer and not (s.repeat and s.check_id == "rows_match")]
    rows, = [s for s in scores if s.repeat and s.check_id == "rows_match"]
    rows = rows.model_copy(update={"trace_id": "trace"})
    record = reviewer.model_copy(update={"trace_id": "trace", "evidence": {"schema_version": 1, **reviewer.evidence}})
    assert review_step([*others, rows, record], observed={1: "trace"}) == "clarify_question"
    for field in ("prompt_hash", "prompt", "rows_match", "schema_version"):
        incomplete = record.model_copy(update={"evidence": {k: v for k, v in record.evidence.items() if k != field}})
        assert review_step([*others, rows, incomplete], observed={1: "trace"}) == "investigate_answer"


@pytest.mark.parametrize("pick,step", [
    ("reference_wrong", "review_expectation"), ("genie_one_correct", "review_expectation"),
    ("both_right", "clarify_question"), ("reference_right", "investigate_answer"),
    ("neither", "investigate_answer"), ("none_of_these", "investigate_answer"),
    ("bogus", "investigate_answer"), (None, "investigate_answer"),
])
def test_route_is_not_the_binary_reading(pick, step):
    scores = _scores(pick)
    assert review_step(scores) == review_step(reversed(scores)) == step


@pytest.mark.parametrize("key,step", [
    ("omitted_refund_citation", "review_sources"), ("extra_support_is_not_a_substitute", "review_sources"),
    ("all_required_plus_support", "none"), ("sales_control", "none"),
    ("same_packet_different_snapshot", "investigate_answer"),
    ("net_result_gross_headline", "none"),  # matching rows can't identify a claim or its units
])
def test_review_does_not_infer_a_cause_from_hidden_labels(key, step):
    case = CASES[key]
    run = replay(case["given"], case.get("simulate"))
    assert review_step(run.scores) == step


def test_wrong_origin_or_missing_attempt_cannot_settle_a_dispute():
    observed = [s for s in _scores("both_right") if s.repeat > 0]
    judge, = [s for s in observed if s.check_id == "reference_wrong"]
    rest = [s for s in observed if s is not judge]
    for update in ({"persona": "other"}, {"run_id": "other"}, {"question_id": "other"}, {"turn": 2},
                   {"trace_id": "other"}, {"grader_ref": "other"}, {"outcome": "fail"},
                   {"evidence": {**judge.evidence, "prompt_hash": "old"}},
                   {"evidence": {"pick": ["both_right"]}}):
        assert review_step([*rest, judge.model_copy(update=update)]) == "investigate_answer"
    assert review_step(rest) == review_step([*observed, judge]) == "investigate_answer"
    assert review_step(observed, planned_repeats=2) == "investigate_answer"
    opposite = [s.model_copy(update={"repeat": 2}) for s in _scores("genie_one_correct") if s.repeat]
    assert review_step([*opposite, *observed]) == "investigate_answer"
    assert review_step([s for s in _scores("both_right") if not s.repeat]) != "clarify_question"


def test_substitution_with_matching_totals_is_not_a_reason_to_consolidate():
    source = CASES["omitted_refund_citation"]["given"]
    for cited in (["orders"], ["orders", "orders"]):
        result = replay({**source, "expected": ["refunds"], "cited": cited}, None)
        assert result.answer_right and review_step(result.scores) == "review_sources"
        assert not result.errors and not result.refusals
        assert not result.proposals


# --- Task 2: Pure review_findings projection & shared scalar headline helper ------------------------------

RUN_ID = "11111111-2222-4333-8444-555555555555"
ASKED_AT = datetime(2026, 12, 14, 10, 0, tzinfo=UTC)
DONE_AT = datetime(2026, 12, 14, 10, 0, 5, tzinfo=UTC)


def _score(
    check_id: str,
    outcome: str = "pass",
    *,
    repeat: int = 0,
    reason: str | None = None,
    grader_kind: str = "exact",
    grader_ref: str | None = None,
    evidence: dict | None = None,
    question_id: str = "q1",
    run_id: str = RUN_ID,
    persona: str | None = None,
    trace_id: str | None = None,
    turn: int | None = None,
) -> Score:
    return Score(
        run_id=run_id,
        question_id=question_id,
        repeat=repeat,
        check_id=check_id,
        outcome=outcome,
        reason=reason,
        grader_kind=grader_kind,
        grader_ref=grader_ref,
        evidence=evidence or {},
        persona=persona,
        trace_id=trace_id,
        turn=turn,
    )


def _scalar_obs(
    answer: str,
    cell,
    *,
    col_name: str = "total",
    col_type: str | None = "BIGINT",
    repeat: int = 1,
    question_id: str = "q1",
    run_id: str = RUN_ID,
    persona: str | None = None,
    trace_id: str | None = "trace-1",
    trace_status: str | None = "ok",
    status: str = "completed",
    path_reasons: list[str] | None = None,
    row_count: int = 1,
    rows_sample: list[list] | None = None,
    override_hash: str | None = None,
    citations: list | None = None,
    extra_result: bool = False,
) -> Observation:
    cols = [Column(name=col_name, type_text=col_type)]
    sample = [[cell]] if rows_sample is None else rows_sample
    digest = override_hash if override_hash is not None else rows_hash([c.model_dump() for c in cols], sample)
    res = QueryResult(item_id="item-1", columns=cols, row_count=row_count, rows_sample=sample, rows_hash=digest)
    results = [res, res] if extra_result else [res]
    return Observation(
        run_id=run_id,
        question_id=question_id,
        repeat=repeat,
        identity="group-1",
        status=status,
        asked_at=ASKED_AT,
        completed_at=DONE_AT if status == "completed" else None,
        polls=1,
        final_answer=answer,
        citations=citations or [],
        result=results,
        path_reasons=path_reasons,
        trace_id=trace_id,
        trace_status=trace_status,
        persona=persona,
    )


def test_closed_vocabulary_and_frozen_dataclasses():
    assert IMPROVE_CODES == frozenset({"add_expectation", "review_expectation", "clarify_question"})
    assert INVESTIGATE_CODES == frozenset({
        "check_answer_difference",
        "check_definition",
        "check_headline_mismatch",
        "compare_sources",
        "verify_claims",
        "check_calculation",
        "judge_disagreement",
        "saved_grade_difference",
        "review_failed_check",
    })
    assert IMPROVE_CODES.isdisjoint(INVESTIGATE_CODES)
    assert len(IMPROVE_CODES | INVESTIGATE_CODES) == 12

    reason = ReviewReason(
        direction="investigate",
        code="compare_sources",
        check_id="citation_match",
        asker_ref="base",
        answer_passed=True,
    )
    assert reason.to_dict() == {
        "direction": "investigate",
        "code": "compare_sources",
        "check_id": "citation_match",
        "asker_ref": "base",
        "answer_passed": True,
    }
    review = QuestionReview(
        question_id="q1",
        asker_ref="base",
        primary="investigate",
        reasons=(reason,),
        coverage="complete",
        incomplete=False,
        incomplete_reasons=(),
        blocked=False,
    )
    assert review.to_dict()["reasons"] == [reason.to_dict()]
    assert review.to_dict()["held_out"] is False

    # Fail closed on invalid direction/code pairing or repeat/turn <= 0.
    with pytest.raises(ValueError):
        ReviewReason(direction="improve_benchmark", code="verify_claims")
    with pytest.raises(ValueError):
        ReviewReason(direction="investigate", code="add_expectation")
    with pytest.raises(ValueError):
        ReviewReason(direction="investigate", code="check_headline_mismatch", repeat=0)
    with pytest.raises(ValueError):
        ReviewReason(direction="investigate", code="review_failed_check", turn=0)


def test_headline_matches_scalar_result_control_plain_bold_zero_and_abstentions():
    q_sales = "What were Northeast net sales on paid orders from January through March 2026?"

    # Matching control -> True; plain & bold mismatches -> False.
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were $4,200,000.", 4200000)) is True
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were $4,500,000.", 4200000)) is False
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were **$4,500,000**.", 4200000)) is False
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000)) is False
    assert headline_matches_scalar_result(q_sales, _scalar_obs("**$4,200,000**", 4200000)) is True

    # Zero handled explicitly (never falsy-skipped).
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$0", 0)) is True
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were $0.", 0)) is True
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$0", 50)) is False
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$50", 0)) is False

    # Plausibly rounded amounts -> abstain (None).
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were $4M.", 4200000)) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("Northeast net sales were $4.2M.", 4230000)) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$0", "0.5")) is None

    # Percentages -> abstain (None).
    assert headline_matches_scalar_result("What was gross margin?", _scalar_obs("42%", 42)) is None
    assert headline_matches_scalar_result("What was gross margin?", _scalar_obs("42", "42%")) is None

    # Dates and date-like columns -> abstain (None).
    assert headline_matches_scalar_result("What was the close date?", _scalar_obs("2026-03-31", "2026-03-31")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$20260331", 20260331, col_type="DATE")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$20260331", 20260331, col_type="TIMESTAMP")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$20260331", 20260331, col_name="close_date")) is None

    # Multiple numbers -> abstain (None).
    assert headline_matches_scalar_result(
        "How many flights operated?",
        _scalar_obs("10 scheduled, 8 operated", 8),
    ) is None

    # Negation and self-correction cues -> abstain (None).
    for ambiguous in (
        "Northeast net sales were not $4,200,000.",
        "Northeast net sales were $4,500,000 instead of $4,200,000.",
        "Correction: $4,500,000.",
        "Actually $4,500,000.",
        "$4,500,000 rather than lower.",
        "Northeast net sales excluding tax were $4,500,000.",
    ):
        assert headline_matches_scalar_result(q_sales, _scalar_obs(ambiguous, 4200000)) is None

    # Non-numeric / null / bool cell -> abstain (None).
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", "N/A")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", None)) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("1", True, col_type="BOOLEAN")) is None

    # Incomplete / unlinked / tampered result preconditions -> abstain (None).
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, trace_id=None)) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, trace_id="  ")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, trace_status="failed")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, status="incomplete")) is None
    assert headline_matches_scalar_result(
        q_sales, _scalar_obs("$4,500,000", 4200000, path_reasons=["result_set_incomplete"])
    ) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, row_count=2)) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, override_hash="bad")) is None
    assert headline_matches_scalar_result(q_sales, _scalar_obs("$4,500,000", 4200000, extra_result=True)) is None


def test_review_findings_add_expectation_eligibility_and_unreadable_input():
    base_scores = [
        _score("facts_match", "not_evaluable", reason="no_expected_facts"),
        _score("groundedness", "pass", grader_kind="ai"),
    ]
    # Eligible authored item with no expectations -> add_expectation.
    r_missing = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": [], "expected_answer": None, "reference_sql": None},
        combined_scores=base_scores,
        planned_repeats=1,
        observations=[_scalar_obs("8", 8)],
        answer_basis=None,
        answer_outcome=None,
    )
    assert r_missing.primary == "improve_benchmark"
    assert [(r.direction, r.code) for r in r_missing.reasons] == [("improve_benchmark", "add_expectation")]
    assert r_missing.coverage == "complete" and not r_missing.incomplete and not r_missing.blocked

    # Source-only authored item is also eligible for add_expectation.
    r_source_only = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_sources": [{"kind": "agent", "ref": "abc"}]},
        combined_scores=base_scores,
        answer_basis=None,
        answer_outcome=None,
    )
    assert [r.code for r in r_source_only.reasons] == ["add_expectation"]

    # Non-eligible items must NOT emit add_expectation.
    for ineligible in (
        {"key_strength": "draft", "reference_sql": "SELECT 1"},
        {"key_strength": "routing"},
        {"expect": "clarify"},
        {"expect": "no_data"},
        {"turns": [{"turn": 1, "question": "Q1"}, {"turn": 2, "question": "Q2"}]},
        {"reference_sql": "SELECT 1"},
        {"expected_facts": ["8 flights operated."]},
        {"expected_answer": "8 flights operated."},
    ):
        res = review_findings(
            question_id="q1",
            asker_ref="base",
            expectations=ineligible,
            combined_scores=base_scores,
            answer_basis=None,
            answer_outcome=None,
        )
        assert "add_expectation" not in [r.code for r in res.reasons], ineligible

    # Unreadable pinned input -> unavailable, NEVER add_expectation.
    r_unreadable = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations=None,
        combined_scores=base_scores,
        answer_basis=None,
        answer_outcome=None,
    )
    assert r_unreadable.coverage == "unavailable"
    assert r_unreadable.incomplete is True
    assert r_unreadable.incomplete_reasons == ("unreadable_input",)
    assert r_unreadable.reasons == ()
    assert r_unreadable.primary is None


def test_review_findings_disputed_reference_reuses_review_step_and_validates_traces():
    for pick, expected_dir, expected_code in (
        ("reference_wrong", "improve_benchmark", "review_expectation"),
        ("genie_one_correct", "improve_benchmark", "review_expectation"),
        ("both_right", "improve_benchmark", "clarify_question"),
        ("reference_right", "investigate", "check_calculation"),
        ("neither", "investigate", "check_calculation"),
        ("none_of_these", "investigate", "check_calculation"),
    ):
        run = replay(CASES["responsible_query_unobserved"]["given"], pick)
        combined = [s for s in run.scores if s.repeat == 0]
        attempts = [s for s in run.scores if s.repeat > 0]
        res = review_findings(
            question_id="example",
            asker_ref="base",
            expectations=run.case.question.expectations(),
            combined_scores=combined,
            attempt_scores=attempts,
            answer_basis="rows_match",
            answer_outcome="fail",
            planned_repeats=1,
        )
        assert res.primary == expected_dir
        assert [(r.direction, r.code, r.check_id) for r in res.reasons] == [
            (expected_dir, expected_code, "rows_match")
        ]
        # Order invariance.
        rev = review_findings(
            question_id="example",
            asker_ref="base",
            expectations=run.case.question.expectations(),
            combined_scores=list(reversed(combined)),
            attempt_scores=list(reversed(attempts)),
            answer_basis="rows_match",
            answer_outcome="fail",
            planned_repeats=1,
        )
        assert rev == res

    # Repeat 0 only or mismatched trace parity -> fails closed to check_calculation.
    run = replay(CASES["responsible_query_unobserved"]["given"], "both_right")
    combined = [s for s in run.scores if s.repeat == 0]
    attempts = [s for s in run.scores if s.repeat > 0]
    no_attempts = review_findings(
        question_id="example",
        asker_ref="base",
        expectations=run.case.question.expectations(),
        combined_scores=combined,
        attempt_scores=combined,  # repeat == 0 must NEVER be treated as an attempt!
        answer_basis="rows_match",
        answer_outcome="fail",
        planned_repeats=1,
    )
    assert [(r.direction, r.code) for r in no_attempts.reasons] == [("investigate", "check_calculation")]

    bad_trace = review_findings(
        question_id="example",
        asker_ref="base",
        expectations=run.case.question.expectations(),
        combined_scores=combined,
        attempt_scores=attempts,
        answer_basis="rows_match",
        answer_outcome="fail",
        planned_repeats=1,
        observed_traces={1: "different-trace"},
    )
    assert [(r.direction, r.code) for r in bad_trace.reasons] == [("investigate", "check_calculation")]

    # Warehouse-shaped dict rows with observed_traces require matching trace + schema_version == 1.
    traced_attempts = [
        {
            **s.model_dump(exclude={"evidence"}),
            "trace_id": "trace-ok-1",
            "turn": 0,
            "evidence_json": s.evidence_json(),
        }
        for s in attempts
    ]
    traced_combined = [
        {**s.model_dump(exclude={"evidence"}), "turn": 0, "evidence_json": s.evidence_json()}
        for s in combined
    ]
    settled = review_findings(
        question_id="example",
        asker_ref="base",
        expectations=run.case.question.expectations(),
        combined_scores=traced_combined,
        attempt_scores=traced_attempts,
        answer_basis="rows_match",
        answer_outcome="fail",
        planned_repeats=1,
        observed_traces={1: "trace-ok-1"},
    )
    assert [(r.direction, r.code, r.check_id) for r in settled.reasons] == [
        ("improve_benchmark", "clarify_question", "rows_match")
    ]


def test_review_findings_answer_pass_missing_citation_and_legacy_uncalibrated_verdicts():
    run = replay(CASES["omitted_refund_citation"]["given"], None)
    combined = [s for s in run.scores if s.repeat == 0]
    res = review_findings(
        question_id="example",
        asker_ref="base",
        expectations=run.case.question.expectations(),
        combined_scores=combined,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert res.primary == "investigate"
    assert res.reasons == (
        ReviewReason(
            direction="investigate",
            code="compare_sources",
            check_id="citation_match",
            asker_ref="base",
            answer_passed=True,
        ),
    )

    # Legacy uncalibrated / not_evaluable AI rows with verdict=fail still emit check_answer_difference / verify_claims.
    legacy_rows = [
        {
            "run_id": RUN_ID,
            "question_id": "q1",
            "repeat": 0,
            "check_id": "facts_match",
            "outcome": "not_evaluable",
            "reason": "values_found",
            "grader_kind": "exact",
            "evidence_json": "{}",
        },
        {
            "run_id": RUN_ID,
            "question_id": "q1",
            "repeat": 0,
            "check_id": "correctness",
            "outcome": "not_evaluable",
            "reason": None,
            "grader_kind": "ai",
            "evidence_json": '{"verdicts": {"1": "fail"}}',
        },
        {
            "run_id": RUN_ID,
            "question_id": "q1",
            "repeat": 0,
            "check_id": "groundedness",
            "outcome": "uncalibrated",
            "reason": None,
            "grader_kind": "ai",
            "evidence_json": '{"verdict": "fail"}',
        },
    ]
    legacy_res = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=legacy_rows,
        answer_basis="facts_match",
        answer_outcome="fail",
    )
    assert [(r.direction, r.code, r.check_id) for r in legacy_res.reasons] == [
        ("investigate", "check_answer_difference", "correctness"),
        ("investigate", "verify_claims", "groundedness"),
    ]


def test_review_findings_judge_disagreement_requires_same_answer_and_stable_citations():
    o1 = _scalar_obs("8 flights   operated.", 8, repeat=1, trace_id="t1")
    o2_same = _scalar_obs("8 flights operated.", 8, repeat=2, trace_id="t2")
    o2_diff = _scalar_obs("10 flights scheduled.", 10, repeat=2, trace_id="t2")

    combined = [
        _score("facts_match", "not_evaluable", reason="values_found"),
        _score("correctness", "fail", grader_kind="ai", evidence={"verdicts": {"1": "pass", "2": "fail"}}),
        _score(
            "consistency",
            "fail",
            reason="checks_differ",
            evidence={"checks_differ": ["correctness"], "citations_differ": False, "headline_values_differ": False},
        ),
    ]
    attempts = [
        _score("correctness", "pass", repeat=1, grader_kind="ai", trace_id="t1", evidence={"verdict": "pass"}),
        _score("correctness", "fail", repeat=2, grader_kind="ai", trace_id="t2", evidence={"verdict": "fail"}),
    ]

    same = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=combined,
        attempt_scores=attempts,
        observations=[o1, o2_same],
        answer_basis="facts_match",
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert [(r.code, r.check_id) for r in same.reasons] == [
        ("check_answer_difference", "correctness"),
        ("judge_disagreement", "correctness"),
    ]

    # Different answers across repeats must NOT emit judge_disagreement!
    diff = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=combined,
        attempt_scores=attempts,
        observations=[o1, o2_diff],
        answer_basis="facts_match",
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert "judge_disagreement" not in [r.code for r in diff.reasons]


def test_review_findings_saved_grade_multi_turn_persona_isolation_and_fallback():
    # saved_grade_disagrees=True emits saved_grade_difference; None / False emit nothing.
    clean_scores = [_score("rows_match", "pass")]
    for flag, expected in ((True, ["saved_grade_difference"]), (False, []), (None, [])):
        res = review_findings(
            question_id="q1",
            asker_ref="base",
            expectations={"reference_sql": "SELECT 1"},
            combined_scores=clean_scores,
            answer_basis="rows_match",
            answer_outcome="pass",
            saved_grade_disagrees=flag,
        )
        assert [r.code for r in res.reasons] == expected
        if flag:
            assert res.reasons[0].check_id == "rows_match"

    # Multi-turn conversation fail emits one reason per wrong turn in order (or turn=None when absent).
    conv_res = review_findings(
        question_id="q-conv",
        asker_ref="base",
        expectations={"turns": [{"turn": 1, "question": "Q1"}, {"turn": 2, "question": "Q2"}]},
        combined_scores=[_score("conversation", "fail", question_id="q-conv", evidence={"wrong_turns": [2, 3]})],
        answer_basis="conversation",
        answer_outcome="fail",
    )
    assert [(r.code, r.check_id, r.turn) for r in conv_res.reasons] == [
        ("review_failed_check", "conversation", 2),
        ("review_failed_check", "conversation", 3),
    ]
    conv_empty = review_findings(
        question_id="q-conv",
        asker_ref="base",
        expectations={"turns": [{"turn": 1, "question": "Q1"}, {"turn": 2, "question": "Q2"}]},
        combined_scores=[_score("conversation", "fail", question_id="q-conv", evidence={})],
        answer_basis="conversation",
        answer_outcome="fail",
    )
    assert [(r.code, r.check_id, r.turn) for r in conv_empty.reasons] == [("review_failed_check", "conversation", None)]

    # Persona isolation: (q1, "base") vs (q1, "persona:analyst") never bleed into each other.
    mixed_scores = [
        _score("rows_match", "pass", persona="base"),
        _score("rows_match", "pass", persona="analyst"),
        _score("persona_outcome", "fail", reason="access_leak", persona="analyst"),
    ]
    base_view = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=mixed_scores,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    analyst_view = review_findings(
        question_id="q1",
        asker_ref="persona:analyst",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=mixed_scores,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert base_view.reasons == () and base_view.primary is None
    assert analyst_view.asker_ref == "persona:analyst"
    assert analyst_view.reasons == (
        ReviewReason(
            direction="investigate",
            code="review_failed_check",
            check_id="persona_outcome",
            asker_ref="persona:analyst",
        ),
    )

    # Exhaustive fallback vs advisory non-miss checks.
    fallback_scores = [
        _score("rows_match", "pass"),
        _score("freshness", "fail", reason="stale"),
        _score("right_tool", "fail", reason="expected_tool_not_called"),
        _score("data_unavailable", "fail", reason="number_stated"),
        _score("source_certified", "fail", reason="uncertified"),
        _score("scope_match", "fail", reason="out_of_scope"),
        _score("earlier_conversation", "fail", reason="earlier_conversation_cited"),
        _score("recommendation", "fail", reason="leakage"),
        _score("route_match", "fail", reason="off_route"),
    ]
    fb = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=fallback_scores,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert [(r.code, r.check_id) for r in fb.reasons] == [
        ("review_failed_check", "data_unavailable"),
        ("review_failed_check", "freshness"),
        ("review_failed_check", "right_tool"),
        ("review_failed_check", "route_match"),  # diagnosis 1.32: off_route is a route miss, a reason to review
    ]


def test_review_findings_incomplete_blocked_holdout_and_clean_confirmation():
    # Incomplete vs blocked vs deliberate non-applicability.
    for reason in ("repeat_error", "trace_stale", "grader_error", "no_llm_endpoint", "reference_failed", "turn_errored"):
        r = review_findings(
            question_id="q1",
            asker_ref="base",
            expectations={"expected_facts": ["8 flights operated."]},
            combined_scores=[_score("facts_match", "not_evaluable", reason=reason)],
            answer_basis="facts_match",
            answer_outcome=None,
        )
        assert r.incomplete is True and r.blocked is False and r.coverage == "partial"
        assert reason in r.incomplete_reasons and r.reasons == ()

    for reason in ("access_blocked", "reference_no_access", "persona_unavailable"):
        r = review_findings(
            question_id="q1",
            asker_ref="base",
            expectations={"reference_sql": "SELECT 1"},
            combined_scores=[_score("rows_match", "not_evaluable", reason=reason)],
            answer_basis="rows_match",
            answer_outcome=None,
        )
        assert r.incomplete is True and r.blocked is True and r.coverage == "partial"
        assert reason in r.incomplete_reasons and r.reasons == ()

    # Deliberate non-applicability stays complete and clean.
    deliberate_scores = [
        _score("rows_match", "pass"),
        _score("facts_match", "not_evaluable", reason="no_expected_facts"),
        _score("citation_match", "not_evaluable", reason="no_expected_sources"),
        _score("consistency", "not_evaluable", reason="single_repeat"),
        _score("reference_wrong", "not_evaluable", reason="rows_matched"),
        _score("scope_match", "not_evaluable", reason="no_scope"),
        _score("source_certified", "fail", reason="uncertified"),
        _score("route_match", "not_evaluable", reason="not_built"),
    ]
    clean = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=deliberate_scores,
        planned_repeats=1,
        observations=[_scalar_obs("1", 1)],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert clean.coverage == "complete" and not clean.incomplete and not clean.blocked and clean.reasons == ()
    assert project_queue_review(clean) is None
    assert is_clean_confirmed([clean]) is True

    # Held-out isolation: investigate suppressed from queue, improve_benchmark kept, never clean-confirmed!
    held_investigate = review_findings(
        question_id="q-held-1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "fail", question_id="q-held-1")],
        answer_basis="rows_match",
        answer_outcome="fail",
        held_out=True,
    )
    assert held_investigate.primary == "investigate"
    assert project_queue_review(held_investigate) is None
    assert is_clean_confirmed([clean, held_investigate]) is False

    held_mixed = review_findings(
        question_id="q-held-2",
        asker_ref="base",
        expectations={"expected_facts": []},
        combined_scores=[
            _score("facts_match", "not_evaluable", reason="no_expected_facts", question_id="q-held-2"),
            _score("groundedness", "fail", grader_kind="ai", question_id="q-held-2"),
        ],
        answer_basis=None,
        answer_outcome=None,
        held_out=True,
    )
    queued = project_queue_review(held_mixed)
    assert queued is not None and queued.primary == "improve_benchmark"
    assert [r.code for r in queued.reasons] == ["add_expectation"]

    # Negative controls for is_clean_confirmed.
    assert is_clean_confirmed([]) is False
    assert is_clean_confirmed([clean], coverage="partial") is False
    assert is_clean_confirmed([clean], incomplete_count=1) is False
    assert is_clean_confirmed([clean], withheld_count=1) is False
    assert is_clean_confirmed([clean], unresolved_proposals=1) is False
    assert is_clean_confirmed([clean], failed_applicable_checks=1) is False

    # Legacy no_expected_values: never add_expectation, never wrong answer, always incomplete coverage limitation.
    for verdict in ("pass", "fail", None):
        scores = [_score("facts_match", "not_evaluable", reason="no_expected_values", question_id="q-legacy")]
        if verdict is not None:
            scores.append(
                _score("correctness", verdict, grader_kind="ai", evidence={"verdict": verdict}, question_id="q-legacy")
            )
        legacy = review_findings(
            question_id="q-legacy",
            asker_ref="base",
            expectations={"expected_facts": ["Qualitative only fact."]},
            combined_scores=scores,
            answer_basis="facts_match",
            answer_outcome=None,
        )
        assert legacy.reasons == () and legacy.primary is None
        assert legacy.incomplete is True and "no_expected_values" in legacy.incomplete_reasons
        assert legacy.coverage == "partial"
        assert is_clean_confirmed([legacy]) is False


def test_extract_scalar_claim_strips_trailing_multi_citations_and_ignores_cross_origin_records():
    from genie_one_eval.contracts.observation import Citation

    # Multiple trailing citations (table + agent) are stripped cleanly without polluting parsed numbers.
    q_text = "What were total net sales in Q1?"
    cites = [
        Citation(kind="table_or_metric_view", ref="main.demo.orders", label="orders", url="https://w/explore/data/main/demo/orders"),
        Citation(kind="table_or_metric_view", ref="main.demo.refunds", label="refunds", url="https://w/explore/data/main/demo/refunds"),
    ]
    obs = _scalar_obs(
        "total net sales were $100. [orders](https://w/explore/data/main/demo/orders) [refunds](https://w/explore/data/main/demo/refunds)",
        80,
        citations=cites,
    )
    claim = extract_scalar_claim(q_text, obs)
    assert claim is not None and claim[0] == "total net sales" and claim[1].value == 100
    assert compare_scalar_claim(claim[1], 100) is True
    assert compare_scalar_claim(claim[1], 80) is False
    assert headline_matches_scalar_result(q_text, obs) is False

    # Explicit run_id ignores foreign run_id and foreign question_id records.
    other_run_obs = _scalar_obs("Total net sales were $100.", 80, run_id="22222222-3333-4444-8555-666666666666")
    other_q_obs = _scalar_obs("Total net sales were $100.", 80, question_id="q-other")
    other_q_fail = _score("citation_match", "fail", question_id="q-other")
    other_run_fail = _score("citation_match", "fail", run_id="22222222-3333-4444-8555-666666666666")
    clean = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass"), other_q_fail, other_run_fail],
        observations=[_scalar_obs("Total net sales were $80.", 80), other_run_obs, other_q_obs],
        planned_repeats=1,
        question_text="What were total net sales?",
        answer_basis="rows_match",
        answer_outcome="pass",
        run_id=RUN_ID,
    )
    assert clean.primary is None and clean.reasons == () and clean.coverage == "complete"

    # Mixed run_ids for the same (question_id, asker_ref) without explicit run_id fail closed.
    ambiguous = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass"), other_run_fail],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert ambiguous.coverage == "unavailable" and ambiguous.incomplete is True
    assert "ambiguous_run_id" in ambiguous.incomplete_reasons
    assert ambiguous.reasons == () and ambiguous.primary is None


def test_stable_citation_set_shared_case_insensitive_and_judge_disagreement_variants():
    from genie_one_eval.attribution.combine import citations_differ
    from genie_one_eval.contracts.observation import Citation
    from genie_one_eval.rules.citations import stable_citation_set

    combined = [
        _score("facts_match", "not_evaluable", reason="values_found"),
        _score("correctness", "fail", grader_kind="ai", evidence={"verdicts": {"1": "pass", "2": "fail"}}),
    ]
    attempts = [
        _score("correctness", "pass", repeat=1, grader_kind="ai", trace_id="t1", evidence={"verdict": "pass"}),
        _score("correctness", "fail", repeat=2, grader_kind="ai", trace_id="t2", evidence={"verdict": "fail"}),
    ]

    # (a) Case-differing stable citations match identically -> judge_disagreement emitted.
    c_upper = [Citation(kind="table_or_metric_view", ref="main.Demo.Orders", label="Orders", url="https://w/t/1")]
    c_lower = [Citation(kind="table_or_metric_view", ref="main.demo.orders", label="orders", url="https://w/t/1")]
    assert stable_citation_set(c_upper) == stable_citation_set(c_lower) == frozenset({
        ("table_or_metric_view", "main.demo.orders"),
    })
    o1_case = _scalar_obs("8 flights operated.", 8, repeat=1, trace_id="t1", citations=c_upper)
    o2_case = _scalar_obs("8 flights operated.", 8, repeat=2, trace_id="t2", citations=c_lower)
    assert citations_differ([o1_case, o2_case]) is False
    res_case = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=combined,
        attempt_scores=attempts,
        observations=[o1_case, o2_case],
        answer_basis="facts_match",
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert "judge_disagreement" in [r.code for r in res_case.reasons]

    # (b) Genuinely different stable citations on identical answers do NOT emit judge_disagreement.
    c_refunds = [Citation(kind="table_or_metric_view", ref="main.demo.refunds", label="refunds", url="https://w/t/2")]
    o2_diff_stable = _scalar_obs("8 flights operated.", 8, repeat=2, trace_id="t2", citations=c_refunds)
    assert citations_differ([o1_case, o2_diff_stable]) is True
    res_diff_stable = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=combined,
        attempt_scores=attempts,
        observations=[o1_case, o2_diff_stable],
        answer_basis="facts_match",
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert "judge_disagreement" not in [r.code for r in res_diff_stable.reasons]

    # (c) Differing unstable citations (query_result / snippet) on identical answers DO still emit judge_disagreement.
    c_unstable_1 = [
        *c_lower,
        Citation(kind="query_result", ref="qr-111", label="Query 1", url="https://w/q/1"),
        Citation(kind="snippet", ref="snip-aaa", label="Snippet A", url="https://w/s/a"),
    ]
    c_unstable_2 = [
        *c_upper,
        Citation(kind="query_result", ref="qr-222", label="Query 2", url="https://w/q/2"),
        Citation(kind="snippet", ref="snip-bbb", label="Snippet B", url="https://w/s/b"),
    ]
    assert stable_citation_set(c_unstable_1) == stable_citation_set(c_unstable_2)
    o1_unstable = _scalar_obs("8 flights operated.", 8, repeat=1, trace_id="t1", citations=c_unstable_1)
    o2_unstable = _scalar_obs("8 flights operated.", 8, repeat=2, trace_id="t2", citations=c_unstable_2)
    assert citations_differ([o1_unstable, o2_unstable]) is False
    res_unstable = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=combined,
        attempt_scores=attempts,
        observations=[o1_unstable, o2_unstable],
        answer_basis="facts_match",
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert "judge_disagreement" in [r.code for r in res_unstable.reasons]


def test_review_findings_fails_closed_on_empty_evidence_missing_planned_repeats_and_turn_errored():
    from genie_one_eval.contracts.observation import ObservationError

    # 1. Empty evidence -> coverage="unavailable", incomplete=True, ("no_evaluation_evidence"), never clean!
    empty = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[],
        attempt_scores=[],
        observations=[],
        answer_basis="rows_match",
        answer_outcome=None,
    )
    assert empty.coverage == "unavailable"
    assert empty.incomplete is True
    assert empty.incomplete_reasons == ("no_evaluation_evidence",)
    assert empty.reasons == () and empty.primary is None
    assert is_clean_confirmed([empty]) is False

    # 2. Missing planned repeats (planned_repeats=2 with only 1 completed obs) -> repeat_not_completed.
    missing_rep = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass")],
        attempt_scores=[_score("rows_match", "pass", repeat=1)],
        observations=[_scalar_obs("$100", 100, repeat=1, trace_id="t1")],
        answer_basis="rows_match",
        answer_outcome="pass",
        planned_repeats=2,
    )
    assert missing_rep.incomplete is True
    assert missing_rep.coverage == "partial"
    assert "repeat_not_completed" in missing_rep.incomplete_reasons
    assert is_clean_confirmed([missing_rep]) is False

    # Missing planned repeats must NOT suppress repeat_not_completed when another incomplete reason already exists.
    errored_obs = _scalar_obs("$100", 100, repeat=1, status="error", trace_id="t1").model_copy(
        update={"error": ObservationError(code="timeout", message="timed out", retryable=True)}
    )
    missing_with_err = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "not_evaluable", reason="repeat_error")],
        observations=[errored_obs],
        answer_basis="rows_match",
        answer_outcome=None,
        planned_repeats=2,
    )
    assert "repeat_error" in missing_with_err.incomplete_reasons
    assert "repeat_not_completed" in missing_with_err.incomplete_reasons

    # Missing planned repeats with empty obs_list and fewer attempt repeats (including 0 attempts).
    missing_attempts_only = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass")],
        attempt_scores=[_score("rows_match", "pass", repeat=1)],
        observations=[],
        answer_basis="rows_match",
        answer_outcome="pass",
        planned_repeats=2,
    )
    assert missing_attempts_only.incomplete is True
    assert "repeat_not_completed" in missing_attempts_only.incomplete_reasons

    # 3. Conversation with outcome="pass" + non-empty evidence.turn_errored -> incomplete=True, "turn_errored".
    conv_exp = {"turns": [{"turn": 1, "question": "Q1"}, {"turn": 2, "question": "Q2"}]}
    conv_partial_err = review_findings(
        question_id="q-conv",
        asker_ref="base",
        expectations=conv_exp,
        combined_scores=[
            _score(
                "conversation",
                "pass",
                question_id="q-conv",
                evidence={"graded_turns": [1], "wrong_turns": [], "turn_errored": [2]},
            )
        ],
        answer_basis="conversation",
        answer_outcome="pass",
    )
    assert conv_partial_err.incomplete is True
    assert conv_partial_err.coverage == "partial"
    assert "turn_errored" in conv_partial_err.incomplete_reasons
    assert is_clean_confirmed([conv_partial_err]) is False

    # 4. Conversation with planned_repeats=2 checked against distinct completed sessions when obs_list is supplied.
    conv_t1 = _scalar_obs("8", 8, repeat=1, question_id="q-conv", trace_id="c1-t1").model_copy(update={"turn": 1})
    conv_t2 = _scalar_obs("8", 8, repeat=1, question_id="q-conv", trace_id="c1-t2").model_copy(update={"turn": 2})
    conv_missing_session = review_findings(
        question_id="q-conv",
        asker_ref="base",
        expectations=conv_exp,
        combined_scores=[
            _score(
                "conversation",
                "pass",
                question_id="q-conv",
                evidence={"graded_turns": [1, 2], "wrong_turns": [], "turn_errored": []},
            )
        ],
        observations=[conv_t1, conv_t2],
        answer_basis="conversation",
        answer_outcome="pass",
        planned_repeats=2,
    )
    assert conv_missing_session.incomplete is True
    assert "repeat_not_completed" in conv_missing_session.incomplete_reasons
    assert is_clean_confirmed([conv_missing_session]) is False

    conv_s2_t1 = _scalar_obs("8", 8, repeat=2, question_id="q-conv", trace_id="c2-t1").model_copy(update={"turn": 1})
    conv_s2_t2 = _scalar_obs("8", 8, repeat=2, question_id="q-conv", trace_id="c2-t2").model_copy(update={"turn": 2})
    conv_complete = review_findings(
        question_id="q-conv",
        asker_ref="base",
        expectations=conv_exp,
        combined_scores=[
            _score(
                "conversation",
                "pass",
                question_id="q-conv",
                evidence={"graded_turns": [1, 2], "wrong_turns": [], "turn_errored": []},
            )
        ],
        observations=[conv_t1, conv_t2, conv_s2_t1, conv_s2_t2],
        answer_basis="conversation",
        answer_outcome="pass",
        planned_repeats=2,
    )
    assert conv_complete.incomplete is False and conv_complete.coverage == "complete"
    assert is_clean_confirmed([conv_complete]) is True


def test_extract_scalar_claim_allows_cues_inside_verbatim_question_subject_but_rejects_answer_cues():
    # Question's own verbatim subject contains "excluding" -> ACCEPTED.
    q_excl = "What were net sales excluding refunds in Q1?"
    obs_excl = _scalar_obs("net sales excluding refunds were $4,500,000.", 4500000)
    claim_excl = extract_scalar_claim(q_excl, obs_excl)
    assert claim_excl is not None
    assert claim_excl[0] == "net sales excluding refunds" and str(claim_excl[1].value) == "4500000"
    assert headline_matches_scalar_result(q_excl, obs_excl) is True
    assert headline_matches_scalar_result(q_excl, _scalar_obs("net sales excluding refunds were $4,500,000.", 4200000)) is False

    # Question's own verbatim subject contains "not" -> ACCEPTED.
    q_not = "What were orders not cancelled in Q1?"
    obs_not = _scalar_obs("orders not cancelled were 42.", 42)
    claim_not = extract_scalar_claim(q_not, obs_not)
    assert claim_not is not None
    assert claim_not[0] == "orders not cancelled" and str(claim_not[1].value) == "42"
    assert headline_matches_scalar_result(q_not, obs_not) is True

    # Answer-introduced cues ("not", "instead of", "correction") -> REJECTED.
    for rejected in (
        "net sales excluding refunds were not $4,500,000.",
        "net sales excluding refunds were $4,500,000 instead of $4,200,000.",
        "net sales excluding refunds were $4,500,000 instead of lower.",
        "Correction: $4,500,000.",
        "Actually, net sales excluding refunds were $4,500,000.",
    ):
        assert extract_scalar_claim(q_excl, _scalar_obs(rejected, 4200000)) is None
        assert headline_matches_scalar_result(q_excl, _scalar_obs(rejected, 4200000)) is None


@pytest.mark.parametrize("reason", [
    "access_unknown",
    "prompt_registry_unavailable",
    "prompt_mismatch",
    "judge_needs_gateway",
    "judge_unavailable",
    "no_graded_turn",
])
def test_complete_incomplete_reasons_mark_partial_and_block_clean_confirmed(reason):
    rev = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights operated."]},
        combined_scores=[_score("correctness", "not_evaluable", reason=reason, grader_kind="ai")],
        answer_basis="facts_match",
        answer_outcome=None,
    )
    assert rev.incomplete is True
    assert rev.coverage == "partial"
    assert reason in rev.incomplete_reasons
    assert is_clean_confirmed([rev]) is False


def test_fail_closed_hardening_coerce_dispute_duplicates_runs_asker_ai_verdict_and_persona_expect():
    from genie_one_eval.contracts.observation import ObservationError
    from genie_one_eval.rules.review import _dispute_step

    # 1. _coerce_score handles turn=0 and turn="0".
    row_turn_str = {
        "run_id": RUN_ID,
        "question_id": "q1",
        "repeat": 0,
        "turn": "0",
        "check_id": "rows_match",
        "outcome": "pass",
        "grader_kind": "exact",
        "evidence_json": "{}",
    }
    row_turn_int = {**row_turn_str, "turn": 0, "check_id": "groundedness", "grader_kind": "ai"}
    coerced_res = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[row_turn_str, row_turn_int],
        planned_repeats=1,
        observations=[_scalar_obs("1", 1)],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert coerced_res.coverage == "complete" and coerced_res.reasons == ()

    # 2. _dispute_step: obs.status != "completed" or obs.error is not None in BOTH branches, missing/dup obs, persona norm.
    run = replay(CASES["responsible_query_unobserved"]["given"], "both_right")
    combined = [s for s in run.scores if s.repeat == 0]
    attempts = [s for s in run.scores if s.repeat > 0]
    traced_attempts = [
        s.model_copy(update={"trace_id": "t-ok", "evidence": {"schema_version": 1, **s.evidence}})
        for s in attempts
    ]
    obs_completed_with_err = _scalar_obs(
        "$4,500,000", 4500000, repeat=1, question_id="example", run_id=combined[0].run_id,
        status="completed", trace_id="t-ok", trace_status="ok",
    ).model_copy(update={"error": ObservationError(code="tool_error", message="err", retryable=False)})
    obs_incomplete_untraced = _scalar_obs(
        "$4,500,000", 4500000, repeat=1, question_id="example", run_id=combined[0].run_id,
        status="incomplete", trace_id=None, trace_status=None,
    )
    # Branch A (observed_traces is not None): error on obs -> investigate_answer (check_calculation).
    assert _dispute_step(
        [*combined, *traced_attempts], [obs_completed_with_err], planned_repeats=1, observed_traces={1: "t-ok"}
    ) == "investigate_answer"
    # Branch A: non-empty obs_by_repeat missing repeat 1 -> investigate_answer.
    obs_rep2 = _scalar_obs(
        "$4,500,000", 4500000, repeat=2, question_id="example", run_id=combined[0].run_id,
        trace_id="t-ok-2", trace_status="ok",
    )
    assert _dispute_step(
        [*combined, *traced_attempts], [obs_rep2], planned_repeats=1, observed_traces={1: "t-ok"}
    ) == "investigate_answer"
    # Branch A: duplicate repeat in obs_list -> investigate_answer.
    obs_rep1_ok = _scalar_obs(
        "$4,500,000", 4500000, repeat=1, question_id="example", run_id=combined[0].run_id,
        trace_id="t-ok", trace_status="ok",
    )
    assert _dispute_step(
        [*combined, *traced_attempts], [obs_rep1_ok, obs_rep1_ok], planned_repeats=1, observed_traces={1: "t-ok"}
    ) == "investigate_answer"
    # Branch B (observed_traces is None): incomplete untraced obs -> investigate_answer.
    assert _dispute_step(
        [*combined, *attempts], [obs_incomplete_untraced], planned_repeats=1, observed_traces=None
    ) == "investigate_answer"
    # Branch B: non-empty obs_by_repeat missing repeat 1 -> investigate_answer.
    assert _dispute_step(
        [*combined, *attempts], [obs_rep2], planned_repeats=1, observed_traces=None
    ) == "investigate_answer"
    # Persona normalization inside _dispute_step: "analyst" vs "persona:analyst" settles cleanly.
    mixed_persona_scores = [
        s.model_copy(update={"persona": "analyst" if s.check_id == "rows_match" else "persona:analyst"})
        for s in (*combined, *attempts)
    ]
    assert _dispute_step(mixed_persona_scores, [], planned_repeats=1, observed_traces=None) == "clarify_question"

    # 3. Duplicate (question_id, asker_ref, repeat, turn) observations fail closed.
    dup_obs_1 = _scalar_obs("$100", 100, repeat=1, trace_id="t1")
    dup_obs_2 = _scalar_obs("$100", 100, repeat=1, trace_id="t1")
    dup_res = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass")],
        observations=[dup_obs_1, dup_obs_2],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert dup_res.coverage == "unavailable" and dup_res.incomplete is True
    assert dup_res.incomplete_reasons == ("duplicate_observation",)
    assert dup_res.reasons == () and dup_res.primary is None
    assert is_clean_confirmed([dup_res]) is False

    # 4. Cross-collection run_id mismatches when run_id=None -> ambiguous_run_id.
    other_run = "22222222-3333-4444-8555-666666666666"
    cross_attempt = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass", run_id=RUN_ID)],
        attempt_scores=[_score("rows_match", "pass", repeat=1, run_id=other_run)],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert cross_attempt.coverage == "unavailable" and cross_attempt.incomplete_reasons == ("ambiguous_run_id",)

    cross_obs = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass", run_id=RUN_ID)],
        observations=[_scalar_obs("$100", 100, repeat=1, run_id=other_run)],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert cross_obs.coverage == "unavailable" and cross_obs.incomplete_reasons == ("ambiguous_run_id",)

    # 5. Normalized asker_ref in QuestionReview.asker_ref and ReviewReason.asker_ref.
    norm_res = review_findings(
        question_id="q1",
        asker_ref="analyst",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("persona_outcome", "fail", reason="access_leak", persona="analyst")],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert norm_res.asker_ref == "persona:analyst"
    assert norm_res.reasons and all(r.asker_ref == "persona:analyst" for r in norm_res.reasons)
    unreadable_norm = review_findings(
        question_id="q1",
        asker_ref="analyst",
        expectations=None,
        combined_scores=[],
        answer_basis=None,
        answer_outcome=None,
    )
    assert unreadable_norm.asker_ref == "persona:analyst"

    # 6. _ai_verdict handles Score instances with outcome="uncalibrated" directly (bypassing dict validator).
    uncal_score = _score("groundedness", "pass", grader_kind="ai", evidence={"verdict": "fail"}).model_copy(
        update={"outcome": "uncalibrated"}
    )
    assert uncal_score.outcome == "uncalibrated"
    uncal_res = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 1"},
        combined_scores=[_score("rows_match", "pass"), uncal_score],
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert [(r.code, r.check_id) for r in uncal_res.reasons] == [("verify_claims", "groundedness")]

    # 7. _eligible_for_add_expectation inspects persona-specific expect overrides (e.g. "refusal" / "partial").
    persona_exp = {
        "expected_facts": [],
        "personas": {
            "restricted": {"expect": "refusal"},
            "partial_role": {"expect": "partial", "facts": ["8"]},
            "full_role": {"expect": "answer"},
        },
    }
    base_add = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations=persona_exp,
        combined_scores=[_score("facts_match", "not_evaluable", reason="no_expected_facts")],
        answer_basis=None,
        answer_outcome=None,
    )
    assert [r.code for r in base_add.reasons] == ["add_expectation"]
    for role in ("restricted", "persona:restricted", "partial_role"):
        role_res = review_findings(
            question_id="q1",
            asker_ref=role,
            expectations=persona_exp,
            combined_scores=[_score("persona_outcome", "pass", persona=role.removeprefix("persona:"))],
            answer_basis=None,
            answer_outcome=None,
        )
        assert "add_expectation" not in [r.code for r in role_res.reasons], role
    full_role_res = review_findings(
        question_id="q1",
        asker_ref="persona:full_role",
        expectations=persona_exp,
        combined_scores=[_score("facts_match", "not_evaluable", reason="no_expected_facts", persona="full_role")],
        answer_basis=None,
        answer_outcome=None,
    )
    assert [r.code for r in full_role_res.reasons] == ["add_expectation"]
