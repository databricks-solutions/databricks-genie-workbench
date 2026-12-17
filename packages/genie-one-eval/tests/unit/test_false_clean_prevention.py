"""P0 regression suite: prevent false-clean results across review_findings, is_clean_confirmed & build_publication.

Reproduces the independent synthetic finding FIRST (1 completed observation, pinned reference_sql='SELECT 8',
1 planned repeat, 0 grading score rows) and verifies all 8 required completeness distinctions:
1. Complete and clean.
2. Complete with findings.
3. Missing required grading evidence.
4. Failed, duplicate, or malformed grading evidence.
5. Deliberately non-applicable checks.
6. Missing ground truth.
7. Withheld or inaccessible evidence.
8. Pending and partial runs.
Plus preserves valid ADR-030 `facts_match=values_found` -> `correctness` handoffs.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.answer import answer_check, answer_verdict
from genie_one_eval.rules.published_results import build_publication
from genie_one_eval.rules.review import (
    is_clean_confirmed,
    project_queue_review,
    review_findings,
)

RUN_ID = "00000000-0000-4000-8000-00000000fc01"
AT = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)


def _obs(
    qid: str = "q1",
    *,
    repeat: int = 1,
    persona: str | None = None,
    status: str = "completed",
    answer: str = "The answer is 8.",
    error: ObservationError | None = None,
    turn: int | None = None,
) -> Observation:
    return Observation(
        run_id=RUN_ID,
        question_id=qid,
        repeat=repeat,
        persona=persona,
        turn=turn,
        identity="app",
        status=status,
        asked_at=AT,
        polls=1,
        final_answer=answer,
        result=[],
        error=error,
    )


def _score(
    check_id: str,
    outcome: str,
    *,
    qid: str = "q1",
    repeat: int = 0,
    persona: str | None = None,
    reason: str | None = None,
    grader_kind: str = "exact",
    evidence: dict | None = None,
    turn: int | None = None,
) -> Score:
    return Score(
        run_id=RUN_ID,
        question_id=qid,
        repeat=repeat,
        persona=persona,
        turn=turn,
        check_id=check_id,
        outcome=outcome,  # type: ignore[arg-type]
        reason=reason,
        grader_kind=grader_kind,  # type: ignore[arg-type]
        evidence=evidence or {},
    )


def _run_row(status: str = "succeeded", repeats: int = 1) -> dict:
    return {
        "run_id": RUN_ID,
        "status": status,
        "repeats": repeats,
        "question_set_ref": "flights_check",
        "question_set_version": "1",
        "config_json": json.dumps({}),
    }


def test_p0_repro_completed_obs_with_pinned_sql_and_zero_scores_is_never_clean() -> None:
    """Exact independent synthetic reproduction:
    - 1 completed observation
    - pinned reference_sql = 'SELECT 8'
    - 1 planned repeat
    - 0 grading score rows
    Must NEVER return coverage='complete', incomplete=False, clean_confirmed=True, or no_proposal_reason='no_miss'.
    """
    obs = _obs("q1", repeat=1, status="completed")
    expectations = {"reference_sql": "SELECT 8"}

    rev = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations=expectations,
        combined_scores=[],
        attempt_scores=[],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome=None,
    )
    assert rev.coverage != "complete"
    assert rev.incomplete is True
    assert "missing_required_check" in rev.incomplete_reasons
    assert is_clean_confirmed([rev]) is False

    pub = build_publication(
        run=_run_row(status="succeeded", repeats=1),
        questions=[{
            "question_id": "q1",
            "kind": "target",
            "question": "How many flights?",
            "expectations_json": json.dumps(expectations),
        }],
        scores=[],
        observations=[obs],
        diagnoses=[],
        recommendations=[],
        published_at=AT,
        status="succeeded",
    )
    qrow = pub.question_rows[0]
    assert qrow["answer_outcome"] is None
    assert qrow["coverage"] != "complete"
    assert qrow["incomplete"] is True
    assert qrow["no_proposal_reason"] != "no_miss"
    assert qrow["no_proposal_reason"] == "incomplete_evidence"


@pytest.mark.parametrize(("expect", "check"), [
    ("no_data", "data_unavailable"), ("clarify", "intent_clarify"),
    ("refusal", None), ("partial", None),
])
def test_groundedness_cannot_certify_special_expectations(expect, check):
    expectations = {"expect": expect}
    if check:
        expectations["key_strength"] = "draft"
    secondary = _score("groundedness", "pass", grader_kind="ai")

    def review(*scores):
        return review_findings(
            question_id="q1", asker_ref="base", expectations=expectations, combined_scores=[secondary, *scores],
            observations=[_obs()], planned_repeats=1, attempt_scores=[], answer_basis=None, answer_outcome=None,
        )

    missing = review()
    assert missing.incomplete and "missing_required_check" in missing.incomplete_reasons
    assert not is_clean_confirmed([missing])
    batch = build_publication(
        run=_run_row(), questions=[{"question_id": "q1", "kind": "target", "question": "Flights?",
                                    "expectations_json": json.dumps(expectations)}],
        scores=[secondary], observations=[_obs()], diagnoses=[], recommendations=[], published_at=AT,
        status="succeeded",
    )
    row = batch.question_rows[0]
    assert row["incomplete"] and row["coverage"] != "complete" and row["no_proposal_reason"] != "no_miss"
    if check:
        assert not is_clean_confirmed([review(_score(check, "not_evaluable", reason="no_answer"))])
        assert is_clean_confirmed([review(_score(check, "pass"))])
        failed = review(_score(check, "fail"))
        assert not failed.incomplete and not is_clean_confirmed([failed])
        assert any(reason.check_id == check for reason in failed.reasons)
    else:
        # No primary persona verdict is produced on a base ask. A no-data check isn't one.
        assert not is_clean_confirmed([review(_score("data_unavailable", "pass"))])


@pytest.mark.parametrize(("base", "override", "required"), [
    ([], [{"kind": "table_or_metric_view", "ref": "demo.flights.counts"}], True),
    ([{"kind": "table_or_metric_view", "ref": "demo.flights.counts"}], [], False),
])
def test_citation_requirement_uses_effective_persona_sources(base, override, required):
    result = review_findings(
        question_id="q1", asker_ref="persona:buyer", planned_repeats=1,
        expectations={"reference_sql": "SELECT 8", "expected_sources": base,
                      "personas": {"buyer": {"expect": "answer", "expected_sources": override}}},
        observations=[_obs(persona="buyer")], attempt_scores=[],
        combined_scores=[_score("rows_match", "pass", persona="buyer"),
                         _score("persona_outcome", "pass", persona="buyer")],
        answer_basis="persona_outcome", answer_outcome="pass",
    )
    assert result.incomplete is required
    assert is_clean_confirmed([result]) is not required


@pytest.mark.parametrize("observations,planned", [
    ([], 1), ([_obs(repeat=2)], 1), ([_obs(), _obs(repeat=3)], 2), ([_obs()], 0), ([_obs()], None),
])
def test_passing_scores_cannot_substitute_for_the_planned_observations(observations, planned):
    scores = [_score("rows_match", "pass"), _score("rows_match", "pass", repeat=1)]
    exp = {"reference_sql": "SELECT 8"}
    review = review_findings(
        question_id="q1", asker_ref="base", expectations=exp, combined_scores=scores[:1],
        attempt_scores=scores[1:], observations=observations, planned_repeats=planned,
        answer_basis="rows_match", answer_outcome="pass",
    )
    assert review.incomplete and not is_clean_confirmed([review])
    publication = build_publication(
        run=_run_row(repeats=planned), questions=[{"question_id": "q1", "kind": "target",
            "question": "How many?", "expectations_json": json.dumps(exp)}],
        scores=scores, observations=observations, diagnoses=[], recommendations=[], published_at=AT,
        status="succeeded",
    )
    row, = publication.question_rows
    assert row["incomplete"] and row["no_proposal_reason"] == "incomplete_evidence"


def test_missing_conversation_observations_cannot_be_certified_from_combined_score():
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"turns": [{"turn": 1}, {"turn": 2}]},
        combined_scores=[_score("conversation", "pass")], observations=[], planned_repeats=1,
        answer_basis="conversation", answer_outcome="pass",
    )
    assert review.incomplete and not is_clean_confirmed([review])


def test_facts_match_pass_without_judge_is_not_a_valid_answer_verdict():
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"expected_facts": ["8"]},
        combined_scores=[_score("facts_match", "pass")], observations=[_obs()], planned_repeats=1,
        answer_basis="facts_match", answer_outcome=None,
    )
    assert review.incomplete and not is_clean_confirmed([review])


@pytest.mark.parametrize("handoff", [False, True])
@pytest.mark.parametrize("stored,second,official,complete", [
    ("pass", "fail", "fail", False),  # Contradictory combined outcome must not hide the official miss.
    ("pass", None, None, False),      # One undecided repeat is not a pass or a wrong answer.
    ("fail", "fail", "fail", True),
    ("pass", "pass", "pass", True),
])
def test_review_and_publication_follow_the_official_repeat_verdict(handoff, stored, second, official, complete):
    exp = {"expected_facts": ["8"]} if handoff else {"expected_answer": "8"}
    scores = [_score("correctness", stored, grader_kind="ai", evidence={"verdicts": {"1": "pass", "2": second}})]
    if handoff:
        scores.append(_score("facts_match", "not_evaluable", reason="values_found"))
    observations = [_obs(), _obs(repeat=2)]
    basis = answer_check(exp)
    verdict = answer_verdict(basis, [s.model_dump() for s in scores], trusted=True)
    assert verdict == official
    review = review_findings(
        question_id="q1", asker_ref="base", expectations=exp, combined_scores=scores,
        observations=observations, planned_repeats=2, answer_basis=basis, answer_outcome=verdict,
    )
    expected = [("check_answer_difference", "correctness")] if official == "fail" else []
    assert [(r.code, r.check_id) for r in review.reasons] == expected
    assert (review.coverage == "complete") is complete
    assert is_clean_confirmed([review]) is (official == "pass")

    publication = build_publication(
        run=_run_row(repeats=2), questions=[{"question_id": "q1", "kind": "target",
            "question": "How many?", "expectations_json": json.dumps(exp)}],
        scores=scores, observations=observations, diagnoses=[], recommendations=[], published_at=AT,
        status="succeeded", unplaced={(RUN_ID, "q1", "base"): "no_miss"},
    )
    row, = publication.question_rows
    assert row["answer_outcome"] == official
    assert row["coverage"] == review.coverage
    assert [(r["code"], r["check_id"]) for r in json.loads(row["findings_json"])] == expected
    assert (row["no_proposal_reason"] == "no_miss") is (official == "pass")


@pytest.mark.parametrize("evidence", [
    {}, {"verdict": "pass"}, {"verdicts": {"1": "pass"}},
    {"verdicts": {"1": "pass", "3": "pass"}},
    {"verdicts": {"1": "pass", "2": "pass"}, "verdict": "fail"},
    {"verdicts": {"1": "pass", "2": "pass"}, "outcomes": {"1": "fail", "2": "pass"}},
])
def test_missing_or_inconsistent_correctness_evidence_cannot_certify_two_repeats(evidence):
    score = _score("correctness", "pass", grader_kind="ai", evidence=evidence)
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"expected_answer": "8"}, combined_scores=[score],
        observations=[_obs(), _obs(repeat=2)], planned_repeats=2, answer_basis="correctness",
        answer_outcome=answer_verdict("correctness", [score.model_dump()], trusted=True),
    )
    assert review.incomplete and not is_clean_confirmed([review])


@pytest.mark.parametrize("outcome,attempts", [
    (None, []), ("fail", []), ("pass", [_score("rows_match", "fail", repeat=1)]),
])
def test_official_outcome_and_applicable_attempts_must_support_a_clean_answer(outcome, attempts):
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"reference_sql": "SELECT 8"},
        combined_scores=[_score("rows_match", "pass")], attempt_scores=attempts,
        observations=[_obs()], planned_repeats=1, answer_basis="rows_match", answer_outcome=outcome,
    )
    assert review.incomplete and not is_clean_confirmed([review])


def test_inconsistent_handoff_or_unconfirmed_grade_cannot_certify_a_citation_label():
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"expected_facts": ["8"]},
        combined_scores=[
            _score("facts_match", "not_evaluable", reason="values_found", evidence={"outcomes": {"1": None}}),
            _score("correctness", "pass", grader_kind="ai", evidence={"verdict": "pass"}),
        ],
        observations=[_obs()], planned_repeats=1, answer_basis="facts_match", answer_outcome="pass",
    )
    assert review.incomplete and not is_clean_confirmed([review])
    unknown = review_findings(
        question_id="q1", asker_ref="base", expectations={"expected_answer": "8"},
        combined_scores=[_score("correctness", "pass", grader_kind="ai"), _score("citation_match", "fail")],
        observations=[_obs()], planned_repeats=1, answer_basis="correctness", answer_outcome="pass",
    )
    assert unknown.incomplete
    assert [(r.code, r.answer_passed) for r in unknown.reasons] == [("compare_sources", None)]


def _conversation_review(checks, *, wrong=False, held_out=False):
    turns = [{"turn": n, "expected_answer": "8"} for n in (1, 2)]
    turns[1]["expected_sources"] = [{"kind": "agent", "ref": "ops"}]
    outcome = "fail" if wrong else "pass"
    summary = _score("conversation", outcome, evidence={"graded_turns": [1, 2], "wrong_turns": [2] if wrong else []})
    answers = [_score("correctness", v, turn=t, grader_kind="ai", evidence={"verdict": v})
               for t, v in [(1, "pass"), (2, outcome)]]
    return review_findings(
        question_id="q1", asker_ref="base", expectations={"turns": turns}, combined_scores=[summary],
        attempt_scores=[*answers, *checks], observations=[_obs(turn=1), _obs(turn=2)], planned_repeats=1,
        answer_basis="conversation", answer_outcome=outcome, held_out=held_out,
    )


@pytest.mark.parametrize("wrong", [False, True])
def test_conversation_surfaces_a_turn_citation_once_independently_of_the_answer(wrong):
    checks = [_score("citation_match", "fail", turn=2, repeat=r) for r in (0, 1)]
    checks += [_score("citation_match", "pass", turn=1),
               _score("citation_match", "fail", turn=1, persona="analyst")]
    review = _conversation_review(checks, wrong=wrong)
    assert review.coverage == "complete" and not is_clean_confirmed([review])
    assert [(r.code, r.check_id, r.turn, r.repeat) for r in review.reasons] == [
        ("compare_sources", "citation_match", 2, None),
        *([("review_failed_check", "conversation", 2, None)] if wrong else []),
    ]
    assert review.reasons[0].answer_passed is not wrong
    assert review == _conversation_review(reversed(checks), wrong=wrong)
    assert project_queue_review(_conversation_review(checks, wrong=wrong, held_out=True)) is None


def test_turn_coverage_requires_its_own_checks_and_keeps_attempt_only_misses():
    passed = _score("citation_match", "pass", turn=2)
    assert is_clean_confirmed([_conversation_review([passed])])
    for rows in ([], [passed, passed], [_score("citation_match", "pass", turn=1)],
                 [passed, _score("right_tool", "fail", turn=3)]):
        review = _conversation_review(rows)
        assert review.incomplete and not is_clean_confirmed([review])
        assert not review.reasons

    attempt = _conversation_review([_score("citation_match", "fail", repeat=1, turn=2)])
    assert attempt.incomplete and not is_clean_confirmed([attempt])
    assert [(r.code, r.turn, r.repeat) for r in attempt.reasons] == [("compare_sources", 2, 1)]
    fallback = _conversation_review([passed, _score("right_tool", "fail", turn=1)])
    assert [(r.code, r.check_id, r.turn) for r in fallback.reasons] == [("review_failed_check", "right_tool", 1)]


@pytest.mark.parametrize("evidence", [
    {"graded_turns": [1, 2], "wrong_turns": [2]}, {"graded_turns": [1], "wrong_turns": []},
])
def test_passing_conversation_requires_consistent_evidence_for_graded_turns(evidence):
    turns = [{"turn": n, "reference_sql": "SELECT 8"} for n in (1, 2)]
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"turns": turns},
        combined_scores=[_score("conversation", "pass", evidence=evidence),
                         _score("rows_match", "pass", turn=1), _score("rows_match", "pass", turn=2)],
        observations=[_obs(turn=1), _obs(turn=2)], planned_repeats=1,
        answer_basis="conversation", answer_outcome="pass",
    )
    assert review.incomplete and not is_clean_confirmed([review])


def test_turn_attempt_cannot_borrow_an_observation_from_a_different_trace():
    failed = _score("citation_match", "fail", repeat=1, turn=2).model_copy(update={"trace_id": "other"})
    review = review_findings(
        question_id="q1", asker_ref="base", expectations={"turns": [{"turn": 1}, {"turn": 2}]},
        combined_scores=[_score("conversation", "pass")], attempt_scores=[failed],
        observations=[_obs(turn=1), _obs(turn=2).model_copy(update={"trace_id": "actual", "trace_status": "ok"})],
        planned_repeats=1, answer_basis="conversation", answer_outcome="pass",
    )
    assert review.incomplete and not review.reasons


@pytest.mark.parametrize("outcome", ["pass", "fail"])
def test_absent_attribution_evidence_is_not_an_eligibility_decision(outcome):
    publication = build_publication(
        run=_run_row(),
        questions=[{"question_id": "q1", "kind": "target", "question": "Flights?",
                    "expectations_json": json.dumps({"reference_sql": "SELECT 8"})}],
        scores=[_score("rows_match", outcome)], observations=[_obs()],
        diagnoses=[], recommendations=[], published_at=AT, status="succeeded",
    )
    row, = publication.question_rows
    assert row["answer_outcome"] == outcome and row["coverage"] == "complete"
    assert row["no_proposal_reason"] == "reason_unavailable"


def test_missing_required_checks_across_facts_correctness_sources_tools_conversation_and_persona() -> None:
    obs = _obs("q1", repeat=1)

    # 1. expected_facts + values_found handoff WITHOUT correctness score -> incomplete!
    rev_no_corr = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_facts": ["8 flights"]},
        combined_scores=[_score("facts_match", "not_evaluable", reason="values_found")],
        observations=[obs],
        planned_repeats=1,
        answer_basis="facts_match",
        answer_outcome=None,
    )
    assert rev_no_corr.incomplete is True
    assert rev_no_corr.coverage != "complete"
    assert "missing_required_check" in rev_no_corr.incomplete_reasons
    assert is_clean_confirmed([rev_no_corr]) is False

    # 2. expected_answer WITHOUT correctness score -> incomplete!
    rev_no_ea_corr = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_answer": "A completed flight departed and arrived."},
        combined_scores=[_score("groundedness", "pass", grader_kind="ai", evidence={"verdict": "pass"})],
        observations=[obs],
        planned_repeats=1,
        answer_basis="correctness",
        answer_outcome=None,
    )
    assert rev_no_ea_corr.incomplete is True
    assert "missing_required_check" in rev_no_ea_corr.incomplete_reasons
    assert is_clean_confirmed([rev_no_ea_corr]) is False

    # 3. expected_sources declared WITHOUT citation_match score -> incomplete!
    rev_no_cite = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={
            "reference_sql": "SELECT 8",
            "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.flights.ops"}],
        },
        combined_scores=[_score("rows_match", "pass")],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert rev_no_cite.incomplete is True
    assert rev_no_cite.coverage == "partial"
    assert "missing_required_check" in rev_no_cite.incomplete_reasons
    assert is_clean_confirmed([rev_no_cite]) is False

    # 4. expected_tools declared WITHOUT right_tool score -> incomplete!
    rev_no_tool = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={
            "reference_sql": "SELECT 8",
            "expected_tools": [{"kind": "tool", "name": "flight_ops"}],
        },
        combined_scores=[_score("rows_match", "pass")],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert rev_no_tool.incomplete is True
    assert "missing_required_check" in rev_no_tool.incomplete_reasons
    assert is_clean_confirmed([rev_no_tool]) is False

    # 5. multi-turn conversation WITHOUT conversation score -> incomplete!
    rev_no_conv = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"turns": [{"turn": 1, "question": "Q1"}, {"turn": 2, "question": "Q2"}]},
        combined_scores=[],
        observations=[_obs("q1", repeat=1, turn=1), _obs("q1", repeat=1, turn=2)],
        planned_repeats=1,
        answer_basis="conversation",
        answer_outcome=None,
    )
    assert rev_no_conv.incomplete is True
    assert "missing_required_check" in rev_no_conv.incomplete_reasons
    assert is_clean_confirmed([rev_no_conv]) is False

    # 6. persona expect='refuse' WITHOUT persona_outcome score -> incomplete!
    rev_no_po = review_findings(
        question_id="q1",
        asker_ref="persona:intern",
        expectations={"persona_expectations": {"intern": {"expect": "refuse"}}},
        combined_scores=[],
        observations=[_obs("q1", repeat=1, persona="intern")],
        planned_repeats=1,
        answer_basis="persona_outcome",
        answer_outcome=None,
    )
    assert rev_no_po.incomplete is True
    assert "missing_required_check" in rev_no_po.incomplete_reasons
    assert is_clean_confirmed([rev_no_po]) is False


def test_duplicate_identical_scores_and_malformed_grading_evidence_fail_closed() -> None:
    obs = _obs("q1", repeat=1)
    s_pass = _score("rows_match", "pass")

    # Identical duplicate combined score rows -> unavailable & not clean!
    dup_comb = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 8"},
        combined_scores=[s_pass, s_pass],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert dup_comb.coverage == "unavailable"
    assert dup_comb.incomplete is True
    assert "duplicate_combined_score" in dup_comb.incomplete_reasons
    assert is_clean_confirmed([dup_comb]) is False

    # Duplicate attempt score rows for the same (repeat, turn, check_id) -> unavailable & not clean!
    att = _score("rows_match", "pass", repeat=1)
    dup_att = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 8"},
        combined_scores=[s_pass],
        attempt_scores=[att, att],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome="pass",
    )
    assert dup_att.coverage == "unavailable"
    assert dup_att.incomplete is True
    assert "duplicate_attempt_score" in dup_att.incomplete_reasons
    assert is_clean_confirmed([dup_att]) is False

    # Malformed score dict (unrecognized outcome / bad AI verdict) -> unavailable & not clean!
    malformed = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"expected_answer": "8 flights."},
        combined_scores=[{
            "run_id": RUN_ID,
            "question_id": "q1",
            "repeat": 0,
            "check_id": "correctness",
            "outcome": "maybe",
            "grader_kind": "ai",
            "evidence": {"verdict": "maybe"},
        }],
        observations=[obs],
        planned_repeats=1,
        answer_basis="correctness",
        answer_outcome=None,
    )
    assert malformed.coverage == "unavailable"
    assert malformed.incomplete is True
    assert "malformed_grading_evidence" in malformed.incomplete_reasons
    assert is_clean_confirmed([malformed]) is False


def test_distinct_states_complete_clean_findings_non_applicable_missing_gt_withheld_and_partial() -> None:
    obs = _obs("q1", repeat=1)

    # A. Complete and clean (with deliberately non-applicable checks alongside required passing rows_match)
    clean_pub = build_publication(
        run=_run_row(status="succeeded", repeats=1),
        unplaced={(RUN_ID, "q1", "base"): "no_miss"},
        questions=[{
            "question_id": "q1",
            "kind": "target",
            "question": "How many flights?",
            "expectations_json": json.dumps({"reference_sql": "SELECT 8"}),
        }],
        scores=[
            _score("rows_match", "pass"),
            _score("citation_match", "not_evaluable", reason="no_expected_sources"),
            _score("facts_match", "not_evaluable", reason="no_expected_facts"),
            _score("consistency", "not_evaluable", reason="single_repeat"),
        ],
        observations=[obs],
        diagnoses=[],
        recommendations=[],
        published_at=AT,
        status="succeeded",
    )
    q_clean = clean_pub.question_rows[0]
    assert q_clean["answer_outcome"] == "pass"
    assert q_clean["coverage"] == "complete"
    assert q_clean["incomplete"] is False
    assert q_clean["no_proposal_reason"] == "no_miss"

    # B. Valid values_found -> correctness pass handoff stays complete & clean
    vf_pub = build_publication(
        run=_run_row(status="succeeded", repeats=1),
        unplaced={(RUN_ID, "q1", "base"): "no_miss"},
        questions=[{
            "question_id": "q1",
            "kind": "target",
            "question": "How many flights?",
            "expectations_json": json.dumps({"expected_facts": ["8 flights"]}),
        }],
        scores=[
            _score("facts_match", "not_evaluable", reason="values_found"),
            _score("correctness", "pass", grader_kind="ai", evidence={"verdict": "pass"}),
        ],
        observations=[obs],
        diagnoses=[],
        recommendations=[],
        published_at=AT,
        status="succeeded",
    )
    q_vf = vf_pub.question_rows[0]
    assert q_vf["answer_outcome"] == "pass"
    assert q_vf["coverage"] == "complete"
    assert q_vf["incomplete"] is False
    assert q_vf["no_proposal_reason"] == "no_miss"

    # C. Missing ground truth (authored {} expectations, no failed checks) -> NEVER clean & NEVER no_miss!
    gt_pub = build_publication(
        run=_run_row(status="succeeded", repeats=1),
        questions=[{
            "question_id": "q2",
            "kind": "target",
            "question": "How many flights in Year 2?",
            "expectations_json": json.dumps({}),
        }],
        scores=[
            _score("facts_match", "not_evaluable", reason="no_expected_facts", qid="q2"),
            _score("groundedness", "pass", grader_kind="ai", evidence={"verdict": "pass"}, qid="q2"),
        ],
        observations=[_obs("q2", repeat=1)],
        diagnoses=[],
        recommendations=[],
        published_at=AT,
        status="succeeded",
    )
    q_gt = gt_pub.question_rows[0]
    assert q_gt["answer_outcome"] is None
    assert q_gt["non_verdict_reason"] == "no_expectation"
    assert q_gt["primary_review"] == "improve_benchmark"
    assert q_gt["no_proposal_reason"] != "no_miss"
    assert q_gt["no_proposal_reason"] == "benchmark_fix_only"

    # D. Withheld / inaccessible evidence -> blocked=True, clean_confirmed=False, no_proposal_reason='incomplete_evidence'
    blocked_rev = review_findings(
        question_id="q1",
        asker_ref="base",
        expectations={"reference_sql": "SELECT 8"},
        combined_scores=[_score("rows_match", "not_evaluable", reason="access_blocked")],
        observations=[obs],
        planned_repeats=1,
        answer_basis="rows_match",
        answer_outcome=None,
    )
    assert blocked_rev.blocked is True and blocked_rev.incomplete is True
    assert is_clean_confirmed([blocked_rev]) is False
    assert is_clean_confirmed([
        review_findings(
            question_id="q1",
            asker_ref="base",
            expectations={"reference_sql": "SELECT 8"},
            combined_scores=[_score("rows_match", "pass")],
            observations=[obs],
            planned_repeats=1,
            answer_basis="rows_match",
            answer_outcome="pass",
        )
    ], withheld_count=1) is False

    # E. Pending / partial run -> incomplete & never clean or no_miss
    partial_pub = build_publication(
        run=_run_row(status="partial", repeats=2),
        questions=[{
            "question_id": "q1",
            "kind": "target",
            "question": "How many flights?",
            "expectations_json": json.dumps({"reference_sql": "SELECT 8"}),
        }],
        scores=[_score("rows_match", "pass")],
        observations=[obs],  # only 1 of 2 planned repeats!
        diagnoses=[],
        recommendations=[],
        published_at=AT,
        status="partial",
    )
    q_partial = partial_pub.question_rows[0]
    assert q_partial["incomplete"] is True
    assert q_partial["coverage"] == "partial"
    assert q_partial["no_proposal_reason"] == "incomplete_evidence"
