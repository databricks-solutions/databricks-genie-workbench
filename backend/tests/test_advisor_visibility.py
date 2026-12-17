"""Task 6A.1: Independent visibility matrix tests for governed Advisor serving views.

Verifies fail-closed visibility across:
- owner, eligible non-owner, restricted viewer, non-member, permission change,
  unresolved ownership, denied volume, missing genie scope
- known incomplete vs withheld separation
- count-subtraction leakage prevention (NULL totals when any member is restricted)
- holdout enforcement (no optimization details, only approved benchmark-quality notes)
- disputed benchmark item exclusion from Genie change proposals
- multi-persona collisions (`base` vs `persona_a` vs `persona_b`)
- comparison pair authorization (viewer must have access to BOTH before & retest runs)
- Go/no-go proof: both Flight Year 1 & Year 2 are accurately answerable from permitted views alone.
"""

from __future__ import annotations

from genie_one_eval.store.advisor_views import (
    FORBIDDEN_ADVISOR_COLUMNS,
    AdvisorViewer,
    evaluate_advisor_visibility,
)


def _sample_world() -> dict:
    questions = [
        {
            "question_id": "q_flight_y1",
            "asker_ref": "base",
            "cohort": "main",
            "cited_assets": ["cat.sch.flights_public"],
            "answer_verdict": "fail",
            "verdict_source": "facts",
            "not_evaluable_reason": None,
            "is_holdout": False,
            "is_disputed": False,
            "has_placed_diagnosis": False,
            "review_direction": "improve_benchmark",
            "review_reason_count": 2,
        },
        {
            "question_id": "q_flight_y2",
            "asker_ref": "base",
            "cohort": "main",
            "cited_assets": ["cat.sch.flights_public"],
            "answer_verdict": "not_evaluable",
            "verdict_source": None,
            "not_evaluable_reason": "no_ground_truth",
            "is_holdout": False,
            "is_disputed": False,
            "has_placed_diagnosis": False,
            "review_direction": "improve_benchmark",
            "review_reason_count": 2,
        },
        {
            "question_id": "q_restricted",
            "asker_ref": "base",
            "cohort": "main",
            "cited_assets": ["cat.sch.flights_public", "cat.sch.secret_hr"],
            "answer_verdict": "fail",
            "verdict_source": "answer_correctness",
            "not_evaluable_reason": None,
            "is_holdout": False,
            "is_disputed": False,
            "has_placed_diagnosis": True,
            "review_direction": "check_genie",
            "review_reason_count": 1,
        },
        {
            "question_id": "q_holdout",
            "asker_ref": "base",
            "cohort": "holdout",
            "cited_assets": ["cat.sch.flights_public"],
            "answer_verdict": "fail",
            "verdict_source": "facts",
            "not_evaluable_reason": None,
            "is_holdout": True,
            "is_disputed": False,
            "has_placed_diagnosis": True,
            "review_direction": "improve_benchmark",
            "review_reason_count": 1,
        },
        {
            "question_id": "q_disputed",
            "asker_ref": "base",
            "cohort": "main",
            "cited_assets": ["cat.sch.flights_public"],
            "answer_verdict": "fail",
            "verdict_source": "facts",
            "not_evaluable_reason": None,
            "is_holdout": False,
            "is_disputed": True,
            "has_placed_diagnosis": True,
            "review_direction": "improve_benchmark",
            "review_reason_count": 1,
        },
        {
            "question_id": "q_flight_y1",
            "asker_ref": "persona_exec",
            "cohort": "main",
            "cited_assets": ["cat.sch.flights_public"],
            "answer_verdict": "pass",
            "verdict_source": "facts",
            "not_evaluable_reason": None,
            "is_holdout": False,
            "is_disputed": False,
            "has_placed_diagnosis": False,
            "review_direction": None,
            "review_reason_count": 0,
        },
    ]
    findings = [
        {"question_id": "q_flight_y1", "asker_ref": "base", "direction": "improve_benchmark", "code": "narrow_requirements", "check_id": "answer_correctness", "repeat_num": 1, "turn_num": None, "answer_passed": False},
        {"question_id": "q_flight_y1", "asker_ref": "base", "direction": "check_genie", "code": "compare_sources", "check_id": "sources", "repeat_num": 1, "turn_num": None, "answer_passed": True},
        {"question_id": "q_flight_y2", "asker_ref": "base", "direction": "improve_benchmark", "code": "add_expectation", "check_id": None, "repeat_num": None, "turn_num": None, "answer_passed": None},
        {"question_id": "q_flight_y2", "asker_ref": "base", "direction": "check_genie", "code": "verify_claims", "check_id": "groundedness", "repeat_num": 1, "turn_num": None, "answer_passed": None},
        {"question_id": "q_restricted", "asker_ref": "base", "direction": "check_genie", "code": "check_answer", "check_id": "answer_correctness", "repeat_num": 1, "turn_num": None, "answer_passed": False},
        {"question_id": "q_holdout", "asker_ref": "base", "direction": "check_genie", "code": "check_answer", "check_id": "answer_correctness", "repeat_num": 1, "turn_num": None, "answer_passed": False},
        {"question_id": "q_holdout", "asker_ref": "base", "direction": "improve_benchmark", "code": "add_expectation", "check_id": None, "repeat_num": None, "turn_num": None, "answer_passed": None},
        {"question_id": "q_disputed", "asker_ref": "base", "direction": "check_genie", "code": "check_answer", "check_id": "answer_correctness", "repeat_num": 1, "turn_num": None, "answer_passed": False},
    ]
    fixes = [
        {
            "proposal_ref": "rec_public",
            "before_run_ref": "run-1",
            "before_publication_ref": "pub-1",
            "retest_run_ref": "run-2",
            "retest_publication_ref": "pub-2",
            "lever": "genie_instruction",
            "action_code": "clarify_metric",
            "owner_role": "space_owner",
            "confidence": "likely",
            "reach": "one_question",
            "outcome_status": "improved",
            "improved": 1,
            "regressed": 0,
            "changed": 1,
            "p_value": 0.04,
            "verified_at": "2026-12-14T10:00:00Z",
            "member_question_ids": ["q_flight_y1"],
        },
        {
            "proposal_ref": "rec_merged_with_restricted",
            "before_run_ref": "run-1",
            "before_publication_ref": "pub-1",
            "retest_run_ref": None,
            "retest_publication_ref": None,
            "lever": "genie_instruction",
            "action_code": "clarify_metric",
            "owner_role": "space_owner",
            "confidence": "likely",
            "reach": "two_questions",
            "outcome_status": "proposed",
            "member_question_ids": ["q_flight_y1", "q_restricted"],
        },
        {
            "proposal_ref": "rec_disputed",
            "before_run_ref": "run-1",
            "before_publication_ref": "pub-1",
            "retest_run_ref": None,
            "retest_publication_ref": None,
            "lever": "genie_instruction",
            "action_code": "clarify_metric",
            "owner_role": "space_owner",
            "confidence": "likely",
            "reach": "one_question",
            "outcome_status": "proposed",
            "member_question_ids": ["q_disputed"],
        },
    ]
    return {"questions": questions, "findings": findings, "fix_outcomes": fixes}


def test_non_member_missing_scope_unresolved_ownership_and_uncommitted_fail_closed() -> None:
    world = _sample_world()
    for viewer, pub_id, expected_reason in [
        (AdvisorViewer(principal=None), "pub-1", "missing_caller"),
        (AdvisorViewer(principal="u1", has_genie_scope=False), "pub-1", "missing_genie_scope"),
        (AdvisorViewer(principal="u1", in_access_group=False, is_admin=False), "pub-1", "not_a_member"),
        (AdvisorViewer(principal="u1", ownership_resolved=False), "pub-1", "ownership_unresolved"),
        (AdvisorViewer(principal="u1", is_admin=True), None, "uncommitted_publication"),
    ]:
        res = evaluate_advisor_visibility(
            viewer=viewer,
            run_id="run-1",
            publication_id=pub_id,
            scope_id="scope-1",
            **world,
        )
        assert res.available is False
        assert res.unavailable_reason == expected_reason
        assert res.measures == ()
        assert res.questions == ()
        assert res.findings == ()
        assert res.fix_outcomes == ()


def test_restricted_viewer_sees_unknown_totals_no_subtraction_leak_and_no_merged_restricted_fix() -> None:
    world = _sample_world()
    viewer = AdvisorViewer(
        principal="analyst@example.com",
        readable_assets=frozenset({"cat.sch.flights_public"}),
        readable_runs=frozenset({"run-1", "run-2"}),
    )
    res = evaluate_advisor_visibility(
        viewer=viewer,
        run_id="run-1",
        publication_id="pub-1",
        scope_id="scope-1",
        known_incomplete_count=1,
        **world,
    )
    assert res.available is True
    q_ids = {(q["question_ref"], q["asker_ref"]) for q in res.questions}
    assert ("q_restricted", "base") not in q_ids
    assert ("q_flight_y1", "base") in q_ids
    assert ("q_flight_y2", "base") in q_ids

    # Base asker has restricted question -> aggregate totals MUST be None (prevent count subtraction!)
    by_asker = {m["asker_ref"]: m for m in res.measures}
    assert by_asker["base"]["status"] == "unknown_restricted"
    assert by_asker["base"]["restricted_member_present"] is True
    assert by_asker["base"]["numerator"] is None
    assert by_asker["base"]["denominator"] is None
    assert by_asker["base"]["total_questions"] is None
    assert by_asker["base"]["value_ratio"] is None

    # Separate persona_exec asker has NO restricted question -> cleanly isolated!
    assert by_asker["persona_exec"]["status"] == "computed"
    assert by_asker["persona_exec"]["numerator"] == 1
    assert by_asker["persona_exec"]["denominator"] == 1

    # Merged fix including restricted question MUST NOT appear; public fix with both runs authorized DOES appear
    fix_refs = {f["proposal_ref"] for f in res.fix_outcomes}
    assert "rec_merged_with_restricted" not in fix_refs
    assert "rec_disputed" not in fix_refs
    assert fix_refs == {"rec_public"}


def test_permission_change_revokes_retest_comparison_when_one_side_inaccessible() -> None:
    world = _sample_world()
    # Viewer can read before run-1, NOT retest run-2 -> comparison pair MUST be hidden
    viewer = AdvisorViewer(
        principal="analyst@example.com",
        readable_assets=frozenset({"cat.sch.flights_public"}),
        readable_runs=frozenset({"run-1"}),
    )
    res = evaluate_advisor_visibility(
        viewer=viewer,
        run_id="run-1",
        publication_id="pub-1",
        scope_id="scope-1",
        **world,
    )
    assert res.available is True
    assert res.fix_outcomes == ()


def test_holdout_and_dispute_enforced_even_for_scope_owner() -> None:
    world = _sample_world()
    owner = AdvisorViewer(
        principal="owner@example.com",
        owned_scopes=frozenset({"scope-1"}),
        readable_runs=frozenset({"run-1", "run-2"}),
    )
    res = evaluate_advisor_visibility(
        viewer=owner,
        run_id="run-1",
        publication_id="pub-1",
        scope_id="scope-1",
        known_incomplete_count=1,
        **world,
    )
    assert res.available is True
    # Holdout row hides answer verdict & investigative details, allows only improve_benchmark
    holdout_row = next(q for q in res.questions if q["question_ref"] == "q_holdout")
    assert holdout_row["answer_verdict"] is None
    assert holdout_row["has_placed_diagnosis"] is False
    assert holdout_row["review_direction"] == "improve_benchmark"
    holdout_findings = [f for f in res.findings if f["question_ref"] == "q_holdout"]
    assert all(f["direction"] == "improve_benchmark" for f in holdout_findings)
    assert all(f["check_id"] is None for f in holdout_findings)

    # Disputed benchmark item NEVER becomes a Genie change proposal
    assert "rec_disputed" not in {f["proposal_ref"] for f in res.fix_outcomes}
    disputed_findings = [f for f in res.findings if f["question_ref"] == "q_disputed"]
    assert all(f["direction"] == "improve_benchmark" for f in disputed_findings)

    # Known incomplete count is preserved openly when no restricted items exist
    base_m = next(m for m in res.measures if m["asker_ref"] == "base")
    assert base_m["restricted_member_present"] is False
    assert base_m["known_incomplete_count"] == 1


def test_denied_volume_keeps_structured_run_facts_and_marks_guidance_unavailable() -> None:
    world = _sample_world()
    viewer = AdvisorViewer(
        principal="owner@example.com",
        owned_scopes=frozenset({"scope-1"}),
        has_volume_access=False,
    )
    res = evaluate_advisor_visibility(
        viewer=viewer,
        run_id="run-1",
        publication_id="pub-1",
        scope_id="scope-1",
        **world,
    )
    assert res.available is True
    assert res.guidance_available is False
    assert len(res.questions) > 0
    assert len(res.findings) > 0


def test_flight_year_1_and_year_2_answerable_from_permitted_views_with_zero_forbidden_fields() -> None:
    world = _sample_world()
    owner = AdvisorViewer(principal="owner@example.com", owned_scopes=frozenset({"scope-1"}))
    res = evaluate_advisor_visibility(
        viewer=owner,
        run_id="run-1",
        publication_id="pub-1",
        scope_id="scope-1",
        **world,
    )
    for row in (*res.measures, *res.questions, *res.findings, *res.fix_outcomes):
        assert set(row.keys()).isdisjoint(FORBIDDEN_ADVISOR_COLUMNS)

    # Flight Year 1: narrow_requirements + compare_sources (with answer_passed=True)
    y1_codes = {f["code"] for f in res.findings if f["question_ref"] == "q_flight_y1"}
    assert {"narrow_requirements", "compare_sources"}.issubset(y1_codes)

    # Flight Year 2: add_expectation + verify_claims
    y2_codes = {f["code"] for f in res.findings if f["question_ref"] == "q_flight_y2"}
    assert {"add_expectation", "verify_claims"}.issubset(y2_codes)
