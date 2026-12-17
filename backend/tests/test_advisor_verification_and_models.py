"""Section 6 (P0) regression suite: eliminate false Advisor verification & validate real Task 3 models.

Reproduces the independent review's P0 defect FIRST:
- Official evidence: 0 of 1 correct, 2 questions needing review, 0 suggested fixes.
- Contradictory model prose: "1 of 1 checked answers was correct. There are 3 suggested fixes."
- MUST fail verification (verified=False) and return the approved evidence-only fallback — NEVER verified=True!

Also exercises real Task 3 Pydantic response models (`RunDetail`, `RunSummary`, `RunRecommendations`,
`QuestionDetail`, `RunReview`, `ReviewItem`, `ReviewReason`, `OwnerGroup`, `LeverGroup`, `Recommendation`)
directly through `build_review_context` and `verify_advisor_reply`.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from genie_one_eval.scorers.prompts import CORRECTNESS, GROUNDEDNESS
from hypothesis import given
from hypothesis import strategies as st

from backend.models import (
    Artifact,
    CheckOutcome,
    LeverGroup,
    MeasureValue,
    OwnerGroup,
    PublicationInfo,
    QuestionDetail,
    QuestionGroundTruth,
    QuestionResult,
    Recommendation,
    RepeatResult,
    ReviewChatMessage,
    ReviewItem,
    ReviewReason,
    RunDetail,
    RunRecommendations,
    RunReview,
    RunSummary,
    Verification,
)
from backend.services.genie_one_eval_chat.review_context import build_review_context
from backend.services.genie_one_eval_chat.review_reply import (
    UNVERIFIED_FALLBACK_TEXT,
    verify_advisor_reply,
)
from backend.tests._g1e_fakes import ADMIN, RUN_A, g1e  # noqa: F401
from backend.tests.test_g1e_task3_review_read_model import (
    AGENT_CITED,
    TABLE_CITED_OK,
    _commit_warehouse_publication,
    _insert_obs,
    _insert_run,
    _obs_doc,
    _score,
)

RUN_ID = "01234567-89ab-4def-8123-456789abcdef"
RETEST_RUN_ID = "fedcba98-7654-4321-8fed-cba987654321"
REC_ID_1 = "a" * 64
REC_ID_2 = "b" * 64
T0 = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)

MANIFEST = {
    "bundle_revision": "guide-v1",
    "supported_policy_versions": ["1.0.0"],
    "sections": [
        {
            "section_id": "cause-to-fix",
            "topic": "supported_remedies",
            "filename": "05-supported-remedies.md",
            "citation_label": "Guide: Supported remedies",
            "supported_policy_versions": ["1.0.0"],
        },
        {
            "section_id": "verdict-rules",
            "topic": "verdicts_and_citations",
            "filename": "03-verdicts-and-citations.md",
            "citation_label": "Guide: How verdicts and citations are decided",
            "supported_policy_versions": ["1.0.0"],
        },
    ],
}


def _flight_run_detail(*, publication_id: str = "pub-flight-1", policy_version: str = "1.0.0", restricted: bool = False) -> RunDetail:
    pub = PublicationInfo(
        source="published",
        publication_id=publication_id,
        policy_version=policy_version,
    )
    summary = RunSummary(
        run_id=RUN_ID,
        status="succeeded",
        phase="publish",
        question_set_ref="scope:flights@1",
        question_set_name="Flights Benchmark",
        question_set_version="1",
        triggered_by="alice@example.com",
        eval_identity="group",
        repeats=1,
        started_at=T0,
        finished_at=T0,
        questions_total=None if restricted else 2,
        questions_passed=None if restricted else 0,
        questions_evaluable=None if restricted else 2,
        answer_accuracy=MeasureValue(value=0.0, evaluable=1, total=2),
    )
    return RunDetail(
        run=summary,
        error=None,
        job_run_url=None,
        asks_failed=0,
        questions=[],
        publication=pub,
    )


def _flight_recommendations(
    *,
    publication_id: str = "pub-flight-1",
    policy_version: str = "1.0.0",
    with_fix: bool = False,
    verification: Verification | None = None,
    fix_state: str = "proposed",
    restricted: bool = False,
    clean_confirmed: bool = False,
    review_missing: bool = False,
) -> RunRecommendations:
    pub = PublicationInfo(
        source="published",
        publication_id=publication_id,
        policy_version=policy_version,
    )
    groups: list[OwnerGroup] = []
    if with_fix:
        rec = Recommendation(
            recommendation_id=REC_ID_1,
            run_id=RUN_ID,
            theme_id=None,
            category="missing_context",
            lever="page",
            action="update_page",
            target_ref="page:main.flights.defs",
            owner_role="curator",
            owner_ref="data-curators",
            proposed_content="# Define operated flights",
            evidence={"question_ids": ["q_flight_y1"]},
            expected_effect={"question_ids": ["q_flight_y1"], "summary": "Defines operated flights."},
            reach="asset",
            prerequisites={},
            confidence="Likely",
            verification_status="pending",
            rank_score=0.9,
            artifact=Artifact(media_type="text/markdown", filename="fix.md"),
            open_asset_url=None,
            fix_state=fix_state,  # type: ignore[arg-type]
            applied=(
                {"before_run_id": RUN_ID, "applied_by": "curator", "applied_at": T0.replace(hour=11)}
                if verification else None
            ),
            verification=verification,
        )
        groups = [
            OwnerGroup(
                owner_role="curator",
                owner_ref="data-curators",
                levers=[LeverGroup(lever="page", recommendations=[rec])],
            )
        ]

    review: RunReview | None = None
    if not review_missing:
        if clean_confirmed:
            review = RunReview(
                state="complete",
                clean_confirmed=True,
                question_count=0,
                incomplete_count=0,
                items=[],
            )
        else:
            review = RunReview(
                state="partial" if restricted else "complete",
                clean_confirmed=False,
                holdout_present=False,
                question_count=None if restricted else 2,
                incomplete_count=None if restricted else 0,
                items=[
                    ReviewItem(
                        question_id="q_flight_y1",
                        primary="investigate",
                        reasons=[
                            ReviewReason(direction="investigate", code="check_answer_difference", check_id="correctness", asker_ref="base"),
                            ReviewReason(direction="investigate", code="compare_sources", check_id="citation_match", asker_ref="base"),
                        ],
                    ),
                    ReviewItem(
                        question_id="q_flight_y2",
                        primary="improve_benchmark",
                        reasons=[
                            ReviewReason(direction="improve_benchmark", code="add_expectation", asker_ref="base"),
                            ReviewReason(direction="investigate", code="verify_claims", check_id="groundedness", asker_ref="base"),
                        ],
                    ),
                ],
            )

    return RunRecommendations(
        run_id=RUN_ID,
        status="succeeded",
        ready=True,
        groups=groups,
        review=review,
        publication=pub,
    )


def _flight_q1_detail(*, held_out: bool = False) -> QuestionDetail:
    return QuestionDetail(
        run_id=RUN_ID,
        question_id="q_flight_y1",
        question="How many flights in Year 1?",
        kind="target",
        persona=None,
        outcome="fail",
        inconsistent=False,
        not_evaluable_reason=None,
        checks=[
            CheckOutcome(check_id="facts_match", outcome="pass", reason="values_found", evidence={}),
            CheckOutcome(check_id="correctness", outcome="fail", reason="headline_wrong", evidence={}),
            CheckOutcome(check_id="citation_match", outcome="fail", reason="missing_source", evidence={}),
        ],
        repeats=[],
        diagnosis=None,
        recommendation_ids=[],
        ground_truth=QuestionGroundTruth(
            expected_answer="8 operated flights.",
            expected_facts=["10 scheduled", "2 cancelled", "8 operated"],
        ),
        answer_outcome="fail",
        held_out=held_out,
        review_findings=[
            ReviewReason(direction="investigate", code="check_answer_difference", check_id="correctness", asker_ref="base"),
            ReviewReason(direction="investigate", code="compare_sources", check_id="citation_match", asker_ref="base"),
        ],
        publication=PublicationInfo(source="published", publication_id="pub-flight-1", policy_version="1.0.0"),
    )


def _summary_packet(recs, *, publication_id="pub-flight-1", detail=None, clean_index=None):
    summary = _flight_run_detail()
    summary.run.eval_principal = "flight-group"
    summary.run.repeats = 2
    summary.questions = [
        QuestionResult(
            question_id=qid, question="Private text", kind="target", outcome="fail", inconsistent=False,
            repeats_errored=0, checks=[], repeats=[
                RepeatResult(repeat=n, status="completed", error_code=None, deep_link=None, citations=[])
                for n in (1, 2)
            ],
        )
        for qid in ("q_flight_y1", "q_flight_y2")
    ]
    if clean_index is not None:
        # Answer accuracy stays 0/1 out of two headline members, independently
        # of the three visible questions in the displayed order.
        summary.run.questions_total = 3
        summary.questions.insert(clean_index, summary.questions[0].model_copy(update={
            "question_id": "clean", "outcome": "pass",
        }))
    return build_review_context(
        run_id=RUN_ID, publication_id=publication_id, asker="base",
        focus_question_id="q_flight_y1" if detail else None, focus_recommendation_id=None,
        read_run_summary=lambda rid: summary, read_recommendations_with_review=lambda rid: recs,
        read_question_detail=lambda rid, qid: detail if detail else pytest.fail("summary read a detail"),
        guide_manifest=None,
    )


@pytest.mark.parametrize("message", [
    "What about the other one?", "And the other one?", "What about the other question, please?",
    "Why did Question 2 fail?", "Check Q2", "Question 2 and question 3",
])
def test_headline_is_not_question_membership_or_order(message):
    from backend.services.genie_one_eval_chat.review import _followup_packet

    packet = _summary_packet(_flight_recommendations(), clean_index=1)
    assert packet.total_questions == packet.review_question_count == 2

    def candidate(p, member):
        return verify_advisor_reply(
            raw_text=json.dumps({"intent": "explain_question_finding", "evidence_refs": [f"ev:review:q_flight_y{member}"]}),
            turn_id="example", packet=p, retrieved_guide_ids=(),
        ).message

    prior = ReviewChatMessage.model_validate(candidate(packet, 1))
    assert prior.verified
    narrowed = _followup_packet(packet, message, prior)
    reply = candidate(narrowed, 2)
    assert not reply["verified"] and not reply["ui_elements"]
    assert not narrowed.prompt_payload["review_items"]


def test_ordinals_come_from_visible_run_not_queue_and_bind_the_destination():
    from backend.services.genie_one_eval_chat.review import _followup_packet

    packet = _summary_packet(_flight_recommendations(), clean_index=0)
    items = packet.prompt_payload["review_items"]
    assert [item["question_number"] for item in items] == [2, 3]
    assert "Private text" not in json.dumps(items)
    assert _summary_packet(
        _flight_recommendations(), clean_index=0, detail=_flight_q1_detail(),
    ).prompt_payload["focused_question"]["question_number"] == 2
    selected = _followup_packet(packet, "Why did Question #2 fail?", None)
    assert selected.prompt_payload["review_items"] == items[:1]
    assert selected.question_detail_reads == 0


@pytest.mark.parametrize("publication_id", [None, "pub-flight-1"])
@pytest.mark.parametrize("holdout", [True, None])
def test_task3_label_never_establishes_a_non_holdout_or_permits_individual_advice(publication_id, holdout):
    recs = _flight_recommendations(with_fix=True)
    item = recs.review.items[1]
    item.question_label = "Private text"
    item.reasons = [ReviewReason(direction="improve_benchmark", code="add_expectation", asker_ref="base")]
    assert "held_out" not in item.model_dump()
    if holdout:
        recs.review.holdout_present = True
    else:
        recs = recs.model_dump(mode="json")
        recs["review"].pop("holdout_present")
    packet = _summary_packet(recs, publication_id=publication_id)
    assert packet.question_detail_reads == 0 and packet.review_question_count == 2
    assert packet.authorized_handles == {f"ev:run:{RUN_ID}"}
    assert "q_flight_" not in json.dumps(packet.prompt_payload)
    for intent, handle in (("suggest_question_wording", "ev:review:q_flight_y2"),
                           ("explain_suggested_fix", f"ev:fix:{REC_ID_1}")):
        reply = verify_advisor_reply(
            raw_text=json.dumps({"intent": intent, "evidence_refs": [handle]}),
            turn_id="holdout", packet=packet, retrieved_guide_ids=[],
        )
        assert not reply.verified and not reply.message["ui_elements"]
        assert "Private text" not in json.dumps(reply.message)


def test_pydantic_default_is_not_explicit_question_holdout_proof():
    detail = _flight_q1_detail().model_dump(exclude={"held_out"})
    with pytest.raises(ValueError):
        _summary_packet(_flight_recommendations(), publication_id=None, detail=QuestionDetail.model_validate(detail))


@pytest.mark.parametrize("publication_id", [None, "pub-flight-1"])
@pytest.mark.parametrize("coords", [[(2, None)], [(2, 3)], [(2, 3), (2, 3)], [(1, 3), (2, 3)], [(2, 1), (2, 2)]])
def test_summary_typed_link_preserves_only_unambiguous_finding_coordinates(publication_id, coords):
    recs = _flight_recommendations()
    recs.review.items[0].reasons = [
        ReviewReason(direction="investigate", code="compare_sources", asker_ref="base", repeat=repeat, turn=turn,
                     check_id=f"citation_{index}")
        for index, (repeat, turn) in enumerate(coords)
    ]
    packet = _summary_packet(recs, publication_id=publication_id)
    assert packet.question_detail_reads == 0
    for extra in ({"next": "sources"}, {"summary": "unverified"}):
        candidate = {"intent": "explain_question_finding", "evidence_refs": ["ev:review:q_flight_y1"], **extra}
        result = verify_advisor_reply(raw_text=json.dumps(candidate), turn_id="link", packet=packet, retrieved_guide_ids=[])
        reply = ReviewChatMessage.model_validate(result.message, strict=True)
        if len(set(coords)) > 1:
            assert not reply.verified and not reply.ui_elements
        else:
            assert reply.verified == ("next" in extra)
            [dest] = reply.ui_elements
            assert (dest.kind, dest.question_id, dest.repeat_num, dest.turn_num) == ("sources", "q_flight_y1", *coords[0])


def test_omitted_pin_does_not_allow_an_unrelated_fix_or_a_summary_to_replace_finding_proof():
    packet = _summary_packet(_flight_recommendations(with_fix=True), publication_id=None)
    for intent, handles in (
        ("explain_suggested_fix", [f"ev:fix:{REC_ID_1}", "ev:review:q_flight_y2"]),
        ("explain_question_finding", [f"ev:run:{RUN_ID}"]),
    ):
        reply = verify_advisor_reply(
            raw_text=json.dumps({"intent": intent, "evidence_refs": handles}),
            packet=packet, turn_id="unrelated", retrieved_guide_ids=[],
        )
        assert not reply.verified and not reply.message["ui_elements"]


def test_published_flights_http_to_advisor_preserves_null_and_official_counts(g1e):  # noqa: F811
    """Exercise real Task 3 responses, not a summary with answer counts in all-check fields."""
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    for qid, expectations in (
        ("first", {"expected_facts": ["8"], "expected_answer": "8 operated flights",
                   "expected_sources": [{"kind": "agent", "ref": AGENT_CITED["ref"]}]}),
        ("second", {}),
    ):
        wh.insert("questions", run_id=RUN_A, question_id=qid, kind="target", persona="base",
                  question=f"How many flights operated in the {qid} year?", expectations_json=json.dumps(expectations))
        _insert_obs(wh, RUN_A, qid, 1, _obs_doc(RUN_A, qid, 1, citations=[TABLE_CITED_OK], final_answer="8"))
    for repeat in (0, 1):
        wh.insert("scores", **_score("first", "facts_match", "not_evaluable", reason="values_found", repeat=repeat))
        wh.insert("scores", **_score("first", "citation_match", "fail", reason="expected_source_not_cited", repeat=repeat))
        for qid, check, prompt in (("first", "correctness", CORRECTNESS), ("second", "groundedness", GROUNDEDNESS)):
            score = _score(qid, check, "fail", repeat=repeat, evidence={
                "schema_version": 1, "verdict": "fail", "prompt": prompt.ref, "prompt_hash": prompt.sha256,
            })
            wh.insert("scores", **(score | {"grader_kind": "ai", "grader_ref": prompt.ref}))
    publication_id = _commit_warehouse_publication(wh)

    def read(path):
        response = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}{path}", headers=ADMIN)
        assert response.status_code == 200
        body = response.json()
        assert body["publication"]["publication_id"] == publication_id
        return body

    run = read("")
    recs = read("/recommendations?include_review=true")
    detail = read("/questions/second")
    assert run["run"]["questions_evaluable"] == 2
    assert run["run"]["answer_accuracy"] == {"value": 0, "evaluable": 1, "total": 2}
    assert (detail["answer_outcome"], detail["outcome"]) == (None, "fail")
    assert [r["code"] for r in detail["review_findings"]] == ["add_expectation", "verify_claims"]
    pkt = build_review_context(
        run_id=RUN_A, asker="base", focus_question_id="second", focus_recommendation_id=None,
        read_run_summary=lambda rid: run, read_recommendations_with_review=lambda rid: recs,
        read_question_detail=lambda rid, qid: detail, guide_manifest=None,
    )
    reply = verify_advisor_reply(
        raw_text=json.dumps({"intent": "explain_question_finding", "evidence_refs": ["ev:question:second"]}),
        turn_id="second", packet=pkt, retrieved_guide_ids=[],
    )
    assert reply.verified
    assert pkt.prompt_payload["focused_question"]["answer_verdict"] is None
    assert pkt.entries["ev:question:second"].facts["answer_verdict"] is None
    assert (pkt.prompt_payload["run"]["correct"], pkt.prompt_payload["run"]["evaluable"]) == (0, 1)
    content = reply.message["content"]
    assert "0 of 1" in content and "0 of 2" not in content
    assert "2 questions need review" in content and "0 suggested fixes" in content
    assert "answer verdict failed" not in content and "no answer verdict" in content
    assert "no saved expected answer" in content and "supporting-claims" in content
    assert reply.message["ui_elements"][0]["kind"] == "ground_truth"

    first = build_review_context(
        run_id=RUN_A, asker="base", focus_question_id="first", focus_recommendation_id=None,
        read_run_summary=lambda rid: run, read_recommendations_with_review=lambda rid: recs,
        read_question_detail=lambda rid, qid: read("/questions/first"), guide_manifest=None,
    )
    for packet, qid, subject in ((first, "first", "source"), (pkt, "second", "expected answer")):
        for intent in ("ask_clarification", "suggest_question_wording"):
            guided = verify_advisor_reply(
                raw_text=json.dumps({"intent": intent, "evidence_refs": [f"ev:question:{qid}"]}),
                turn_id=qid, packet=packet, retrieved_guide_ids=[],
            )
            assert guided.verified
            guidance = guided.message["content"].split("What to check: ")[1]
            assert subject in guidance.split(":", 1)[-1].lower()
            assert "8 operated flights" not in guidance
            assert len(guided.message["ui_elements"]) <= 1

    recs["ready"] = False
    recs["review"]["state"] = "partial"
    run["run"]["fixes_waiting"] = None
    unavailable = build_review_context(
        run_id=RUN_A, asker="base", focus_question_id=None, focus_recommendation_id=None,
        read_run_summary=lambda rid: run, read_recommendations_with_review=lambda rid: recs,
        read_question_detail=None, guide_manifest=None,
    )
    answer = verify_advisor_reply(
        raw_text=json.dumps({"intent": "explain_no_fixes", "evidence_refs": [f"ev:run:{RUN_A}"]}),
        turn_id="unknown", packet=unavailable, retrieved_guide_ids=[],
    )
    assert not answer.verified and unavailable.fix_count is None
    assert "0 suggested fixes" not in answer.message["content"]


@pytest.mark.parametrize("field", ["publication_id", "source", "policy_version"])
def test_focused_question_requires_the_same_published_revision(field):
    detail = _flight_q1_detail().model_dump()
    detail["publication"][field] = "unavailable"
    with pytest.raises(ValueError):
        _packet_for(_flight_run_detail(), detail)


def _packet_for(summary, detail=None):
    # The count-shape probes below supply only the fields under test. Bind
    # those projections to the same revision as the recommendations fixture.
    identity = {"run_id": RUN_ID, "publication": _flight_run_detail().publication.model_dump()}
    if isinstance(summary, dict):
        summary = identity | summary
    if isinstance(detail, dict):
        detail = identity | {"question_id": "q_flight_y1"} | detail
    return build_review_context(
        run_id=RUN_ID, asker="base", focus_question_id="q_flight_y1" if detail else None,
        focus_recommendation_id=None, read_run_summary=lambda rid: summary,
        read_recommendations_with_review=lambda rid: _flight_recommendations(),
        read_question_detail=lambda rid, qid: detail, guide_manifest=None,
    )


@pytest.mark.parametrize(("measure", "expected"), [
    ({"headline": {"right": 1, "evaluable": 1, "total": 1, "value": 1.0},
      "answer_accuracy": {"value": 0.5, "evaluable": 2, "total": 2}}, (1, 1, 1)),
    ({"answer_accuracy": {"value": 2 / 3, "evaluable": 3, "total": 3}}, (2, 3, 3)),
    ({"answer_accuracy": {"value": None, "evaluable": 0, "total": 2}}, (None, 0, 2)),
    ({"answer_accuracy": {"value": 0.5, "evaluable": 1, "total": 2}}, (None, 1, 2)),
    ({"headline": None, "benchmark_version": 1,
      "answer_accuracy": {"value": 0.5, "evaluable": 2, "total": 2}}, (None, None, None)),
    ({"evaluable": 2, "value": 1.0}, (None, 2, 3)),
    ({"answer_accuracy": None}, (None, None, 3)),
    ({}, (None, None, 3)),
])
def test_only_answer_counts_never_all_check_or_rounded_guesses(measure, expected):
    packet = _packet_for({"questions_total": 3, "questions_evaluable": 3, "questions_passed": 0, **measure})
    assert (packet.correct_count, packet.evaluable_count, packet.total_questions) == expected


@given(right=st.integers(0, 100), wrong=st.integers(0, 100), other=st.integers(1, 100))
def test_changing_non_answer_outcomes_cannot_change_answer_accuracy(right, wrong, other):
    decided = right + wrong
    total = decided + other
    measure = {"value": right / decided if decided else None, "evaluable": decided, "total": total}
    for passed in (0, right + other):
        packet = _packet_for({"questions_total": total, "questions_passed": passed,
                              "questions_evaluable": total, "answer_accuracy": measure})
        assert (packet.correct_count, packet.evaluable_count) == (right if decided else None, decided)


def test_redacted_run_question_suppresses_even_populated_answer_counts():
    run = _flight_run_detail().model_dump()
    run["questions"] = [{"redaction": {"reason": "read_check_failed"}}]
    packet = _packet_for(run)
    assert packet.restricted_present
    for field in ("correct", "evaluable", "total_questions", "review_question_count"):
        assert packet.prompt_payload["run"][field] is None


@pytest.mark.parametrize("with_review", [True, False])
def test_unavailable_visibility_never_exports_aggregate_counts_on_a_summary_only_read(with_review):
    run = _flight_run_detail().model_dump()
    run.pop("questions", None)
    recs = _flight_recommendations().model_dump()
    recs["review"] = ({"state": "unavailable", "question_count": None, "incomplete_count": None,
                       "items": [], "clean_confirmed": False} if with_review else None)
    packet = build_review_context(
        run_id=RUN_ID, asker="base", focus_question_id=None, focus_recommendation_id=None,
        read_run_summary=lambda rid: run, read_recommendations_with_review=lambda rid: recs,
        read_question_detail=None, guide_manifest=None,
    )
    for data in (packet.entries[f"ev:run:{RUN_ID}"].facts, packet.prompt_payload["run"]):
        for field in ("correct", "evaluable", "total_questions", "review_question_count", "fix_count"):
            assert data[field] is None, field
    assert packet.restricted_present and not packet.clean_confirmed


def test_legacy_explicit_answer_fields_but_not_over_all_check_or_explicit_null():
    legacy = {"correct": 1, "evaluable": 1, "total_questions": 2}
    detail = {"answer_verdict": "pass", "outcome": "fail"}
    handle = "ev:question:q_flight_y1"
    old = _packet_for(legacy, detail)
    assert (old.correct_count, old.evaluable_count, old.total_questions) == (1, 1, 2)
    assert old.entries[handle].facts["answer_verdict"] == "pass"
    for unavailable in ({**detail, "answer_outcome": None}, {"outcome": "fail"}):
        assert _packet_for(legacy, unavailable).entries[handle].facts["answer_verdict"] is None


@pytest.mark.parametrize(("intent", "extra"), [
    ("ask_clarification", {"clarification_question": "Your data is missing. Should the owner change your permissions?"}),
    ("suggest_question_wording", {"suggested_wording": "What changed after the owner corrected your account?"}),
    ("explain_question_finding", {"summary": "The owner removed data from this benchmark."}),
    ("explain_question_finding", {"notes": "Business users confirmed the answer."}),
    ("explain_question_finding", {"next_steps": [{"kind": "answer", "label": "Change permissions."}]}),
])
def test_model_prose_cannot_receive_a_verified_badge(intent, extra):
    packet = _packet_for(_flight_run_detail())
    reply = verify_advisor_reply(
        raw_text=json.dumps({"intent": intent, "evidence_refs": ["ev:review:q_flight_y2"], **extra}),
        turn_id="untrusted", packet=packet, retrieved_guide_ids=[],
    )
    assert reply.verified is False and reply.message["verified"] is False
    assert reply.message["content"] == UNVERIFIED_FALLBACK_TEXT
    assert [d["label"] for d in reply.message["ui_elements"]] == ["View evidence"]
    assert reply.message["ui_elements"][0]["question_id"] == "q_flight_y2"


def test_duplicate_fields_cannot_hide_untrusted_prose():
    reply = verify_advisor_reply(
        raw_text='{"intent":"ask_clarification","evidence_refs":["ev:review:q_flight_y2"],'
                 '"clarification_question":"The data is missing.","clarification_question":null}',
        turn_id="duplicate", packet=_packet_for(_flight_run_detail()), retrieved_guide_ids=[],
    )
    assert not reply.verified and reply.message["content"] == UNVERIFIED_FALLBACK_TEXT


@pytest.mark.parametrize(("intent", "label"), [
    ("ask_clarification", "Clarifying question:"),
    ("suggest_question_wording", "Suggested wording (not applied):"),
])
def test_text_free_intents_render_server_templates(intent, label):
    packet = _packet_for(_flight_run_detail(), _flight_q1_detail())
    reply = verify_advisor_reply(
        raw_text=json.dumps({"intent": intent, "evidence_refs": ["ev:question:q_flight_y1"]}),
        turn_id="template", packet=packet, retrieved_guide_ids=[],
    )
    assert reply.verified and label in reply.message["content"]
    assert "answer verdict failed" in reply.message["content"]


def test_p0_independent_repro_contradictory_counts_rejected_never_verified() -> None:
    """EXACT independent review P0 reproduction:
    Official evidence: 0 of 1 correct, 2 questions needing review, 0 suggested fixes.
    Contradictory model reply: '1 of 1 checked answers was correct. There are 3 suggested fixes.'
    MUST return verified=False and NEVER echo the contradictory prose!
    """
    pkt = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=None,
        focus_recommendation_id=None,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(),
        read_question_detail=None,
        guide_manifest=MANIFEST,
    )
    assert pkt.correct_count == 0
    assert pkt.evaluable_count == 1
    assert pkt.total_questions == 2
    assert pkt.review_question_count == 2
    assert pkt.fix_count == 0

    contradictory = json.dumps({
        "intent": "explain_no_fixes",
        "summary": "1 of 1 checked answers was correct. There are 3 suggested fixes.",
        "evidence_refs": [f"ev:run:{RUN_ID}"],
        "guide_refs": [],
        "next_steps": [],
    })
    res = verify_advisor_reply(
        raw_text=contradictory,
        turn_id="turn-repro",
        packet=pkt,
        retrieved_guide_ids=[],
    )
    assert res.verified is False
    assert res.message["verified"] is False
    assert res.message["content"] == UNVERIFIED_FALLBACK_TEXT
    assert "1 of 1" not in res.message["content"]
    assert "3 suggested fixes" not in res.message["content"]


def test_real_task3_pydantic_models_groups_list_findings_and_null_unknown_counts() -> None:
    """Exercise REAL Task 3 Pydantic response models through `build_review_context`:
    - `RunRecommendations.groups[].levers[].recommendations` MUST populate `ev:fix:<id>` and `fix_count == 1`!
    - `QuestionDetail.review_findings: list[ReviewReason]` MUST populate focused question reasons!
    - Unknown counts (`None` when restricted or `review=None`) MUST STAY `None`, NEVER become `0`!
    """
    pkt_with_fix = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id="q_flight_y1",
        focus_recommendation_id=REC_ID_1,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(with_fix=True),
        read_question_detail=lambda rid, qid: _flight_q1_detail(),
        guide_manifest=MANIFEST,
    )
    assert pkt_with_fix.fix_count == 1
    assert f"ev:fix:{REC_ID_1}" in pkt_with_fix.entries
    fix_entry = pkt_with_fix.entries[f"ev:fix:{REC_ID_1}"]
    assert fix_entry.facts["lever"] == "page"
    assert fix_entry.facts["owner_role"] == "curator"

    q_entry = pkt_with_fix.entries["ev:question:q_flight_y1"]
    q_codes = [r["code"] for r in q_entry.facts["review_reasons"]]
    assert "check_answer_difference" in q_codes
    assert "compare_sources" in q_codes
    assert q_entry.facts["answer_verdict"] == "fail"
    assert q_entry.facts["has_expected_answer"] is True
    assert q_entry.facts["has_expected_facts"] is True

    # Restricted: unknown counts MUST stay None — NEVER 0!
    pkt_restricted = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=None,
        focus_recommendation_id=None,
        read_run_summary=lambda rid: _flight_run_detail(restricted=True),
        read_recommendations_with_review=lambda rid: _flight_recommendations(restricted=True),
        read_question_detail=None,
        guide_manifest=MANIFEST,
    )
    assert pkt_restricted.restricted_present is True
    assert pkt_restricted.correct_count is None
    assert pkt_restricted.evaluable_count is None
    assert pkt_restricted.total_questions is None
    assert pkt_restricted.known_incomplete_count is None
    assert pkt_restricted.review_question_count is None

    # Missing review object -> review_state == "unavailable", counts are None (NOT 0!)
    pkt_missing_review = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=None,
        focus_recommendation_id=None,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(review_missing=True),
        read_question_detail=None,
        guide_manifest=MANIFEST,
    )
    assert pkt_missing_review.review_state == "unavailable"
    assert pkt_missing_review.known_incomplete_count is None
    assert pkt_missing_review.review_question_count is None


def test_server_renders_authoritative_facts_never_trusting_arbitrary_model_prose() -> None:
    """Task 6A.4: model selects closed intent + authorized handles; SERVER renders official facts!
    Even if the model omits `summary` completely (pure Task 6A.4 selection JSON), the server renders
    the exact official counts, findings, and typed destinations. And arbitrary model prose is NEVER
    accepted verbatim as verified factual content!
    """
    pkt = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id="q_flight_y1",
        focus_recommendation_id=None,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(),
        read_question_detail=lambda rid, qid: _flight_q1_detail(),
        guide_manifest=MANIFEST,
    )
    selection_only = json.dumps({
        "intent": "explain_no_fixes",
        "evidence_refs": [f"ev:run:{RUN_ID}", "ev:review:q_flight_y1", "ev:review:q_flight_y2"],
        "guide_refs": ["cause-to-fix"],
        "next": "sources",
    })
    res = verify_advisor_reply(
        raw_text=selection_only,
        turn_id="turn-select",
        packet=pkt,
        retrieved_guide_ids=["cause-to-fix"],
    )
    assert res.verified is True
    assert res.message["verified"] is True
    content = res.message["content"]
    # Server rendered authoritative facts directly from Task 3 packet!
    assert "0 of 1" in content
    assert "0 suggested fixes" in content
    assert "2 questions need review" in content
    assert "This run" in content
    assert "What to check" in content
    # Arbitrary sneaky model prose must NEVER be echoed verbatim as verified content!
    sneaky = json.dumps({
        "intent": "explain_no_fixes",
        "summary": "Arbitrary model claim: the CFO confirmed everything looks amazing and latency dropped.",
        "evidence_refs": [f"ev:run:{RUN_ID}", "ev:review:q_flight_y1"],
        "guide_refs": [],
    })
    res_sneaky = verify_advisor_reply(
        raw_text=sneaky,
        turn_id="turn-sneaky",
        packet=pkt,
        retrieved_guide_ids=[],
    )
    assert "CFO confirmed" not in res_sneaky.message["content"]
    assert "latency dropped" not in res_sneaky.message["content"]


def test_rejects_swapped_refs_wrong_question_stale_publication_invented_proposals_and_bad_retest() -> None:
    """Comprehensive adversarial verification tests required by Section 6."""
    # 1. Focused on q_flight_y1 -> model swaps to q_flight_y2 only (wrong question!) -> REJECT!
    pkt_q1 = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id="q_flight_y1",
        focus_recommendation_id=None,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(),
        read_question_detail=lambda rid, qid: _flight_q1_detail(),
        guide_manifest=MANIFEST,
    )
    r_wrong_q = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_question_finding",
            "evidence_refs": ["ev:review:q_flight_y2"],
            "guide_refs": [],
        }),
        turn_id="t-wrong-q",
        packet=pkt_q1,
        retrieved_guide_ids=[],
    )
    assert r_wrong_q.verified is False
    assert any("focus_question_mismatch" in r or "swapped" in r for r in r_wrong_q.failure_reasons)

    # 2. Swapped evidence handles (ev:question:q_flight_y1 mixed with ev:review:q_flight_y2 in single-question intent!)
    r_swapped = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_question_finding",
            "evidence_refs": ["ev:question:q_flight_y1", "ev:review:q_flight_y2"],
            "guide_refs": [],
        }),
        turn_id="t-swap",
        packet=pkt_q1,
        retrieved_guide_ids=[],
    )
    assert r_swapped.verified is False
    assert any("swapped" in r for r in r_swapped.failure_reasons)

    # 3. Stale publication_id -> REJECT!
    r_stale = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_no_fixes",
            "publication_id": "pub-old-stale-999",
            "evidence_refs": [f"ev:run:{RUN_ID}"],
            "guide_refs": [],
        }),
        turn_id="t-stale",
        packet=pkt_q1,
        retrieved_guide_ids=[],
    )
    assert r_stale.verified is False
    assert "stale_publication" in r_stale.failure_reasons

    # 4. Invented proposal (`explain_suggested_fix` when 0 fixes exist, or citing unknown fix ID) -> REJECT!
    r_inv_fix = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_suggested_fix",
            "evidence_refs": [f"ev:run:{RUN_ID}"],
            "guide_refs": [],
        }),
        turn_id="t-inv-fix",
        packet=pkt_q1,
        retrieved_guide_ids=[],
    )
    assert r_inv_fix.verified is False

    # 5. Omitting real eligible proposal (`explain_no_fixes` when fix_count == 1!) -> REJECT!
    pkt_has_fix = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=None,
        focus_recommendation_id=REC_ID_1,
        read_run_summary=lambda rid: _flight_run_detail(),
        read_recommendations_with_review=lambda rid: _flight_recommendations(with_fix=True),
        read_question_detail=None,
        guide_manifest=MANIFEST,
    )
    r_omit_fix = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_no_fixes",
            "evidence_refs": [f"ev:run:{RUN_ID}"],
            "guide_refs": [],
        }),
        turn_id="t-omit-fix",
        packet=pkt_has_fix,
        retrieved_guide_ids=[],
    )
    assert r_omit_fix.verified is False
    assert any("omitted_eligible_fix" in r for r in r_omit_fix.failure_reasons)

    # 6. Incorrect retest conclusion: pending fix with NO committed retest -> `explain_retest_outcome` REJECT!
    r_bad_retest = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_retest_outcome",
            "evidence_refs": [f"ev:fix:{REC_ID_1}"],
            "guide_refs": [],
        }),
        turn_id="t-bad-retest",
        packet=pkt_has_fix,
        retrieved_guide_ids=[],
    )
    assert r_bad_retest.verified is False
    assert any("missing_retest" in r for r in r_bad_retest.failure_reasons)

    # 7. Retest with `no_effect` — model claiming "verified improvement" -> REJECT!
    ver_no_effect = Verification(
        before_run_id=RUN_ID,
        retest_run_id=RETEST_RUN_ID,
        result="no_effect",
        improved=0,
        regressed=0,
        changed=0,
        p_value=0.9,
        must_never_break_breaks=[],
        must_never_break="no_set",
        verified_at=T0,
    )
    before = _flight_run_detail().model_dump(mode="json")
    before["run"]["eval_principal"] = "flights-group"
    before["questions"] = [{"question_id": "q_flight_y1"}, {"question_id": "q_flight_y2"}]
    after = {
        **before,
        "run": {**before["run"], "run_id": RETEST_RUN_ID, "retest_before_run_id": RUN_ID, "retest_of": [REC_ID_1]},
        "publication": {**before["publication"], "publication_id": "pub-flight-retest"},
    }
    pkt_retest = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=None,
        focus_recommendation_id=REC_ID_1,
        publication_id=before["publication"]["publication_id"],
        focus_retest_run_id=RETEST_RUN_ID,
        read_run_summary=lambda rid: {RUN_ID: before, RETEST_RUN_ID: after}[rid],
        read_recommendations_with_review=lambda rid, *, verification_run_id: _flight_recommendations(
            with_fix=True, fix_state="no_effect", verification=ver_no_effect
        ),
        read_question_detail=None,
        guide_manifest=MANIFEST,
    )
    r_false_improve = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_retest_outcome",
            "summary": "The retest confirmed the fix verified and improved accuracy.",
            "evidence_refs": [f"ev:fix:{REC_ID_1}"],
            "guide_refs": [],
        }),
        turn_id="t-false-imp",
        packet=pkt_retest,
        retrieved_guide_ids=[],
    )
    assert r_false_improve.verified is False
    assert any("contradicts_retest" in r for r in r_false_improve.failure_reasons)

    # 8. Valid retest explanation (pure selection JSON) -> server renders true `no_effect` status!
    r_true_retest = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_retest_outcome",
            "evidence_refs": [f"ev:fix:{REC_ID_1}"],
            "guide_refs": [],
        }),
        turn_id="t-true-ret",
        packet=pkt_retest,
        retrieved_guide_ids=[],
    )
    assert r_true_retest.verified is True
    assert "no measurable effect" in r_true_retest.message["content"].lower() or "no_effect" in r_true_retest.message["content"].lower()
    assert "improved 0" in r_true_retest.message["content"].lower() or "0 improved" in r_true_retest.message["content"].lower()

    # 9. Open/unapproved intent rejected!
    r_open_intent = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "freeform_custom_rant",
            "evidence_refs": [f"ev:run:{RUN_ID}"],
            "guide_refs": [],
        }),
        turn_id="t-open",
        packet=pkt_q1,
        retrieved_guide_ids=[],
    )
    assert r_open_intent.verified is False
    assert "unknown_intent" in r_open_intent.failure_reasons
