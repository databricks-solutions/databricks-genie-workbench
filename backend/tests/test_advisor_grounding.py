"""Task 6A.4: Evidence grounding, structured output verification, fallback & SSE filter tests."""

from __future__ import annotations

import json

from backend.services.genie_one_eval_chat.review_context import build_review_context
from backend.services.genie_one_eval_chat.review_reply import (
    UNVERIFIED_FALLBACK_TEXT,
    filter_review_sse_event,
    verify_advisor_reply,
)

RUN_ID = "01234567-89ab-4def-8123-456789abcdef"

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


def _build_packet(
    *,
    focus_question_id: str | None = None,
    restricted: bool = False,
    policy_version: str = "1.0.0",
    viewer_has_volume_access: bool = True,
    holdout_q: bool = False,
    disputed_q: bool = False,
):
    detail_calls: list[str] = []
    publication = {"source": "published", "publication_id": "pub-1", "policy_version": policy_version}

    def _read_detail(rid: str, qid: str):
        detail_calls.append(qid)
        return {
            "publication": publication,
            "run_id": rid,
            "question_id": qid,
            "answer_verdict": "fail",
            "verdict_source": "facts",
            "has_expected_answer": True,
            "has_expected_facts": True,
            "is_holdout": holdout_q,
            "is_disputed": disputed_q,
            "final_answer": "RAW SECRET ANSWER PROSE THAT MUST NEVER ENTER PACKET",
            "judge_rationale": "RAW JUDGE RATIONALE THAT MUST NEVER ENTER PACKET",
            "review_findings": {
                "reasons": [
                    {"direction": "improve_benchmark", "code": "narrow_requirements", "check_id": "answer_correctness"},
                    {"direction": "check_genie", "code": "compare_sources", "check_id": "sources", "answer_passed": True},
                ]
            },
        }

    pkt = build_review_context(
        run_id=RUN_ID,
        asker="base",
        focus_question_id=focus_question_id,
        focus_recommendation_id=None,
        read_run_summary=lambda rid: {
            "run_id": rid,
            "evaluable": 1,
            "correct": 0,
            "total_questions": 2,
            "restricted_member_present": restricted,
            "publication": publication,
        },
        read_recommendations_with_review=lambda rid: {
            "publication": publication,
            "run_id": rid,
            "ready": True,
            "groups": [],
            "recommendations": [],
            "review": {
                "state": "needs_review",
                "clean_confirmed": False,
                "question_count": 2,
                "incomplete_count": 1,
                "items": [
                    {
                        "question_id": "q_flight_y1",
                        "primary": "improve_benchmark",
                        "is_holdout": holdout_q,
                        "is_disputed": disputed_q,
                        "reasons": [
                            {"direction": "improve_benchmark", "code": "narrow_requirements", "check_id": "answer_correctness"},
                            {"direction": "check_genie", "code": "compare_sources", "check_id": "sources", "answer_passed": True},
                        ],
                    },
                    {
                        "question_id": "q_flight_y2",
                        "primary": "improve_benchmark",
                        "reasons": [
                            {"direction": "improve_benchmark", "code": "add_expectation"},
                            {"direction": "check_genie", "code": "verify_claims", "check_id": "groundedness"},
                        ],
                    },
                ],
            },
        },
        read_question_detail=_read_detail,
        guide_manifest=MANIFEST,
        viewer_has_volume_access=viewer_has_volume_access,
    )
    return pkt, detail_calls


def test_context_uses_zero_per_question_reads_for_summaries_and_at_most_one_for_drilldown() -> None:
    pkt_sum, calls_sum = _build_packet(focus_question_id=None)
    assert pkt_sum.question_detail_reads == 0
    assert calls_sum == []

    pkt_drill, calls_drill = _build_packet(focus_question_id="q_flight_y1")
    assert pkt_drill.question_detail_reads == 1
    assert calls_drill == ["q_flight_y1"]
    # Raw prose & raw judge rationale MUST NOT enter the prompt payload!
    dumped = json.dumps(pkt_drill.prompt_payload)
    assert "RAW SECRET ANSWER PROSE" not in dumped
    assert "RAW JUDGE RATIONALE" not in dumped


def test_verified_reply_resolves_server_citations_and_typed_destinations() -> None:
    pkt, _ = _build_packet()
    raw = json.dumps({
        "intent": "explain_no_fixes",
        "summary": "No Genie fix was placed because q_flight_y1 needs narrower benchmark requirements and q_flight_y2 has no ground truth yet.",
        "evidence_refs": ["ev:review:q_flight_y1", "ev:review:q_flight_y2"],
        "guide_refs": ["cause-to-fix"],
        "next_steps": [{"kind": "ground_truth"}],
    })
    res = verify_advisor_reply(
        raw_text=raw,
        turn_id="t1",
        packet=pkt,
        retrieved_guide_ids=["cause-to-fix"],
    )
    assert res.verified is True
    assert res.message["verified"] is True
    assert [c["handle"] for c in res.message["evidence_citations"]] == [
        "ev:review:q_flight_y1",
        "ev:review:q_flight_y2",
    ]
    assert res.message["guide_citations"] == [
        {
            "section_id": "cause-to-fix",
            "citation_label": "Guide: Supported remedies",
            "bundle_revision": "guide-v1",
        }
    ]
    dest_kinds = {d["kind"] for d in res.message["ui_elements"]}
    assert {"ground_truth", "sources", "answer"}.issubset(dest_kinds)


def test_verifier_falls_back_on_unauthorized_handle_unretrieved_guide_contradiction_or_leak() -> None:
    pkt, _ = _build_packet()

    cases = [
        # Unauthorized / withheld evidence ref
        (
            {"intent": "explain_no_fixes", "summary": "See withheld question.", "evidence_refs": ["ev:review:q_secret"], "guide_refs": [], "next_steps": []},
            [],
            "unauthorized_or_unknown_evidence_ref",
        ),
        # Unretrieved guide ref (hallucinated citation!)
        (
            {"intent": "explain_no_fixes", "summary": "Groundedness checks claims.", "evidence_refs": ["ev:review:q_flight_y2"], "guide_refs": ["verdict-rules"], "next_steps": []},
            [],
            "unretrieved_guide_ref",
        ),
        # Contradicts review state ("all answers passed" when needs_review!)
        (
            {"intent": "explain_run_summary", "summary": "Good news: all answers passed with no issues found.", "evidence_refs": ["ev:run:" + RUN_ID], "guide_refs": [], "next_steps": []},
            [],
            "contradicts_review_state",
        ),
        # Unsupported access claim (Flight Year 2 must NOT claim an access problem!)
        (
            {"intent": "explain_no_fixes", "summary": "This shows an access problem — grant table access first.", "evidence_refs": ["ev:review:q_flight_y2"], "guide_refs": [], "next_steps": []},
            [],
            "unsupported_access_claim",
        ),
        # Raw SQL / leak in explanation
        (
            {"intent": "explain_run_summary", "summary": "Run ```sql SELECT * FROM runs``` or email admin@corp.com", "evidence_refs": ["ev:run:" + RUN_ID], "guide_refs": [], "next_steps": []},
            [],
            "forbidden_markup_or_leak",
        ),
        # External URL injected in next_steps
        (
            {"intent": "explain_no_fixes", "summary": "Check the finding.", "evidence_refs": ["ev:review:q_flight_y1"], "guide_refs": [], "next_steps": [{"url": "https://evil.example"}]},
            [],
            "unverified_external_url_in_next_steps",
        ),
    ]

    for payload, retrieved, expected_reason in cases:
        res = verify_advisor_reply(
            raw_text=json.dumps(payload),
            turn_id="t-bad",
            packet=pkt,
            retrieved_guide_ids=retrieved,
        )
        assert res.verified is False, f"expected failure {expected_reason}"
        assert any(expected_reason in r for r in res.failure_reasons), res.failure_reasons
        assert res.message["content"] == UNVERIFIED_FALLBACK_TEXT
        assert res.message["guide_citations"] == []
        assert any(d["label"] == "View evidence" for d in res.message["ui_elements"])


def test_verifier_enforces_stale_policy_denied_volume_restricted_totals_and_holdout_dispute() -> None:
    # Stale policy -> guide citation rejected!
    pkt_old, _ = _build_packet(policy_version="0.9.0")
    res_old = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_no_fixes",
            "summary": "Check the rules.",
            "evidence_refs": ["ev:review:q_flight_y1"],
            "guide_refs": ["cause-to-fix"],
            "next_steps": [],
        }),
        turn_id="t-old",
        packet=pkt_old,
        retrieved_guide_ids=["cause-to-fix"],
    )
    assert res_old.verified is False
    assert any("guidance_unavailable:policy_version_incompatible" in r for r in res_old.failure_reasons)

    # Restricted totals -> fabricating "1 out of 2" fails closed!
    pkt_rest, _ = _build_packet(restricted=True)
    assert pkt_rest.total_questions is None
    res_rest = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_run_summary",
            "summary": "Your score was 1 out of 2 questions.",
            "evidence_refs": ["ev:run:" + RUN_ID],
            "guide_refs": [],
            "next_steps": [],
        }),
        turn_id="t-rest",
        packet=pkt_rest,
        retrieved_guide_ids=[],
    )
    assert res_rest.verified is False
    assert "fabricated_restricted_totals" in res_rest.failure_reasons

    # Holdout optimization advice -> rejected fail-closed!
    pkt_hold, _ = _build_packet(holdout_q=True)
    res_hold = verify_advisor_reply(
        raw_text=json.dumps({
            "intent": "explain_no_fixes",
            "summary": "Update Genie instructions to fix this held-out test.",
            "evidence_refs": ["ev:review:q_flight_y1"],
            "guide_refs": [],
            "next_steps": [],
        }),
        turn_id="t-hold",
        packet=pkt_hold,
        retrieved_guide_ids=[],
    )
    assert res_hold.verified is False
    assert "forbidden_holdout_or_dispute_optimization" in res_hold.failure_reasons


def test_pre_wire_sse_filter_drops_raw_deltas_reasoning_and_tool_events() -> None:
    assert filter_review_sse_event({"event": "message_delta", "data": {"content": "raw"}}) is None
    assert filter_review_sse_event({"event": "thinking", "data": {"message": "chain of thought"}}) is None
    assert filter_review_sse_event({"event": "tool_call", "data": {"tool": "sql", "args": {}}}) is None
    assert filter_review_sse_event({"event": "tool_result", "data": {"result": "SELECT * FROM runs"}}) is None
    assert filter_review_sse_event({"event": "activity", "data": {"label": "Arbitrary unapproved text"}}) is None

    ok_act = filter_review_sse_event({"event": "activity", "data": {"label": "Checking saved results..."}})
    assert ok_act == {"event": "activity", "data": {"label": "Checking saved results..."}}

    ok_msg = filter_review_sse_event({
        "event": "message",
        "data": {
            "role": "assistant",
            "turn_id": "t1",
            "content": "Verified explanation.",
            "verified": True,
            "evidence_citations": [],
            "guide_citations": [],
            "ui_elements": [],
            "raw_sql": "SELECT secret FROM table",  # stripped!
            "reasoning": "hidden thoughts",  # stripped!
        },
    })
    assert ok_msg is not None
    assert "raw_sql" not in ok_msg["data"]
    assert "reasoning" not in ok_msg["data"]
