"""Task 6A.3-6A.4: Router & durable session lifecycle tests for /api/genie-one-eval/chat/review/*."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from genie_one_eval.targets.eval_advisor import (
    AdvisorCancelOutcome,
    AdvisorStreamResult,
    EvalAdvisorConfig,
)

from backend.routers import genie_one_eval_chat as chat_router
from backend.services.genie_one_eval_chat import (
    review as review_service,
)
from backend.services.genie_one_eval_chat import (
    review_session,
)
from backend.services.genie_one_eval_chat import (
    session as chat_session,
)

PREFIX = "/api/genie-one-eval/chat"
RUN_ID = "01234567-89ab-4def-8123-456789abcdef"
ALICE = {"X-Forwarded-Email": "alice@example.com", "X-Forwarded-Access-Token": "tok-alice"}
BOB = {"X-Forwarded-Email": "bob@example.com", "X-Forwarded-Access-Token": "tok-bob"}


@dataclass
class _StubAdvisorClient:
    reply_text: str
    config: EvalAdvisorConfig = field(default_factory=lambda: EvalAdvisorConfig(
        "https://example.invalid", "advisor", "warehouse", "a" * 64, "b" * 64,
    ))
    retrieved_guides: tuple[str, ...] = ("cause-to-fix",)
    cancel_outcome: AdvisorCancelOutcome = field(
        default_factory=lambda: AdvisorCancelOutcome(True, "cancelled", "Stopped.")
    )
    send_calls: list[dict[str, Any]] = field(default_factory=list)
    cancel_calls: list[dict[str, Any]] = field(default_factory=list)
    inputs: list[dict[str, Any]] = field(default_factory=list)

    def send_turn(self, *, caller_obo_token, input_text, conversation_id=None, on_created=None, on_activity=None):
        self.send_calls.append({"token": caller_obo_token, "conversation_id": conversation_id})
        self.inputs.append(json.loads(input_text))
        if on_created:
            on_created(conversation_id or "conv-1", f"resp-{len(self.send_calls)}")
        if on_activity:
            on_activity("Reviewing evidence...")
        return AdvisorStreamResult(
            response_id=f"resp-{len(self.send_calls)}",
            conversation_id=conversation_id or "conv-1",
            final_text=self.reply_text,
            retrieved_guide_ids=self.retrieved_guides,
        )

    def cancel_turn(self, *, caller_obo_token, conversation_id, response_id):
        self.cancel_calls.append({"token": caller_obo_token, "conv": conversation_id, "resp": response_id})
        return self.cancel_outcome


def _app_client() -> TestClient:
    app = FastAPI()

    @app.middleware("http")
    async def _attach_token(request: Request, call_next):
        request.state.user_token = request.headers.get("x-forwarded-access-token", "")
        return await call_next(request)

    def _allow(request: Request) -> None:
        return None

    app.include_router(chat_router.build_router(_allow))
    return TestClient(app)


def _parse_sse(body: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    cur_event: str | None = None
    for line in body.splitlines():
        if line.startswith("event: "):
            cur_event = line[7:].strip()
        elif line.startswith("data: ") and cur_event is not None:
            events.append((cur_event, json.loads(line[6:])))
            cur_event = None
    return events


@pytest.fixture(autouse=True)
def _clean_review_store():
    review_session.store.cache.clear()
    chat_session.store.cache.clear()
    prev = review_service.get_review_deps()
    yield
    review_service.configure_review_deps(prev)
    review_session.store.cache.clear()


def _install_deps(
    client: _StubAdvisorClient,
    reservation_store: review_session.SqliteReviewTurnReservationStore,
    *,
    items: list[dict[str, Any]] | None = None,
    publication_id: str = "pub-1",
) -> None:
    review_items = items if items is not None else [
        {
            "question_id": "q_flight_y1",
            "primary": "improve_benchmark",
            "reasons": [{"direction": "improve_benchmark", "code": "review_expectation", "check_id": "rows_match",
                         "asker_ref": "base"}],
        }
    ]
    review_service.configure_review_deps(
        review_service.ReviewRuntimeDeps(
            client=client,  # type: ignore[arg-type]
            reservation_store=reservation_store,
            read_run_summary=lambda rid: {
                "run_id": rid,
                "eval_identity": "group",
                "eval_principal": "base-group",
                "status": "succeeded",
                "questions_evaluable": 1,
                "questions_passed": 0,
                "questions_total": 2,
                "questions": [{"question_id": "q_flight_y1"}, {"question_id": "q_flight_y2"}],
                "repeats": 2,
                "publication": {"source": "published", "publication_id": publication_id, "policy_version": "1.0.0"},
            },
            read_recommendations_with_review=lambda rid: {
                "run_id": rid,
                "status": "succeeded",
                "ready": True,
                "publication": {"source": "published", "publication_id": publication_id, "policy_version": "1.0.0"},
                "groups": [],
                "review": {
                    "state": "complete",
                    "clean_confirmed": False,
                    "holdout_present": False,
                    "question_count": len(review_items),
                    "incomplete_count": 0,
                    "items": review_items,
                },
            },
            read_question_detail=lambda rid, qid: None,
            guide_manifest={
                "bundle_revision": "guide-v1",
                "supported_policy_versions": ["1.0.0"],
                "sections": [
                    {
                        "section_id": "cause-to-fix",
                        "topic": "supported_remedies",
                        "filename": "05-supported-remedies.md",
                        "citation_label": "Guide: Supported remedies",
                        "supported_policy_versions": ["1.0.0"],
                    }
                ],
            },
        )
    )


@pytest.fixture
def optional_pin(tmp_path):
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "optional.sqlite")
    stub = _StubAdvisorClient(json.dumps({
        "intent": "explain_question_finding", "evidence_refs": ["ev:question:q_flight_y2"], "next": "sources",
    }))
    _install_deps(stub, store)
    deps = review_service.get_review_deps()
    summary = deps.read_run_summary(RUN_ID)
    recs = deps.read_recommendations_with_review(RUN_ID)
    reason = {"asker_ref": "base", "direction": "investigate", "code": "compare_sources", "repeat": 2}
    recs["review"]["items"].append({"question_id": "q_flight_y2", "primary": "investigate", "reasons": [reason]})
    recs["review"]["question_count"] = 2
    detail = {
        "run_id": RUN_ID, "question_id": "q_flight_y2", "publication": summary["publication"],
        "persona": "base", "held_out": False, "review_findings": [dict(reason)], "answer_outcome": "fail",
        "repeats": [{"repeat": 2, "observed": True, "status": "completed"}],
    }
    deps.read_run_summary = lambda rid: summary
    deps.read_recommendations_with_review = lambda rid: recs
    deps.read_question_detail = lambda rid, qid: detail
    body = {"run_id": RUN_ID, "turn_id": "optional", "message": "What about the other one?"}
    return _app_client(), store, stub, body, summary, recs, detail


@pytest.mark.parametrize("change", [
    "missing_questions", "wrong_member", "duplicate_member", "count", "reason_asker", "invalid_reason",
    "out_of_range", "absent_items", "foreign_fix", "invalid_asker",
])
def test_unpinned_summary_requires_the_same_positive_membership_before_reservation(optional_pin, change):
    client, store, stub, body, summary, recs, _ = optional_pin
    review = recs["review"]
    first = review["items"][0]
    if change == "missing_questions":
        summary.pop("questions")
    elif change == "wrong_member":
        first["question_id"] = "unrelated"
    elif change == "duplicate_member":
        first["question_id"] = "q_flight_y2"
    elif change == "count":
        review["question_count"] = 19
    elif change == "reason_asker":
        first["reasons"][0].pop("asker_ref")
    elif change == "invalid_asker":
        first["reasons"][0]["asker_ref"] = "unknown"
    elif change == "invalid_reason":
        first["reasons"][0]["direction"] = "investigate"
    elif change == "out_of_range":
        first["reasons"][0]["repeat"] = 3
    elif change == "absent_items":
        review.pop("items")
        review["question_count"] = 0
    else:
        from backend.tests.test_advisor_verification_and_models import _flight_recommendations

        recs["groups"] = _flight_recommendations(with_fix=True).model_dump()["groups"]
        rec = recs["groups"][0]["levers"][0]["recommendations"][0]
        for field in ("evidence", "expected_effect"):
            rec[field]["question_ids"] = ["unrelated"]
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert response.status_code == 409 and not stub.send_calls
    assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"]) is None


@pytest.mark.parametrize("change", [
    "outside_run", "absent_persona", "holdout", "absent_holdout", "absent_findings", "unbound_finding",
    "wrong_asker", "invalid_coordinate", "hidden_attempt", "duplicate_attempt", "invalid_attempt",
])
def test_unpinned_question_requires_published_asker_holdout_findings_and_attempt_proof(optional_pin, change):
    client, store, stub, body, summary, recs, detail = optional_pin
    body["focus_question_id"] = detail["question_id"]
    if change == "outside_run":
        summary["questions"].pop()
        recs["review"]["items"].pop()
        recs["review"]["question_count"] = 1
    elif change == "absent_persona":
        detail.pop("persona")
    elif change == "holdout":
        detail["held_out"] = True
    elif change == "absent_holdout":
        detail.pop("held_out")
    elif change == "absent_findings":
        detail.pop("review_findings")
    elif change == "unbound_finding":
        detail["review_findings"][0].pop("asker_ref")
    elif change == "wrong_asker":
        detail["review_findings"][0]["asker_ref"] = "persona:other"
    elif change == "invalid_coordinate":
        detail["review_findings"][0]["repeat"] = 0
    else:
        body["focus_repeat_num"] = 2
        if change == "hidden_attempt":
            detail["repeats"][0]["redacted"] = True
        elif change == "duplicate_attempt":
            detail["repeats"] *= 2
        else:
            summary["repeats"] = 1
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert response.status_code == 409 and not stub.send_calls
    assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"]) is None


@pytest.mark.parametrize("attempt", [None, 2])
def test_other_one_with_explicit_focus_never_sends_its_neighbor_even_without_client_pin(optional_pin, attempt):
    client, _, stub, body, _, _, detail = optional_pin
    body.update(focus_question_id=detail["question_id"], focus_repeat_num=attempt)
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert response.status_code == 200
    reply = dict(_parse_sse(response.text))["message"]
    assert reply["verified"]
    assert stub.inputs[0]["user_question"] == body["message"]
    packet = stub.inputs[0]["evidence_packet"]
    assert packet["run"]["publication_id"] == "pub-1" and "q_flight_y1" not in json.dumps(packet)
    assert len(reply["ui_elements"]) == 1
    dest = reply["ui_elements"][0]
    assert (dest["kind"], dest["question_id"], dest["repeat_num"]) == ("sources", "q_flight_y2", 2)


def test_ambiguous_other_one_clarifies_without_guessing_a_question_or_a_link(optional_pin):
    client, _, stub, body, summary, recs, _ = optional_pin
    summary["questions"].append({"question_id": "q_flight_y3"})
    summary["questions_total"] = 3
    recs["review"]["items"].append({**recs["review"]["items"][1], "question_id": "q_flight_y3"})
    recs["review"]["question_count"] = 3
    stub.reply_text = json.dumps({
        "intent": "ask_clarification", "evidence_refs": ["ev:review:q_flight_y2", "ev:review:q_flight_y3"],
    })
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    reply = dict(_parse_sse(response.text))["message"]
    assert reply["verified"] and "Clarifying question:" in reply["content"]
    assert not reply["ui_elements"] and "q_flight_" not in json.dumps(reply)
    assert [c["handle"] for c in reply["evidence_citations"]] == [f"ev:run:{RUN_ID}"]


def test_another_askers_dispute_never_overrides_the_visible_base_finding(optional_pin):
    client, _, stub, body, _, recs, _ = optional_pin
    recs["review"]["items"][1]["reasons"].append({
        "asker_ref": "persona:other", "direction": "improve_benchmark", "code": "clarify_question",
    })
    stub.reply_text = json.dumps({
        "intent": "explain_question_finding", "evidence_refs": ["ev:review:q_flight_y2"], "next": "sources",
    })
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    reply = dict(_parse_sse(response.text))["message"]
    assert reply["verified"] and reply["ui_elements"][0]["repeat_num"] == 2
    assert "clarify_question" not in json.dumps(stub.inputs) and "disputed" not in reply["content"]


def test_review_turn_requires_obo_token_and_returns_503_when_unconfigured() -> None:
    c = _app_client()
    # Missing OBO token -> 403 (never SP fallback!)
    r_no_tok = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-1", "message": "Why no fixes?"},
        headers={"X-Forwarded-Email": "alice@example.com"},
    )
    assert r_no_tok.status_code == 403

    # Unconfigured Advisor binding -> 503 cleanly
    review_service.configure_review_deps(review_service.ReviewRuntimeDeps())
    r_503 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-1", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r_503.status_code == 503


def test_review_turn_streams_strict_sse_persists_g1e_review_dedups_turn_and_isolates_owner(tmp_path: Path) -> None:
    rstore = review_session.SqliteReviewTurnReservationStore(tmp_path / "review.sqlite")
    stub = _StubAdvisorClient(
        reply_text=json.dumps({
            "intent": "explain_no_fixes",
            "evidence_refs": ["ev:run:" + RUN_ID, "ev:review:q_flight_y1"],
            "guide_refs": ["cause-to-fix"],
            "next_steps": [{"kind": "ground_truth"}],
        })
    )
    _install_deps(stub, rstore)
    c = _app_client()

    r = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-1", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r.status_code == 200
    events = _parse_sse(r.text)
    names = [n for n, _ in events]
    assert names[0] == "session"
    assert names[-1] == "done"
    assert "message" in names
    assert [data["label"] for event, data in events if event == "activity"] == [
        "Checking saved results...", "Reviewing evidence...", "Verifying explanation...",
    ]
    # Strict pre-wire filter: ZERO raw model deltas, thinking, tool calls, or SQL on the wire
    assert set(names).issubset({"session", "activity", "heartbeat", "message", "error", "done"})
    assert len(stub.send_calls) == 1
    assert stub.send_calls[0]["token"] == "tok-alice"

    sid = events[0][1]["session_id"]
    # Strictly isolated from g1e_chat store!
    assert chat_session.store.get(sid) is None

    # Duplicate turn_id replays validated reply WITHOUT a second paid upstream send!
    r_dup = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-1", "session_id": sid, "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r_dup.status_code == 200
    assert len(stub.send_calls) == 1  # ZERO duplicate upstream sends!
    assert not any(event == "activity" for event, _ in _parse_sse(r_dup.text))

    # Owner reads back session; another caller gets 404 (not 403!)
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).status_code == 200
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=BOB).status_code == 404


def test_session_reauthorization_blocks_reuse_when_prior_evidence_revoked(tmp_path: Path) -> None:
    rstore = review_session.SqliteReviewTurnReservationStore(tmp_path / "reauth.sqlite")
    stub = _StubAdvisorClient(
        reply_text=json.dumps({
            "intent": "explain_no_fixes",
            "evidence_refs": ["ev:review:q_flight_y1"],
            "guide_refs": [],
            "next_steps": [],
        })
    )
    _install_deps(stub, rstore)
    c = _app_client()
    r1 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-1", "message": "Why?"},
        headers=ALICE,
    )
    sid = _parse_sse(r1.text)[0][1]["session_id"]

    # Now revoke q_flight_y1 from Alice's authorized view -> session reuse MUST fail 409!
    _install_deps(stub, rstore, items=[])
    r2 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-2", "session_id": sid, "message": "Tell me more"},
        headers=ALICE,
    )
    assert r2.status_code == 409
    assert "prior_evidence_unauthorized" in r2.json()["detail"]

    # And GET session fails closed (returns empty messages rather than leaking revoked evidence!)
    r_get = c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE)
    assert r_get.status_code == 200
    assert r_get.json()["messages"] == []


def test_cancel_review_turn_owner_check_confirmed_and_unconfirmed(tmp_path: Path) -> None:
    rstore = review_session.SqliteReviewTurnReservationStore(tmp_path / "cancel.sqlite")
    stub = _StubAdvisorClient(reply_text="{}")
    _install_deps(stub, rstore)
    c = _app_client()

    # Seed an in-flight running turn owned by Alice through the real durable reservation store
    binding = review_service._binding_digest(review_service.get_review_deps())
    action, _, sess = asyncio.run(
        rstore.reserve_turn(
            owner="alice@example.com",
            run_id=RUN_ID,
            turn_id="turn-run",
            session_id=None,
            payload_hash=binding + ":" + review_session.turn_payload_hash(
                message="Explain", focus_question_id=None, focus_recommendation_id=None, asker="base"
            ),
            user_message="Explain",
            publication_id="pub-1",
            asker="base",
        )
    )
    assert action == "start" and sess is not None
    sid = sess["session_id"]
    rstore.mark_running_sync(
        owner="alice@example.com",
        run_id=RUN_ID,
        turn_id="turn-run",
        conversation_id="conv-1",
        response_id="resp-9",
    )

    # Bob cannot cancel Alice's turn -> 404
    assert c.post(f"{PREFIX}/review/sessions/{sid}/turns/turn-run/cancel", headers=BOB).status_code == 404

    # Alice cancels -> upstream confirms stop
    r_ok = c.post(f"{PREFIX}/review/sessions/{sid}/turns/turn-run/cancel", headers=ALICE)
    assert r_ok.status_code == 200
    body = r_ok.json()
    assert body["confirmed"] is True
    assert body["status"] == "cancelled"
    assert stub.cancel_calls[0]["token"] == "tok-alice"

    # Unconfirmed stop preserves honest state ("Couldn't confirm it stopped.")
    stub.cancel_outcome = AdvisorCancelOutcome(False, "cancel_unconfirmed", "Couldn't confirm it stopped.")
    asyncio.run(
        rstore.reserve_turn(
            owner="alice@example.com",
            run_id=RUN_ID,
            turn_id="turn-run-2",
            session_id=sid,
            payload_hash=binding + ":" + review_session.turn_payload_hash(
                message="Explain again", focus_question_id=None, focus_recommendation_id=None, asker="base"
            ),
            user_message="Explain again",
            publication_id="pub-1",
            asker="base",
        )
    )
    rstore.mark_running_sync(
        owner="alice@example.com",
        run_id=RUN_ID,
        turn_id="turn-run-2",
        conversation_id="conv-1",
        response_id="resp-10",
    )
    r_unc = c.post(f"{PREFIX}/review/sessions/{sid}/turns/turn-run-2/cancel", headers=ALICE)
    assert r_unc.status_code == 200
    assert r_unc.json()["confirmed"] is False
    assert r_unc.json()["status"] == "cancel_unconfirmed"
    assert r_unc.json()["message"] == "Couldn't confirm it stopped."
