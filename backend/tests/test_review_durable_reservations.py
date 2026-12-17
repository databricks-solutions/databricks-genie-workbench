"""Section 7 (P1) regression suite: genuine cross-worker durable turn reservations.

Exercises the REAL FastAPI review router + durable `SqliteReviewTurnReservationStore` (backed by a
shared SQLite database file accessed through TWO SEPARATE worker caches/store instances) + a fake
upstream client.

Verifies EVERY Section 7 guarantee:
1. Fail-closed when durable persistence is unavailable or errors — NEVER pretends in-memory is durable!
2. Atomic reservation of `(viewer, run_id, turn_id)` BEFORE upstream inference — INCLUDING first send
   before the browser receives a `session_id`!
3. Cross-worker serialization (one active turn per `(viewer, run_id)` across independent worker processes/caches).
4. Conflict detection when the same `turn_id` is sent with different message or focus.
5. Zero automatic replay of uncertain / failed / cancelled paid turns.
6. Lost acknowledgment recovery (committed reply replays cleanly across workers with 0 extra paid calls).
7. Cancellation vs completion races (confirmed cancel suppresses late completion; already-completed turn
   cannot be overwritten by cancel; cancel before response_id returns `cancel_unconfirmed`).
8. Reauthorization of conversation history before session reuse, GET readback, AND completed-turn replay!
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import asyncpg
import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from genie_one_eval.targets.eval_advisor import (
    AdvisorCancelOutcome,
    AdvisorStreamResult,
    EvalAdvisorClient,
    EvalAdvisorConfig,
    EvalAdvisorError,
    advisor_error,
)
from starlette.requests import ClientDisconnect

from backend.routers import genie_one_eval_chat as chat_router
from backend.services.genie_one_eval_chat import review as review_service
from backend.services.genie_one_eval_chat import review_session
from backend.tests._g1e_fakes import ADMIN, RUN_A, g1e  # noqa: F401

PREFIX = "/api/genie-one-eval/chat"
RUN_ID = "01234567-89ab-4def-8123-456789abcdef"
ALICE = {"X-Forwarded-Email": "alice@example.com", "X-Forwarded-Access-Token": "tok-alice"}
BOB = {"X-Forwarded-Email": "bob@example.com", "X-Forwarded-Access-Token": "tok-bob"}


@dataclass
class _ControllableAdvisorClient:
    config: EvalAdvisorConfig = field(default_factory=lambda: EvalAdvisorConfig(
        "https://example.invalid", "agent", "warehouse", "a" * 64, "b" * 64,
    ))
    inputs: list[dict[str, Any]] = field(default_factory=list)
    reply_text: str = field(
        default_factory=lambda: json.dumps({
            "intent": "explain_no_fixes",
            "evidence_refs": [f"ev:run:{RUN_ID}", "ev:review:q_flight_y1"],
            "guide_refs": [],
        })
    )
    gate: threading.Event | None = None
    entered: threading.Event = field(default_factory=threading.Event)
    fail_with: EvalAdvisorError | None = None
    retrieved_guide_ids: tuple[str, ...] = ()
    guide_proof: dict[str, Any] | None = None
    skip_on_created: bool = False
    cancel_outcome: AdvisorCancelOutcome = field(
        default_factory=lambda: AdvisorCancelOutcome(True, "cancelled", "Stopped.")
    )
    send_calls: list[dict[str, Any]] = field(default_factory=list)
    cancel_calls: list[dict[str, Any]] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def send_turn(self, *, caller_obo_token, input_text, conversation_id=None, on_created=None, on_activity=None):
        with self._lock:
            n = len(self.send_calls) + 1
            self.inputs.append(json.loads(input_text))
            self.send_calls.append({"token": caller_obo_token, "conversation_id": conversation_id})
        if on_created and not self.skip_on_created:
            on_created(conversation_id or f"conv-{n}", f"resp-{n}")
        self.entered.set()
        if self.gate is not None:
            self.gate.wait(timeout=5.0)
        if self.fail_with is not None:
            raise self.fail_with
        result = review_service.CitedReviewResult if self.guide_proof is not None else AdvisorStreamResult
        return result(
            response_id=f"resp-{n}",
            conversation_id=conversation_id or f"conv-{n}",
            final_text=self.reply_text,
            retrieved_guide_ids=self.retrieved_guide_ids,
            **(self.guide_proof or {}),
        )

    def cancel_turn(self, *, caller_obo_token, conversation_id, response_id):
        with self._lock:
            self.cancel_calls.append({"token": caller_obo_token, "conv": conversation_id, "resp": response_id})
        return self.cancel_outcome


def _app_client(*, gated=False) -> TestClient:
    app = FastAPI()

    @app.middleware("http")
    async def _attach_token(request: Request, call_next):
        request.state.user_token = request.headers.get("x-forwarded-access-token", "")
        return await call_next(request)

    def _allow(request: Request) -> None:
        return None

    app.include_router(chat_router.router if gated else chat_router.build_router(_allow))
    return TestClient(app)


def _parse_sse(body: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    cur: str | None = None
    for line in body.splitlines():
        if line.startswith("event: "):
            cur = line[7:].strip()
        elif line.startswith("data: ") and cur is not None:
            events.append((cur, json.loads(line[6:])))
            cur = None
    return events


def _install_durable_deps(
    client: _ControllableAdvisorClient,
    reservation_store: Any,
    *,
    items: list[dict[str, Any]] | None = None,
    publication_id: str = "pub-1",
) -> None:
    review_items = items if items is not None else [
        {
            "question_id": "q_flight_y1",
            "primary": "investigate",
            "reasons": [{"direction": "investigate", "code": "check_answer_difference",
                         "check_id": "correctness", "asker_ref": "base"}],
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
                "questions_total": 1,
                "repeats": 1,
                "questions": [{"question_id": "q_flight_y1"}],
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
                    "holdout_present": False,
                    "clean_confirmed": False,
                    "question_count": len(review_items),
                    "incomplete_count": 0,
                    "items": review_items,
                },
            },
            read_question_detail=lambda rid, qid: None,
        )
    )


@pytest.fixture(autouse=True)
def _reset_review_state():
    prev = review_service.get_review_deps()
    review_session.store.cache.clear()
    yield
    review_service.configure_review_deps(prev)
    review_session.store.cache.clear()


def _set_answer_counts(summary: dict[str, Any], total: int) -> None:
    summary.update(
        questions_passed=36, questions_evaluable=total, questions_total=total,
        questions=[{"question_id": f"q_flight_y{i + 1}"} for i in range(total)],
        headline={"right": 36, "evaluable": total, "total": total, "value": 36 / total, "not_evaluable": 0},
    )


@pytest.fixture
def disclosure_rig(tmp_path: Path):
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "disclosure.sqlite")
    stub = _ControllableAdvisorClient()
    _install_durable_deps(stub, store)
    deps = review_service.get_review_deps()
    assert deps.read_run_summary and deps.read_recommendations_with_review
    summary = deps.read_run_summary(RUN_ID)
    _set_answer_counts(summary, 37)
    findings = deps.read_recommendations_with_review(RUN_ID)
    deps.read_run_summary = lambda rid: summary
    deps.read_recommendations_with_review = lambda rid: findings
    body = {"run_id": RUN_ID, "turn_id": "original", "message": "Why no fixes?"}
    return _app_client(), store, stub, body, summary, findings


def _assert_withheld_stream(text: str) -> None:
    events = _parse_sse(text)
    assert "36 of 37" not in text
    assert all(name != "message" for name, _ in events)
    assert [name for name, _ in events[-2:]] == ["error", "done"]
    assert events[-1][1]["status"] == "failed"


@pytest.fixture
def exact_review(disclosure_rig):
    from backend.tests.test_advisor_verification_and_models import (
        _flight_q1_detail,
        _flight_recommendations,
        _flight_run_detail,
    )

    client, store, stub, body, _, _ = disclosure_rig
    summary = _flight_run_detail().model_dump(mode="json")
    summary["run"].update(benchmark_id="flights", benchmark_version=3, repeats=2, eval_principal="group-a")
    summary["benchmark_version"] = 3
    summary["questions"] = [{"question_id": "q_flight_y1"}, {"question_id": "q_flight_y2"}]
    recs = _flight_recommendations().model_dump(mode="json")
    detail = _flight_q1_detail().model_dump(mode="json")
    detail.update(persona="base", turns=[
        {"turn": 1, "repeats": [{"repeat": 1, "status": "completed"}]},
        {"turn": 2, "repeats": [{"repeat": 2, "status": "completed", "final_answer": "NEVER SEND"}]},
    ])
    reasons = [
        {"direction": "investigate", "code": "check_definition", "asker_ref": "base", "repeat": 1, "turn": 1},
        {"direction": "investigate", "code": "compare_sources", "asker_ref": "base", "repeat": 2, "turn": 2},
    ]
    recs["review"]["items"][0]["reasons"] = [
        *reasons, {"direction": "investigate", "code": "verify_claims", "asker_ref": "persona:other", "repeat": 2, "turn": 2},
    ]
    for reason in recs["review"]["items"][1]["reasons"]:
        reason["asker_ref"] = "base"
    detail["review_findings"] = reasons
    deps = review_service.get_review_deps()
    deps.read_run_summary = lambda rid: summary
    deps.read_recommendations_with_review = lambda rid: recs
    deps.read_question_detail = lambda rid, qid: detail
    stub.reply_text = json.dumps({
        "intent": "explain_question_finding", "evidence_refs": ["ev:question:q_flight_y1"], "next": "sources",
    })
    body.update(publication_id="pub-flight-1", benchmark_id="flights", benchmark_version=3,
                focus_question_id="q_flight_y1", focus_repeat_num=2, focus_turn_num=2)
    return client, store, stub, body, summary, recs, detail


def test_exact_base_attempt_through_gated_router_and_task3_http(g1e, tmp_path):  # noqa: F811
    from backend.tests.test_g1e_task3_review_read_model import (
        _commit_warehouse_publication,
        _insert_obs,
        _insert_run,
        _obs_doc,
        _score,
    )

    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    wh.db.execute("UPDATE runs SET eval_identity='group', config_json=? WHERE run_id=?", (
        json.dumps({"schema_version": 1, "eval_principal": "eval-id", "eval_principal_name": "base-group"}), RUN_A,
    ))
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", persona="default",
              question="How many?", expectations_json=json.dumps({"reference_sql": "SELECT 42"}))
    doc = _obs_doc(RUN_A, "q1", 1, persona="base", final_answer="PRIVATE")
    _insert_obs(wh, RUN_A, "q1", 1, {**doc, "run_as": "base-group"}, run_as="base-group")
    for repeat in (0, 1):
        wh.insert("scores", **_score("q1", "rows_match", "fail", repeat=repeat))
    publication = _commit_warehouse_publication(wh)

    def read(path):
        response = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_A}{path}", headers=ADMIN)
        assert response.status_code == 200
        return response.json()

    run = read("")
    recs = read("/recommendations?include_review=true")
    detail = read("/questions/q1")
    assert detail["persona"] == "default" and detail["repeats"][0]["run_as"] is None
    assert run["run"]["eval_principal"] == "eval-id"
    stub = _ControllableAdvisorClient(reply_text=json.dumps({
        "intent": "ask_clarification", "evidence_refs": ["ev:question:q1"], "next": "answer",
    }))
    _install_durable_deps(stub, review_session.SqliteReviewTurnReservationStore(tmp_path / "http.sqlite"))
    deps = review_service.get_review_deps()
    deps.read_run_summary = lambda rid: run
    deps.read_recommendations_with_review = lambda rid: recs
    deps.read_question_detail = lambda rid, qid: detail
    client = _app_client(gated=True)
    url = f"{PREFIX}/review/turn"
    assert client.post(url, json={}, headers=ALICE).status_code == 403
    response = client.post(url, headers=ALICE | ADMIN, json={
        "run_id": RUN_A, "publication_id": publication, "turn_id": "base", "message": "Why?",
        "focus_question_id": "q1", "focus_repeat_num": 1,
    })
    assert response.status_code == 200
    reply = dict(_parse_sse(response.text))["message"]
    assert reply["verified"] and reply["ui_elements"][0]["repeat_num"] == 1
    assert "PRIVATE" not in json.dumps(stub.inputs)


def test_exact_attempt_links_and_cross_worker_recovery(exact_review, tmp_path):
    client, _, stub, body, _, _, _ = exact_review
    url = f"{PREFIX}/review/turn"
    response = client.post(url, json=body, headers=ALICE)
    assert response.status_code == 200
    events = _parse_sse(response.text)
    assert [name for name, _ in events if name != "activity"] == ["session", "message", "done"]
    sid = events[0][1]["session_id"]
    message = dict(events)["message"]
    assert message["verified"] and "answer verdict failed" not in message["content"]
    assert len(message["ui_elements"]) == 1
    dest = message["ui_elements"][0]
    assert (dest["kind"], dest["question_id"], dest["repeat_num"], dest["turn_num"]) == ("sources", "q_flight_y1", 2, 2)
    payload = json.dumps(stub.inputs[0]["evidence_packet"])
    assert "compare_sources" in payload
    for hidden in ("NEVER SEND", "check_definition", "verify_claims", "q_flight_y2", "group-a"):
        assert hidden not in payload
    review_service.get_review_deps().reservation_store = review_session.SqliteReviewTurnReservationStore(
        tmp_path / "disclosure.sqlite"
    )
    assert client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"][-1] == message
    replay = client.post(url, json=body, headers=ALICE)
    assert dict(_parse_sse(replay.text))["message"] == message
    assert client.post(url, json={**body, "focus_repeat_num": None}, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 1


def test_longest_question_still_has_a_recoverable_exact_link(exact_review):
    client, _, stub, body, summary, recs, detail = exact_review
    qid = "q" * 128
    body["focus_question_id"] = detail["question_id"] = qid
    recs["review"]["items"][0]["question_id"] = summary["questions"][0]["question_id"] = qid
    stub.reply_text = "{}"
    events = dict(_parse_sse(client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).text))
    message = events["message"]
    assert not message["verified"] and message["ui_elements"][0]["question_id"] == qid
    assert len(message["evidence_citations"][0]["handle"]) <= 128
    sid = events["session"]["session_id"]
    assert client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"][-1] == message


@pytest.mark.parametrize("change", ["wrong_group", "wrong_asker", "missing_asker", "unknown_group", "none"])
def test_persona_attempt_requires_its_own_visible_detail_and_asking_group(exact_review, change):
    client, _, stub, body, summary, _, detail = exact_review
    summary["run"]["personas"] = [{"persona_id": "office", "role_group": "office-group", "status": "ok"}]
    body.update(asker="persona:office", focus_turn_num=None)
    detail.update(turns=None, persona="office", repeats=[
        {"repeat": 2, "status": "completed", "persona": "office", "run_as": "office-group"},
    ])
    detail["review_findings"] = [
        {"direction": "investigate", "code": "compare_sources", "repeat": 2, "asker_ref": "persona:office"},
    ]
    if change == "wrong_group":
        detail["repeats"][0]["run_as"] = "another-group"
    elif change == "wrong_asker":
        detail["repeats"][0]["persona"] = "other"
    elif change == "missing_asker":
        detail["review_findings"][0].pop("asker_ref")
    elif change == "unknown_group":
        summary["run"]["personas"][0]["status"] = "unknown"
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    if change == "none":
        assert response.status_code == 200
        message = dict(_parse_sse(response.text))["message"]
        assert message["verified"] and "0 of 1" not in message["content"]
        assert message["ui_elements"][0]["repeat_num"] == 2
    else:
        assert response.status_code == 409 and not stub.send_calls


def test_manifest_must_match_configured_revision_even_with_a_retrieved_id(exact_review):
    client, _, stub, body, *_ = exact_review
    deps = review_service.get_review_deps()
    deps.viewer_has_volume_access = lambda _: True
    deps.guide_manifest = {
        "bundle_revision": "guide-v1", "supported_policy_versions": ["1.0.0"],
        "sections": [{"section_id": "topic", "topic": "sources", "filename": "sources.md",
                      "citation_label": "UNAPPROVED", "supported_policy_versions": ["1.0.0"]}],
    }
    stub.retrieved_guide_ids = ("topic",)
    stub.reply_text = json.dumps({
        "intent": "explain_policy_guidance", "evidence_refs": ["ev:question:q_flight_y1"], "guide_refs": ["topic"],
    })
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert "UNAPPROVED" not in response.text
    message = dict(_parse_sse(response.text))["message"]
    assert not message["verified"] and not message["guide_citations"]


def test_unconfirmed_commit_race_never_claims_stopped(exact_review, monkeypatch):
    client, store, _, body, *_ = exact_review

    async def interrupted(**kwargs):
        return False

    monkeypatch.setattr(store, "mark_completed", interrupted)
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    events = dict(_parse_sse(response.text))
    assert "message" not in events and events["done"]["status"] == "uncertain"
    assert events["error"]["code"] == "advisor_error"
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409


@pytest.mark.parametrize("committed", [True, False])
def test_completion_lost_ack_reconciles_without_a_second_send(exact_review, monkeypatch, committed):
    client, store, stub, body, *_ = exact_review
    original = store.mark_completed

    async def lost_ack(**kwargs):
        if committed:
            assert await original(**kwargs)
        raise review_session.ReservationStoreUnavailable("PRIVATE")

    monkeypatch.setattr(store, "mark_completed", lost_ack)
    url = f"{PREFIX}/review/turn"
    response = client.post(url, json=body, headers=ALICE)
    assert "PRIVATE" not in response.text
    events = dict(_parse_sse(response.text))
    sid = events["session"]["session_id"]
    review_service.get_review_deps().reservation_store = review_session.SqliteReviewTurnReservationStore(store.db_path)
    session = client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()
    retry = client.post(url, json=body, headers=ALICE)
    if committed:
        assert events["done"]["status"] == "completed" and "error" not in events
        assert events["message"] == session["messages"][-1] == dict(_parse_sse(retry.text))["message"]
        assert session["active_turn_id"] is None
    else:
        assert events["done"]["status"] == "uncertain" and events["error"]["code"] == "advisor_error"
        assert session["active_turn_id"] == body["turn_id"] and session["messages"] == []
        assert "message" not in events and retry.status_code == 409
        assert client.post(url, json={**body, "turn_id": "next"}, headers=ALICE).status_code == 409
        stop = client.post(f"{PREFIX}/review/sessions/{sid}/turns/{body['turn_id']}/cancel", headers=ALICE)
        assert stop.json()["status"] == "cancelled" and stub.cancel_calls[0]["resp"] == "resp-1"
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("lost_write", ["binding", "stop"])
def test_uncertain_turn_can_still_be_stopped_after_lost_write(exact_review, monkeypatch, lost_write):
    client, store, stub, body, *_ = exact_review
    stub.fail_with = advisor_error("upstream_timeout", 504)
    if lost_write == "binding":
        bind = store.mark_running_sync

        def fail_once(**kwargs):
            monkeypatch.setattr(store, "mark_running_sync", bind)
            raise review_session.ReservationStoreUnavailable("PRIVATE")

        monkeypatch.setattr(store, "mark_running_sync", fail_once)
    url = f"{PREFIX}/review/turn"
    response = client.post(url, json=body, headers=ALICE)
    events = dict(_parse_sse(response.text))
    assert "PRIVATE" not in response.text and events["done"]["status"] == "uncertain"
    sid = events["session"]["session_id"]
    stop = f"{PREFIX}/review/sessions/{sid}/turns/{body['turn_id']}/cancel"
    if lost_write == "stop":
        async def missed(**kwargs):
            return False

        with monkeypatch.context() as patch:
            patch.setattr(store, "finalize_cancel", missed)
            assert client.post(stop, headers=ALICE).json()["confirmed"] is False
    assert client.post(url, json={**body, "turn_id": "next"}, headers=ALICE).status_code == 409
    assert client.post(stop, headers=ALICE).json()["status"] == "cancelled"
    assert stub.cancel_calls[-1]["resp"] == "resp-1" and len(stub.send_calls) == 1


@pytest.mark.parametrize("case", [
    "truncated", "timeout", "read_timeout", "http_504", "missing_id", "missing_conversation",
    "missing_sequence", "duplicate_terminal", "duplicate_created", "late_event", "crossed",
])
def test_unresolved_transport_blocks_new_paid_turn_until_confirmed_stop(g1e, exact_review, case):  # noqa: F811
    _, store, stub, body, *_ = exact_review
    transport = Mock()
    client = _app_client(gated=True)
    headers = ALICE | ADMIN
    owner = headers["X-Forwarded-Email"]
    frames = [json.loads(line[6:]) for line in _guide_stream("explain_question_finding", "absent").splitlines() if line]
    created, terminal = frames
    if case == "truncated":
        frames.pop()
    elif case == "missing_id":
        del terminal["response"]["id"]
    elif case == "missing_conversation":
        del terminal["response"]["conversation_id"]
    elif case == "missing_sequence":
        del terminal["sequence_number"]
    elif case == "duplicate_terminal":
        frames.append({**terminal, "sequence_number": 3})
    elif case == "duplicate_created":
        frames = [created, {**created, "sequence_number": 2}, {**terminal, "sequence_number": 3}]
    elif case == "late_event":
        frames.append({**created, "type": "response.in_progress", "sequence_number": 3})
    elif case == "crossed":
        terminal["response"]["id"] = "foreign"

    def chunks():
        for frame in frames:
            yield f"data: {json.dumps(frame)}\n\n".encode()
            if case == "read_timeout":
                raise TimeoutError("PRIVATE")

    if case == "timeout":
        transport.post_stream.side_effect = TimeoutError("PRIVATE")
    else:
        transport.post_stream.return_value = Mock(status_code=504 if case == "http_504" else 200, iter_bytes=chunks)
    deps = review_service.get_review_deps()
    deps.client = EvalAdvisorClient(config=stub.config, transport=transport)
    url = f"{PREFIX}/review/turn"
    response = client.post(url, json=body, headers=headers)
    assert response.status_code == 200 and "PRIVATE" not in response.text and "resp-1" not in response.text
    events = dict(_parse_sse(response.text))
    assert "message" not in events and events["done"]["status"] == "uncertain"
    assert events["error"]["code"] == "advisor_error"
    sid = events["session"]["session_id"]
    worker = review_session.SqliteReviewTurnReservationStore(store.db_path)
    deps.reservation_store = worker
    saved = worker.get_reservation(owner=owner, run_id=RUN_ID, turn_id=body["turn_id"])
    assert saved["status"] == "uncertain" and saved["reply"] is None
    no_ids = case in {"timeout", "http_504"}
    assert (saved["conversation_id"], saved["response_id"]) == ((None, None) if no_ids else ("conv-1", "resp-1"))
    session = f"{PREFIX}/review/sessions/{sid}"
    stop = f"{session}/turns/{body['turn_id']}/cancel"
    next_turn = {**body, "turn_id": "fresh"}
    confirmation = {"space_id": stub.config.agent_id, "conversation_id": "conv-1", "message_id": "resp-1"}
    transport.post_json.side_effect = [
        (202, {"status": "cancelling"}), (200, {"status": "cancelled"}),
        (200, {**confirmation, "status": "CANCELLED"}),
    ]
    for attempt in range(3):
        assert client.get(session, headers=headers).json()["active_turn_id"] == body["turn_id"]
        for request in (body, next_turn, {**next_turn, "session_id": sid}):
            assert client.post(url, json=request, headers=headers).status_code == 409
        transport.post_stream.assert_called_once()
        result = client.post(stop, headers=headers).json()
        assert result["confirmed"] is (attempt == 2 and not no_ids)
        assert result["status"] == ("cancelled" if result["confirmed"] else "cancel_unconfirmed")
    if no_ids:
        transport.post_json.assert_not_called()
        assert client.post(url, json=next_turn, headers=headers).status_code == 409
    else:
        assert all(call.args[0].endswith("/conversations/conv-1/responses/resp-1/cancel")
                   for call in transport.post_json.call_args_list)
        assert client.get(session, headers=headers).json()["active_turn_id"] is None
        deps.client = stub
        assert client.post(url, json=next_turn, headers=headers).status_code == 200
        assert len(stub.send_calls) == 1


def test_upstream_error_code_is_not_safe_text(exact_review):
    client, store, stub, body, *_ = exact_review
    stub.fail_with = advisor_error("forbidden_interactive_item:PRIVATE", 502)
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    saved = store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"])
    assert "PRIVATE" not in response.text and "PRIVATE" not in saved["failure_reason"]
    assert "message" not in dict(_parse_sse(response.text))


@pytest.mark.parametrize("change", ["missing", "unsupported", "missing_status", "legacy"])
def test_omitting_optional_publication_cannot_bypass_group_proof(disclosure_rig, change):
    client, _, stub, body, summary, findings = disclosure_rig
    if change == "missing":
        summary.pop("eval_principal")
    elif change == "unsupported":
        summary["eval_identity"] = "person"
    elif change == "missing_status":
        summary.pop("status")
    else:
        findings["review"]["derived_legacy"] = True
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    assert not stub.send_calls


@pytest.mark.parametrize("change", ["wrong_member", "malformed_group", "duplicate_question", "null_reason_asker"])
def test_unproved_queue_cannot_produce_a_verified_summary(exact_review, change):
    client, _, stub, body, _, recs, _ = exact_review
    body.update(focus_question_id=None, focus_turn_num=None, focus_repeat_num=None)
    stub.reply_text = json.dumps({"intent": "explain_no_fixes", "evidence_refs": ["ev:review:q_flight_y1"]})
    items = recs["review"]["items"]
    if change == "wrong_member":
        items[0]["question_id"] = "other"
    elif change == "malformed_group":
        recs["groups"] = [{"levers": [None]}]
    elif change == "duplicate_question":
        items[1]["question_id"] = items[0]["question_id"]
    else:
        items[0]["reasons"][0]["asker_ref"] = None
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    assert not stub.send_calls


@pytest.mark.parametrize("change", [
    {"publication_id": "other"}, {"benchmark_id": "other"}, {"benchmark_version": 4},
    {"focus_repeat_num": 1}, {"focus_turn_num": 1}, {"focus_question_id": "absent"},
    {"asker": "persona:other"}, {"focus_recommendation_id": "c" * 64},
    {"focus_retest_run_id": RUN_ID}, {"focus_question_id": None}, {"focus_turn_num": None},
])
def test_exact_mismatch_denied_before_reservation(exact_review, change):
    client, store, stub, body, *_ = exact_review
    resp = client.post(f"{PREFIX}/review/turn", json={**body, **change}, headers=ALICE)
    assert resp.status_code == 409
    assert not stub.send_calls
    assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"]) is None


@pytest.mark.parametrize("change", ["redaction", "no_detail", "other_persona", "ambiguous", "unpublished", "missing_binding"])
def test_exact_missing_proof_never_sends(exact_review, change):
    client, _, stub, body, _, _, detail = exact_review
    if change == "no_detail":
        review_service.get_review_deps().read_question_detail = None
    elif change == "redaction":
        detail["redaction"] = {"reason": "read_check_failed"}
    elif change == "other_persona":
        detail["persona"] = "other"
    elif change == "ambiguous":
        detail["turns"][1]["repeats"] *= 2
    elif change == "unpublished":
        detail.pop("review_findings")
    else:
        stub.config = replace(stub.config, definition_hash=None)
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == (
        503 if change == "missing_binding" else 409
    )
    assert not stub.send_calls


@pytest.mark.parametrize("field", ["benchmark_version", "focus_repeat_num", "focus_turn_num"])
@pytest.mark.parametrize("value", [0, -1, True, "1", 1.5])
def test_exact_coordinates_are_positive_integers(exact_review, field, value):
    client, _, stub, body, *_ = exact_review
    assert client.post(f"{PREFIX}/review/turn", json={**body, field: value}, headers=ALICE).status_code == 422
    assert not stub.send_calls


@pytest.mark.parametrize("field,value", [
    ("publication_id", "pub"), ("benchmark_id", "benchmark"), ("benchmark_version", 1),
    ("focus_repeat_num", 2), ("focus_turn_num", 3), ("focus_retest_run_id", RUN_ID),
])
def test_every_focus_part_changes_reservation_hash(field, value):
    fields = {"message": "Why?", "asker": "base", "focus_question_id": None, "focus_recommendation_id": None}
    assert review_session.turn_payload_hash(**fields) != review_session.turn_payload_hash(**fields, **{field: value})


@pytest.mark.parametrize("change", [
    "question", "group", "agent", "manifest", "scope", "reservation", "swap_pairs", "tied", "invalid_time",
])
def test_pinned_followup_reauthorizes_prior_focus_without_native_reuse(exact_review, change):
    client, store, stub, body, summary, _, detail = exact_review
    url = f"{PREFIX}/review/turn"
    first = client.post(url, json=body, headers=ALICE)
    assert first.status_code == 200
    sid = dict(_parse_sse(first.text))["session"]["session_id"]
    stub.reply_text = json.dumps({"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{RUN_ID}"]})
    second = {**body, "turn_id": "second", "session_id": sid, "focus_question_id": None,
              "focus_turn_num": None, "focus_repeat_num": None}
    response = client.post(url, json=second, headers=ALICE)
    assert response.status_code == 200 and dict(_parse_sse(response.text))["message"]["verified"]
    assert [call["conversation_id"] for call in stub.send_calls] == [None, None]
    get = f"{PREFIX}/review/sessions/{sid}"
    messages = client.get(get, headers=ALICE).json()["messages"]
    assert [m["turn_id"] for m in messages] == ["original", "original", "second", "second"]
    if change == "question":
        detail["turns"][1]["repeats"].clear()
    elif change == "group":
        summary["run"]["eval_principal"] = "another-group"
    elif change == "scope":
        summary["run"]["scope_id"] = "another-scope"
    elif change == "agent":
        stub.config = replace(stub.config, definition_hash="f" * 64)
    elif change == "manifest":
        stub.config = replace(stub.config, manifest_hash="f" * 64)
    elif change == "swap_pairs":
        with closing(sqlite3.connect(store.db_path)) as db, db:
            db.execute("UPDATE g1e_review_sessions SET messages_json=? WHERE session_id=?",
                       (json.dumps(messages[2:] + messages[:2]), sid))
    elif change in ("tied", "invalid_time"):
        with closing(sqlite3.connect(store.db_path)) as db, db:
            first_at, = db.execute("SELECT created_at FROM g1e_review_turn_reservations WHERE turn_id='original'").fetchone()
            db.execute("UPDATE g1e_review_turn_reservations SET created_at=? WHERE turn_id='second'",
                       (first_at if change == "tied" else float("inf"),))
    else:
        with closing(sqlite3.connect(store.db_path)) as db, db:
            db.execute("UPDATE g1e_review_turn_reservations SET status='uncertain' WHERE turn_id='original'")
    assert client.get(get, headers=ALICE).json()["messages"] == []
    for turn in ("second", "third"):
        assert client.post(url, json={**second, "turn_id": turn}, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 2


@pytest.mark.parametrize("intent", ["explain_run_summary", "explain_what_to_check_first", "ask_clarification"])
def test_other_intents_cannot_bypass_exact_question(exact_review, intent):
    client, _, stub, body, *_ = exact_review
    stub.reply_text = json.dumps({"intent": intent, "evidence_refs": ["ev:review:q_flight_y2"]})
    response = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert response.status_code == 200
    message = dict(_parse_sse(response.text))["message"]
    assert not message["verified"] and "q_flight_y2" not in response.text
    assert message["ui_elements"][0]["question_id"] == "q_flight_y1"
    assert message["ui_elements"][0]["turn_num"] == 2


@pytest.mark.parametrize("change", [
    "none", "foreign", "other_member", "other_origin", "unbound", "other_group", "other_version",
    "unapplied", "wrong_application", "other_lever", "reused_revision", "not_after_application", "changed_application",
])
def test_only_exact_authorized_retest_pair_may_explain_a_fix(exact_review, change):
    from backend.models import Verification
    from backend.tests.test_advisor_verification_and_models import (
        REC_ID_1,
        RETEST_RUN_ID,
        T0,
        _flight_recommendations,
    )

    client, _, stub, body, summary, _, _ = exact_review
    body.update(focus_question_id=None, focus_turn_num=None, focus_repeat_num=None,
                focus_recommendation_id=REC_ID_1, focus_retest_run_id=RETEST_RUN_ID)
    verification = Verification(
        before_run_id=RUN_ID, retest_run_id=RETEST_RUN_ID, improved=0, regressed=0, changed=0,
        result="no_effect", p_value=None, must_never_break_breaks=[], must_never_break="no_set", verified_at=T0,
    )
    recs = _flight_recommendations(with_fix=True, verification=verification, fix_state="no_effect").model_dump(mode="json")
    rec = recs["groups"][0]["levers"][0]["recommendations"][0]
    after = {**summary, "run": {**summary["run"], "run_id": RETEST_RUN_ID, "retest_of": [REC_ID_1],
                                "retest_before_run_id": RUN_ID},
             "publication": {**summary["publication"], "publication_id": "pub-retest"}}
    if change == "foreign":
        rec["verification"]["before_run_id"] = RETEST_RUN_ID
    elif change == "other_member":
        after["run"]["retest_of"] = ["b" * 64]
    elif change == "other_origin":
        rec["run_id"] = RETEST_RUN_ID
    elif change == "unbound":
        after["publication"]["source"] = "legacy"
    elif change == "other_group":
        after["run"]["eval_principal"] = "other"
    elif change == "other_version":
        after["run"]["benchmark_version"] = 4
    elif change == "unapplied":
        rec["applied"] = None
    elif change == "wrong_application":
        rec["applied"]["before_run_id"] = RETEST_RUN_ID
    elif change == "other_lever":
        recs["groups"][0]["levers"][0]["lever"] = "benchmark_fix"
    elif change == "reused_revision":
        after["publication"] = summary["publication"]
    elif change == "not_after_application":
        rec["applied"]["applied_at"] = T0.isoformat()
    deps = review_service.get_review_deps()
    deps.read_run_summary = lambda rid: {RUN_ID: summary, RETEST_RUN_ID: after}[rid]
    deps.read_recommendations_with_review = lambda rid, *, verification_run_id: (
        recs if rid == RUN_ID and verification_run_id == RETEST_RUN_ID else None
    )
    stub.reply_text = json.dumps({"intent": "explain_retest_outcome", "evidence_refs": [f"ev:fix:{REC_ID_1}"]})
    answer = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    if change not in ("none", "changed_application"):
        assert answer.status_code == 409 and not stub.send_calls
        return
    assert answer.status_code == 200
    events = dict(_parse_sse(answer.text))
    message = events["message"]
    assert message["verified"] and "no measurable effect" in message["content"]
    assert message["ui_elements"][0]["recommendation_id"] == REC_ID_1
    sid = events["session"]["session_id"]
    assert client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"][-1] == message
    if change == "changed_application":
        rec["applied"]["applied_at"] = T0.replace(hour=10).isoformat()
    else:
        after["publication"]["publication_id"] = "superseded"
    assert client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []


@pytest.mark.parametrize("change", ["unavailable", "revision", "policy", "wrong_run", "missing"])
def test_first_send_requires_two_matching_committed_readers(disclosure_rig, change):
    client, store, stub, body, summary, recs = disclosure_rig
    if change == "unavailable":
        recs["publication"]["source"] = "unavailable"  # an integrity error can retain the pointer
    elif change == "revision":
        summary["publication"]["publication_id"] = "later"
    elif change == "policy":
        summary["publication"]["policy_version"] = "later"
    elif change == "wrong_run":
        recs["run_id"] = "other"
    else:
        summary.pop("publication")
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    assert not stub.send_calls
    assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"]) is None


def test_mixed_publications_cannot_restore_or_replay(disclosure_rig):
    client, _, stub, body, summary, _ = disclosure_rig
    turn = client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    sid = dict(_parse_sse(turn.text))["session"]["session_id"]
    assert "36 of 37" in turn.text
    summary["publication"]["publication_id"] = "new-revision"
    restored = client.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE)
    assert restored.json()["messages"] == [] and "36 of 37" not in restored.text
    assert client.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("change", ["restricted", "different_total", "disabled", "unavailable"])
def test_recheck_before_storing_and_streaming_reply(disclosure_rig, change) -> None:
    """Rights or facts can change during the send without changing publication or handles."""
    c, store, stub, body, summary, _ = disclosure_rig
    stub.gate = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(c.post, f"{PREFIX}/review/turn", json=body, headers=ALICE)
        assert stub.entered.wait(timeout=3)
        if change == "restricted":
            summary["restricted_member_present"] = True
        elif change == "different_total":
            _set_answer_counts(summary, 38)
        elif change == "disabled":
            review_service.get_review_deps().client = None
        else:
            def denied(rid):
                raise PermissionError("DO_NOT_DISCLOSE")

            review_service.get_review_deps().read_run_summary = denied
        stub.gate.set()
        reply = pending.result(timeout=3)

    assert reply.status_code == 200
    _assert_withheld_stream(reply.text)
    assert "DO_NOT_DISCLOSE" not in reply.text
    saved = store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"])
    assert saved and saved["status"] == "failed" and saved["reply"] is None
    _install_durable_deps(stub, store)
    sid = saved["session_id"]
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []
    assert c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    # response.created bound an upstream conversation, but there is no authorized record of its history.
    follow_up = {**body, "turn_id": "next", "session_id": sid}
    assert c.post(f"{PREFIX}/review/turn", json=follow_up, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("boundary", ["commit", "replay"])
def test_recheck_after_async_store_boundary_before_sse(disclosure_rig, monkeypatch, boundary) -> None:
    c, store, stub, body, summary, _ = disclosure_rig
    if boundary == "replay":
        original = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
        assert "36 of 37" in original.text
    method = "mark_completed" if boundary == "commit" else "reserve_turn"
    write = getattr(store, method)

    async def revoke_after_write(**kwargs):
        result = await write(**kwargs)
        summary["restricted_member_present"] = True
        return result

    monkeypatch.setattr(store, method, revoke_after_write)
    reply = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    if reply.status_code == 200:
        _assert_withheld_stream(reply.text)
    else:
        assert reply.status_code == 409
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("route", ["restore", "replay", "follow_up"])
@pytest.mark.parametrize("change", ["restricted", "different_total", "different_finding"])
def test_same_handles_do_not_authorize_stale_history(
    disclosure_rig, tmp_path: Path, route, change
) -> None:
    c, _, stub, body, summary, findings = disclosure_rig
    original = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    events = dict(_parse_sse(original.text))
    sid = events["session"]["session_id"]
    assert events["message"]["verified"] is True
    assert "36 of 37" in events["message"]["content"]
    # A second worker has only the durable record and the current caller-authorized readers.
    review_session.store.cache.clear()
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "disclosure.sqlite")
    review_service.get_review_deps().reservation_store = store
    url = f"{PREFIX}/review/sessions/{sid}"
    assert c.get(url, headers=ALICE).json()["messages"][-1] == events["message"]
    if change == "restricted":
        summary["restricted_member_present"] = True
    elif change == "different_total":
        _set_answer_counts(summary, 38)
    else:
        findings["review"]["items"][0]["reasons"][0]["code"] = "compare_sources"

    if route == "restore":
        assert c.get(url, headers=ALICE).json()["messages"] == []
    else:
        if route == "follow_up":
            body = {**body, "turn_id": "next", "session_id": sid}
        reply = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
        assert reply.status_code == 409
        assert "prior_evidence_unauthorized" in reply.json()["detail"]
        assert "36 of 37" not in reply.text
        assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id="next") is None
    assert len(stub.send_calls) == 1


def test_lost_ack_cannot_replay_an_expired_session(disclosure_rig) -> None:
    c, store, stub, body, _, _ = disclosure_rig
    original = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert "36 of 37" in original.text
    store.ttl_seconds = -1
    replay = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert replay.status_code == 404
    assert len(stub.send_calls) == 1


def test_replay_checks_the_reservation_as_well_as_session_evidence(disclosure_rig, monkeypatch) -> None:
    c, store, stub, body, _, _ = disclosure_rig
    original = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert "36 of 37" in original.text
    reserve = store.reserve_turn

    async def divergent_reservation(**kwargs):
        action, rec, session = await reserve(**kwargs)
        rec["evidence_handles"].append("ev:review:removed")
        return action, rec, session

    monkeypatch.setattr(store, "reserve_turn", divergent_reservation)
    replay = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert replay.status_code == 409
    assert "36 of 37" not in replay.text
    assert len(stub.send_calls) == 1


def _bind_guide(stub, viewer=ALICE["X-Forwarded-Email"]):
    deps = review_service.get_review_deps()
    deps.viewer_has_volume_access = lambda caller: caller == viewer
    deps.guide_manifest = {
        "bundle_revision": "guide-v1",
        "supported_policy_versions": ["1.0.0"],
        "sections": [{
            "section_id": "cause-to-fix", "topic": "supported_remedies", "filename": "05-supported-remedies.md",
            "citation_label": "Guide: Supported remedies", "supported_policy_versions": ["1.0.0"],
            "sha256": "c" * 64,
        }],
    }
    digest = review_service.fingerprint(deps.guide_manifest)
    deps.guide_manifest["manifest_sha256"] = digest
    stub.config = replace(stub.config, manifest_hash=digest)
    return deps


def _guide_stream(intent: str, signal: str) -> str:
    candidate = json.dumps({
        "intent": intent, "evidence_refs": ["ev:question:q_flight_y1"], "guide_refs": ["cause-to-fix"],
    })
    block: dict[str, Any] = {"type": "output_text", "text": candidate}
    if signal in ("bare", "denied", "revoked"):
        block["annotations"] = [{"section_id": "cause-to-fix"}]
    elif signal == "non_citation":
        block["annotations"] = [{"type": "not_a_citation", "guide_section_id": "cause-to-fix"}]
    elif signal == "both":
        block["annotations"] = [{"type": "file_citation", "section_id": "cause-to-fix"}]
    ids = {"id": "resp-1", "conversation_id": "conv-1"}
    frames = [{"type": "response.created", "response": {**ids, "status": "in_progress"}}]
    if signal in ("added", "done", "both"):
        frames.append({
            "type": "response.output_item.added" if signal == "added" else "response.output_item.done",
            "response_id": ids["id"], "conversation_id": ids["conversation_id"],
            "item": {"type": "file_search_call", "section_ids": ["cause-to-fix"]},
        })
    frames.append({"type": "response.completed", "response": {
        **ids, "status": "completed",
        "output": [{"type": "message", "role": "assistant", "phase": "final_answer", "content": [block]}],
    }})
    return "".join(
        "data: " + json.dumps({**frame, "sequence_number": n}) + "\n\n" for n, frame in enumerate(frames, 1)
    )


@pytest.mark.parametrize("signal", ["bare", "non_citation", "added", "done", "both", "absent", "denied", "revoked"])
@pytest.mark.parametrize("intent", ["explain_question_finding", "explain_policy_guidance"])
def test_unqualified_guide_through_gated_router_and_real_transport(g1e, exact_review, signal, intent):  # noqa: F811
    """Even corroborating IDs don't prove which document or revision the Agent cited."""
    _, store, stub, body, *_ = exact_review
    owner = ADMIN["X-Forwarded-Email"]
    deps = _bind_guide(stub, owner)
    if signal == "denied":
        deps.viewer_has_volume_access = lambda _: False

    def send(url, **kwargs):
        if signal == "revoked":
            deps.viewer_has_volume_access = lambda _: False
        return httpx.Response(200, content=_guide_stream(intent, signal))

    transport = Mock()
    transport.post_stream.side_effect = send
    deps.client = EvalAdvisorClient(config=stub.config, transport=transport)
    client = _app_client(gated=True)
    response = client.post(f"{PREFIX}/review/turn", headers=ALICE | ADMIN, json=body)
    assert response.status_code == 200
    transport.post_stream.assert_called_once()
    request = transport.post_stream.call_args.kwargs["body"]
    assert "conversation_id" not in request
    allowed = json.loads(request["input"][0]["content"][0]["text"])["evidence_packet"]["allowed_guide_sections"]
    assert allowed == ([] if signal == "denied" else ["cause-to-fix"])
    saved = store.get_reservation(owner=owner, run_id=RUN_ID, turn_id=body["turn_id"])
    if signal == "revoked":
        _assert_withheld_stream(response.text)
        assert saved["reply"] is None
        return
    message = dict(_parse_sse(response.text))["message"]
    assert message == saved["reply"]
    assert message["guide_citations"] == [] and "Guide: Supported remedies" not in response.text
    assert message["evidence_citations"][0]["handle"] == "ev:question:q_flight_y1"
    if intent == "explain_policy_guidance":
        assert not message["verified"] and "couldn't verify" in message["content"]
    else:
        assert message["verified"] and "the citation check failed" in message["content"]
        assert message["ui_elements"][0]["question_id"] == "q_flight_y1"
    if signal == "both":
        restored = client.get(f"{PREFIX}/review/sessions/{saved['session_id']}", headers=ALICE | ADMIN)
        assert restored.json()["messages"][-1] == message
        replay = client.post(f"{PREFIX}/review/turn", headers=ALICE | ADMIN, json=body)
        assert dict(_parse_sse(replay.text))["message"] == message
        transport.post_stream.assert_called_once()


@pytest.mark.parametrize("change", ["none", "id_only", "revision", "manifest", "content", "other_section", "denied"])
def test_guide_citation_alone_is_not_retained_retrieval_proof(disclosure_rig, change) -> None:
    c, _, stub, body, _, _ = disclosure_rig
    deps = _bind_guide(stub)
    stub.retrieved_guide_ids = ("cause-to-fix",)
    if change != "id_only":
        stub.guide_proof = {
            "bundle_revision": "guide-v0" if change == "revision" else "guide-v1",
            "manifest_sha256": "d" * 64 if change == "manifest" else stub.config.manifest_hash,
            "cited_section_sha256": {
                "other" if change == "other_section" else "cause-to-fix": ("e" if change == "content" else "c") * 64,
            },
        }
    if change == "denied":
        deps.viewer_has_volume_access = lambda _: False
    stub.reply_text = json.dumps({
        "intent": "explain_policy_guidance", "evidence_refs": [f"ev:run:{RUN_ID}"], "guide_refs": ["cause-to-fix"],
    })
    events = dict(_parse_sse(c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).text))
    if change != "none":
        assert not events["message"]["verified"] and not events["message"]["guide_citations"]
        assert "Guide: Supported remedies" not in events["message"]["content"]
        return
    assert events["message"]["verified"]
    assert events["message"]["guide_citations"][0]["section_id"] == "cause-to-fix"
    sid = events["session"]["session_id"]
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []
    assert c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 1


def test_reproducible_reply_does_not_prove_native_conversation_history(disclosure_rig) -> None:
    c, _, stub, body, _, findings = disclosure_rig
    stub.reply_text = json.dumps({"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{RUN_ID}"]})
    events = dict(_parse_sse(c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE).text))
    assert events["message"]["verified"] is True
    sid = events["session"]["session_id"]
    # This finding was in the request packet, but was never cited by the reply.
    findings["review"]["items"][0]["reasons"][0]["code"] = "compare_sources"
    replay = c.post(f"{PREFIX}/review/turn", json={**body, "session_id": sid}, headers=ALICE)
    assert replay.status_code == 409
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []
    follow_up = {**body, "turn_id": "next", "session_id": sid}
    assert c.post(f"{PREFIX}/review/turn", json=follow_up, headers=ALICE).status_code == 409
    assert len(stub.send_calls) == 1


def test_focused_history_needs_proof_even_when_the_original_reply_is_reproducible(disclosure_rig):
    c, store, stub, body, summary, findings = disclosure_rig
    detail = {
        "run_id": RUN_ID, "question_id": "q_flight_y1", "publication": summary["publication"], "answer_outcome": "fail",
    }
    review_service.get_review_deps().read_question_detail = lambda rid, qid: detail
    stub.reply_text = json.dumps({
        "intent": "explain_question_finding", "evidence_refs": ["ev:question:q_flight_y1"],
    })
    focused = {**body, "focus_question_id": "q_flight_y1"}
    url = f"{PREFIX}/review/turn"
    assert c.post(url, json=focused, headers=ALICE).status_code == 409
    assert not stub.send_calls
    assert store.get_reservation(owner=ALICE["X-Forwarded-Email"], run_id=RUN_ID, turn_id=body["turn_id"]) is None
    detail.update(persona="default", held_out=False, review_findings=findings["review"]["items"][0]["reasons"])
    events = dict(_parse_sse(c.post(url, json=focused, headers=ALICE).text))
    sid = events["session"]["session_id"]
    assert events["message"]["verified"] is True
    # GET has no focused packet. Even with that packet, a new turn lacks proof of native history.
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []
    assert dict(_parse_sse(c.post(url, json=focused, headers=ALICE).text))["message"] == events["message"]
    follow_up = c.post(url, json={**focused, "session_id": sid, "turn_id": "next"}, headers=ALICE)
    assert follow_up.status_code == 409 and "upstream_history_unverifiable" in follow_up.json()["detail"]
    detail.pop("held_out")
    assert c.post(url, json=focused, headers=ALICE).status_code == 409
    assert c.get(f"{PREFIX}/review/sessions/{sid}", headers=ALICE).json()["messages"] == []
    assert len(stub.send_calls) == 1


def test_revoked_while_reserving_never_sends_the_old_packet(disclosure_rig, monkeypatch) -> None:
    c, store, stub, body, summary, _ = disclosure_rig
    reserve = store.reserve_turn

    async def revoke_during_reservation(**kwargs):
        result = await reserve(**kwargs)
        summary["restricted_member_present"] = True
        return result

    monkeypatch.setattr(store, "reserve_turn", revoke_during_reservation)
    reply = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
    assert stub.send_calls == []
    _assert_withheld_stream(reply.text)


def test_fail_closed_503_when_durable_reservation_store_unavailable() -> None:
    """Section 7: NEVER pretend in-memory reservations are durable! Missing/failing store -> 503, 0 upstream calls."""
    stub = _ControllableAdvisorClient()
    _install_durable_deps(stub, reservation_store=None)
    c = _app_client()
    r = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "t-no-db", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r.status_code == 503
    assert len(stub.send_calls) == 0


def test_first_send_cross_worker_dedup_before_browser_has_session_id(tmp_path: Path) -> None:
    """Two concurrent FIRST sends (session_id=None) with the same (viewer, run_id, turn_id)
    hitting independent worker instances MUST execute ONLY ONE paid upstream call!
    """
    db_path = tmp_path / "reservations.sqlite"
    store_a = review_session.SqliteReviewTurnReservationStore(db_path)
    gate = threading.Event()
    stub = _ControllableAdvisorClient(gate=gate)
    _install_durable_deps(stub, reservation_store=store_a)
    c = _app_client()

    results: list[int] = []

    def _send_worker():
        # Clear L1 session cache to simulate hitting a separate worker without shared memory!
        review_session.store.cache.clear()
        resp = c.post(
            f"{PREFIX}/review/turn",
            json={"run_id": RUN_ID, "turn_id": "turn-first-1", "message": "Why no fixes?"},
            headers=ALICE,
        )
        results.append(resp.status_code)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_send_worker)
        assert stub.entered.wait(timeout=3.0), "first worker should enter upstream"
        # Second worker arrives BEFORE first completes AND with session_id=None!
        f2 = pool.submit(_send_worker)
        # Let second worker finish (must fail 409 in_flight immediately without blocking on gate)
        f2.result(timeout=3.0)
        gate.set()
        f1.result(timeout=3.0)

    assert sorted(results) == [200, 409]
    assert len(stub.send_calls) == 1  # STRICTLY ONE paid upstream call!


def test_same_turn_id_with_different_content_or_focus_returns_409_conflict(tmp_path: Path) -> None:
    """Section 7: Repeated turn_id with changed message or focus is a 409 conflict, NEVER silent replay."""
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "conflict.sqlite")
    stub = _ControllableAdvisorClient()
    _install_durable_deps(stub, reservation_store=store)
    c = _app_client()

    r1 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-dup", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r1.status_code == 200
    assert len(stub.send_calls) == 1

    # Different message with SAME turn_id (even from a fresh worker with session_id=None!) -> 409 conflict!
    review_session.store.cache.clear()
    r_diff_msg = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-dup", "message": "Tell me about Q2 instead"},
        headers=ALICE,
    )
    assert r_diff_msg.status_code == 409
    assert "conflict" in r_diff_msg.json()["detail"].lower()
    assert len(stub.send_calls) == 1

    # Different focus with SAME turn_id -> 409 conflict!
    r_diff_focus = c.post(
        f"{PREFIX}/review/turn",
        json={
            "run_id": RUN_ID,
            "turn_id": "turn-dup",
            "message": "Why no fixes?",
            "focus_question_id": "q_flight_y1",
        },
        headers=ALICE,
    )
    assert r_diff_focus.status_code == 409
    assert len(stub.send_calls) == 1

    # Identical payload on a DIFFERENT worker (lost ack recovery with session_id=None!) -> safe replay, 0 extra calls!
    review_session.store.cache.clear()
    r_replay = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-dup", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r_replay.status_code == 200
    assert len(stub.send_calls) == 1
    ev_names = [n for n, _ in _parse_sse(r_replay.text)]
    assert "message" in ev_names and ev_names[-1] == "done"

    # Reauthorization BEFORE replay: if prior evidence is revoked, replay MUST fail 409 (never leak revoked facts!)
    _install_durable_deps(stub, reservation_store=store, items=[])
    review_session.store.cache.clear()
    r_revoked = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-dup", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r_revoked.status_code == 409
    assert len(stub.send_calls) == 1


def test_no_automatic_replay_of_failed_or_uncertain_paid_turn(tmp_path: Path) -> None:
    """Section 7: A failed or uncertain turn_id MUST NEVER silently fire a second paid request."""
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "fail.sqlite")
    stub = _ControllableAdvisorClient(fail_with=advisor_error("upstream_timeout", 504, "timed out"))
    _install_durable_deps(stub, reservation_store=store)
    c = _app_client()

    r1 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-fail-1", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r1.status_code == 200
    assert any(n == "error" for n, _ in _parse_sse(r1.text))
    assert len(stub.send_calls) == 1

    # Resending same turn_id (even after upstream recovers and on a fresh worker!) -> 409, ZERO replay!
    stub.fail_with = None
    review_session.store.cache.clear()
    r2 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-fail-1", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r2.status_code == 409
    assert len(stub.send_calls) == 1


def test_cancel_suppresses_late_completion_and_works_across_workers(tmp_path: Path) -> None:
    """Section 7: Cancel from Worker B while Worker A is running MUST confirm cancel via durable
    `response_id` AND suppress Worker A's late completion!
    """
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "cancel.sqlite")
    gate = threading.Event()
    stub = _ControllableAdvisorClient(gate=gate)
    _install_durable_deps(stub, reservation_store=store)
    c = _app_client()

    stream_body: list[str] = []

    def _run_turn():
        resp = c.post(
            f"{PREFIX}/review/turn",
            json={"run_id": RUN_ID, "turn_id": "turn-cancel-race", "message": "Why no fixes?"},
            headers=ALICE,
        )
        stream_body.append(resp.text)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_turn = pool.submit(_run_turn)
        assert stub.entered.wait(timeout=3.0)
        # Look up session_id from durable store as Worker B (simulate separate worker with empty cache!)
        durable_rec = store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-cancel-race")
        assert durable_rec is not None
        assert durable_rec["response_id"] == "resp-1"
        sid = durable_rec["session_id"]

        review_session.store.cache.clear()
        r_cancel = c.post(
            f"{PREFIX}/review/sessions/{sid}/turns/turn-cancel-race/cancel",
            headers=ALICE,
        )
        assert r_cancel.status_code == 200
        assert r_cancel.json()["confirmed"] is True
        assert r_cancel.json()["status"] == "cancelled"

        # Now release Worker A's late upstream response -> MUST NOT overwrite `cancelled` or emit verified reply!
        gate.set()
        f_turn.result(timeout=3.0)

    final_rec = store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-cancel-race")
    assert final_rec is not None
    assert final_rec["status"] == "cancelled"
    assert final_rec["reply"] is None
    # Late output was suppressed on the stream!
    ev_names = [n for n, _ in _parse_sse(stream_body[0])]
    assert "message" not in ev_names


def test_cross_worker_busy_distinct_turn_id_and_cancel_before_response_id(tmp_path: Path) -> None:
    """Section 7:
    - A DIFFERENT turn_id arriving while another turn is active on (viewer, run_id) gets 409 busy.
    - Cancelling BEFORE upstream delivers response_id returns `cancel_unconfirmed` (never claims stopped!).
    """
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "busy.sqlite")
    gate = threading.Event()
    stub = _ControllableAdvisorClient(gate=gate, skip_on_created=True)
    _install_durable_deps(stub, reservation_store=store)
    c = _app_client()

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(
            lambda: c.post(
                f"{PREFIX}/review/turn",
                json={"run_id": RUN_ID, "turn_id": "turn-a", "message": "First question"},
                headers=ALICE,
            )
        )
        assert stub.entered.wait(timeout=3.0)

        # Distinct turn_id on same (viewer, run_id) from separate worker -> 409 busy!
        review_session.store.cache.clear()
        r_busy = c.post(
            f"{PREFIX}/review/turn",
            json={"run_id": RUN_ID, "turn_id": "turn-b", "message": "Second question"},
            headers=ALICE,
        )
        assert r_busy.status_code == 409
        assert "already in progress" in r_busy.json()["detail"].lower()

        # Cancel BEFORE response_id exists -> cancel_unconfirmed!
        rec = store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-a")
        assert rec is not None and rec["response_id"] is None
        r_unc = c.post(
            f"{PREFIX}/review/sessions/{rec['session_id']}/turns/turn-a/cancel",
            headers=ALICE,
        )
        assert r_unc.status_code == 200
        assert r_unc.json()["confirmed"] is False
        assert r_unc.json()["status"] == "cancel_unconfirmed"
        assert r_unc.json()["message"] == "Couldn't confirm it stopped."

        gate.set()
        f1.result(timeout=3.0)

    assert len(stub.send_calls) == 1
    assert store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-a")["status"] == "cancel_unconfirmed"


def test_cancel_after_completion_returns_already_finished_and_preserves_reply(tmp_path: Path) -> None:
    """Completion racing cancel: once completed, cancel returns already_finished without erasing reply."""
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "race_done.sqlite")
    stub = _ControllableAdvisorClient()
    _install_durable_deps(stub, reservation_store=store)
    c = _app_client()

    r1 = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-done", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r1.status_code == 200
    sid = _parse_sse(r1.text)[0][1]["session_id"]

    r_cancel = c.post(f"{PREFIX}/review/sessions/{sid}/turns/turn-done/cancel", headers=ALICE)
    assert r_cancel.status_code == 200
    assert r_cancel.json()["status"] == "already_finished"
    assert len(stub.cancel_calls) == 0

    rec = store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-done")
    assert rec is not None and rec["status"] == "completed" and rec["reply"] is not None


def test_persistence_failure_fails_closed_503_with_zero_upstream_calls() -> None:
    """If the durable reservation store raises ReservationStoreUnavailable, fail closed 503 BEFORE upstream!"""

    class _BrokenStore:
        async def reserve_turn(self, **kwargs):
            raise review_session.ReservationStoreUnavailable("Lakebase unreachable")

        async def get_session(self, **kwargs):
            raise review_session.ReservationStoreUnavailable("Lakebase unreachable")

        async def begin_cancel(self, **kwargs):
            raise review_session.ReservationStoreUnavailable("Lakebase unreachable")

    stub = _ControllableAdvisorClient()
    _install_durable_deps(stub, reservation_store=_BrokenStore())
    c = _app_client()

    r = c.post(
        f"{PREFIX}/review/turn",
        json={"run_id": RUN_ID, "turn_id": "turn-db-err", "message": "Why no fixes?"},
        headers=ALICE,
    )
    assert r.status_code == 503
    assert len(stub.send_calls) == 0


async def test_client_disconnect_marks_turn_uncertain_and_blocks_replay(tmp_path: Path) -> None:
    """Section 7: Client disconnect (asyncio.CancelledError) durably marks turn `uncertain`,
    preventing silent replay of an uncertain paid request!
    """
    store = review_session.SqliteReviewTurnReservationStore(tmp_path / "disconnect.sqlite")
    gate = threading.Event()
    stub = _ControllableAdvisorClient(gate=gate)
    _install_durable_deps(stub, reservation_store=store)

    sess, action, pkt, rec = await review_service.prepare_review_turn(
        caller="alice@example.com",
        user_token="tok-alice",
        run_id=RUN_ID,
        turn_id="turn-dc",
        message="Why no fixes?",
        session_id=None,
        focus_question_id=None,
        focus_recommendation_id=None,
        asker="base",
    )
    assert action == "start"

    async def _consume():
        async for _ in review_service.stream_review_turn(
            session=sess,
            action=action,
            packet=pkt,
            rec=rec,
            turn_id="turn-dc",
            user_message="Why no fixes?",
            user_token="tok-alice",
        ):
            pass

    task = asyncio.create_task(_consume())
    assert await asyncio.to_thread(stub.entered.wait, 3.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    gate.set()

    final_rec = store.get_reservation(owner="alice@example.com", run_id=RUN_ID, turn_id="turn-dc")
    assert final_rec is not None
    assert final_rec["status"] == "uncertain"
    assert final_rec["response_id"] == "resp-1"

    # Retrying the same turn_id MUST fail 409 (NEVER replay an uncertain paid request!)
    with pytest.raises(Exception) as exc_info:
        await review_service.prepare_review_turn(
            caller="alice@example.com",
            user_token="tok-alice",
            run_id=RUN_ID,
            turn_id="turn-dc",
            message="Why no fixes?",
            session_id=None,
            focus_question_id=None,
            focus_recommendation_id=None,
            asker="base",
        )
    assert getattr(exc_info.value, "status_code", None) == 409
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize(("boundary", "expected", "sends"), [
    ("headers", "uncertain", 0),
    ("session", "uncertain", 0),
    ("checking", "uncertain", 0),
    ("dispatch", "uncertain", 1),
    ("upstream", "uncertain", 1),
    ("verifying", "uncertain", 1),
    ("message", "completed", 1),
    ("cancelled", "cancelled", 1),
])
async def test_review_pump_disconnect(disclosure_rig, monkeypatch, boundary, expected, sends):
    """Drive Starlette itself: 2.3 cancels a task group, 2.4 can fail send while the generator is suspended."""
    c, store, stub, body, _, _ = disclosure_rig
    owner = ALICE["X-Forwarded-Email"]
    key = {"owner": owner, "run_id": RUN_ID, "turn_id": body["turn_id"]}
    mark_uncertain = store.mark_uncertain

    async def checkpoint_before_write(**kwargs):
        await asyncio.sleep(0)  # real async persistence must survive Starlette's cancelled scope
        return await mark_uncertain(**kwargs)

    monkeypatch.setattr(store, "mark_uncertain", checkpoint_before_write)
    app = FastAPI()
    app.include_router(chat_router.build_router(lambda: None))
    broken_send = boundary in {"headers", "checking", "message"}
    scope = {
        "type": "http", "asgi": {"spec_version": "2.4" if broken_send else "2.3"},
        "method": "POST", "path": f"{PREFIX}/review/turn", "query_string": b"",
        "headers": [(b"content-type", b"application/json"), (b"x-forwarded-email", owner.encode())],
        "state": {"user_token": ALICE["X-Forwarded-Access-Token"]},
    }
    if boundary == "upstream":
        stub.gate = threading.Event()
    if boundary == "dispatch":
        # The send worker starts binding response.created, but disconnect wins the write lock.
        pump_thread = threading.current_thread()
        binding, release = threading.Event(), threading.Event()
        connect = store._connect

        def pause_receipt():
            if threading.current_thread() is not pump_thread:
                binding.set()
                assert release.wait(3)
            return connect()

        monkeypatch.setattr(store, "_connect", pause_receipt)
    disconnect = asyncio.Event()
    request_sent = False

    async def receive():
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": json.dumps(body).encode()}
        if boundary == "upstream":
            assert await asyncio.to_thread(stub.entered.wait, 2)
        else:
            await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            assert message["status"] == 200
            stage = "headers"
        else:
            stage, data = _parse_sse(message["body"].decode())[0]
            if stage == "activity":
                stage = {
                    "Checking saved results...": "checking",
                    "Reviewing evidence...": "dispatch",
                    "Verifying explanation...": "verifying",
                }[data["label"]]
        if stage == "verifying" and boundary == "cancelled":
            sid = store.get_reservation(**key)["session_id"]
            result = c.post(f"{PREFIX}/review/sessions/{sid}/turns/{body['turn_id']}/cancel", headers=ALICE)
            assert result.json()["confirmed"] is True
        elif stage != boundary:
            return
        if boundary == "dispatch":
            assert await asyncio.to_thread(binding.wait, 2)
        if broken_send:
            raise OSError("client disconnected")
        disconnect.set()
        await asyncio.Event().wait()  # blocked network send, cancelled by http.disconnect

    def check_retries(saved):
        retry = c.post(f"{PREFIX}/review/turn", json=body, headers=ALICE)
        assert retry.status_code == (200 if expected == "completed" else 409)
        assert len(stub.send_calls) == sends
        fresh = c.post(f"{PREFIX}/review/turn", json={**body, "turn_id": "new"}, headers=ALICE)
        assert fresh.status_code == (409 if expected == "uncertain" else 200)
        assert len(stub.send_calls) == sends + int(expected != "uncertain")
        assert worker.get_reservation(**key) == saved

    try:
        with pytest.raises(ClientDisconnect) if broken_send else nullcontext():
            await asyncio.wait_for(app(scope, receive, send), timeout=3)
        worker = review_session.SqliteReviewTurnReservationStore(store.db_path)
        review_service.get_review_deps().reservation_store = worker
        saved = worker.get_reservation(**key)
        assert saved["status"] == expected
        assert (saved["reply"] is not None) == (expected == "completed")
        assert len(stub.send_calls) == sends
        assert len(stub.cancel_calls) == int(boundary == "cancelled")
        if boundary == "dispatch":
            assert saved["conversation_id"] is saved["response_id"] is None
            assert saved["failure_reason"] == "client_disconnected"
            check_retries(saved)
        elif sends:
            assert (saved["conversation_id"], saved["response_id"]) == ("conv-1", "resp-1")
    finally:
        if stub.gate:
            stub.gate.set()
        if boundary == "dispatch":
            release.set()

    if boundary == "dispatch":
        assert await asyncio.to_thread(stub.entered.wait, 2)
        bound = worker.get_reservation(**key)
        assert bound["updated_at"] >= saved["updated_at"]
        assert bound == {**saved, "conversation_id": "conv-1", "response_id": "resp-1"}
        check_retries(bound)
        stop = f"{PREFIX}/review/sessions/{saved['session_id']}/turns/{body['turn_id']}/cancel"
        assert c.post(stop, headers=ALICE).json()["status"] == "cancelled"
        assert len(stub.send_calls) == 1
    else:
        check_retries(saved)


class _CancelPool:
    """Exercise the Postgres cancel SQL on the same file and surface its named unique violation like asyncpg."""

    def __init__(self, store):
        self.store = store

    def acquire(self):
        return nullcontext(self)

    def transaction(self):
        return nullcontext()

    async def execute(self, sql, *args):
        # The shared SQLite file is single-writer. Don't emulate PostgreSQL transaction locking.
        if "pg_advisory_xact_lock" not in sql:
            await self.fetchrow(sql, *args)

    async def fetchrow(self, sql, *args):
        with closing(self.store._connect()) as conn:
            conn.create_function("GREATEST", 2, max)
            try:
                bindings = {str(i): arg for i, arg in enumerate(args, 1)}
                return conn.execute(sql.replace("genie.", "").replace(" FOR UPDATE", ""), bindings).fetchone()
            except sqlite3.IntegrityError as exc:
                assert "UNIQUE constraint failed" in str(exc)
                violation = asyncpg.UniqueViolationError("duplicate key violates unique constraint")
                violation.constraint_name = "idx_g1e_review_active_turn"
                raise violation from exc


@pytest.mark.parametrize("adapter", ["sqlite", "postgres"])
@pytest.mark.parametrize("early", ["disconnect", "stop"])
@pytest.mark.parametrize("stale", [False, True])
async def test_late_created_preserves_stop_binding_without_reopening_turn(exact_review, monkeypatch, adapter, early, stale):
    client, store, stub, body, *_ = exact_review
    owner = ALICE["X-Forwarded-Email"]
    key = {"owner": owner, "run_id": RUN_ID, "turn_id": body["turn_id"]}
    binding = review_service._binding_digest(review_service.get_review_deps())
    args = {"session_id": None, "payload_hash": binding + ":hash", "user_message": body["message"],
            "publication_id": body["publication_id"], "asker": "base"}
    _, rec, _ = await store.reserve_turn(**key, **args)
    sid = rec["session_id"]
    worker = store if adapter == "sqlite" else review_session.PostgresReviewTurnReservationStore(_CancelPool(store))
    review_service.get_review_deps().reservation_store = worker
    stop = f"{PREFIX}/review/sessions/{sid}/turns/{body['turn_id']}/cancel"
    if early == "stop":
        assert client.post(stop, headers=ALICE).json()["status"] == "cancel_unconfirmed"
    else:
        await review_service.mark_review_interrupted(worker, **key)
    before = store.get_reservation(**key)
    # A genuinely later receipt advances time; a writer with an older clock cannot rewind it.
    receipt_at = rec["created_at"] - 1 if stale else before["updated_at"] + 1
    with monkeypatch.context() as patch:
        patch.setattr(review_session, "time", Mock(time=lambda: receipt_at))
        assert await worker.mark_running(**key, conversation_id="conv-late", response_id="resp-late")
    assert not await worker.mark_running(**key, conversation_id="foreign", response_id="foreign")
    saved = store.get_reservation(**key)
    assert saved == {
        **before, "conversation_id": "conv-late", "response_id": "resp-late",
        "updated_at": before["updated_at"] if stale else receipt_at,
    }
    session = await store.get_session(owner=owner, session_id=sid)
    assert session["last_active"] == (rec["created_at"] if stale else receipt_at)
    assert (saved["conversation_id"], saved["response_id"]) == ("conv-late", "resp-late")
    assert saved["status"] == ("cancel_unconfirmed" if early == "stop" else "uncertain")
    action, *_ = await worker.reserve_turn(**{**key, "turn_id": "other"}, **args)
    assert action == "busy"
    assert client.post(stop, headers=ALICE).json()["status"] == "cancelled"
    assert stub.cancel_calls == [{"token": ALICE["X-Forwarded-Access-Token"], "conv": "conv-late", "resp": "resp-late"}]


@pytest.mark.parametrize("adapter", ["sqlite", "postgres"])
async def test_stale_interrupt_cannot_backdate_bound_receipt(disclosure_rig, monkeypatch, adapter):
    _, store, _, body, *_ = disclosure_rig
    key = {"owner": ALICE["X-Forwarded-Email"], "run_id": RUN_ID, "turn_id": body["turn_id"]}
    _, rec, _ = await store.reserve_turn(
        **key, session_id=None, payload_hash="hash", user_message=body["message"], publication_id="pub-1", asker="base",
    )
    worker = store if adapter == "sqlite" else review_session.PostgresReviewTurnReservationStore(_CancelPool(store))
    assert await worker.mark_running(**key, conversation_id="conv", response_id="resp")
    bound = store.get_reservation(**key)
    monkeypatch.setattr(review_session, "time", Mock(time=lambda: bound["updated_at"] - 1))
    await review_service.mark_review_interrupted(worker, **key)
    interrupted = {**bound, "status": "uncertain", "failure_reason": "client_disconnected"}
    assert store.get_reservation(**key) == interrupted
    state, row = await worker.begin_cancel(owner=key["owner"], session_id=rec["session_id"], turn_id=key["turn_id"])
    assert state == "cancelling" and row == {**interrupted, "status": "cancelling"}
    assert await worker.finalize_cancel(**key, confirmed=False, status="cancel_unconfirmed")
    assert store.get_reservation(**key) == {**interrupted, "status": "cancel_unconfirmed"}


@pytest.mark.parametrize("adapter", ["sqlite", "postgres"])
@pytest.mark.parametrize("status", ["uncertain", "cancel_unconfirmed"])
async def test_cancel_old_turn_cannot_displace_new_active_turn(disclosure_rig, adapter, status):
    c, store, stub, body, _, _ = disclosure_rig
    owner = ALICE["X-Forwarded-Email"]

    async def start(tid):
        key = {"owner": owner, "run_id": RUN_ID, "turn_id": tid}
        action, rec, _ = await store.reserve_turn(
            **key, session_id=None, payload_hash=tid, user_message=body["message"], publication_id="pub-1", asker="base",
        )
        assert action == "start"
        assert await store.mark_running(**key, conversation_id=f"conv-{tid}", response_id=f"resp-{tid}")
        return key, rec["session_id"]

    old, sid = await start("old")
    if status == "uncertain":
        assert await store.mark_uncertain(**old, reason="client_disconnected")
    else:
        await store.begin_cancel(owner=owner, session_id=sid, turn_id="old")
        assert await store.finalize_cancel(**old, confirmed=False, status=status)
    # Simulate a pre-fix database: a second worker used to be able to start a new turn here.
    with closing(store._connect()) as db:
        db.execute("UPDATE g1e_review_turn_reservations SET status='failed' WHERE turn_id='old'")
    new, _ = await start("new")
    with closing(store._connect()) as db:
        db.execute("UPDATE g1e_review_turn_reservations SET status=? WHERE turn_id='old'", (status,))
    before = [store.get_reservation(**key) for key in (old, new)]
    if adapter == "postgres":
        review_service.get_review_deps().reservation_store = review_session.PostgresReviewTurnReservationStore(
            _CancelPool(store)
        )
    result = c.post(f"{PREFIX}/review/sessions/{sid}/turns/old/cancel", headers=ALICE)
    assert result.status_code == 200
    assert result.json()["status"] == "cancel_unconfirmed" and result.json()["confirmed"] is False
    assert not stub.cancel_calls
    assert [store.get_reservation(**key) for key in (old, new)] == before
