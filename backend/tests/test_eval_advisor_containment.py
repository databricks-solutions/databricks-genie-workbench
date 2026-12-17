"""Section 11 / M8 / M11 / M12: Network-blocked DEBUG containment test for Eval Advisor.

Proves that across EvalAdvisorClient, review.py, review_reply.py and review_session.py:
- Real socket creation and DNS lookups are refused (zero live network / zero spend).
- With root, httpx, httpcore, urllib3 and backend loggers set to DEBUG and stdout/stderr captured,
  neither the caller's OBO bearer token nor sensitive upstream error/SQL/prose text leaks into
  any log record, stdout/stderr, SSE wire event, stored session or HTTP error detail.
- Includes a positive control proving the capture detects a canary when emitted at DEBUG.
"""

from __future__ import annotations

import json
import logging
import socket
from typing import Any

import httpx
import pytest
from genie_one_eval.targets.eval_advisor import (
    EvalAdvisorClient,
    EvalAdvisorConfig,
    HttpxAdvisorTransport,
)

from backend.services.genie_one_eval_chat import review, review_session
from backend.services.genie_one_eval_chat.review_session import (
    SqliteReviewTurnReservationStore,
)
from backend.services.genie_one_eval_diagnostics import contained

RUN_ID = "88888888-8888-4888-8888-888888888888"
PUB_ID = "pub-contain-001"
OBO_CANARY = "dapi_CANARY_OBO_BEARER_TOKEN_9f8e7d6c5b4a"
UPSTREAM_CANARY = "SENSITIVE_UPSTREAM_STACKTRACE_AND_RAW_SQL_CANARY_7731"
FORBIDDEN_CANARY = "RESTRICTED_HOLDOUT_SECRET_PROSE_CANARY_9914"


class _AllLogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refused(*args, **kwargs):
        raise AssertionError("network socket or DNS lookup attempted during offline containment test")

    monkeypatch.setattr(socket, "getaddrinfo", _refused)
    monkeypatch.setattr(socket, "create_connection", _refused)


def _sse_frame(event: str, payload: dict[str, Any]) -> bytes:
    return f"event: {event}\ndata: {json.dumps(payload)}\n\n".encode()


def _completed_sse(final_text: str) -> bytes:
    return b"".join([
        _sse_frame("response.created", {
            "type": "response.created",
            "sequence_number": 1,
            "response": {"id": "resp-c1", "conversation_id": "conv-c1", "status": "in_progress"},
        }),
        _sse_frame("response.completed", {
            "type": "response.completed",
            "sequence_number": 2,
            "response": {
                "id": "resp-c1",
                "conversation_id": "conv-c1",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "role": "assistant",
                    "phase": "final_answer",
                    "content": [{"type": "output_text", "text": final_text}],
                }],
            },
        }),
    ])


def _seed_review_deps(tmp_path, handler) -> None:
    client = EvalAdvisorClient(
        config=EvalAdvisorConfig(
            workspace_host="https://workspace.invalid",
            agent_id="advisor-agent-1",
            warehouse_id="wh-1",
            definition_hash="a" * 64,
            manifest_hash="b" * 64,
        ),
        transport=HttpxAdvisorTransport(contain_diagnostics=contained, transport=httpx.MockTransport(handler)),
    )
    rstore = SqliteReviewTurnReservationStore(tmp_path / "contain.sqlite3")
    summary = {
        "run_id": RUN_ID,
        "eval_identity": "group",
        "eval_principal": "base-group",
        "status": "succeeded",
        "questions_passed": 0,
        "questions_evaluable": 1,
        "questions_total": 2,
        "repeats": 1,
        "questions": [{"question_id": "q1"}, {"question_id": "q2"}],
        "headline": {"right": 0, "evaluable": 1, "total": 2, "value": 0.0, "not_evaluable": 1},
        "publication": {"publication_id": PUB_ID, "source": "published", "policy_version": "2026-12-14.1"},
    }
    recs = {
        "run_id": RUN_ID,
        "status": "succeeded",
        "ready": True,
        "groups": [],
        "publication": {"publication_id": PUB_ID, "source": "published", "policy_version": "2026-12-14.1"},
        "review": {
            "state": "needs_review",
            "holdout_present": False,
            "question_count": 2,
            "incomplete_count": 0,
            "clean_confirmed": False,
            "items": [
                {
                    "question_id": "q1",
                    "question_label": "What were net sales?",
                    "bucket": "investigate",
                    "primary_reason": "expected_source_not_cited",
                    "reasons": [{"code": "compare_sources", "direction": "investigate", "asker_ref": "base"}],
                    "no_proposal_reason": "missing_expected_citation",
                },
                {
                    "question_id": "q2",
                    "question_label": "Which regions grew?",
                    "bucket": "improve_benchmark",
                    "primary_reason": "no_ground_truth",
                    "reasons": [{"code": "add_expectation", "direction": "improve_benchmark", "asker_ref": "base"}],
                    "no_proposal_reason": "missing_ground_truth",
                },
            ],
            "counts": {"investigate": 1, "improve_benchmark": 1, "incomplete": 0},
        },
    }
    review.configure_review_deps(
        review.ReviewRuntimeDeps(
            client=client,
            reservation_store=rstore,
            read_run_summary=lambda _rid: summary,
            read_recommendations_with_review=lambda _rid: recs,
        )
    )


def _install_debug_capture() -> tuple[_AllLogCapture, list[tuple[logging.Logger, int]]]:
    handler = _AllLogCapture()
    saved: list[tuple[logging.Logger, int]] = []
    for name in (
        "",
        "httpx",
        "httpcore",
        "urllib3",
        "backend",
        "backend.services.genie_one_eval_chat",
        "genie_one_eval",
    ):
        lg = logging.getLogger(name)
        saved.append((lg, lg.level))
        lg.setLevel(logging.DEBUG)
        lg.addHandler(handler)
    return handler, saved


def _restore_debug_capture(handler: _AllLogCapture, saved: list[tuple[logging.Logger, int]]) -> None:
    for lg, lvl in saved:
        lg.removeHandler(handler)
        lg.setLevel(lvl)


def test_positive_control_debug_capture_detects_emitted_canary() -> None:
    """Positive control: verify our DEBUG capture would catch a canary if anything logged it."""
    handler, saved = _install_debug_capture()
    try:
        logging.getLogger("backend.services.genie_one_eval_chat").debug("positive-control %s", OBO_CANARY)
    finally:
        _restore_debug_capture(handler, saved)
    joined = "\n".join(handler.lines)
    assert OBO_CANARY in joined


@pytest.mark.asyncio
async def test_send_stream_and_stop_hide_native_http_diagnostics_even_without_job_filters(tmp_path, monkeypatch):
    from genie_one_eval import diagnostics

    _block_network(monkeypatch)
    # The engine's job-level filters may already be installed in a combined test run.
    monkeypatch.setattr(logging, "_logRecordFactory", logging.LogRecord)
    for logger in diagnostics._tree_loggers():
        monkeypatch.setattr(logger, "filters", [f for f in logger.filters if f is not diagnostics.FILTER])

    class Interrupted(httpx.SyncByteStream):
        def __iter__(self):
            yield _completed_sse("unused").split(b"\n\n", 1)[0] + b"\n\n"
            logging.getLogger("httpcore.http11").debug("stream %s", FORBIDDEN_CANARY)
            raise httpx.ReadError(UPSTREAM_CANARY)

    calls = []

    def upstream(request):
        stopping = request.url.path.endswith("/cancel")
        calls.append(stopping)
        return httpx.Response(
            503 if stopping else 200, headers={"content-type": "text/event-stream"},
            extensions={"reason_phrase": UPSTREAM_CANARY.encode()}, stream=Interrupted(),
        )

    _seed_review_deps(tmp_path, upstream)
    handler, saved = _install_debug_capture()
    try:
        logger = logging.getLogger("httpx")
        logger.info("outside before")
        session, action, packet, rec = await review.prepare_review_turn(
            caller="reader", user_token=OBO_CANARY, run_id=RUN_ID, turn_id="one", message="why",
            session_id=None, focus_question_id=None, focus_recommendation_id=None, asker="base",
        )
        events = [ev async for ev in review.stream_review_turn(
            session=session, action=action, packet=packet, rec=rec, turn_id="one", user_message="why",
            user_token=OBO_CANARY,
        )]
        assert events[-1]["data"]["status"] == "uncertain"
        stopped = await review.cancel_review_turn(
            caller="reader", user_token=OBO_CANARY, session_id=session.session_id, turn_id="one",
        )
        assert stopped["confirmed"] is False and calls == [False, True]
        # Exercise the adapter itself as well, outside any ASGI or worker scope.
        direct = review.get_review_deps().client.cancel_turn(
            caller_obo_token=OBO_CANARY, conversation_id="conv-c1", response_id="resp-c1",
        )
        assert not direct.confirmed and calls == [False, True, True]
        logger.info("outside after")
    finally:
        _restore_debug_capture(handler, saved)
        review.configure_review_deps(review.ReviewRuntimeDeps())
    logs = "\n".join(handler.lines)
    assert "outside before" in logs and "outside after" in logs
    for value in (UPSTREAM_CANARY, FORBIDDEN_CANARY, "conv-c1", "resp-c1", "advisor-agent-1"):
        assert value not in logs


@pytest.mark.asyncio
async def test_eval_advisor_network_blocked_debug_containment_across_all_paths(
    tmp_path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Every Advisor turn/error/forbidden/cancel path keeps OBO tokens and upstream text contained."""
    _block_network(monkeypatch)
    review_session.store.cache.clear()

    mode = {"case": "valid"}

    def _handler(request: httpx.Request) -> httpx.Response:
        # Confirm caller OBO token is actually sent to upstream, never SP token
        assert request.headers.get("authorization") == f"Bearer {OBO_CANARY}"
        if "/cancel" in str(request.url):
            return httpx.Response(500, json={"error": UPSTREAM_CANARY})
        c = mode["case"]
        if c == "valid":
            payload = json.dumps({
                "intent": "explain_no_fixes",
                "publication_id": PUB_ID,
                "evidence_refs": [f"ev:run:{RUN_ID}", "ev:review:q1", "ev:review:q2"],
                "guide_refs": [],
            })
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=_completed_sse(payload))
        if c == "contradictory_prose":
            prose = (
                f"1 of 1 checked answers was correct. There are 3 suggested fixes. "
                f"{UPSTREAM_CANARY} {FORBIDDEN_CANARY}"
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=_completed_sse(prose))
        if c == "http_500":
            return httpx.Response(500, text=f"Internal error: {UPSTREAM_CANARY}")
        if c == "http_403":
            return httpx.Response(403, text=f"Denied: {UPSTREAM_CANARY}")
        if c == "timeout":
            raise httpx.ReadTimeout(UPSTREAM_CANARY)
        if c == "forbidden_sse":
            bad = b"".join([
                _sse_frame("response.created", {
                    "type": "response.created",
                    "sequence_number": 1,
                    "response": {"id": "resp-bad", "conversation_id": "conv-bad", "status": "in_progress"},
                }),
                _sse_frame("response.function_call_arguments.delta", {
                    "type": "response.function_call_arguments.delta",
                    "sequence_number": 2,
                    "delta": FORBIDDEN_CANARY,
                }),
            ])
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=bad)
        raise AssertionError(f"unexpected case {c}")

    _seed_review_deps(tmp_path, _handler)
    handler, saved = _install_debug_capture()
    all_sse: list[dict[str, Any]] = []
    reservations = []
    try:
        cases = ["valid", "contradictory_prose", "http_500", "http_403", "forbidden_sse", "timeout"]
        for idx, case in enumerate(cases):
            mode["case"] = case
            # Unresolved sends must not release a viewer's reservation for this run.
            owner = f"viewer-{idx}@example.invalid"
            session, action, packet, rec = await review.prepare_review_turn(
                caller=owner,
                user_token=OBO_CANARY,
                run_id=RUN_ID,
                turn_id=f"turn-{idx}-{case}",
                message="Why are there no suggested fixes?",
                session_id=None,
                focus_question_id=None,
                focus_recommendation_id=None,
                asker="base",
            )
            events: list[dict[str, Any]] = []
            async for ev in review.stream_review_turn(
                session=session,
                action=action,
                packet=packet,
                rec=rec,
                turn_id=f"turn-{idx}-{case}",
                user_message="Why are there no suggested fixes?",
                user_token=OBO_CANARY,
            ):
                events.append(ev)
                all_sse.append(ev)
            if case == "valid":
                msg = next(e["data"] for e in events if e.get("event") == "message")
                assert msg["verified"] is True
                assert "0 of 1" in msg["content"]
            elif case == "contradictory_prose":
                msg = next(e["data"] for e in events if e.get("event") == "message")
                assert msg["verified"] is False
                assert "1 of 1" not in msg["content"]
                assert "3 suggested fixes" not in msg["content"]
            else:
                assert any(e.get("event") == "error" for e in events)
                expected = "failed" if case == "http_403" else "uncertain"
                assert events[-1]["data"]["status"] == expected
                reservation = rec["_store"].get_reservation(owner=owner, run_id=RUN_ID, turn_id=rec["turn_id"])
                assert reservation["status"] == expected
                reservations.append(reservation)

        # Also exercise cancel path returning HTTP 500 with UPSTREAM_CANARY
        cancel_res = review.get_review_deps().client.cancel_turn(  # type: ignore[union-attr]
            caller_obo_token=OBO_CANARY,
            conversation_id="conv-c1",
            response_id="resp-c1",
        )
        assert cancel_res.confirmed is False
        assert cancel_res.status == "cancel_unconfirmed"
    finally:
        _restore_debug_capture(handler, saved)
        review.configure_review_deps(review.ReviewRuntimeDeps())
        review_session.store.cache.clear()

    captured = capsys.readouterr()
    combined = "\n".join([
        *handler.lines,
        captured.out,
        captured.err,
        json.dumps(all_sse),
        json.dumps(reservations),
    ])
    for canary in (OBO_CANARY, UPSTREAM_CANARY, FORBIDDEN_CANARY):
        assert canary not in combined, f"Containment leak detected for {canary}"
