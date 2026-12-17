"""Record one real, gated Review turn for frontend/review-wire.test.tsx. No live services."""

import json
from uuid import uuid4

import httpx
import journey_rig as journey
from fastapi.testclient import TestClient

from backend.models import ReviewChatTurnRequest
from backend.services.genie_one_eval_chat import review_session
from backend.tests._g1e_fakes import ADMIN, RUN_A
from backend.tests.test_eval_advisor_containment import _completed_sse
from backend.tests.test_review_runtime import (
    OWNER,
    PREFIX,
    _publish_attempt,
    _ReviewPool,
    _runtime_app,
)


def _wire(response: httpx.Response):
    # Preserve the actual SSE framing and GET JSON, not a parsed/reformatted approximation.
    assert response.status_code == 200
    assert b"PRIVATE_ANSWER" not in response.content
    return {
        "path": response.request.url.path,
        "status": response.status_code,
        "headers": {"content-type": response.headers["content-type"]},
        "body": response.content.decode("utf-8"),
    }


def test_review_wire(g1e, monkeypatch, tmp_path):
    from backend.services.genie_one_eval_chat.review_runtime import build_review_runtime

    sends = []

    def upstream(request):
        assert request.headers["Authorization"] == "Bearer synthetic-owner"
        sends.append(request.content)
        candidate = {"intent": "ask_clarification", "evidence_refs": ["ev:question:q1"], "next": "answer"}
        payload = _completed_sse(json.dumps(candidate))
        if len(sends) == 2:
            # Connection closes just after the server has accepted the request.
            payload = payload.split(b"\n\n", 1)[0] + b"\n\n"
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=payload)

    rig = _runtime_app(tmp_path, monkeypatch, upstream)
    publication = _publish_attempt(g1e.warehouse)
    turn = ReviewChatTurnRequest(
        run_id=RUN_A, publication_id=publication, turn_id=str(uuid4()), message="Why did this fail?",
        focus_question_id="q1", focus_repeat_num=1,
    )
    with TestClient(rig.app) as client:
        headers = OWNER
        run_path = f"/api/genie-one-eval/runs/{RUN_A}"
        run_detail = client.get(run_path, headers=headers).json()
        question_detail = client.get(f"{run_path}/questions/q1", headers=headers).json()
        stream = client.post(f"{PREFIX}/review/turn", headers=headers, json=turn.model_dump())
        assert stream.status_code == 200
        # Recover from another store instance, with neither the stream nor a cached session as proof.
        worker = review_session.SqliteReviewTurnReservationStore(rig.db)
        rig.app.state.advisor_runtime = build_review_runtime(**(rig.args | {"pool": _ReviewPool(worker)}))
        saved = worker.get_reservation(owner=ADMIN["X-Forwarded-Email"], run_id=RUN_A, turn_id=turn.turn_id)
        assert saved and saved["status"] == "completed" and saved["reply"]["verified"] is True
        path = f"{PREFIX}/review/sessions/{saved['session_id']}"
        restored = client.get(path, headers=headers)
        assert restored.json()["messages"][-1] == saved["reply"]
        assert len(sends) == 1
        pending = turn.model_copy(update={"turn_id": str(uuid4())})
        interrupted = client.post(f"{PREFIX}/review/turn", headers=headers, json=pending.model_dump())
        uncertain = worker.get_reservation(owner=ADMIN["X-Forwarded-Email"], run_id=RUN_A, turn_id=pending.turn_id)
        assert uncertain and uncertain["status"] == "uncertain" and uncertain["reply"] is None
        assert "event: message" not in interrupted.text and "uncertain" in interrupted.text
        status = client.get(f"{PREFIX}/review/sessions/{uncertain['session_id']}", headers=headers)
        assert status.json()["messages"] == []
        assert status.json()["active_turn_id"] == pending.turn_id
        assert client.post(f"{PREFIX}/review/turn", headers=headers, json=pending.model_dump()).status_code == 409
        # The attempt no longer proves its recorded asking group, even for the original owner.
        g1e.warehouse.db.execute("UPDATE observations SET run_as='other'")
        g1e.warehouse.db.commit()
        withheld = client.get(path, headers=headers)
        assert withheld.json()["messages"] == []

    assert len(sends) == 2 and all(b"PRIVATE_ANSWER" not in body for body in sends)
    assert run_detail["publication"]["publication_id"] == question_detail["publication"]["publication_id"] == publication
    assert question_detail["persona"] == "default"
    attempt, = question_detail["repeats"]
    assert attempt["observed"] is True and attempt["run_as"] is None
    journey.record(g1e, "review-wire", {
        "run_detail": run_detail, "question_detail": question_detail,
        "request": json.loads(stream.request.content), "stream": _wire(stream),
        "restored": _wire(restored), "withheld": _wire(withheld),
        "interrupted": {"request": json.loads(interrupted.request.content), "stream": _wire(interrupted),
                        "restored": _wire(status)},
    })
