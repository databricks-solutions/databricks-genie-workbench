"""An uncertain turn blocks new paid turns only while its session can still resolve it.

Found on dev: a turn ended uncertain, its session then expired after the idle cutoff, and every later
turn on that run was refused as busy while Stop and Check status answered 404. The uncertain record stays as it is;
once its session has expired it no longer blocks a new turn. Reserved and running turns still block.
"""

from __future__ import annotations

import time

from backend.services.genie_one_eval_chat.review_session import (
    SqliteReviewTurnReservationStore,
)

OWNER, RUN = "viewer@example.com", "00000000-0000-4000-8000-000000000001"


async def _reserve(store, turn_id):
    return await store.reserve_turn(owner=OWNER, run_id=RUN, turn_id=turn_id, session_id=None, payload_hash=turn_id,
                                    user_message="Why?", publication_id="p", asker="base")


async def test_an_expired_sessions_uncertain_turn_no_longer_blocks(tmp_path, monkeypatch):
    store = SqliteReviewTurnReservationStore(tmp_path / "r.db", ttl_seconds=60)
    action, _, _ = await _reserve(store, "t1")
    assert action == "start"
    assert await store.mark_uncertain(owner=OWNER, run_id=RUN, turn_id="t1", reason="stream_unconfirmed")
    assert (await _reserve(store, "t2"))[0] == "busy"  # its session can still resolve it
    later = time.time() + 120
    monkeypatch.setattr(time, "time", lambda: later)
    action, rec, _ = await _reserve(store, "t2")
    assert action == "start" and rec["turn_id"] == "t2"


async def test_an_expired_sessions_running_turn_still_blocks(tmp_path, monkeypatch):
    store = SqliteReviewTurnReservationStore(tmp_path / "r.db", ttl_seconds=60)
    assert (await _reserve(store, "t1"))[0] == "start"
    later = time.time() + 120
    monkeypatch.setattr(time, "time", lambda: later)
    assert (await _reserve(store, "t2"))[0] == "busy"
