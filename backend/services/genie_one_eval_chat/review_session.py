"""Task 6A.3 / Section 7: Genuine cross-worker durable Eval Advisor review sessions & turn reservations.

Strictly isolated from Create Agent (``create``) and Write-in-Chat (``g1e_chat``) sessions.

Durability & security guarantees (Section 7):
- Atomic reservation of ``(owner, run_id, turn_id)`` BEFORE any upstream Advisor call — including on
  first send before the browser has received a ``session_id``!
- Cross-worker serialization: a locked reservation check also covers unresolved turns
  (``uncertain | cancel_unconfirmed``) outside the active-turn partial unique index.
- Payload-hash conflict detection: reusing ``turn_id`` with changed message, focus, or asker returns
  ``"conflict"`` (HTTP 409), NEVER silent replay.
- Fail-closed when durable persistence is unavailable or raises: raises ``ReservationStoreUnavailable``
  (HTTP 503) BEFORE any paid upstream call. NEVER pretends an in-memory dict is durable!
- Compare-and-set state transitions handle cancel-vs-completion races, client disconnects (``uncertain``),
  lost acknowledgments (safe replay of committed reply after reauthorization), and zero automatic replay
  of failed/cancelled/uncertain paid turns.
- Reauthorizes ALL previously shown evidence handles and checks publication freshness before session
  reuse, GET readback, AND completed-turn replay.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Protocol, runtime_checkable

from backend.services.agent_runtime import RuntimeSession, SessionStore, default_pool
from backend.services.agent_runtime.session import SESSION_TTL_SECONDS

# Only these outcomes release the viewer/run slot. Unknown state must never authorize another send.
RESOLVED_TURN_STATUSES = ("completed", "cancelled", "failed", "already_finished")
MAX_HISTORY_TURNS = 12

RESERVATIONS_TABLE = "genie.g1e_review_turn_reservations"
SESSIONS_TABLE = "genie.g1e_review_sessions"

# / gated Lakebase DDL: exported for approved provisioning only; NEVER auto-executed on import.
POSTGRES_RESERVATION_DDL: tuple[str, ...] = (
    f"""
    CREATE TABLE IF NOT EXISTS {SESSIONS_TABLE} (
        session_id               TEXT PRIMARY KEY,
        owner                    TEXT NOT NULL,
        run_id                   TEXT NOT NULL,
        scope_id                 TEXT,
        publication_id           TEXT,
        asker                    TEXT NOT NULL DEFAULT 'base',
        upstream_conversation_id TEXT,
        evidence_refs_json       JSONB NOT NULL DEFAULT '[]'::jsonb,
        messages_json            JSONB NOT NULL DEFAULT '[]'::jsonb,
        created_at               DOUBLE PRECISION NOT NULL,
        last_active              DOUBLE PRECISION NOT NULL
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {RESERVATIONS_TABLE} (
        owner                 TEXT NOT NULL,
        run_id                TEXT NOT NULL,
        turn_id               TEXT NOT NULL,
        session_id            TEXT NOT NULL,
        payload_hash          TEXT NOT NULL,
        status                TEXT NOT NULL,
        user_message          TEXT NOT NULL,
        conversation_id       TEXT,
        response_id           TEXT,
        publication_id        TEXT,
        reply_json            JSONB,
        evidence_handles_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        failure_reason        TEXT,
        created_at            DOUBLE PRECISION NOT NULL,
        updated_at            DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (owner, run_id, turn_id)
    )
    """,
    f"""
    CREATE UNIQUE INDEX IF NOT EXISTS idx_g1e_review_active_turn
    ON {RESERVATIONS_TABLE} (owner, run_id)
    WHERE status IN ('reserved', 'running', 'cancelling')
    """,
)


class ReservationStoreUnavailable(RuntimeError):
    """Raised when durable turn reservation persistence is missing, unprovisioned, or fails."""


def turn_payload_hash(
    *,
    message: str,
    focus_question_id: str | None,
    focus_recommendation_id: str | None,
    asker: str,
    publication_id: str | None = None,
    benchmark_id: str | None = None,
    benchmark_version: int | None = None,
    focus_repeat_num: int | None = None,
    focus_turn_num: int | None = None,
    focus_retest_run_id: str | None = None,
) -> str:
    """Canonical SHA-256 digest of a turn's semantic request payload for 409 conflict detection."""
    canonical = json.dumps(
        {
            "message": message,
            "focus_question_id": focus_question_id,
            "focus_recommendation_id": focus_recommendation_id,
            "asker": asker,
            "publication_id": publication_id,
            "benchmark_id": benchmark_id,
            "benchmark_version": benchmark_version,
            "focus_repeat_num": focus_repeat_num,
            "focus_turn_num": focus_turn_num,
            "focus_retest_run_id": focus_retest_run_id,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass
class ReviewSession(RuntimeSession):
    KIND: ClassVar[str] = "g1e_review"

    run_id: str = ""
    scope_id: str | None = None
    publication_id: str | None = None
    asker: str = "base"
    upstream_conversation_id: str | None = None
    evidence_refs_used: list[str] = field(default_factory=list)
    turns: dict[str, dict[str, Any]] = field(default_factory=dict)
    messages: list[dict[str, Any]] = field(default_factory=list)

    def active_turn_id(self) -> str | None:
        for tid, rec in self.turns.items():
            if rec.get("status") not in RESOLVED_TURN_STATUSES:
                return tid
        return None

    def record_evidence_handles(self, handles: list[str]) -> None:
        seen = set(self.evidence_refs_used)
        for h in handles:
            if h not in seen:
                self.evidence_refs_used.append(h)
                seen.add(h)

    def state(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "scope_id": self.scope_id,
            "publication_id": self.publication_id,
            "asker": self.asker,
            "upstream_conversation_id": self.upstream_conversation_id,
            "evidence_refs_used": list(self.evidence_refs_used),
            "turns": {k: dict(v) for k, v in self.turns.items()},
            "messages": [dict(m) for m in self.messages],
        }

    @classmethod
    def from_state(cls, base: dict, row: Any, state: dict) -> ReviewSession:
        return cls(
            **base,
            run_id=str(state.get("run_id") or ""),
            scope_id=state.get("scope_id"),
            publication_id=state.get("publication_id"),
            asker=str(state.get("asker") or "base"),
            upstream_conversation_id=state.get("upstream_conversation_id"),
            evidence_refs_used=list(state.get("evidence_refs_used") or []),
            turns={str(k): dict(v) for k, v in (state.get("turns") or {}).items() if isinstance(v, dict)},
            messages=[dict(m) for m in (state.get("messages") or []) if isinstance(m, dict)],
        )


def check_session_reauthorization(
    *,
    session_publication_id: str | None,
    evidence_refs_used: list[str],
    current_publication_id: str | None,
    currently_authorized_handles: set[str],
) -> tuple[bool, str | None]:
    """Reauthorize ALL previously shown evidence before reusing a session or replaying a committed reply."""
    if session_publication_id and current_publication_id and session_publication_id != current_publication_id:
        return False, "publication_changed"
    if session_publication_id and current_publication_id is None:
        return False, "publication_unavailable"
    revoked = [h for h in evidence_refs_used if h not in currently_authorized_handles]
    if revoked:
        return False, "prior_evidence_unauthorized"
    return True, None


@runtime_checkable
class ReviewTurnReservationStore(Protocol):
    """Durable, atomic, cross-worker turn reservation & review session persistence boundary."""

    async def reserve_turn(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        session_id: str | None,
        payload_hash: str,
        user_message: str,
        publication_id: str | None,
        asker: str,
    ) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        """Atomically reserve ``(owner, run_id, turn_id)``.

        Returns ``(action, reservation_record, session_record)`` where ``action`` is:
        - ``"start"``: newly reserved (``status="reserved"``) — safe to call upstream.
        - ``"replay"``: already ``completed`` with matching ``payload_hash`` — replay without calling upstream.
        - ``"in_flight"``: already active with matching ``payload_hash`` (HTTP 409).
        - ``"conflict"``: same ``turn_id`` exists with different ``payload_hash`` (HTTP 409).
        - ``"busy"``: another active ``turn_id`` exists for ``(owner, run_id)`` (HTTP 409).
        - ``"finished_no_replay"``: resolved without a replayable answer (HTTP 409; never auto-replay).
        - ``"session_not_found"``: explicit ``session_id`` missing, expired, or not owned by ``owner`` (HTTP 404).
        - ``"session_run_mismatch"``: explicit ``session_id`` belongs to a different ``run_id`` (HTTP 409).
        """
        ...

    async def mark_running(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        conversation_id: str,
        response_id: str,
    ) -> bool: ...

    async def mark_completed(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        user_message: str,
        reply_message: dict[str, Any],
        evidence_handles: list[str],
    ) -> bool: ...

    async def mark_failed(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool: ...

    async def mark_uncertain(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool: ...

    async def begin_cancel(
        self,
        *,
        owner: str,
        session_id: str,
        turn_id: str,
    ) -> tuple[str, dict[str, Any] | None]: ...

    async def finalize_cancel(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        confirmed: bool,
        status: str,
    ) -> bool: ...

    async def get_session(self, *, owner: str, session_id: str) -> dict[str, Any] | None: ...


def _row_to_reservation(row: Mapping[str, Any]) -> dict[str, Any]:
    raw_reply = row["reply_json"]
    raw_handles = row["evidence_handles_json"]
    reply = json.loads(raw_reply) if isinstance(raw_reply, str) and raw_reply else (raw_reply if isinstance(raw_reply, dict) else None)
    handles = (
        json.loads(raw_handles)
        if isinstance(raw_handles, str) and raw_handles
        else (list(raw_handles) if isinstance(raw_handles, list) else [])
    )
    return {
        "owner": row["owner"],
        "run_id": row["run_id"],
        "turn_id": row["turn_id"],
        "session_id": row["session_id"],
        "payload_hash": row["payload_hash"],
        "status": row["status"],
        "user_message": row["user_message"],
        "conversation_id": row["conversation_id"],
        "response_id": row["response_id"],
        "publication_id": row["publication_id"],
        "reply": reply,
        "evidence_handles": handles,
        "failure_reason": row["failure_reason"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _row_to_session(row: Mapping[str, Any], *, active_turn_id: str | None = None) -> dict[str, Any]:
    raw_refs = row["evidence_refs_json"]
    raw_msgs = row["messages_json"]
    refs = json.loads(raw_refs) if isinstance(raw_refs, str) and raw_refs else (list(raw_refs) if isinstance(raw_refs, list) else [])
    msgs = json.loads(raw_msgs) if isinstance(raw_msgs, str) and raw_msgs else (list(raw_msgs) if isinstance(raw_msgs, list) else [])
    return {
        "session_id": row["session_id"],
        "owner": row["owner"],
        "run_id": row["run_id"],
        "scope_id": row["scope_id"],
        "publication_id": row["publication_id"],
        "asker": row["asker"],
        "upstream_conversation_id": row["upstream_conversation_id"],
        "evidence_refs_used": refs,
        "messages": msgs,
        "created_at": row["created_at"],
        "last_active": row["last_active"],
        "active_turn_id": active_turn_id,
    }


def _with_turns(row: Mapping[str, Any], records: list) -> dict[str, Any]:
    """Join the existing owner/session reservations for proof, never a different session's active turn."""
    turns = {rec["turn_id"]: _row_to_reservation(rec) for rec in records}
    active = next((tid for tid, rec in turns.items() if rec["status"] not in RESOLVED_TURN_STATUSES), None)
    return {**_row_to_session(row, active_turn_id=active), "turns": turns}


class SqliteReviewTurnReservationStore:
    """ACID cross-worker durable reservation store backed by SQLite (WAL + BEGIN IMMEDIATE).

    Uses the exact same ``PRIMARY KEY (owner, run_id, turn_id)`` and partial unique index
    ``WHERE status IN ('reserved', 'running', 'cancelling')`` as ``PostgresReviewTurnReservationStore``.
    """

    def __init__(self, db_path: Path | str, *, ttl_seconds: float = SESSION_TTL_SECONDS) -> None:
        self.db_path = str(db_path)
        self.ttl_seconds = ttl_seconds
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        try:
            conn = sqlite3.connect(self.db_path, timeout=10.0, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout = 10000")
            return conn
        except sqlite3.Error as exc:
            raise ReservationStoreUnavailable(f"Durable reservation store unavailable: {exc}") from exc

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS g1e_review_sessions (
                    session_id               TEXT PRIMARY KEY,
                    owner                    TEXT NOT NULL,
                    run_id                   TEXT NOT NULL,
                    scope_id                 TEXT,
                    publication_id           TEXT,
                    asker                    TEXT NOT NULL DEFAULT 'base',
                    upstream_conversation_id TEXT,
                    evidence_refs_json       TEXT NOT NULL DEFAULT '[]',
                    messages_json            TEXT NOT NULL DEFAULT '[]',
                    created_at               REAL NOT NULL,
                    last_active              REAL NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS g1e_review_turn_reservations (
                    owner                 TEXT NOT NULL,
                    run_id                TEXT NOT NULL,
                    turn_id               TEXT NOT NULL,
                    session_id            TEXT NOT NULL,
                    payload_hash          TEXT NOT NULL,
                    status                TEXT NOT NULL,
                    user_message          TEXT NOT NULL,
                    conversation_id       TEXT,
                    response_id           TEXT,
                    publication_id        TEXT,
                    reply_json            TEXT,
                    evidence_handles_json TEXT NOT NULL DEFAULT '[]',
                    failure_reason        TEXT,
                    created_at            REAL NOT NULL,
                    updated_at            REAL NOT NULL,
                    PRIMARY KEY (owner, run_id, turn_id)
                )
            """)
            conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_g1e_review_active_turn
                ON g1e_review_turn_reservations (owner, run_id)
                WHERE status IN ('reserved', 'running', 'cancelling')
            """)
            conn.execute("COMMIT")
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to initialize reservation store: {exc}") from exc
        finally:
            conn.close()

    def _indexed_turn_id_sync(self, conn: sqlite3.Connection, owner: str, run_id: str) -> str | None:
        row = conn.execute(
            """
            SELECT turn_id FROM g1e_review_turn_reservations
            WHERE owner = ? AND run_id = ? AND status IN ('reserved', 'running', 'cancelling')
            LIMIT 1
            """,
            (owner, run_id),
        ).fetchone()
        return str(row["turn_id"]) if row is not None else None

    def get_reservation(self, *, owner: str, run_id: str, turn_id: str) -> dict[str, Any] | None:
        """Synchronous helper for diagnostics/tests to inspect committed reservation state."""
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT * FROM g1e_review_turn_reservations
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                """,
                (owner, run_id, turn_id),
            ).fetchone()
            return _row_to_reservation(row) if row is not None else None
        except sqlite3.Error as exc:
            raise ReservationStoreUnavailable(f"Reservation read failed: {exc}") from exc
        finally:
            conn.close()

    def mark_running_sync(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        conversation_id: str,
        response_id: str,
    ) -> bool:
        """Bind once, even if Stop or a disconnect arrived first. Never reopen a stopped stream."""
        # Receipt and interruption writers can take the lock in either order. Compare
        # their pre-lock timestamps against the committed row in the UPDATE itself.
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE g1e_review_turn_reservations
                SET status = CASE WHEN status = 'reserved' THEN 'running' ELSE status END,
                    conversation_id = ?,
                    response_id = ?,
                    updated_at = MAX(updated_at, ?)
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                  AND status IN ('reserved', 'cancelling', 'uncertain', 'cancel_unconfirmed')
                  AND conversation_id IS NULL AND response_id IS NULL
                """,
                (conversation_id, response_id, now, owner, run_id, turn_id),
            )
            updated = cur.rowcount == 1
            if updated:
                row = conn.execute(
                    "SELECT session_id FROM g1e_review_turn_reservations WHERE owner = ? AND run_id = ? AND turn_id = ?",
                    (owner, run_id, turn_id),
                ).fetchone()
                if row is not None:
                    conn.execute(
                        "UPDATE g1e_review_sessions SET upstream_conversation_id = ?, "
                        "last_active = MAX(last_active, ?) WHERE session_id = ?",
                        (conversation_id, now, row["session_id"]),
                    )
            conn.execute("COMMIT")
            return updated
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to mark turn running: {exc}") from exc
        finally:
            conn.close()

    async def reserve_turn(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        session_id: str | None,
        payload_hash: str,
        user_message: str,
        publication_id: str | None,
        asker: str,
    ) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")

            # 1. Always check existing (owner, run_id, turn_id) FIRST — protects first-send races even when session_id is None!
            existing_row = conn.execute(
                """
                SELECT * FROM g1e_review_turn_reservations
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                """,
                (owner, run_id, turn_id),
            ).fetchone()
            if existing_row is not None:
                rec = _row_to_reservation(existing_row)
                sess_row = conn.execute(
                    "SELECT * FROM g1e_review_sessions WHERE session_id = ?",
                    (rec["session_id"],),
                ).fetchone()
                sess_dict = _row_to_session(sess_row) if sess_row is not None else None
                conn.execute("COMMIT")
                if rec["payload_hash"] != payload_hash:
                    return "conflict", rec, sess_dict
                if rec["status"] == "completed" and isinstance(rec["reply"], dict):
                    return "replay", rec, sess_dict
                if rec["status"] not in RESOLVED_TURN_STATUSES:
                    return "in_flight", rec, sess_dict
                return "finished_no_replay", rec, sess_dict

            # 2. Validate explicit session_id if supplied (ownership, expiry, run_id)
            if session_id:
                s_row = conn.execute(
                    "SELECT * FROM g1e_review_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                    conn.execute("COMMIT")
                    return "session_not_found", {}, None
                if s_row["run_id"] != run_id:
                    conn.execute("COMMIT")
                    return "session_run_mismatch", {}, _row_to_session(s_row)
                target_sid = session_id
                sess_dict = _row_to_session(s_row)
            else:
                target_sid = secrets.token_hex(16)
                sess_dict = None

            # 3. Check single active turn per (owner, run_id) across workers
            # An unconfirmed turn blocks only while its session can still resolve it (found on dev, 2026-12-16:
            # after the idle cutoff, Stop and status answer 404, so nothing could ever clear it).
            active_row = conn.execute(
                """
                SELECT r.* FROM g1e_review_turn_reservations r
                LEFT JOIN g1e_review_sessions s ON s.session_id = r.session_id
                WHERE r.owner = ? AND r.run_id = ? AND r.status NOT IN (?, ?, ?, ?)
                  AND NOT (r.status IN ('uncertain', 'cancel_unconfirmed')
                           AND (s.session_id IS NULL OR s.last_active < ?))
                LIMIT 1
                """,
                (owner, run_id, *RESOLVED_TURN_STATUSES, now - self.ttl_seconds),
            ).fetchone()
            if active_row is not None:
                conn.execute("COMMIT")
                return "busy", _row_to_reservation(active_row), sess_dict

            # 4. Create session row if first send, else bump last_active
            if sess_dict is None:
                conn.execute(
                    """
                    INSERT INTO g1e_review_sessions (
                        session_id, owner, run_id, scope_id, publication_id, asker,
                        upstream_conversation_id, evidence_refs_json, messages_json,
                        created_at, last_active
                    ) VALUES (?, ?, ?, NULL, ?, ?, NULL, '[]', '[]', ?, ?)
                    """,
                    (target_sid, owner, run_id, publication_id, asker, now, now),
                )
            else:
                conn.execute(
                    "UPDATE g1e_review_sessions SET last_active = ? WHERE session_id = ?",
                    (now, target_sid),
                )

            # 5. Insert durable reservation BEFORE any upstream inference!
            conn.execute(
                """
                INSERT INTO g1e_review_turn_reservations (
                    owner, run_id, turn_id, session_id, payload_hash, status,
                    user_message, conversation_id, response_id, publication_id,
                    reply_json, evidence_handles_json, failure_reason,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'reserved', ?, NULL, NULL, ?, NULL, '[]', NULL, ?, ?)
                """,
                (owner, run_id, turn_id, target_sid, payload_hash, user_message, publication_id, now, now),
            )
            new_row = conn.execute(
                "SELECT * FROM g1e_review_turn_reservations WHERE owner = ? AND run_id = ? AND turn_id = ?",
                (owner, run_id, turn_id),
            ).fetchone()
            final_s_row = conn.execute(
                "SELECT * FROM g1e_review_sessions WHERE session_id = ?",
                (target_sid,),
            ).fetchone()
            conn.execute("COMMIT")
            return "start", _row_to_reservation(new_row), _row_to_session(final_s_row, active_turn_id=turn_id)
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Durable turn reservation failed: {exc}") from exc
        finally:
            conn.close()

    async def mark_running(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        conversation_id: str,
        response_id: str,
    ) -> bool:
        return self.mark_running_sync(
            owner=owner,
            run_id=run_id,
            turn_id=turn_id,
            conversation_id=conversation_id,
            response_id=response_id,
        )

    async def mark_completed(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        user_message: str,
        reply_message: dict[str, Any],
        evidence_handles: list[str],
    ) -> bool:
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE g1e_review_turn_reservations
                SET status = 'completed',
                    reply_json = ?,
                    evidence_handles_json = ?,
                    updated_at = ?
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                  AND status IN ('reserved', 'running')
                """,
                (json.dumps(reply_message), json.dumps(list(evidence_handles)), now, owner, run_id, turn_id),
            )
            if cur.rowcount != 1:
                conn.execute("COMMIT")
                return False

            rec_row = conn.execute(
                "SELECT session_id FROM g1e_review_turn_reservations WHERE owner = ? AND run_id = ? AND turn_id = ?",
                (owner, run_id, turn_id),
            ).fetchone()
            if rec_row is not None:
                s_row = conn.execute(
                    "SELECT evidence_refs_json, messages_json FROM g1e_review_sessions WHERE session_id = ?",
                    (rec_row["session_id"],),
                ).fetchone()
                if s_row is not None:
                    refs: list[str] = json.loads(s_row["evidence_refs_json"] or "[]")
                    seen = set(refs)
                    for h in evidence_handles:
                        if h not in seen:
                            refs.append(h)
                            seen.add(h)
                    msgs: list[dict[str, Any]] = json.loads(s_row["messages_json"] or "[]")
                    if not any(m.get("turn_id") == turn_id and m.get("role") == "user" for m in msgs):
                        msgs.append({
                            "role": "user",
                            "turn_id": turn_id,
                            "content": user_message,
                            "verified": True,
                            "evidence_citations": [],
                            "guide_citations": [],
                            "ui_elements": [],
                        })
                    if not any(m.get("turn_id") == turn_id and m.get("role") == "assistant" for m in msgs):
                        msgs.append(dict(reply_message))
                    conn.execute(
                        """
                        UPDATE g1e_review_sessions
                        SET evidence_refs_json = ?, messages_json = ?, last_active = ?
                        WHERE session_id = ?
                        """,
                        (json.dumps(refs), json.dumps(msgs), now, rec_row["session_id"]),
                    )
            conn.execute("COMMIT")
            return True
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to commit completed turn: {exc}") from exc
        finally:
            conn.close()

    async def mark_failed(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool:
        return self._mark_terminal(owner=owner, run_id=run_id, turn_id=turn_id, status="failed", reason=reason)

    async def mark_uncertain(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool:
        return self._mark_terminal(owner=owner, run_id=run_id, turn_id=turn_id, status="uncertain", reason=reason)

    def _mark_terminal(self, *, owner: str, run_id: str, turn_id: str, status: str, reason: str) -> bool:
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE g1e_review_turn_reservations
                SET status = ?, failure_reason = ?, updated_at = MAX(updated_at, ?)
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                  AND status IN ('reserved', 'running')
                """,
                (status, reason, now, owner, run_id, turn_id),
            )
            conn.execute("COMMIT")
            return cur.rowcount == 1
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to mark turn {status}: {exc}") from exc
        finally:
            conn.close()

    async def begin_cancel(
        self,
        *,
        owner: str,
        session_id: str,
        turn_id: str,
    ) -> tuple[str, dict[str, Any] | None]:
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            s_row = conn.execute(
                "SELECT * FROM g1e_review_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                conn.execute("COMMIT")
                return "not_found", None
            run_id = str(s_row["run_id"])
            t_row = conn.execute(
                """
                SELECT * FROM g1e_review_turn_reservations
                WHERE owner = ? AND run_id = ? AND turn_id = ? AND session_id = ?
                """,
                (owner, run_id, turn_id, session_id),
            ).fetchone()
            if t_row is None:
                conn.execute("COMMIT")
                return "turn_not_found", None
            rec = _row_to_reservation(t_row)
            if rec["status"] in RESOLVED_TURN_STATUSES:
                conn.execute("COMMIT")
                return "already_finished", rec
            # BEGIN IMMEDIATE keeps this test and the transition back to an active status atomic.
            if (
                rec["status"] in ("uncertain", "cancel_unconfirmed")
                and self._indexed_turn_id_sync(conn, owner, run_id) is not None
            ):
                conn.execute("COMMIT")
                return "busy", None
            conn.execute(
                """
                UPDATE g1e_review_turn_reservations
                SET status = 'cancelling', updated_at = MAX(updated_at, ?)
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                  AND status IN ('reserved', 'running', 'cancelling', 'uncertain', 'cancel_unconfirmed')
                """,
                (now, owner, run_id, turn_id),
            )
            updated_row = conn.execute(
                "SELECT * FROM g1e_review_turn_reservations WHERE owner = ? AND run_id = ? AND turn_id = ?",
                (owner, run_id, turn_id),
            ).fetchone()
            out = _row_to_reservation(updated_row)
            conn.execute("COMMIT")
            return "cancelling", out
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to begin turn cancel: {exc}") from exc
        finally:
            conn.close()

    async def finalize_cancel(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        confirmed: bool,
        status: str,
    ) -> bool:
        now = time.time()
        final_status = status if confirmed else "cancel_unconfirmed"
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE g1e_review_turn_reservations
                SET status = ?, updated_at = MAX(updated_at, ?)
                WHERE owner = ? AND run_id = ? AND turn_id = ?
                  AND status = 'cancelling'
                """,
                (final_status, now, owner, run_id, turn_id),
            )
            conn.execute("COMMIT")
            return cur.rowcount == 1
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ReservationStoreUnavailable(f"Failed to finalize cancel: {exc}") from exc
        finally:
            conn.close()

    async def get_session(self, *, owner: str, session_id: str) -> dict[str, Any] | None:
        now = time.time()
        conn = self._connect()
        try:
            s_row = conn.execute(
                "SELECT * FROM g1e_review_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                return None
            rows = conn.execute(
                "SELECT * FROM g1e_review_turn_reservations WHERE owner = ? AND run_id = ? AND session_id = ? LIMIT ?",
                (owner, s_row["run_id"], session_id, MAX_HISTORY_TURNS + 1),
            ).fetchall()
            return _with_turns(s_row, rows)
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise ReservationStoreUnavailable(f"Failed to read review session: {exc}") from exc
        finally:
            conn.close()


class PostgresReviewTurnReservationStore:
    """Production Lakebase PostgreSQL implementation of `ReviewTurnReservationStore`.

    Requires / approved provisioning of `POSTGRES_RESERVATION_DDL`.
    Fails closed (`ReservationStoreUnavailable` -> HTTP 503) whenever the pool is None,
    unreachable, or the tables have not been provisioned.
    """

    def __init__(self, pool_provider=default_pool, *, ttl_seconds: float = SESSION_TTL_SECONDS) -> None:
        self._pool_provider = pool_provider
        self.ttl_seconds = ttl_seconds

    def _require_pool(self):
        p = self._pool_provider() if callable(self._pool_provider) else self._pool_provider
        if p is None:
            raise ReservationStoreUnavailable("Lakebase pool is unavailable for durable turn reservations.")
        return p

    async def reserve_turn(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        session_id: str | None,
        payload_hash: str,
        user_message: str,
        publication_id: str | None,
        asker: str,
    ) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn, conn.transaction():
                # Serialize first sends even when there is no row to lock. Otherwise a concurrent
                # reservation can enter and then leave the partial index before our INSERT.
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", json.dumps([owner, run_id]),
                )
                existing = await conn.fetchrow(
                    f"SELECT * FROM {RESERVATIONS_TABLE} WHERE owner = $1 AND run_id = $2 AND turn_id = $3 FOR UPDATE",
                    owner, run_id, turn_id,
                )
                if existing is not None:
                    rec = _row_to_reservation(existing)
                    s_row = await conn.fetchrow(
                        f"SELECT * FROM {SESSIONS_TABLE} WHERE session_id = $1",
                        rec["session_id"],
                    )
                    sess_dict = _row_to_session(s_row) if s_row is not None else None
                    if rec["payload_hash"] != payload_hash:
                        return "conflict", rec, sess_dict
                    if rec["status"] == "completed" and isinstance(rec["reply"], dict):
                        return "replay", rec, sess_dict
                    if rec["status"] not in RESOLVED_TURN_STATUSES:
                        return "in_flight", rec, sess_dict
                    return "finished_no_replay", rec, sess_dict

                if session_id:
                    s_row = await conn.fetchrow(
                        f"SELECT * FROM {SESSIONS_TABLE} WHERE session_id = $1 FOR UPDATE",
                        session_id,
                    )
                    if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                        return "session_not_found", {}, None
                    if s_row["run_id"] != run_id:
                        return "session_run_mismatch", {}, _row_to_session(s_row)
                    target_sid = session_id
                    sess_dict = _row_to_session(s_row)
                else:
                    target_sid = secrets.token_hex(16)
                    sess_dict = None

                # As the SQLite store: an unconfirmed turn blocks only while its session can still resolve it.
                active = await conn.fetchrow(
                    f"""
                    SELECT r.* FROM {RESERVATIONS_TABLE} r
                    LEFT JOIN {SESSIONS_TABLE} s ON s.session_id = r.session_id
                    WHERE r.owner = $1 AND r.run_id = $2 AND r.status NOT IN ($3, $4, $5, $6)
                      AND NOT (r.status IN ('uncertain', 'cancel_unconfirmed')
                               AND (s.session_id IS NULL OR s.last_active < $7))
                    LIMIT 1
                    """,
                    owner, run_id, *RESOLVED_TURN_STATUSES, now - self.ttl_seconds,
                )
                if active is not None:
                    return "busy", _row_to_reservation(active), sess_dict

                if sess_dict is None:
                    await conn.execute(
                        f"""
                        INSERT INTO {SESSIONS_TABLE} (
                            session_id, owner, run_id, scope_id, publication_id, asker,
                            upstream_conversation_id, evidence_refs_json, messages_json,
                            created_at, last_active
                        ) VALUES ($1, $2, $3, NULL, $4, $5, NULL, '[]'::jsonb, '[]'::jsonb, $6, $7)
                        """,
                        target_sid, owner, run_id, publication_id, asker, now, now,
                    )
                else:
                    await conn.execute(
                        f"UPDATE {SESSIONS_TABLE} SET last_active = $1 WHERE session_id = $2",
                        now, target_sid,
                    )

                inserted = await conn.fetchrow(
                    f"""
                    INSERT INTO {RESERVATIONS_TABLE} (
                        owner, run_id, turn_id, session_id, payload_hash, status,
                        user_message, conversation_id, response_id, publication_id,
                        reply_json, evidence_handles_json, failure_reason,
                        created_at, updated_at
                    ) VALUES ($1, $2, $3, $4, $5, 'reserved', $6, NULL, NULL, $7, NULL, '[]'::jsonb, NULL, $8, $9)
                    ON CONFLICT (owner, run_id, turn_id) DO NOTHING
                    RETURNING *
                    """,
                    owner, run_id, turn_id, target_sid, payload_hash, user_message, publication_id, now, now,
                )
                if inserted is None:
                    existing2 = await conn.fetchrow(
                        f"SELECT * FROM {RESERVATIONS_TABLE} WHERE owner = $1 AND run_id = $2 AND turn_id = $3",
                        owner, run_id, turn_id,
                    )
                    rec2 = _row_to_reservation(existing2)
                    if rec2["payload_hash"] != payload_hash:
                        return "conflict", rec2, sess_dict
                    return "in_flight", rec2, sess_dict

                final_s = await conn.fetchrow(
                    f"SELECT * FROM {SESSIONS_TABLE} WHERE session_id = $1",
                    target_sid,
                )
                return "start", _row_to_reservation(inserted), _row_to_session(final_s, active_turn_id=turn_id)
        except Exception as exc:
            if "idx_g1e_review_active_turn" in str(exc):
                return "busy", {}, None
            raise ReservationStoreUnavailable(f"Postgres durable reservation failed: {exc}") from exc

    async def mark_running(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        conversation_id: str,
        response_id: str,
    ) -> bool:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn, conn.transaction():
                row = await conn.fetchrow(
                    f"""
                    UPDATE {RESERVATIONS_TABLE}
                    SET status = CASE WHEN status = 'reserved' THEN 'running' ELSE status END,
                        conversation_id = $1, response_id = $2, updated_at = GREATEST(updated_at, $3)
                    WHERE owner = $4 AND run_id = $5 AND turn_id = $6
                      AND status IN ('reserved', 'cancelling', 'uncertain', 'cancel_unconfirmed')
                      AND conversation_id IS NULL AND response_id IS NULL
                    RETURNING session_id
                    """,
                    conversation_id, response_id, now, owner, run_id, turn_id,
                )
                if row is None:
                    return False
                await conn.execute(
                    f"UPDATE {SESSIONS_TABLE} SET upstream_conversation_id = $1, "
                    "last_active = GREATEST(last_active, $2) WHERE session_id = $3",
                    conversation_id, now, row["session_id"],
                )
                return True
        except Exception as exc:
            raise ReservationStoreUnavailable(f"Postgres mark_running failed: {exc}") from exc

    async def mark_completed(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        user_message: str,
        reply_message: dict[str, Any],
        evidence_handles: list[str],
    ) -> bool:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn, conn.transaction():
                row = await conn.fetchrow(
                    f"""
                    UPDATE {RESERVATIONS_TABLE}
                    SET status = 'completed', reply_json = $1::jsonb, evidence_handles_json = $2::jsonb, updated_at = $3
                    WHERE owner = $4 AND run_id = $5 AND turn_id = $6 AND status IN ('reserved', 'running')
                    RETURNING session_id
                    """,
                    json.dumps(reply_message), json.dumps(list(evidence_handles)), now, owner, run_id, turn_id,
                )
                if row is None:
                    return False
                s_row = await conn.fetchrow(
                    f"SELECT evidence_refs_json, messages_json FROM {SESSIONS_TABLE} WHERE session_id = $1 FOR UPDATE",
                    row["session_id"],
                )
                if s_row is not None:
                    raw_refs = s_row["evidence_refs_json"]
                    raw_msgs = s_row["messages_json"]
                    refs = json.loads(raw_refs) if isinstance(raw_refs, str) else list(raw_refs or [])
                    seen = set(refs)
                    for h in evidence_handles:
                        if h not in seen:
                            refs.append(h)
                            seen.add(h)
                    msgs = json.loads(raw_msgs) if isinstance(raw_msgs, str) else list(raw_msgs or [])
                    if not any(m.get("turn_id") == turn_id and m.get("role") == "user" for m in msgs):
                        msgs.append({
                            "role": "user", "turn_id": turn_id, "content": user_message,
                            "verified": True, "evidence_citations": [], "guide_citations": [], "ui_elements": [],
                        })
                    if not any(m.get("turn_id") == turn_id and m.get("role") == "assistant" for m in msgs):
                        msgs.append(dict(reply_message))
                    await conn.execute(
                        f"UPDATE {SESSIONS_TABLE} SET evidence_refs_json = $1::jsonb, messages_json = $2::jsonb, last_active = $3 WHERE session_id = $4",
                        json.dumps(refs), json.dumps(msgs), now, row["session_id"],
                    )
                return True
        except Exception as exc:
            raise ReservationStoreUnavailable(f"Postgres mark_completed failed: {exc}") from exc

    async def mark_failed(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool:
        return await self._mark_terminal(owner=owner, run_id=run_id, turn_id=turn_id, status="failed", reason=reason)

    async def mark_uncertain(self, *, owner: str, run_id: str, turn_id: str, reason: str) -> bool:
        return await self._mark_terminal(owner=owner, run_id=run_id, turn_id=turn_id, status="uncertain", reason=reason)

    async def _mark_terminal(self, *, owner: str, run_id: str, turn_id: str, status: str, reason: str) -> bool:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn, conn.transaction():
                row = await conn.fetchrow(
                    f"""
                    UPDATE {RESERVATIONS_TABLE}
                    SET status = $1, failure_reason = $2, updated_at = GREATEST(updated_at, $3)
                    WHERE owner = $4 AND run_id = $5 AND turn_id = $6 AND status IN ('reserved', 'running')
                    RETURNING turn_id
                    """,
                    status, reason, now, owner, run_id, turn_id,
                )
                return row is not None
        except Exception as exc:
            raise ReservationStoreUnavailable(f"Postgres mark_{status} failed: {exc}") from exc

    async def begin_cancel(self, *, owner: str, session_id: str, turn_id: str) -> tuple[str, dict[str, Any] | None]:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn, conn.transaction():
                s_row = await conn.fetchrow(
                    f"SELECT * FROM {SESSIONS_TABLE} WHERE session_id = $1 FOR UPDATE",
                    session_id,
                )
                if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                    return "not_found", None
                run_id = str(s_row["run_id"])
                t_row = await conn.fetchrow(
                    f"SELECT * FROM {RESERVATIONS_TABLE} WHERE owner = $1 AND run_id = $2 AND turn_id = $3 AND session_id = $4 FOR UPDATE",
                    owner, run_id, turn_id, session_id,
                )
                if t_row is None:
                    return "turn_not_found", None
                rec = _row_to_reservation(t_row)
                if rec["status"] in RESOLVED_TURN_STATUSES:
                    return "already_finished", rec
                upd = await conn.fetchrow(
                    f"""
                    UPDATE {RESERVATIONS_TABLE}
                    SET status = 'cancelling', updated_at = GREATEST(updated_at, $1)
                    WHERE owner = $2 AND run_id = $3 AND turn_id = $4
                      AND status IN ('reserved', 'running', 'cancelling', 'uncertain', 'cancel_unconfirmed')
                    RETURNING *
                    """,
                    now, owner, run_id, turn_id,
                )
                out = _row_to_reservation(upd)
                return "cancelling", out
        except Exception as exc:
            # Another session can reserve concurrently. Only this index conflict is a busy run;
            # the failed transaction has already rolled back, leaving both reservations untouched.
            if (getattr(exc, "sqlstate", None) == "23505"
                    and getattr(exc, "constraint_name", None) == "idx_g1e_review_active_turn"):
                return "busy", None
            raise ReservationStoreUnavailable(f"Postgres begin_cancel failed: {exc}") from exc

    async def finalize_cancel(
        self,
        *,
        owner: str,
        run_id: str,
        turn_id: str,
        confirmed: bool,
        status: str,
    ) -> bool:
        p = self._require_pool()
        now = time.time()
        final_status = status if confirmed else "cancel_unconfirmed"
        try:
            async with p.acquire() as conn, conn.transaction():
                row = await conn.fetchrow(
                    f"""
                    UPDATE {RESERVATIONS_TABLE}
                    SET status = $1, updated_at = GREATEST(updated_at, $2)
                    WHERE owner = $3 AND run_id = $4 AND turn_id = $5 AND status = 'cancelling'
                    RETURNING turn_id
                    """,
                    final_status, now, owner, run_id, turn_id,
                )
                return row is not None
        except Exception as exc:
            raise ReservationStoreUnavailable(f"Postgres finalize_cancel failed: {exc}") from exc

    async def get_session(self, *, owner: str, session_id: str) -> dict[str, Any] | None:
        p = self._require_pool()
        now = time.time()
        try:
            async with p.acquire() as conn:
                s_row = await conn.fetchrow(
                    f"SELECT * FROM {SESSIONS_TABLE} WHERE session_id = $1",
                    session_id,
                )
                if s_row is None or s_row["owner"] != owner or (now - float(s_row["last_active"])) > self.ttl_seconds:
                    return None
                rows = await conn.fetch(
                    f"""
                    SELECT * FROM {RESERVATIONS_TABLE}
                    WHERE owner = $1 AND run_id = $2 AND session_id = $3 LIMIT $4
                    """,
                    owner, s_row["run_id"], session_id, MAX_HISTORY_TURNS + 1,
                )
                return _with_turns(s_row, rows)
        except Exception as exc:
            raise ReservationStoreUnavailable(f"Postgres get_session failed: {exc}") from exc


store = SessionStore(ReviewSession)


def pool():
    """The Lakebase pool the review sessions persist to (None: unavailable)."""
    return default_pool()
