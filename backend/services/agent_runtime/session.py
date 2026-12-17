"""Agent sessions and their store (contract f; moved from ``create_agent_session.py``).

One Lakebase table, ``genie.agent_sessions``, holds every agent's sessions. Each row names its ``kind`` (the
session class's ``KIND``), its ``owner`` (the caller who created it; every kind is owner-checked, the's D4,
2026-12-02) and a JSON ``state`` for what the kind keeps. Create's own columns (space config, selections,
feasibility) predate ``state`` and stay as they are; a kind fills them through ``kind_columns``. Each kind has its
own in-memory cache; Lakebase is the durable L2, and with no Lakebase sessions live in memory only.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import time
from dataclasses import dataclass, field
from typing import Any, ClassVar

from backend.services.agent_runtime.messages import cap_history

logger = logging.getLogger(__name__)

SESSION_TTL_SECONDS = 3600  # 1 hour
MAX_SESSIONS = 50
TABLE = "genie.agent_sessions"

# Create's columns, kept for every row: (column, is JSON, default).
KIND_COLUMNS: tuple[tuple[str, bool, Any], ...] = (
    ("space_config", True, None),
    ("space_id", False, None),
    ("space_url", False, None),
    ("selected_catalogs", True, []),
    ("selected_schemas", True, []),
    ("selected_tables", True, []),
    ("feasibility_confirmed", False, False),
)


@dataclass
class RuntimeSession:
    """What every agent's session holds. A kind subclasses it, sets ``KIND`` and keeps its own fields."""

    KIND: ClassVar[str] = "runtime"

    session_id: str
    history: list[dict] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    last_active: float = field(default_factory=time.time)
    continuation_count: int = 0
    llm_model: str | None = None
    owner: str | None = None
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False, compare=False)

    def add_message(self, role: str, content: str) -> None:
        self.history.append({"role": role, "content": content})
        self.last_active = time.time()

    def add_tool_call(self, tool_call_id: str, name: str, arguments: str) -> None:
        self.history.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": tool_call_id,
                "type": "function",
                "function": {"name": name, "arguments": arguments},
            }],
        })
        self.last_active = time.time()

    def add_tool_result(self, tool_call_id: str, content: str) -> None:
        self.history.append({
            "role": "tool",
            "tool_call_id": tool_call_id,
            "content": content,
        })
        self.last_active = time.time()

    def is_expired(self) -> bool:
        return (time.time() - self.last_active) > SESSION_TTL_SECONDS

    def owned_by(self, caller: str | None) -> bool:
        """Exact match: a session with no owner (made with no caller identity) belongs only to no caller."""
        return self.owner == caller

    # ── Persistence hooks, overridden by a kind ──────────────────────────────

    def state(self) -> dict:
        """What the kind keeps in the ``state`` column."""
        return {}

    def kind_columns(self) -> dict[str, Any]:
        """Values for ``KIND_COLUMNS`` (Create's); absent ones are written as their defaults."""
        return {}

    @classmethod
    def from_state(cls, base: dict, row: Any, state: dict) -> "RuntimeSession":
        """The session from the common fields (``base``), the row (for ``KIND_COLUMNS``) and ``state``."""
        return cls(**base)


def caller_of(request: Any) -> str | None:
    """The caller a session belongs to: the forwarded email (lowercased), else the preferred username, else
    the local developer's email, else None."""
    headers = request.headers
    for name in ("X-Forwarded-Email", "X-Forwarded-Preferred-Username"):
        value = (headers.get(name) or "").strip().lower()
        if value:
            return value
    dev = (os.environ.get("DEV_USER_EMAIL") or "").strip().lower()
    return dev or None


def column(row: Any, name: str, default: Any = None) -> Any:
    """A column of a row, or ``default`` for a row read before the column existed."""
    try:
        value = row[name]
    except (KeyError, IndexError):
        return default
    return default if value is None else value


def json_column(row: Any, name: str, default: Any) -> Any:
    value = column(row, name)
    if value is None:
        return default
    return json.loads(value) if isinstance(value, str) else value


def default_pool():
    """The shared Lakebase connection pool, or None when Lakebase isn't available."""
    from backend.services.lakebase import _lakebase_available, _pool
    if _lakebase_available and _pool is not None:
        return _pool
    return None


async def ensure_table(pool) -> None:
    """Idempotently create the table, and add each later column (additive only; nothing is dropped)."""
    if pool is None:
        return
    try:
        async with pool.acquire() as conn:
            await conn.execute(f"""
                CREATE TABLE IF NOT EXISTS {TABLE} (
                    session_id   TEXT PRIMARY KEY,
                    history      JSONB NOT NULL DEFAULT '[]'::jsonb,
                    space_config JSONB,
                    space_id     TEXT,
                    space_url    TEXT,
                    selected_catalogs JSONB NOT NULL DEFAULT '[]'::jsonb,
                    selected_schemas  JSONB NOT NULL DEFAULT '[]'::jsonb,
                    selected_tables   JSONB NOT NULL DEFAULT '[]'::jsonb,
                    feasibility_confirmed BOOLEAN NOT NULL DEFAULT false,
                    llm_model    TEXT,
                    created_at   DOUBLE PRECISION NOT NULL,
                    last_active  DOUBLE PRECISION NOT NULL
                )
            """)
            await conn.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_agent_sessions_last_active
                ON {TABLE} (last_active)
            """)
            for col_sql in [
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS selected_catalogs JSONB NOT NULL DEFAULT '[]'::jsonb",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS selected_schemas JSONB NOT NULL DEFAULT '[]'::jsonb",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS selected_tables JSONB NOT NULL DEFAULT '[]'::jsonb",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS feasibility_confirmed BOOLEAN NOT NULL DEFAULT false",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS llm_model TEXT",
                # Contract f: the kind, the owner and the kind's state.
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'create'",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS owner TEXT",
                f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS state JSONB NOT NULL DEFAULT '{{}}'::jsonb",
            ]:
                try:
                    await conn.execute(col_sql)
                except Exception:
                    pass  # Column already exists
        logger.info("agent_sessions table ready")
    except Exception as e:
        logger.warning(f"Failed to ensure agent_sessions table: {e}")


_COMMON = ("session_id", "kind", "owner", "history", "state", "llm_model", "created_at", "last_active")
_ALL = _COMMON + tuple(c for c, _, _ in KIND_COLUMNS)
_UPSERT = (
    f"INSERT INTO {TABLE} ({', '.join(_ALL)}) VALUES ({', '.join(f'${i + 1}' for i in range(len(_ALL)))})\n"
    "ON CONFLICT (session_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in _ALL if c not in ("session_id", "created_at"))
)


class SessionStore:
    """One kind's sessions: its memory cache and its rows in the shared table."""

    def __init__(self, cls: type[RuntimeSession], *, max_sessions: int = MAX_SESSIONS):
        self.cls = cls
        self.kind = cls.KIND
        self.max_sessions = max_sessions
        self.cache: dict[str, RuntimeSession] = {}

    def create(self, *, owner: str | None) -> RuntimeSession:
        """A new session in memory; persist it after the round."""
        self.evict_expired()
        session = self.cls(session_id=secrets.token_hex(16), owner=owner)
        self.cache[session.session_id] = session
        logger.info("Created %s session %s", self.kind, session.session_id)
        return session

    def get(self, session_id: str) -> RuntimeSession | None:
        session = self.cache.get(session_id)
        if session is None:
            return None
        if session.is_expired():
            self.cache.pop(session_id, None)
            return None
        session.last_active = time.time()
        return session

    async def get_async(self, session_id: str, pool) -> RuntimeSession | None:
        """Memory first, then Lakebase (promoted to memory)."""
        session = self.get(session_id)
        if session is not None:
            return session
        session = await self.load(session_id, pool)
        if session is not None:
            session.last_active = time.time()
            self.cache[session_id] = session
            logger.info("Restored %s session %s from Lakebase", self.kind, session_id)
        return session

    async def persist(self, session: RuntimeSession, pool) -> None:
        """Write the session's row (best effort: a failure is logged, never raised)."""
        if pool is None:
            return
        own = session.kind_columns()
        cap_history(session.history)  # chat-3ac (the stored history keeps to its cap
        values: list[Any] = [
            session.session_id, self.kind, session.owner, json.dumps(session.history),
            json.dumps(session.state()), session.llm_model, session.created_at, session.last_active,
        ]
        for name, is_json, default in KIND_COLUMNS:
            value = own.get(name, default)
            values.append(json.dumps(value) if is_json and value is not None else value)
        try:
            async with pool.acquire() as conn:
                await conn.execute(_UPSERT, *values)
        except Exception as e:
            logger.warning(f"Failed to persist session {session.session_id}: {e}")

    async def load(self, session_id: str, pool) -> RuntimeSession | None:
        """The session's row as this kind's session; None if absent, expired or of another kind."""
        if pool is None:
            return None
        try:
            async with pool.acquire() as conn:
                row = await conn.fetchrow(f"SELECT * FROM {TABLE} WHERE session_id = $1", session_id)
            if row is None:
                return None
            if column(row, "kind", "create") != self.kind:
                return None
            base = {
                "session_id": row["session_id"],
                "history": json_column(row, "history", []),
                "created_at": row["created_at"],
                "last_active": row["last_active"],
                "llm_model": column(row, "llm_model"),
                "owner": column(row, "owner"),
            }
            session = self.cls.from_state(base, row, json_column(row, "state", {}))
            if session.is_expired():
                return None
            return session
        except Exception as e:
            logger.warning(f"Failed to load session {session_id} from Lakebase: {e}")
            return None

    def delete(self, session_id: str) -> bool:
        return self.cache.pop(session_id, None) is not None

    async def delete_async(self, session_id: str, pool) -> bool:
        """Delete from memory and from Lakebase (this kind's row only)."""
        existed = self.cache.pop(session_id, None) is not None
        if pool:
            try:
                async with pool.acquire() as conn:
                    result = await conn.execute(
                        f"DELETE FROM {TABLE} WHERE session_id = $1 AND kind = $2", session_id, self.kind)
                    if "DELETE 1" in result:
                        existed = True
            except Exception as e:
                logger.warning(f"Failed to delete session {session_id} from Lakebase: {e}")
        return existed

    def evict_expired(self) -> None:
        """Remove expired sessions from memory and keep at most ``max_sessions``."""
        for sid in [sid for sid, s in self.cache.items() if s.is_expired()]:
            self.cache.pop(sid, None)
        if len(self.cache) >= self.max_sessions:
            oldest = sorted(self.cache.items(), key=lambda x: x[1].last_active)
            for sid, _ in oldest[:len(self.cache) - self.max_sessions + 1]:
                self.cache.pop(sid, None)
