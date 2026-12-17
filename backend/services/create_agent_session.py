"""Session management for the Create Genie Agent.

Maintains conversation history and accumulated state per session. The store is the shared agent runtime's
(``agent_runtime.session``, contract f): Lakebase (``genie.agent_sessions``) when available, memory otherwise.
Create's session is kind ``create``, keeps its own columns (space config, selections, feasibility), and belongs
to the caller who created it.
"""

import logging
from dataclasses import dataclass, field
from typing import Any, ClassVar

from backend.services.agent_runtime import session as runtime_session
from backend.services.agent_runtime.session import (
    MAX_SESSIONS,  # noqa: F401 - part of this module's surface
    SESSION_TTL_SECONDS,  # noqa: F401 - part of this module's surface
    RuntimeSession,
    SessionStore,
    column,
    json_column,
)

logger = logging.getLogger(__name__)


@dataclass
class AgentSession(RuntimeSession):
    KIND: ClassVar[str] = "create"

    space_config: dict | None = None
    space_id: str | None = None
    space_url: str | None = None
    selected_catalogs: list[str] = field(default_factory=list)
    selected_schemas: list[str] = field(default_factory=list)
    selected_tables: list[str] = field(default_factory=list)
    feasibility_confirmed: bool = False

    def kind_columns(self) -> dict[str, Any]:
        return {
            "space_config": self.space_config or None,
            "space_id": self.space_id,
            "space_url": self.space_url,
            "selected_catalogs": self.selected_catalogs,
            "selected_schemas": self.selected_schemas,
            "selected_tables": self.selected_tables,
            "feasibility_confirmed": self.feasibility_confirmed,
        }

    @classmethod
    def from_state(cls, base: dict, row: Any, state: dict) -> "AgentSession":
        return cls(
            **base,
            space_config=json_column(row, "space_config", None) or None,
            space_id=column(row, "space_id"),
            space_url=column(row, "space_url"),
            selected_catalogs=json_column(row, "selected_catalogs", []),
            selected_schemas=json_column(row, "selected_schemas", []),
            selected_tables=json_column(row, "selected_tables", []),
            feasibility_confirmed=bool(column(row, "feasibility_confirmed", False)),
        )


_store = SessionStore(AgentSession)
_sessions: dict[str, AgentSession] = _store.cache  # the in-memory cache


def _get_pool():
    """Return the shared Lakebase connection pool (if available)."""
    return runtime_session.default_pool()


async def _ensure_table() -> None:
    """Idempotently create the agent_sessions table (every kind's) in Lakebase."""
    await runtime_session.ensure_table(_get_pool())


async def _persist(session: AgentSession) -> None:
    """Write session state to Lakebase (fire-and-forget safe)."""
    await _store.persist(session, _get_pool())


async def _load(session_id: str) -> AgentSession | None:
    """Try to load a Create session from Lakebase."""
    return await _store.load(session_id, _get_pool())


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def create_session(owner: str | None = None) -> AgentSession:
    """Create a new agent session (in-memory) owned by ``owner``. Call persist_session() after."""
    return _store.create(owner=owner)


def get_session(session_id: str) -> AgentSession | None:
    """Get session from in-memory cache."""
    return _store.get(session_id)


async def get_session_async(session_id: str) -> AgentSession | None:
    """Get session: tries in-memory first, falls back to Lakebase. The caller checks the owner."""
    return await _store.get_async(session_id, _get_pool())


async def persist_session(session: AgentSession) -> None:
    """Persist session to Lakebase (non-blocking best-effort)."""
    await _persist(session)


def delete_session(session_id: str) -> bool:
    """Delete a session from in-memory cache. Returns True if it existed."""
    return _store.delete(session_id)


async def delete_session_async(session_id: str) -> bool:
    """Delete from both in-memory and Lakebase."""
    return await _store.delete_async(session_id, _get_pool())
