"""A chat session: the conversation (in the shared agent_sessions table, kind ``g1e_chat``) and what it points
to in the evaluation store, its draft set and its runs. The draft and the runs themselves live in their own
stores (contract a; the eval store); the session keeps only their IDs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, ClassVar

from backend.services.agent_runtime import RuntimeSession, SessionStore, default_pool


@dataclass
class ChatSession(RuntimeSession):
    KIND: ClassVar[str] = "g1e_chat"

    draft_id: str | None = None
    run_ids: list[str] = field(default_factory=list)
    # The draft revision the agent last saw (its edits name it), and the last saved version (from the panel's
    # draft_saved note), which ask_to_run names.
    draft_revision: int | None = None
    saved_revision: int | None = None
    saved_ref: str | None = None
    # The asked text of each live follow-up (a turn after the first) in this chat; add_questions refuses
    # one of these texts as a question of its own, since it is a turn of its conversation.
    live_follow_ups: list[str] = field(default_factory=list)
    # this turn's caller as the one redaction reads them (genie_one_eval.scope_ownership.Viewer),
    # set by the router on every turn from the request. Never stored (state() leaves it out): a session read back has
    # none, and the tools treat none as a non-owner.
    viewer: Any = field(default=None, repr=False, compare=False)

    def state(self) -> dict:
        return {"draft_id": self.draft_id, "run_ids": list(self.run_ids), "draft_revision": self.draft_revision,
                "saved_revision": self.saved_revision, "saved_ref": self.saved_ref,
                "live_follow_ups": list(self.live_follow_ups)}

    @classmethod
    def from_state(cls, base: dict, row: Any, state: dict) -> "ChatSession":
        return cls(**base, draft_id=state.get("draft_id"), run_ids=list(state.get("run_ids") or []),
                   draft_revision=state.get("draft_revision"), saved_revision=state.get("saved_revision"),
                   saved_ref=state.get("saved_ref"), live_follow_ups=list(state.get("live_follow_ups") or []))


store = SessionStore(ChatSession)


def pool():
    """The Lakebase pool the chat's sessions persist to (None: memory only)."""
    return default_pool()
