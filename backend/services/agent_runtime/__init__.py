"""The shared agent runtime (contract f, the and §10): the loop, the LLM client, the session
store and the SSE pump that Create Agent and the Genie One Eval chat both run on. An agent supplies an AgentSpec;
nothing agent-specific lives here."""

from backend.services.agent_runtime.loop import run_round
from backend.services.agent_runtime.session import (
    RuntimeSession,
    SessionStore,
    caller_of,
    default_pool,
    ensure_table,
)
from backend.services.agent_runtime.spec import AgentSpec, Round
from backend.services.agent_runtime.sse import format_event, sse_response

__all__ = [
    "AgentSpec",
    "Round",
    "RuntimeSession",
    "SessionStore",
    "caller_of",
    "default_pool",
    "ensure_table",
    "format_event",
    "run_round",
    "sse_response",
]
