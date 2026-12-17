"""AgentSpec: what an agent tells the shared loop (contract f). The loop is generic; everything an agent decides
(its prompt, its tools and how they run, when its turn stops, any events of its own) is a method here.

Defaults suit a plain agent: no steps, no tools, the shared LLM client tagged with ``component``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping

from backend.services.agent_runtime import llm
from backend.services.agent_runtime.session import RuntimeSession
from backend.services.auth import get_service_principal_client, get_workspace_client
from backend.services.llm_utils import get_llm_model


@dataclass
class Round:
    """One round's working state, handed to the spec's hooks."""

    step: str | None = None
    number: int = 0
    tools_used: list[str] = field(default_factory=list)
    extras: dict[str, Any] = field(default_factory=dict)  # per-request values the agent passed to run_round


class AgentSpec:
    component: str = "agent"          # the LLM route's component tag
    max_rounds: int = 15              # continuation rounds after a user message
    stop_tools: frozenset[str] = frozenset()   # a round that ran any of these ends the turn
    heartbeat_seconds: float = 3.0    # between heartbeat events while a tool runs
    failure_log: str = "Agent round failed"
    # chat-3ac (what the browser is told when a round raises, with the exception's class only; its
    # text (a serving endpoint's body, the gateway's URL, a Lakebase error, a tool's raise) goes to the log, never out.
    failure_text: str = "The assistant hit a problem and stopped. Try again."
    max_identical_calls: int = 3      # the same tool with the same arguments, per turn; another is answered, not run
    # C3W1: a tool's calls per turn whatever their arguments, by name (a read the agent might poll); unnamed, unbounded.
    max_calls_per_tool: Mapping[str, int] = MappingProxyType({})

    def failed_upstream(self, result: Any) -> bool:
        """Whether a tool's result is an upstream failure: after one, that tool isn't called again in the turn.
        Both faces' tools answer one as ``{"error": "upstream", ...}``."""
        return isinstance(result, dict) and result.get("error") == "upstream"

    # ── The round ───────────────────────────────────────────────────────────

    def before_round(self, session: RuntimeSession, message: str, selections: dict | None,
                     rnd: Round) -> AsyncIterator[dict] | None:
        """An event stream that replaces this round (a deterministic fast path), or None. Called only for a
        user message, after it's added to the history; the replacement emits its own ``done``."""
        return None

    def step(self, session: RuntimeSession) -> str | None:
        """The agent's workflow step, or None for an agent without steps."""
        return None

    def step_event(self, step: str | None) -> dict | None:
        """The ``step`` event's data for ``step``, or None to send none."""
        return None

    def thinking(self, step: str | None) -> str:
        return "Thinking…"

    def build_messages(self, session: RuntimeSession) -> list[dict]:
        raise NotImplementedError

    def tools(self, session: RuntimeSession, step: str | None) -> list[dict]:
        """The tool definitions offered this round."""
        return []

    async def stream(self, messages: list[dict], tools: list[dict],
                     session: RuntimeSession) -> AsyncIterator[dict]:
        """The LLM's chunks for ``messages``: the shared client, tagged with ``component``."""
        gen = llm.stream_chat(
            messages, tools=tools, model=session.llm_model or get_llm_model(), component=self.component,
            get_client=get_workspace_client, get_sp_client=get_service_principal_client)
        async for chunk in llm.aiter_sync(gen):
            yield chunk

    def ui_elements(self, session: RuntimeSession) -> list[dict] | None:
        """UI hints sent with a text reply."""
        return None

    def stops(self, tools_used: list[str]) -> bool:
        return bool(self.stop_tools.intersection(tools_used))

    # ── Each tool call ──────────────────────────────────────────────────────

    def prepare_args(self, session: RuntimeSession, name: str, args: dict) -> bool:
        """Fill or fix ``args`` in place before the call is announced; True if they changed."""
        return False

    def before_tool(self, session: RuntimeSession, name: str, args: dict, rnd: Round) -> dict | None:
        """A result that answers the call without running it (a guard), or None to run it."""
        return None

    def tool_runner(self, session: RuntimeSession, name: str, args: dict, rnd: Round) -> Callable[[], dict] | Callable[[], Awaitable[dict]]:
        """A zero-argument callable that runs the tool, sending heartbeats meanwhile: a plain function runs in the
        executor, in the caller's context; a coroutine function runs on the round's own loop (a task, which copies
        the caller's context), for a tool that awaits something of the loop's, such as the Lakebase pool."""
        raise NotImplementedError(f"{type(self).__name__} has no tool {name!r}")

    async def after_tool(self, session: RuntimeSession, name: str, args: dict, result: dict,
                         rnd: Round) -> AsyncIterator[dict]:
        """Events after ``tool_result`` and before the result enters the history."""
        return
        yield  # pragma: no cover

    async def after_record(self, session: RuntimeSession, name: str, args: dict, result: dict,
                           rnd: Round) -> AsyncIterator[dict]:
        """Events after the result enters the history (follow-on calls; append them to ``rnd.tools_used``)."""
        return
        yield  # pragma: no cover
