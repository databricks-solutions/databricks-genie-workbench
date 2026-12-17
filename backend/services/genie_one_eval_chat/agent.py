"""The Chat agent: an AgentSpec on the shared runtime (contract f), its LLM calls tagged ``g1e-chat`` ,
). Chat 2's tools read runs, fixes and what changed (``tools``); H2 adds the draft tools once contract a
lands, each calling a public core name."""

from __future__ import annotations

import functools
from types import MappingProxyType
from typing import AsyncGenerator

from backend.services.agent_runtime import AgentSpec, run_round
from backend.services.agent_runtime import messages
from backend.services.genie_one_eval_chat import action_tools, ask_tools, draft_tools
from backend.services.genie_one_eval_chat import prompts
from backend.services.genie_one_eval_chat import tools as chat_tools
from backend.services.genie_one_eval_chat.session import ChatSession


class ChatAgent(AgentSpec):
    component = "g1e-chat"
    failure_log = "Genie One Eval chat round failed"
    # A question to the user ends the turn with its choices, so the user answers before the agent goes on.
    stop_tools = frozenset({"offer_choices"})
    # C3W1: the agent polled list_runs with changing arguments; the panel follows a run, so two reads a turn is plenty.
    # chat-3n : two silent searches felt stuck; a drill-down goes through offer_choices, which ends the
    # turn, so two searches a turn is all one question needs.
    max_calls_per_tool = MappingProxyType({"list_runs": 2, "suggest_sources": 2})

    def build_messages(self, session: ChatSession) -> list[dict]:
        # The panel's state rides on the system prompt, so the agent never asks for what the panel already shows.
        panel = prompts.panel_line(session.draft_id, session.draft_revision, session.saved_revision, session.run_ids)
        return messages.build(session.history, lambda: f"{prompts.SYSTEM_PROMPT}\n\n{panel}", lambda tool, content: content)

    def tools(self, session: ChatSession, step: str | None) -> list[dict]:
        # RM1 (approved): no Run while the user writes questions. The panel offers "Re-run this benchmark
        # automatically" itself once a saved version has enough graded questions, so the agent never asks to run.
        drafting = [t for t in draft_tools.TOOL_DEFINITIONS if t["function"]["name"] not in _NO_RUN]
        return (chat_tools.TOOL_DEFINITIONS + drafting + action_tools.TOOL_DEFINITIONS
                + ask_tools.definitions(sources_first=prompts.SOURCES_FIRST))

    def tool_runner(self, session: ChatSession, name: str, args: dict, rnd):
        if name in _DRAFT_TOOLS:
            return functools.partial(draft_tools.run, name, args, session)
        if name in ask_tools.NAMES:
            return functools.partial(ask_tools.run, name, args, session)
        if name in action_tools.NAMES:
            return functools.partial(action_tools.run, name, args, session.viewer)
        # the run reads are redacted for this turn's caller (none, a non-owner).
        return functools.partial(chat_tools.run, name, args, session.viewer)

    async def after_tool(self, session: ChatSession, name: str, args: dict, result: dict, rnd):
        """The chat's own events (request h2-events): the panel re-reads the draft on ``draft_changed`` and shows
        the asked-for button on ``confirm``. A refused call carries neither, so sends neither."""
        if name not in _DRAFT_TOOLS:
            return
        if isinstance(result.get("changed"), dict):
            yield {"event": "draft_changed", "data": dict(result["changed"])}
        if isinstance(result.get("confirm"), dict):
            yield {"event": "confirm", "data": dict(result["confirm"])}

    async def chat(self, session: ChatSession, message: str) -> AsyncGenerator[dict, None]:
        async for event in run_round(self, session, message):
            yield event


_DRAFT_TOOLS = frozenset(t["function"]["name"] for t in draft_tools.TOOL_DEFINITIONS)
_NO_RUN = frozenset({"ask_to_run"})

_agent: ChatAgent | None = None


def get_chat_agent() -> ChatAgent:
    global _agent
    if _agent is None:
        _agent = ChatAgent()
    return _agent
