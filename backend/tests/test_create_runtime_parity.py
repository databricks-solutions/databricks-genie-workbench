"""Create Agent's round, pinned event by event (contract f, the).

These record what one ``CreateGenieAgent.chat`` round streams today, with the LLM and the tools stubbed, so the
move of the generic loop into ``backend/services/agent_runtime/`` is proven to change nothing Create's frontend
sees. They pass before the move by design: they are the refactor's safety net, not new behaviour.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from backend.services import create_agent as create_agent_module
from backend.services.create_agent import CreateGenieAgent
from backend.services.create_agent_session import AgentSession


def _run(agent, session, message, selections=None):
    async def go():
        return [e async for e in agent.chat(session, message, selections=selections)]
    return asyncio.run(go())


def _names(events):
    return [e["event"] for e in events]


def _tool_stream(*calls):
    """An LLM stream that asks for ``calls`` (name, arguments-string) in one batch."""
    async def stream(messages, tools=None, model=None, space_id=None):
        for i, (name, args) in enumerate(calls):
            yield {"choices": [{"delta": {"tool_calls": [{
                "index": i, "id": f"call-{i}", "function": {"name": name, "arguments": args}}]}}]}
    return stream


def _text_stream(*tokens):
    async def stream(messages, tools=None, model=None, space_id=None):
        for t in tokens:
            yield {"choices": [{"delta": {"content": t}}]}
    return stream


@pytest.fixture
def agent():
    a = CreateGenieAgent()
    a._build_messages = lambda session: []
    return a


def test_a_text_round_streams_step_thinking_deltas_message_done(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    agent._async_stream_llm = _text_stream("Hello ", "there.")
    session = AgentSession(session_id="parity-text")

    events = _run(agent, session, "hi")

    assert events == [
        {"event": "step", "data": {"step": "discovery", "label": "Discovering data sources",
                                   "index": 1, "total": 8}},
        {"event": "thinking", "data": {"message": "Exploring your data catalog…", "step": "discovery",
                                       "round": 0}},
        {"event": "message_delta", "data": {"content": "Hello "}},
        {"event": "message_delta", "data": {"content": "there."}},
        {"event": "message", "data": {"content": "Hello there.", "ui_elements": None}},
        {"event": "done", "data": {"needs_continuation": False}},
    ]
    assert session.history == [{"role": "user", "content": "hi"},
                               {"role": "assistant", "content": "Hello there."}]


def test_a_tool_round_asks_for_continuation_and_records_the_call(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    monkeypatch.setattr(create_agent_module, "handle_tool_call",
                        lambda name, args, cfg=None: {"catalogs": ["c1"]})
    agent._async_stream_llm = _tool_stream(("discover_catalogs", ""))
    session = AgentSession(session_id="parity-tool")

    events = _run(agent, session, "browse")

    assert events[2:] == [
        {"event": "thinking", "data": {"message": "Planning next steps…", "step": "discovery", "round": 0}},
        {"event": "tool_call", "data": {"tool": "discover_catalogs", "args": {}}},
        {"event": "tool_result", "data": {"tool": "discover_catalogs", "result": {"catalogs": ["c1"]}}},
        {"event": "done", "data": {"needs_continuation": True}},
    ]
    assert session.history[1] == {"role": "assistant", "content": None, "tool_calls": [{
        "id": "call-0", "type": "function", "function": {"name": "discover_catalogs", "arguments": "{}"}}]}
    assert session.history[2] == {"role": "tool", "tool_call_id": "call-0",
                                  "content": json.dumps({"catalogs": ["c1"]})}


def test_a_continuation_says_processing_and_counts_the_round(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    agent._async_stream_llm = _text_stream("ok")
    session = AgentSession(session_id="parity-cont", continuation_count=2)

    events = _run(agent, session, "")

    assert events[1] == {"event": "thinking", "data": {"message": "Processing tool results…",
                                                       "step": "discovery", "round": 3}}
    assert session.continuation_count == 3
    assert session.history == [{"role": "assistant", "content": "ok"}]


def test_the_round_cap_stops_with_an_error(agent):
    session = AgentSession(session_id="parity-cap", continuation_count=create_agent_module.MAX_TOOL_ROUNDS)

    events = _run(agent, session, "")

    assert events == [{"event": "error", "data": {"message": "Agent exceeded maximum tool rounds"}},
                      {"event": "done", "data": {"needs_continuation": False}}]
    assert session.continuation_count == create_agent_module.MAX_TOOL_ROUNDS + 1


def test_a_duplicate_create_space_is_skipped_and_stops(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "post_creation")

    def never(*a, **k):
        raise AssertionError("create_space must not run twice")

    monkeypatch.setattr(create_agent_module, "handle_tool_call", never)
    agent._async_stream_llm = _tool_stream(("create_space", json.dumps({"display_name": "Sales"})))
    session = AgentSession(session_id="parity-dup", space_id="s1", space_url="https://example.com/s1")

    events = _run(agent, session, "create it")

    assert events[3:] == [
        {"event": "tool_call", "data": {"tool": "create_space", "args": {"display_name": "Sales"}}},
        {"event": "tool_result", "data": {"tool": "create_space", "result": {
            "success": True, "space_id": "s1", "space_url": "https://example.com/s1",
            "display_name": "Sales", "already_existed": True}}},
        {"event": "done", "data": {"needs_continuation": False}},
    ]
    assert session.history[-1]["role"] == "tool"


def test_create_space_emits_created_then_stops(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "config_create")
    monkeypatch.setattr(create_agent_module, "handle_tool_call", lambda name, args, cfg=None: {
        "success": True, "space_id": "s9", "space_url": "https://example.com/s9", "display_name": "Ops"})
    agent._async_stream_llm = _tool_stream(("create_space", json.dumps({"display_name": "Ops"})))
    session = AgentSession(session_id="parity-created", space_config={"data_sources": {}})

    events = _run(agent, session, "go")

    assert _names(events)[3:] == ["tool_call", "tool_result", "created", "done"]
    assert events[5] == {"event": "created", "data": {"space_id": "s9", "url": "https://example.com/s9",
                                                      "display_name": "Ops"}}
    assert events[-1] == {"event": "done", "data": {"needs_continuation": False}}
    assert session.space_id == "s9"


def test_a_step_change_after_tools_emits_a_second_step(agent, monkeypatch):
    steps = iter(["discovery", "inspection"])
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: next(steps))
    monkeypatch.setattr(create_agent_module, "handle_tool_call", lambda name, args, cfg=None: {"ok": True})
    agent._async_stream_llm = _tool_stream(("search_tables", json.dumps({"keywords": ["x"]})))
    session = AgentSession(session_id="parity-step")

    events = _run(agent, session, "find")

    assert events[-2] == {"event": "step", "data": {"step": "inspection", "label": "Inspecting tables",
                                                    "index": 3, "total": 8}}


def test_truncated_tool_arguments_are_repaired_before_the_call(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    seen = []
    monkeypatch.setattr(create_agent_module, "handle_tool_call",
                        lambda name, args, cfg=None: seen.append(dict(args)) or {"ok": True})
    agent._async_stream_llm = _tool_stream(("search_tables", '{"keywords": ["a"], "limit": 5, "x": [1'))
    session = AgentSession(session_id="parity-repair")

    events = _run(agent, session, "find")

    call = next(e for e in events if e["event"] == "tool_call")
    assert call["data"]["args"] == {"keywords": ["a"], "limit": 5}
    assert seen == [{"keywords": ["a"], "limit": 5}]
    assert json.loads(session.history[1]["tool_calls"][0]["function"]["arguments"]) == call["data"]["args"]


def test_fake_tool_call_markup_is_stripped_from_the_final_message(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    agent._async_stream_llm = _text_stream("Sure. <tool_call>{\"x\": 1}</tool_call>")
    session = AgentSession(session_id="parity-xml")

    events = _run(agent, session, "hi")

    assert events[-2] == {"event": "message", "data": {"content": "Sure.", "ui_elements": None}}


def test_a_failing_stream_reports_the_error_then_done(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")

    async def boom(messages, tools=None, model=None, space_id=None):
        raise RuntimeError("LLM endpoint returned 500: nope")
        yield  # pragma: no cover

    agent._async_stream_llm = boom
    session = AgentSession(session_id="parity-err")

    events = _run(agent, session, "hi")

    # chat-3ac (the browser gets the runtime's sentence and the class; the
    # endpoint's own words are in the log only.
    assert events[-2:] == [{"event": "error", "data": {"message": f"{agent.failure_text} (RuntimeError)"}},
                           {"event": "done", "data": {"needs_continuation": False}}]


def test_approve_and_create_takes_the_fast_path_without_the_llm(agent):
    async def never(*a, **k):
        raise AssertionError("the fast path must not call the LLM")
        yield  # pragma: no cover

    async def fast(session, selections, vc_capture=None):
        yield {"event": "marker", "data": {"plan": selections["edited_plan"]}}

    agent._async_stream_llm = never
    agent._fast_create = fast
    session = AgentSession(session_id="parity-fast")

    events = _run(agent, session, "Approve", selections={"action": "create", "edited_plan": {"tables": ["t"]}})

    assert events == [{"event": "marker", "data": {"plan": {"tables": ["t"]}}}]
    assert session.history == [{"role": "user", "content": "Approve"}]


def test_the_step_tools_reach_the_llm(agent, monkeypatch):
    monkeypatch.setattr(create_agent_module, "detect_step", lambda s: "discovery")
    seen = {}

    async def stream(messages, tools=None, model=None, space_id=None):
        seen["tools"] = sorted(t["function"]["name"] for t in tools)
        seen["space_id"] = space_id
        seen["model"] = model
        yield {"choices": [{"delta": {"content": "ok"}}]}

    agent._async_stream_llm = stream
    session = AgentSession(session_id="parity-tools", space_id="s3", llm_model="chosen-model")

    _run(agent, session, "hi")

    assert seen == {"tools": sorted(create_agent_module.STEP_TOOLS["discovery"]), "space_id": "s3",
                    "model": "chosen-model"}


def test_messages_heal_orphans_and_end_with_the_user():
    agent = CreateGenieAgent()
    session = AgentSession(session_id="parity-msgs", history=[
        {"role": "user", "content": "find sales"},
        {"role": "assistant", "content": None, "tool_calls": [
            {"id": "t1", "type": "function", "function": {"name": "search_tables", "arguments": ""}}]},
        {"role": "assistant", "content": "first"},
        {"role": "assistant", "content": "second"},
    ])

    messages = agent._build_messages(session)

    assert messages[0]["role"] == "system"
    assert messages[1:] == [
        {"role": "user", "content": "find sales"},
        {"role": "assistant", "content": None, "tool_calls": [
            {"id": "t1", "type": "function", "function": {"name": "search_tables", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "t1", "name": "search_tables",
         "content": json.dumps({"cancelled": True, "message": "Operation was cancelled by the user."})},
        {"role": "assistant", "content": "first\n\nsecond"},
        {"role": "user", "content": "Continue."},
    ]
