"""The shared agent loop (contract f): one LLM inference and one tool batch per round, driven by an AgentSpec.

A toy spec stands in for an agent, so these pin the runtime itself, not Create or Chat.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import time

from backend.services.agent_runtime import AgentSpec, RuntimeSession, run_round

PROBE: contextvars.ContextVar[str] = contextvars.ContextVar("probe", default="unset")


class ToySpec(AgentSpec):
    component = "toy"
    max_rounds = 2
    stop_tools = frozenset({"finish"})
    heartbeat_seconds = 0.01

    def __init__(self, stream_chunks, tools=None):
        self.chunks = stream_chunks
        self.tool_fns = tools or {}
        self.seen_tools = None

    def build_messages(self, session):
        return [{"role": "user", "content": "x"}]

    def tools(self, session, step):
        return [{"type": "function", "function": {"name": n}} for n in self.tool_fns]

    async def stream(self, messages, tools, session):
        self.seen_tools = [t["function"]["name"] for t in tools]
        for c in self.chunks:
            yield c

    def tool_runner(self, session, name, args, rnd):
        fn = self.tool_fns[name]
        return lambda: fn(args)


def _call(name, args="{}", i=0, cid=None):
    return {"choices": [{"delta": {"tool_calls": [{
        "index": i, "id": cid or f"c{i}", "function": {"name": name, "arguments": args}}]}}]}


def _run(spec, session, message="hi", **kw):
    async def go():
        return [e async for e in run_round(spec, session, message, **kw)]
    return asyncio.run(go())


def test_a_spec_with_no_steps_streams_thinking_then_the_message():
    spec = ToySpec([{"choices": [{"delta": {"content": "hello"}}]}])
    session = RuntimeSession(session_id="r1")

    events = _run(spec, session)

    assert events == [
        {"event": "thinking", "data": {"message": "Thinking…", "step": None, "round": 0}},
        {"event": "message_delta", "data": {"content": "hello"}},
        {"event": "message", "data": {"content": "hello", "ui_elements": None}},
        {"event": "done", "data": {"needs_continuation": False}},
    ]


def test_the_round_cap_is_the_spec_s():
    session = RuntimeSession(session_id="r2", continuation_count=2)

    events = _run(ToySpec([]), session, "")

    assert events[0] == {"event": "error", "data": {"message": "Agent exceeded maximum tool rounds"}}
    assert session.continuation_count == 3


def test_a_stop_tool_ends_the_turn_and_any_other_continues():
    finish = ToySpec([_call("finish")], {"finish": lambda a: {"ok": True}})
    other = ToySpec([_call("look")], {"look": lambda a: {"ok": True}})

    assert _run(finish, RuntimeSession(session_id="r3"))[-1]["data"] == {"needs_continuation": False}
    assert _run(other, RuntimeSession(session_id="r4"))[-1]["data"] == {"needs_continuation": True}


def test_a_slow_tool_sends_heartbeats_while_it_runs():
    spec = ToySpec([_call("slow")], {"slow": lambda a: time.sleep(0.08) or {"ok": True}})

    events = _run(spec, RuntimeSession(session_id="r5"))

    names = [e["event"] for e in events]
    assert "heartbeat" in names
    assert names.index("tool_call") < names.index("heartbeat") < names.index("tool_result")
    assert {"event": "heartbeat", "data": {"tool": "slow"}} in events


def test_tools_run_with_the_caller_s_context():
    spec = ToySpec([_call("probe")], {"probe": lambda a: {"seen": PROBE.get()}})

    async def go():
        PROBE.set("obo-token-of-the-caller")
        return [e async for e in run_round(spec, RuntimeSession(session_id="r6"), "hi")]

    events = asyncio.run(go())

    result = next(e for e in events if e["event"] == "tool_result")
    assert result["data"]["result"] == {"seen": "obo-token-of-the-caller"}


def test_after_tool_events_come_between_the_result_and_the_record():
    class WithEvents(ToySpec):
        async def after_tool(self, session, name, args, result, rnd):
            assert all(m.get("role") != "tool" for m in session.history)
            yield {"event": "draft_changed", "data": {"revision": 2}}

        async def after_record(self, session, name, args, result, rnd):
            assert session.history[-1]["role"] == "tool"
            rnd.tools_used.append("finish")
            yield {"event": "chained", "data": {}}

    spec = WithEvents([_call("look")], {"look": lambda a: {"ok": True}})

    events = _run(spec, RuntimeSession(session_id="r7"))

    assert [e["event"] for e in events][-4:] == ["tool_result", "draft_changed", "chained", "done"]
    assert events[-1]["data"] == {"needs_continuation": False}


def test_before_tool_can_answer_without_running_it():
    class Guarded(ToySpec):
        def before_tool(self, session, name, args, rnd):
            return {"skipped": True}

    def never(a):
        raise AssertionError("must not run")

    session = RuntimeSession(session_id="r8")
    events = _run(Guarded([_call("look")], {"look": never}), session)

    assert {"event": "tool_result", "data": {"tool": "look", "result": {"skipped": True}}} in events
    assert session.history[-1] == {"role": "tool", "tool_call_id": "c0", "content": json.dumps({"skipped": True})}


def test_before_round_replaces_the_round():
    class Fast(ToySpec):
        def before_round(self, session, message, selections, rnd):
            async def go():
                yield {"event": "fast", "data": dict(selections)}
            return go() if selections else None

    events = _run(Fast([]), RuntimeSession(session_id="r9"), selections={"a": 1})

    assert events == [{"event": "fast", "data": {"a": 1}}]


def test_the_spec_s_tools_reach_the_stream():
    spec = ToySpec([{"choices": [{"delta": {"content": "x"}}]}], {"look": lambda a: {}, "finish": lambda a: {}})

    _run(spec, RuntimeSession(session_id="r10"))

    assert spec.seen_tools == ["look", "finish"]


def test_the_component_tags_the_default_stream(monkeypatch):
    from backend.services.agent_runtime import spec as spec_module

    seen = {}

    def fake_stream_chat(messages, **kw):
        seen.update(kw)
        yield {"choices": [{"delta": {"content": "ok"}}]}

    monkeypatch.setattr(spec_module.llm, "stream_chat", fake_stream_chat)
    monkeypatch.setattr(spec_module, "get_llm_model", lambda: "default-model")

    class Plain(AgentSpec):
        component = "g1e-chat"

        def build_messages(self, session):
            return [{"role": "user", "content": "x"}]

    events = _run(Plain(), RuntimeSession(session_id="r11"))

    assert events[-2]["data"]["content"] == "ok"
    assert seen["component"] == "g1e-chat" and seen["model"] == "default-model" and seen["tools"] == []


class AsyncToySpec(ToySpec):
    """Its tools are coroutines: they run on the round's own event loop (the one an asyncpg pool belongs to)."""

    def tool_runner(self, session, name, args, rnd):
        fn = self.tool_fns[name]

        async def run():
            return await fn(args)
        return run


def test_an_async_tool_runs_on_the_round_s_loop_with_the_caller_s_context():
    async def probe(args):
        return {"seen": PROBE.get(), "same_loop": asyncio.get_running_loop() is loops[0]}

    loops: list = []
    spec = AsyncToySpec([_call("probe")], {"probe": probe})

    async def go():
        loops.append(asyncio.get_running_loop())
        PROBE.set("obo-token-of-the-caller")
        return [e async for e in run_round(spec, RuntimeSession(session_id="r20"), "hi")]

    result = next(e for e in asyncio.run(go()) if e["event"] == "tool_result")
    assert result["data"]["result"] == {"seen": "obo-token-of-the-caller", "same_loop": True}


def test_a_slow_async_tool_sends_heartbeats():
    async def slow(args):
        await asyncio.sleep(0.08)
        return {"ok": True}

    events = _run(AsyncToySpec([_call("slow")], {"slow": slow}), RuntimeSession(session_id="r21"))

    assert next(e for e in events if e["event"] == "tool_result")["data"]["result"] == {"ok": True}
    names = [e["event"] for e in events]
    assert "heartbeat" in names
    assert names.index("tool_call") < names.index("heartbeat") < names.index("tool_result")


# ── CW3: a turn can't loop on a tool (the shared loop's bound, for every face) ──────────────────────────────────────

def _calls(*specs):
    """One LLM response holding several tool calls: (name, args) each."""
    return [{"choices": [{"delta": {"tool_calls": [{
        "index": i, "id": f"c{i}", "function": {"name": n, "arguments": a}}]}}]} for i, (n, a) in enumerate(specs)]


def _turn(session, *calls_and_results, message="Check the runs"):
    """A turn so far in the history: the user's message, then each (name, args, result) the agent already ran."""
    session.add_message("user", message)
    for i, (name, args, result) in enumerate(calls_and_results):
        session.add_tool_call(f"p{i}", name, args)
        session.add_tool_result(f"p{i}", json.dumps(result))


def _results(events):
    return [e["data"]["result"] for e in events if e["event"] == "tool_result"]


def test_the_same_call_runs_at_most_max_identical_calls_times_in_a_turn():
    ran = []
    spec = ToySpec(_calls(("look", '{"limit": 10}')), {"look": lambda a: ran.append(a) or {"runs": []}})
    session = RuntimeSession(session_id="r30")
    _turn(session, *[("look", '{"limit": 10}', {"runs": []})] * spec.max_identical_calls)

    out = _results(_run(spec, session, ""))

    assert ran == []
    assert out[0]["error"] == "repeated_call"
    assert "already" in out[0]["message"]


def test_identical_calls_in_one_batch_count_too():
    ran = []
    spec = ToySpec(_calls(*[("look", "{}")] * 4), {"look": lambda a: ran.append(a) or {"ok": True}})

    out = _results(_run(spec, RuntimeSession(session_id="r31")))

    assert len(ran) == spec.max_identical_calls
    assert out[-1]["error"] == "repeated_call"


def test_the_same_tool_with_other_arguments_still_runs():
    ran = []
    spec = ToySpec(_calls(("look", '{"limit": 5}')), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r32")
    _turn(session, *[("look", '{"limit": 10}', {"ok": True})] * spec.max_identical_calls)

    _run(spec, session, "")

    assert ran == [{"limit": 5}]


def test_c3w1_a_read_tool_is_bounded_by_name_per_turn_whatever_its_arguments():
    """C3W1: the agent polled list_runs with different arguments each time, so the identical-call cap never caught it."""
    ran = []

    class Bounded(ToySpec):
        max_calls_per_tool = {"look": 2}

    spec = Bounded(_calls(("look", '{"limit": 7}')), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r35")
    _turn(session, ("look", '{"limit": 5}', {"ok": True}), ("look", '{"limit": 6}', {"ok": True}))

    out = _results(_run(spec, session, ""))

    assert ran == []
    assert out[0].get("error") == "tool_limit"
    message = out[0].get("message", "").lower()
    assert "2 times" in message and "don't call it again this turn" in message and "never poll" in message


def test_c3w1_the_bound_counts_one_batch_and_leaves_other_tools_alone():
    ran = []

    class Bounded(ToySpec):
        max_calls_per_tool = {"look": 2}

    spec = Bounded(_calls(("look", '{"a": 1}'), ("look", '{"a": 2}'), ("look", '{"a": 3}'), ("other", "{}")),
                   {"look": lambda a: ran.append(("look", a)) or {"ok": True}, "other": lambda a: ran.append(("other", a)) or {"ok": True}})

    out = _results(_run(spec, RuntimeSession(session_id="r36")))

    assert [n for n, _ in ran] == ["look", "look", "other"]
    assert out[2].get("error") == "tool_limit"


def test_c3w1_a_new_user_message_resets_the_bound():
    ran = []

    class Bounded(ToySpec):
        max_calls_per_tool = {"look": 1}

    spec = Bounded(_calls(("look", "{}")), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r37")
    _turn(session, ("look", '{"x": 1}', {"ok": True}))

    _run(spec, session, "a new message")

    assert ran == [{}]


def test_a_tool_that_failed_upstream_is_not_called_again_that_turn():
    ran = []
    spec = ToySpec(_calls(("look", '{"limit": 5}')), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r33")
    _turn(session, ("look", '{"limit": 10}', {"error": "upstream", "message": "Reading runs failed: StatementError"}))

    out = _results(_run(spec, session, ""))

    assert ran == []
    assert out[0]["error"] == "tool_unavailable"
    assert "once" in out[0]["message"] and "plain words" in out[0]["message"]


def test_a_new_user_message_starts_a_new_turn():
    ran = []
    spec = ToySpec(_calls(("look", "{}")), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r34")
    _turn(session, ("look", "{}", {"error": "upstream", "message": "x"}), *[("look", "{}", {"ok": True})] * 3)

    _run(spec, session, "Try again now")

    assert ran == [{}]


def test_what_counts_as_an_upstream_failure_is_the_spec_s():
    class Strict(ToySpec):
        def failed_upstream(self, result):
            return isinstance(result, dict) and result.get("error") in ("upstream", "timeout")

    ran = []
    spec = Strict(_calls(("look", "{}")), {"look": lambda a: ran.append(a) or {"ok": True}})
    session = RuntimeSession(session_id="r35")
    _turn(session, ("look", '{"x": 1}', {"error": "timeout"}))

    assert _results(_run(spec, session, ""))[0].get("error") == "tool_unavailable"
    assert ran == []


# ── chat-3ac (a round's exception never reaches the browser in its own words ───────────────────

LEAKY = "POST https://gateway.example.com/serving-endpoints/x/invocations 500: {'detail': 'token dapi-SECRET'}"


class _Leak(RuntimeError):
    pass


def _error_events(events):
    return [e for e in events if e["event"] == "error"]


def test_m18_a_failing_stream_is_one_fixed_sentence_naming_its_class_and_the_rest_is_logged(caplog):
    class Failing(ToySpec):
        async def stream(self, messages, tools, session):
            raise _Leak(LEAKY)
            yield  # pragma: no cover

    events = _run(Failing([]), RuntimeSession(session_id="m18a"))

    [error] = _error_events(events)
    assert "gateway.example.com" not in error["data"]["message"] and "SECRET" not in error["data"]["message"]
    assert "_Leak" in error["data"]["message"]
    assert LEAKY in caplog.text  # the whole of it is in the log, for whoever runs the app
    assert events[-1] == {"event": "done", "data": {"needs_continuation": False}}


def test_m18_a_tool_that_raises_is_the_same_fixed_sentence():
    def raising(args):
        raise _Leak(LEAKY)

    events = _run(ToySpec([_call("look")], {"look": raising}), RuntimeSession(session_id="m18b"))

    [error] = _error_events(events)
    assert "gateway.example.com" not in error["data"]["message"] and "_Leak" in error["data"]["message"]


def test_m18_the_sentence_is_the_spec_s():
    class Worded(ToySpec):
        failure_text = "The toy couldn't finish."

        async def stream(self, messages, tools, session):
            raise _Leak(LEAKY)
            yield  # pragma: no cover

    [error] = _error_events(_run(Worded([]), RuntimeSession(session_id="m18c")))

    assert error["data"]["message"].startswith(Worded.failure_text)
