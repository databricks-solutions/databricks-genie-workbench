"""The shared agent loop (contract f; moved from ``CreateGenieAgent.chat``).

Each call is exactly ONE LLM inference plus ONE tool batch, then closes. When the LLM asks for tools, ``done``
carries ``needs_continuation: true`` and the frontend opens a new stream with an empty message for the next
round. That keeps each HTTP response short enough to survive the Databricks Apps reverse-proxy timeout (~120 s).

Events (data shapes):
    step           the spec's ``step_event``
    thinking       {"message": str, "step": str | None, "round": int}
    tool_call      {"tool": str, "args": dict}
    heartbeat      {"tool": str}
    tool_result    {"tool": str, "result": dict}
    message_delta  {"content": str}
    message        {"content": str, "ui_elements": list | None}
    error          {"message": str}
    done           {"needs_continuation": bool}
plus any events of the spec's own (from ``before_round``, ``after_tool``, ``after_record``).
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
import time
from typing import Any, AsyncGenerator

from backend.services.agent_runtime.session import RuntimeSession
from backend.services.agent_runtime.spec import AgentSpec, Round
from backend.services.auth import run_in_context
from backend.services.llm_utils import normalize_message_content

logger = logging.getLogger(__name__)

# Fake tool-call XML an LLM writes when tools are unavailable.
FAKE_TOOL_RE = re.compile(
    r"<tool_call>.*?</tool_call>\s*(?:<tool_response>.*?</tool_response>)?",
    re.DOTALL,
)


def _done(needs_continuation: bool) -> dict:
    return {"event": "done", "data": {"needs_continuation": needs_continuation}}


async def run_round(
    spec: AgentSpec,
    session: RuntimeSession,
    user_message: str,
    *,
    selections: dict | None = None,
    extras: dict | None = None,
) -> AsyncGenerator[dict, None]:
    """Process a user message (or an empty continuation) and stream the round's events."""
    is_continuation = not user_message.strip()
    if not is_continuation:
        session.add_message("user", user_message)
        session.continuation_count = 0
    else:
        session.continuation_count += 1
        if session.continuation_count > spec.max_rounds:
            yield {"event": "error", "data": {"message": "Agent exceeded maximum tool rounds"}}
            yield _done(False)
            return

    rnd = Round(extras=dict(extras or {}))
    if not is_continuation:
        replacement = spec.before_round(session, user_message, selections, rnd)
        if replacement is not None:
            async for event in replacement:
                yield event
            return

    step = spec.step(session)
    rnd.step, rnd.number = step, session.continuation_count
    step_data = spec.step_event(step)
    if step_data is not None:
        yield {"event": "step", "data": step_data}
    yield {"event": "thinking", "data": {
        "message": "Processing tool results…" if is_continuation else spec.thinking(step),
        "step": step,
        "round": rnd.number,
    }}

    error_msg: str | None = None
    needs_continuation = False

    try:
        messages = spec.build_messages(session)
        tool_defs = spec.tools(session, step)

        content_parts: list[str] = []
        tool_calls_acc: dict[int, dict] = {}
        tool_call_signaled = False
        async for chunk in spec.stream(messages, tool_defs, session):
            choices = chunk.get("choices", [])
            if not choices:
                continue
            delta = choices[0].get("delta", {})

            if delta.get("content"):
                token = normalize_message_content(delta["content"])
                if token:
                    content_parts.append(token)
                    yield {"event": "message_delta", "data": {"content": token}}

            if delta.get("tool_calls"):
                if not tool_call_signaled:
                    tool_call_signaled = True
                    yield {"event": "thinking", "data": {"message": "Planning next steps…", "step": step,
                                                         "round": rnd.number}}
                for tc_delta in delta["tool_calls"]:
                    _accumulate(tool_calls_acc, tc_delta)

        accumulated_content = "".join(content_parts)

        if tool_calls_acc:
            for tc in tool_calls_acc.values():
                args_str = tc["function"].get("arguments", "")
                if not args_str or not args_str.strip():
                    tc["function"]["arguments"] = "{}"
            tool_calls = [tool_calls_acc[i] for i in sorted(tool_calls_acc)]

            session.history.append({
                "role": "assistant",
                "content": accumulated_content.strip() if accumulated_content else None,
                "tool_calls": tool_calls,
            })
            session.last_active = time.time()

            for tc in tool_calls:
                async for event in _run_tool(spec, session, tc, rnd):
                    yield event

            new_step = spec.step(session)
            if new_step != step:
                step = new_step
                step_data = spec.step_event(step)
                if step_data is not None:
                    yield {"event": "step", "data": step_data}

            needs_continuation = not spec.stops(rnd.tools_used)

        else:
            # Text only: the turn is done. The frontend replaces the streamed text with this final message, so
            # stripped fake tool-call markup overwrites what message_delta sent.
            cleaned = FAKE_TOOL_RE.sub("", accumulated_content).strip()
            if cleaned != accumulated_content:
                logger.warning("Stripped fake tool_call XML from response (%d -> %d chars)",
                               len(accumulated_content), len(cleaned))
            session.add_message("assistant", cleaned)
            yield {"event": "message", "data": {"content": cleaned, "ui_elements": spec.ui_elements(session)}}

    except Exception as e:
        # chat-3ac (the whole exception is logged; the browser gets the spec's sentence and the
        # class, never the text (an endpoint's body, a URL, a Lakebase or tool error).
        logger.exception(spec.failure_log)
        error_msg = f"{type(e).__name__}: {e}"
        yield {"event": "error", "data": {"message": f"{spec.failure_text} ({type(e).__name__})"}}

    if rnd.tools_used:
        logger.info(
            "Agent round complete: component=%s round=%d step=%s tools=%s continuation=%s error=%s",
            spec.component, rnd.number, step, rnd.tools_used, needs_continuation, error_msg,
        )

    yield _done(needs_continuation)


def _accumulate(acc: dict[int, dict], tc_delta: dict) -> None:
    """Merge one streamed tool-call delta into the calls gathered so far."""
    idx = tc_delta.get("index", 0)
    fn = tc_delta.get("function", {})
    if idx not in acc:
        acc[idx] = {
            "id": tc_delta.get("id", ""),
            "type": "function",
            "function": {"name": fn.get("name", ""), "arguments": fn.get("arguments", "")},
        }
        return
    if tc_delta.get("id"):
        acc[idx]["id"] = tc_delta["id"]
    if fn.get("name"):
        acc[idx]["function"]["name"] = fn["name"]
    if fn.get("arguments"):
        acc[idx]["function"]["arguments"] += fn["arguments"]


def _canonical(args: Any) -> str:
    return json.dumps(args, sort_keys=True, default=str)


def _turn_so_far(session: RuntimeSession) -> list[tuple[str, str, Any]]:
    """The tool calls this turn has run, in order, as (name, canonical args, result): every call since the last user
    message that has a result. A call in the current batch that hasn't run yet has none, so it doesn't count. Read from
    the history, so it holds across a turn's continuation requests with nothing more stored."""
    start = max((i for i, m in enumerate(session.history) if m.get("role") == "user"), default=-1) + 1
    calls: dict[str, tuple[str, str]] = {}
    ran: list[tuple[str, str, Any]] = []
    for m in session.history[start:]:
        for tc in m.get("tool_calls") or []:
            fn = tc.get("function") or {}
            try:
                args = json.loads(fn.get("arguments") or "{}")
            except (TypeError, ValueError):
                args = fn.get("arguments")
            calls[tc.get("id")] = (fn.get("name"), _canonical(args))
        if m.get("role") == "tool" and m.get("tool_call_id") in calls:
            try:
                result = json.loads(m.get("content") or "null")
            except (TypeError, ValueError):
                result = m.get("content")
            ran.append((*calls[m["tool_call_id"]], result))
    return ran


def _turn_guard(spec: AgentSpec, session: RuntimeSession, name: str, args: dict) -> dict | None:
    """A turn can't loop on a tool, in any face. After an upstream failure the tool isn't called again in the
    turn; a tool the spec bounds by name (C3W1) runs at most ``spec.max_calls_per_tool[name]`` times, whatever its
    arguments; the same call with the same arguments runs at most ``spec.max_identical_calls`` times. Each is answered
    with a result that tells the model what to do instead, and the tool doesn't run."""
    so_far = _turn_so_far(session)
    if any(n == name and spec.failed_upstream(result) for n, _, result in so_far):
        return {"error": "tool_unavailable", "message": (
            f"{name} failed earlier in this turn. Don't call it again this turn: tell the user once, in plain words, "
            "that you couldn't read it just now, and carry on with what you have.")}
    cap = spec.max_calls_per_tool.get(name)
    if cap is not None and sum(1 for n, _, _ in so_far if n == name) >= cap:
        return {"error": "tool_limit", "message": (
            f"You already called {name} {cap} times this turn. Don't call it again this turn: use what you have, and "
            "never poll for something to change; you're told when it does.")}
    same = _canonical(args)
    if sum(1 for n, a, _ in so_far if n == name and a == same) >= spec.max_identical_calls:
        return {"error": "repeated_call", "message": (
            f"You already called {name} with these arguments {spec.max_identical_calls} times this turn. Use the "
            "results you have; don't call it again with the same arguments.")}
    return None


async def _run_tool(spec: AgentSpec, session: RuntimeSession, tc: dict, rnd: Round) -> AsyncGenerator[dict, None]:
    fn = tc["function"]
    tool_name = fn["name"]
    try:
        tool_args = json.loads(fn["arguments"])
    except json.JSONDecodeError:
        logger.error(
            "JSONDecodeError parsing %s args (%d chars, preview: %s). "
            "Likely truncated due to max_tokens. Attempting repair.",
            tool_name, len(fn.get("arguments", "")), fn.get("arguments", "")[:200],
        )
        tool_args = repair_json(fn.get("arguments", ""))
        fn["arguments"] = json.dumps(tool_args)

    if spec.prepare_args(session, tool_name, tool_args):
        fn["arguments"] = json.dumps(tool_args)

    yield {"event": "tool_call", "data": {"tool": tool_name, "args": tool_args}}

    answered = _turn_guard(spec, session, tool_name, tool_args) or spec.before_tool(session, tool_name, tool_args, rnd)
    if answered is not None:
        rnd.tools_used.append(tool_name)
        yield {"event": "tool_result", "data": {"tool": tool_name, "result": answered}}
        session.add_tool_result(tc["id"], json.dumps(answered, default=str))
        return

    runner = spec.tool_runner(session, tool_name, tool_args, rnd)
    if inspect.iscoroutinefunction(runner):
        # A coroutine tool runs on this round's loop (a task copies the caller's context), so it can await what
        # belongs to the loop, an asyncpg pool among them; a plain one runs in the executor, as ever.
        future = asyncio.ensure_future(runner())
    else:
        future = asyncio.get_event_loop().run_in_executor(None, run_in_context(runner))
    while not future.done():
        try:
            await asyncio.wait_for(asyncio.shield(future), timeout=spec.heartbeat_seconds)
        except asyncio.TimeoutError:
            yield {"event": "heartbeat", "data": {"tool": tool_name}}
    result = future.result()

    rnd.tools_used.append(tool_name)
    yield {"event": "tool_result", "data": {"tool": tool_name, "result": result}}
    async for event in spec.after_tool(session, tool_name, tool_args, result, rnd):
        yield event
    session.add_tool_result(tc["id"], json.dumps(result, default=str))
    async for event in spec.after_record(session, tool_name, tool_args, result, rnd):
        yield event


def repair_json(s: str) -> dict:
    """Recover what a truncated JSON object (an LLM's arguments cut off by max_tokens) still holds.

    Tries the text as it is, then trims back to the last ``,`` or ``:`` and closes every open bracket and brace.
    """
    if not s or not s.strip():
        return {}
    s = s.strip()
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        pass

    for trim_char in (",", ":"):
        idx = s.rfind(trim_char)
        if idx > 0:
            candidate = s[:idx]
            open_brackets = open_braces = 0
            in_string = escape = False
            for c in candidate:
                if escape:
                    escape = False
                    continue
                if c == "\\":
                    escape = True
                    continue
                if c == '"' and not escape:
                    in_string = not in_string
                    continue
                if in_string:
                    continue
                if c == "[":
                    open_brackets += 1
                elif c == "]":
                    open_brackets -= 1
                elif c == "{":
                    open_braces += 1
                elif c == "}":
                    open_braces -= 1
            suffix = "]" * max(open_brackets, 0) + "}" * max(open_braces, 0)
            try:
                result = json.loads(candidate + suffix)
                if isinstance(result, dict):
                    logger.info("Repaired truncated JSON (%d chars → %d keys)", len(s), len(result))
                    return result
            except json.JSONDecodeError:
                continue

    logger.warning("Could not repair truncated JSON (%d chars)", len(s))
    return {}
