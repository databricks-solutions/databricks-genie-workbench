"""Building the message list for an LLM call from a session's history (contract f; moved from
``create_agent.py``).

The Databricks serving endpoint for Claude converts OpenAI-format messages to Anthropic-native format, so:

1. Assistant messages with tool_calls carry ``content: null`` (not an empty string, which becomes an empty text
   block that Claude rejects).
2. Tool result messages carry the ``name`` field (some endpoints need it).
3. Orphaned tool_use blocks (the user stopped the stream mid-tool-call) get synthetic "cancelled" results, so
   Claude doesn't reject the history.
"""

from __future__ import annotations

import json
import logging
from typing import Callable

logger = logging.getLogger(__name__)

CANCELLED_RESULT = {"cancelled": True, "message": "Operation was cancelled by the user."}


def heal_orphaned_tool_calls(history: list[dict]) -> None:
    """Insert a cancelled result, in place, right after any assistant tool call that has none."""
    result_ids = {m["tool_call_id"] for m in history if m["role"] == "tool" and "tool_call_id" in m}
    inserts: list[tuple[int, dict]] = []
    for i, msg in enumerate(history):
        if msg["role"] == "assistant" and msg.get("tool_calls"):
            for tc in msg["tool_calls"]:
                if tc["id"] not in result_ids:
                    logger.info(f"Healing orphaned tool_call {tc['id']} ({tc['function']['name']})")
                    inserts.append((i + 1, {
                        "role": "tool",
                        "tool_call_id": tc["id"],
                        "content": json.dumps(CANCELLED_RESULT),
                    }))
    for idx, msg in reversed(inserts):
        history.insert(idx, msg)


def from_history(history: list[dict], compress: Callable[[str, str], str]) -> list[dict]:
    """The history as endpoint messages, each tool result passed through ``compress(tool_name, content)``."""
    tc_id_to_name: dict[str, str] = {}
    for msg in history:
        if msg["role"] == "assistant" and msg.get("tool_calls"):
            for tc in msg["tool_calls"]:
                tc_id_to_name[tc["id"]] = tc["function"]["name"]

    messages: list[dict] = []
    for msg in history:
        if msg["role"] == "tool":
            tool_name = tc_id_to_name.get(msg["tool_call_id"], "unknown")
            raw_content = msg.get("content") or "{}"
            messages.append({
                "role": "tool",
                "tool_call_id": msg["tool_call_id"],
                "name": tool_name,
                "content": compress(tool_name, raw_content),
            })
        elif msg["role"] == "assistant" and msg.get("tool_calls"):
            tc_content = (msg.get("content") or "").strip() or None
            normalized_tcs = [{
                "id": tc["id"],
                "type": "function",
                "function": {
                    "name": tc["function"]["name"],
                    "arguments": tc["function"].get("arguments") or "{}",
                },
            } for tc in msg["tool_calls"]]
            messages.append({"role": "assistant", "content": tc_content, "tool_calls": normalized_tcs})
        elif msg["role"] == "assistant":
            content = msg.get("content") or ""
            if not content.strip():
                continue
            messages.append({"role": "assistant", "content": content})
        else:
            messages.append({"role": msg["role"], "content": msg.get("content") or " "})
    return messages


def sanitize(messages: list[dict]) -> list[dict]:
    """Fix message structure issues that cause Claude API 400 errors.

    - Merges consecutive assistant messages (without tool/user in between)
    - Ensures the conversation ends with a user message (the Databricks Claude endpoint has no assistant prefill)
    """
    if len(messages) < 2:
        return messages

    sanitized: list[dict] = [messages[0]]
    for msg in messages[1:]:
        prev = sanitized[-1]
        if (
            msg["role"] == "assistant"
            and prev["role"] == "assistant"
            and not prev.get("tool_calls")
            and not msg.get("tool_calls")
        ):
            prev_content = prev.get("content") or ""
            new_content = msg.get("content") or ""
            prev["content"] = (prev_content + "\n\n" + new_content).strip()
            logger.warning("Merged consecutive assistant messages (%d + %d chars)", len(prev_content), len(new_content))
            continue
        sanitized.append(msg)

    if sanitized[-1]["role"] != "user":
        sanitized.append({"role": "user", "content": "Continue."})
        logger.info("Appended 'Continue.' user message — endpoint requires user-last")
    return sanitized


# chat-3ac (a long session can't wedge every round. A round's messages keep to a budget (about
# 100k tokens), and the stored history to a cap; past either, the oldest tool results are elided first, then the
# oldest whole turns go. A turn starts at a user message, so a tool call and its result always go together.
BUDGET_CHARS = 400_000
STORED_MAX_CHARS = 2_000_000
ELIDED_RESULT = {"elided": True, "message": "An older tool result, left out to keep the conversation in bounds. "
                                            "Call the tool again if you need it."}
_ELIDED = json.dumps(ELIDED_RESULT)
_CONTINUE_ROOM = len(json.dumps({"role": "user", "content": "Continue."})) + 2


def _fit(msgs: list[dict], max_chars: int, head: int) -> None:
    """Trim ``msgs`` in place to at most ``max_chars`` as JSON, keeping its first ``head`` messages and its last turn."""
    sizes = [len(json.dumps(m)) for m in msgs]

    def total() -> int:
        return sum(sizes) + 2 * max(len(msgs) - 1, 0) + 2

    if total() <= max_chars:
        return
    users = [i for i, m in enumerate(msgs) if i >= head and m.get("role") == "user"]
    last_turn = users[-1] if users else len(msgs)
    for i in range(head, last_turn):  # the oldest tool results first
        if total() <= max_chars:
            return
        if msgs[i].get("role") == "tool" and msgs[i].get("content") != _ELIDED:
            msgs[i] = {**msgs[i], "content": _ELIDED}
            sizes[i] = len(json.dumps(msgs[i]))
    while total() > max_chars:  # then the oldest whole turns, never the last
        starts = [i for i, m in enumerate(msgs) if i >= head and m.get("role") == "user"]
        if len(starts) < 2:
            return
        cut = starts[1]
        del msgs[head:cut]
        del sizes[head:cut]


def cap_history(history: list[dict], max_chars: int = STORED_MAX_CHARS) -> None:
    """The stored history, kept to its cap in place (the oldest tool results, then the oldest turns)."""
    _fit(history, max_chars, head=0)


def build(history: list[dict], system_prompt: Callable[[], str], compress: Callable[[str, str], str],
          budget_chars: int = BUDGET_CHARS) -> list[dict]:
    """Heal the history in place, then the system prompt (built after healing, since a prompt may read the
    history), the history and the sanitising pass, kept to ``budget_chars``."""
    heal_orphaned_tool_calls(history)
    prompt = system_prompt()
    out = [{"role": "system", "content": prompt}, *from_history(history, compress)]
    # Trimmed before sanitising, which may add a closing "Continue." (its room kept), so the last turn is the user's own.
    _fit(out, budget_chars - _CONTINUE_ROOM, head=1)
    return sanitize(out)
