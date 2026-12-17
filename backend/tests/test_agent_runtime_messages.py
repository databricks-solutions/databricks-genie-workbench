"""chat-3ac (a long session can't wedge every round. The messages for a round are kept within a
budget: the oldest tool results go first (each replaced by a short note), then the oldest whole turns, and a tool call
is never left without its result. The stored history keeps to its own cap the same way."""

from __future__ import annotations

import json

from backend.services.agent_runtime import messages


def _turn(i: int, result_chars: int) -> list[dict]:
    cid = f"c{i}"
    return [
        {"role": "user", "content": f"question {i}"},
        {"role": "assistant", "content": None, "tool_calls": [{"id": cid, "type": "function",
                                                               "function": {"name": "look", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": cid, "content": json.dumps({"rows": "x" * result_chars, "turn": i})},
        {"role": "assistant", "content": f"answer {i}"},
    ]


def _history(turns: int, result_chars: int) -> list[dict]:
    return [m for i in range(turns) for m in _turn(i, result_chars)]


def _size(msgs: list[dict]) -> int:
    return len(json.dumps(msgs))


def _build(history, budget):
    return messages.build(history, lambda: "system", lambda name, c: c, budget_chars=budget)


def _paired(msgs: list[dict]) -> bool:
    calls = {tc["id"] for m in msgs if m.get("tool_calls") for tc in m["tool_calls"]}
    results = {m["tool_call_id"] for m in msgs if m["role"] == "tool"}
    return calls == results


def test_a_history_within_the_budget_is_sent_whole():
    history = _history(3, 100)

    out = _build(history, budget=1_000_000)

    assert [m.get("content") for m in out if m["role"] == "tool"] == [m["content"] for m in history if m["role"] == "tool"]


def test_over_the_budget_the_oldest_tool_results_go_first_and_the_newest_stays():
    history = _history(10, 5_000)

    out = _build(history, budget=20_000)

    assert _size(out) <= 20_000
    tools = [m for m in out if m["role"] == "tool"]
    assert json.loads(tools[-1]["content"]).get("turn") == 9  # the newest result is whole
    assert json.loads(tools[0]["content"]).get("elided") is True
    assert [m["content"] for m in out if m["role"] == "user"][:1] == ["question 0"]  # turns kept while results can go
    assert _paired(out)


def test_when_eliding_results_isn_t_enough_the_oldest_turns_go_and_no_call_loses_its_result():
    history = _history(200, 10)

    out = _build(history, budget=8_000)

    assert _size(out) <= 8_000
    users = [m["content"] for m in out if m["role"] == "user"]
    assert "question 199" in users and "question 0" not in users
    assert out[0]["role"] == "system" and out[1]["role"] == "user"  # a turn starts where the history is cut
    assert _paired(out)


def test_the_stored_history_keeps_to_its_cap_and_its_newest_turn():
    history = _history(50, 5_000)

    messages.cap_history(history, max_chars=30_000)

    assert len(json.dumps(history)) <= 30_000
    assert history[-1] == {"role": "assistant", "content": "answer 49"}
    assert _paired(history)
