"""CH1 bug 3 : a follow-up in a live Genie One conversation ("What about in 2025?") was added to the
benchmark as a question of its own, "2. What about in 2025?", beside turn 1's item. A follow-up is the next turn of that
conversation (one item with numbered turns, each with its own grade).

Root cause: nothing tells the agent that a follow-up is a turn. The draft prompt says to add the user's questions with
add_questions, and add_questions' own description says nothing about follow-ups, so a follow-up typed in the chat
became a new question. The fix is the rule in the prompt and in add_questions' description; the follow-up box under
the answer is the path that makes it a turn."""

from __future__ import annotations

from backend.services.genie_one_eval_chat import draft_tools, prompts


def _add_questions_description() -> str:
    (tool,) = [t for t in draft_tools.TOOL_DEFINITIONS if t["function"]["name"] == "add_questions"]
    return tool["function"]["description"]


def test_ch1_the_agent_is_told_a_follow_up_is_a_turn_not_a_question():
    prompt = prompts.system_prompt(prompts.SOURCES_FIRST)

    assert prompts.FOLLOW_UP_RULE in prompt
    assert "never add it with add_questions" in prompt
    assert "follow-up box" in prompt


def test_ch1_add_questions_says_a_follow_up_is_not_added_as_a_question():
    description = _add_questions_description()

    assert "follow-up" in description
    assert "next turn of its conversation" in description
