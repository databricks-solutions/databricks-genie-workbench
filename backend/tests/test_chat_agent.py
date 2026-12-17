"""The Chat face's agent: an AgentSpec on the shared runtime, tagged g1e-chat; from Chat 2 its read-only fix tools
(H2 adds the draft tools once contract a lands); and its session kind."""

from __future__ import annotations

import json

from backend.services.agent_runtime import AgentSpec
from backend.services.genie_one_eval_chat import tools as chat_tools
from backend.services.genie_one_eval_chat.agent import ChatAgent
from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT
from backend.services.genie_one_eval_chat.session import ChatSession


def test_the_chat_agent_is_a_spec_on_the_shared_runtime():
    a = ChatAgent()

    assert isinstance(a, AgentSpec)
    assert a.component == "g1e-chat"
    assert chat_tools.TOOL_DEFINITIONS[0] in a.tools(ChatSession(session_id="c1"), None)
    assert a.stop_tools == frozenset({"offer_choices"})  # A question to the user ends the turn


def test_each_tool_runs_through_the_chat_s_tool_module(monkeypatch):
    seen = []
    monkeypatch.setattr(chat_tools, "run", lambda name, args, viewer=None: seen.append((name, args, viewer)) or {"ok": True})
    session = ChatSession(session_id="c4")
    session.viewer = object()  # the router's, for this turn

    runner = ChatAgent().tool_runner(session, "run_fixes", {"run_id": "r"}, None)

    assert runner() == {"ok": True}
    assert seen == [("run_fixes", {"run_id": "r"}, session.viewer)]  # The turn's caller, for the redaction


def test_its_messages_start_with_its_own_prompt():
    s = ChatSession(session_id="c2", history=[{"role": "user", "content": "hi"}])

    messages = ChatAgent().build_messages(s)

    assert messages[0]["role"] == "system" and messages[0]["content"].startswith(SYSTEM_PROMPT)
    assert messages[1:] == [{"role": "user", "content": "hi"}]


def _panel(**over) -> str:
    return ChatAgent().build_messages(ChatSession(session_id="c8", history=[], **over))[0]["content"][len(SYSTEM_PROMPT):]


def test_the_agent_is_told_what_the_panel_shows_so_it_never_asks_for_it():
    """Polish item 3: each round's system message says the draft's state and the run the panel follows."""
    none = _panel()
    unsaved = _panel(draft_id="d1", draft_revision=2)
    saved = _panel(draft_id="d1", draft_revision=2, saved_revision=2, saved_ref="ref")
    moved = _panel(draft_id="d1", draft_revision=3, saved_revision=2, saved_ref="ref")
    running = _panel(draft_id="d1", draft_revision=2, saved_revision=2, saved_ref="ref", run_ids=["r-old", "r-new"])

    assert len({none, unsaved, saved, moved}) == 4  # each draft state reads differently
    assert "r-new" in running and "r-old" not in running  # the run it follows is the newest the session linked
    assert "r-new" not in saved


def test_every_button_the_prompt_offers_is_a_tool_the_agent_has():
    """Polish item 3: the next step is offered as a button, through a tool the agent really has."""
    names = {t["function"]["name"] for t in ChatAgent().tools(ChatSession(session_id="c9"), None)}
    for tool in ("offer_try", "ask_to_save", "offer_action", "offer_choices"):
        assert tool in names
        assert tool in SYSTEM_PROMPT


def test_the_prompt_gives_the_agent_the_draft_but_never_save_or_run():
    """H2 (C3r): the agent edits the draft and proposes facts; the user confirms facts, and presses Save and Run
    (and Mark applied and Retest) in the panel. The agent asks for the buttons and never says it pressed them."""
    for words in ("add_questions", "propose_facts", "confirms each fact", "ask_to_save",
                  "never save", "Mark applied", "Retest", "a number or an exact value in double quotes"):
        assert words in SYSTEM_PROMPT
    assert "can't yet" not in SYSTEM_PROMPT


def test_rm1_while_the_user_writes_questions_the_agent_has_no_run_to_ask_for():
    """RM1 (approved): no Run during authoring; the panel offers the re-run itself."""
    names = {t["function"]["name"] for t in ChatAgent().tools(ChatSession(session_id="c10"), None)}

    assert "ask_to_run" not in names and "ask_to_save" in names
    assert "ask_to_run" not in SYSTEM_PROMPT


def test_a_chat_session_is_its_own_kind_and_keeps_its_draft_and_runs():
    s = ChatSession(session_id="c3", owner="a@example.com", draft_id="d1", run_ids=["r1"])

    assert ChatSession.KIND == "g1e_chat"
    assert s.state() == {"draft_id": "d1", "run_ids": ["r1"], "draft_revision": None, "saved_revision": None,
                         "saved_ref": None, "live_follow_ups": []}
    back = ChatSession.from_state({"session_id": "c3", "owner": "a@example.com"}, {}, json.loads(
        json.dumps(s.state())))
    assert (back.draft_id, back.run_ids, back.owner) == ("d1", ["r1"], "a@example.com")
    assert s.kind_columns() == {}


# ── H2: the draft tools beside the fix tools, and the chat's own events (request h2-events) ─────────────────

import asyncio  # noqa: E402

from backend.services.genie_one_eval_chat import draft_tools  # noqa: E402


def _after(name: str, result: dict) -> list[dict]:
    async def go():
        return [e async for e in ChatAgent().after_tool(ChatSession(session_id="c5"), name, {}, result, None)]
    return asyncio.run(go())


def test_the_agent_offers_the_fix_and_the_draft_tools():
    names = [t["function"]["name"] for t in ChatAgent().tools(ChatSession(session_id="c6"), None)]

    assert names == ([t["function"]["name"] for t in chat_tools.TOOL_DEFINITIONS + draft_tools.TOOL_DEFINITIONS
                      if t["function"]["name"] != "ask_to_run"]
                     + ["offer_action", "offer_choices", "suggest_sources"])


def test_an_ask_tool_runs_with_the_session(monkeypatch):
    from backend.services.genie_one_eval_chat import ask_tools

    seen = []
    monkeypatch.setattr(ask_tools, "run", lambda name, args, session: seen.append((name, session.session_id)) or {"ok": 1})
    session = ChatSession(session_id="c7")

    ChatAgent().tool_runner(session, "offer_choices", {"options": ["a", "b"]}, None)()

    assert seen == [("offer_choices", "c7")]


def test_a_draft_tool_runs_with_the_session(monkeypatch):
    seen = []
    s = ChatSession(session_id="c7")
    monkeypatch.setattr(draft_tools, "run", lambda name, args, session: seen.append((name, session)) or {"ok": 1})

    assert ChatAgent().tool_runner(s, "add_questions", {"questions": []}, None)() == {"ok": 1}
    assert seen == [("add_questions", s)]


def test_a_draft_write_sends_draft_changed():
    assert _after("add_questions", {"changed": {"draft_id": "d" * 32, "revision": 2}}) == [
        {"event": "draft_changed", "data": {"draft_id": "d" * 32, "revision": 2}}]


def test_asking_for_a_button_sends_confirm():
    confirm = {"action": "save", "draft_id": "d" * 32, "revision": 3, "question_set_ref": None}

    assert _after("ask_to_save", {"confirm": confirm}) == [{"event": "confirm", "data": confirm}]


def test_a_refused_tool_sends_no_event():
    assert _after("add_questions", {"error": "stale_revision", "message": "x"}) == []
    assert _after("run_fixes", {"changed": {"draft_id": "d" * 32, "revision": 2}}) == []


def test_cw3_a_failed_read_is_said_once_in_plain_words_and_not_retried():
    """The agent called list_runs a dozen times and kept saying "a temporary system issue".
    The loop now refuses a tool that failed upstream for the rest of the turn; the prompt says what to say."""
    text = SYSTEM_PROMPT.lower()
    assert "once, in plain words" in text
    assert "i couldn't read the runs just now" in text
    assert "don't call that tool again this turn" in text
    assert "error names" in text  # never an exception's class or a code


def test_c3w1_the_chat_reads_the_runs_list_at_most_twice_a_turn():
    assert ChatAgent().max_calls_per_tool.get("list_runs") == 2


def test_c3w1_c3w3_the_prompt_never_polls_and_reads_only_the_run_it_was_told():
    text = SYSTEM_PROMPT.lower()
    for words in ("never poll", "the panel follows", "read only that run, by its run_id", "never the newest run"):
        assert words in text, words
    assert "list_runs" in SYSTEM_PROMPT  # still there, for the user's own question about their runs


def test_c3w4_the_prompt_leads_with_the_live_ask_for_a_question_being_written():
    text = SYSTEM_PROMPT.lower()
    for words in ("before any run", "offer_try"):  # chat-3aj: the card says the why itself, not the agent
        assert words in text, words


def test_c3w6_the_prompt_leaves_each_run_answer_s_verdict_to_the_user():
    text = SYSTEM_PROMPT.lower()
    for words in ("right, wrong, fix facts and fix sources buttons", "the verdict is theirs", "never judge an answer for them"):
        assert words in text, words


def test_cw3_the_chat_s_upstream_refusal_is_what_the_loop_stops_on():
    from backend.services.genie_one_eval_chat import tools

    agent = ChatAgent()
    assert agent.failed_upstream(tools._Refusal("upstream", "Reading runs failed: StatementError").out)
    assert not agent.failed_upstream({"error": "not_found", "message": "No such run."})


# After a tool call, the continuation round restated the sentence said before it. These pin the
# message list a continuation is sent, so the model sees its own words, and the instruction that it doesn't restate them.
def test_w24_the_continuation_sees_its_own_words_in_the_turn_of_its_tool_call():
    said = "I've added your question to the draft. Press Ask Genie One."
    call = {"id": "t1", "type": "function", "function": {"name": "add_questions", "arguments": "{}"}}
    s = ChatSession(session_id="w24-shape", history=[
        {"role": "user", "content": "add it"},
        {"role": "assistant", "content": said, "tool_calls": [call]},
        {"role": "tool", "tool_call_id": "t1", "content": json.dumps({"added": 1})},
    ])

    messages = ChatAgent().build_messages(s)

    assert messages[1:] == [
        {"role": "user", "content": "add it"},
        {"role": "assistant", "content": said, "tool_calls": [
            {"id": "t1", "type": "function", "function": {"name": "add_questions", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "t1", "name": "add_questions", "content": json.dumps({"added": 1})},
        {"role": "user", "content": "Continue."},
    ]


def test_w24_the_prompt_says_not_to_restate_after_a_tool_result():
    line = "After a tool result, continue without repeating what you already said."
    s = ChatSession(session_id="w24-prompt", history=[{"role": "user", "content": "hi"}])

    assert line in SYSTEM_PROMPT
    assert ChatAgent().build_messages(s)[0]["content"].count(line) == 1
