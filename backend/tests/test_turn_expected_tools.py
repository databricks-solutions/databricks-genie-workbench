"""api 1.230: a conversation's turn has expected tools of its own, set by a per-turn edit and by the chat's
set_expected_tools naming the turn. A turn's tools leave its verdict as an item's do; its question stays refused."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from backend.models import DraftEdit
from backend.services import genie_one_eval_drafts as drafts
from backend.services.genie_one_eval_chat import draft_tools
from backend.services.genie_one_eval_chat.session import ChatSession
from backend.tests.test_chat_draft_tools import DRAFT, OWNER, FakeDrafts, _q


def _turn(k: int, **over) -> dict:
    return {"turn": k, "question": f"turn {k}", "expected_answer": over.get("expected_answer", "an answer"),
            "expected_facts": [], "expected_sources": [], "expected_tools": over.get("expected_tools", []),
            "needs_facts": False, "graded_by": over.get("graded_by", OWNER), "verdict_trace_id": "tr-1",
            "verdict_assessment_id": None}


def _conversation() -> dict:
    return {"id": "q1", "question": "turn 1", "turns": [_turn(1, expected_tools=[{"name": "sales_mcp", "kind": "mcp"}]),
                                                         _turn(2)]}


def test_a_turn_edit_sets_that_turn_s_tools_and_keeps_its_verdict():
    question = _conversation()
    tools = [{"name": "lookup", "kind": "tool"}]

    drafts._edit_turn(question, DraftEdit(op="edit", question_id="q1", turn=2, expected_tools=tools), 0)

    assert question["turns"][1]["expected_tools"] == tools
    assert question["turns"][1]["graded_by"] == OWNER  # the verdict stays, as an item's tools leave it
    assert question["turns"][0]["expected_tools"] == [{"name": "sales_mcp", "kind": "mcp"}]  # the other turn untouched


def test_an_empty_list_clears_a_turn_s_tools():
    question = _conversation()

    drafts._edit_turn(question, DraftEdit(op="edit", question_id="q1", turn=1, expected_tools=[]), 0)

    assert question["turns"][0]["expected_tools"] == []


def test_a_turn_s_question_is_still_not_its_ground_truth():
    with pytest.raises(drafts.DraftInvalid) as refused:
        drafts._edit_turn(_conversation(), DraftEdit(op="edit", question_id="q1", turn=1, question="reworded"), 0)
    assert "question" in refused.value.field and "tools" in str(refused.value)


class _ConversationDrafts(FakeDrafts):
    """FakeDrafts whose draft holds one conversation; an edit only records what it set."""

    async def edit_draft(self, settings, draft_id, revision, edits, caller):
        sets = [e.model_dump(exclude_unset=True) for e in edits]
        self.calls.append(("edit_draft", draft_id, revision, sets, caller))
        self._check(caller)
        self.draft.revision += 1
        return self._out()


@pytest.fixture
def conversation(monkeypatch):
    f = _ConversationDrafts()
    f.draft.questions = [{**_q("q1", "turn 1"), "turns": _conversation()["turns"]}]
    for name in ("create_draft", "read_draft", "edit_draft", "save_draft"):
        monkeypatch.setattr(drafts, name, getattr(f, name))
    monkeypatch.setattr(draft_tools, "load_settings", lambda: SimpleNamespace(catalog="main", schema="g1e"))
    return f


def _run(args):
    return asyncio.run(draft_tools.run("set_expected_tools", args,
                                       ChatSession(session_id="c" * 32, owner=OWNER, draft_id=DRAFT, draft_revision=1)))


def test_the_chat_sets_a_conversation_turn_s_tools_by_naming_the_turn(conversation):
    out = _run({"question_id": "q1", "turn": 2, "tools": [{"name": "lookup", "kind": "tool"}]})

    edits = [c[3][0] for c in conversation.calls if c[0] == "edit_draft"]
    assert edits == [{"op": "edit", "question_id": "q1", "turn": 2, "expected_tools": [{"name": "lookup", "kind": "tool"}]}]
    assert "error" not in out


def test_the_chat_asks_for_the_turn_on_a_conversation(conversation):
    out = _run({"question_id": "q1", "tools": [{"name": "lookup", "kind": "tool"}]})

    assert out.get("error") == "conversation" and "turn" in out.get("message", "")
    assert not [c for c in conversation.calls if c[0] == "edit_draft"]


@pytest.mark.parametrize("turn", [0, -1, "2", True, 1.5])
def test_a_turn_that_isn_t_a_whole_number_from_1_is_refused_before_any_call(conversation, turn):
    out = _run({"question_id": "q1", "turn": turn, "tools": []})

    assert out.get("error") == "not_a_turn"
    assert not [c for c in conversation.calls if c[0] == "edit_draft"]


def test_the_tool_definition_and_the_prompt_name_the_turn():
    definition = next(t for t in draft_tools.TOOL_DEFINITIONS if t["function"]["name"] == "set_expected_tools")
    assert "turn" in definition["function"]["parameters"]["properties"]
    from backend.services.genie_one_eval_chat import prompts
    text = " ".join(str(v) for k, v in vars(prompts).items() if k.isupper() and isinstance(v, str))
    assert "Keeping an answer saves the tools it used" in text and "Skills aren't graded yet" in text
