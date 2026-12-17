"""The chat agent sees a conversation's turns.

A conversation item holds no expectations of its own: each turn holds its question, expected answer, facts,
sources, tools and grade, and the item holds its goal. The agent's draft view carries them, its tools and prompt say a
conversation's expectations are its turns', and set_expected_sources (and edit_question's expected answer) take an
optional turn, written through the drafts core's per-turn edit (``op: edit`` with ``turn``, api 1.204). The core's
per-turn edit holds a turn's expected answer, facts and sources only (a turn's tools aren't its ground truth there), so
set_expected_tools names no turn.
"""

from __future__ import annotations

from backend.services.genie_one_eval_chat import draft_tools, prompts
from backend.tests.test_chat_draft_tools import DRAFT, OWNER, _q, _session, fake, run  # noqa: F401 - fake is a fixture

AGENT = "0123456789abcdef0123456789abcdef"


def _turn(k: int, text: str, **over) -> dict:
    return {"turn": k, "question": text, "expected_answer": over.get("expected_answer"),
            "expected_facts": over.get("expected_facts", []), "expected_sources": over.get("expected_sources", []),
            "expected_tools": over.get("expected_tools", []), "needs_facts": over.get("needs_facts", False),
            "graded_by": over.get("graded_by")}


def _conversation() -> dict:
    q = _q("q1", "Revenue in October?")
    q["turns"] = [
        _turn(1, "Revenue in October?", expected_answer="4.1 million dollars.", graded_by="42",
              expected_sources=[{"kind": "agent", "ref": AGENT, "name": "Sales agent"}],
              expected_tools=[{"name": "genie_space", "kind": "tool"}]),
        _turn(2, "And in November?", expected_facts=["3.9"], needs_facts=True,
              expected_sources=[{"kind": "agent", "ref": AGENT}]),
    ]
    q["goal"] = "Find the month-on-month revenue."
    return q


def _apply_turn_edits(fake):  # noqa: F811
    """The fake applies a turn edit as the core's _edit_turn does: the named turn's fields, the item's untouched."""
    inner = fake.edit_draft

    async def edit_draft(settings, draft_id, revision, edits, caller):
        turned = [e for e in edits if e.op == "edit" and e.turn is not None]
        rest = [e for e in edits if e not in turned]
        for e in turned:
            q = next(q for q in fake.draft.questions if q["id"] == e.question_id)
            turn = q["turns"][e.turn - 1]
            for key in ("expected_answer", "expected_sources"):
                if key in e.model_fields_set:
                    value = getattr(e, key)
                    turn[key] = [s.model_dump(exclude_none=True) for s in value] if key == "expected_sources" else value
        if not rest:
            fake.calls.append(("edit_draft", draft_id, revision, [e.model_dump(exclude_unset=True) for e in edits],
                               caller))
            fake.draft.revision += 1
            return fake._out()
        return await inner(settings, draft_id, revision, rest, caller)

    draft_tools.drafts.edit_draft = edit_draft  # monkeypatched by the fake fixture, restored with it


def test_w8_the_view_of_a_two_turn_draft_shows_each_turn_and_the_goal(fake):  # noqa: F811
    fake.draft.questions = [_conversation()]

    out = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))

    (q,) = out["draft"]["questions"]
    assert q["goal"] == "Find the month-on-month revenue."
    one, two = q["turns"]
    assert one == {"turn": 1, "question": "Revenue in October?", "expected_answer": "4.1 million dollars.",
                   "expected_facts": [], "expected_sources": [{"kind": "agent", "ref": AGENT, "name": "Sales agent"}],
                   "expected_tools": [{"name": "genie_space", "kind": "tool"}], "graded_by": "42", "verdict": "right"}
    assert two["question"] == "And in November?"
    assert two["expected_facts"] == ["3.9"]
    assert two["expected_sources"] == [{"kind": "agent", "ref": AGENT}]
    assert two["verdict"] == "wrong"  # waiting for facts: graded Wrong


def test_w8_a_single_question_s_view_names_no_turns(fake):  # noqa: F811
    fake.draft.questions = [_q("q1", "Revenue in October?")]

    (q,) = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))["draft"]["questions"]

    assert "turns" not in q and "goal" not in q


def test_w8_the_tools_and_the_prompt_say_a_conversation_s_expectations_are_its_turns():
    by_name = {t["function"]["name"]: t["function"] for t in draft_tools.TOOL_DEFINITIONS}
    assert "turn" in by_name["read_draft"]["description"]
    assert "turn" in by_name["set_expected_sources"]["parameters"]["properties"]
    assert "turn" in by_name["edit_question"]["parameters"]["properties"]
    prompt = prompts.SYSTEM_PROMPT
    assert "holds no expectations of its own" in prompt
    assert "a conversation's expected answer, facts, sources and tools are its turns'" in prompt
    assert "name the turn in edit_question or set_expected_sources" in prompt


def test_w8_set_expected_sources_with_a_turn_writes_that_turn_through_the_core_s_turn_edit(fake):  # noqa: F811
    fake.draft.questions = [_conversation()]
    _apply_turn_edits(fake)
    s = _session(draft_id=DRAFT, draft_revision=1)

    out = run("set_expected_sources", {"question_id": "q1", "turn": 2, "sources": [
        {"asset_kind": "table", "ref": "main.sales.orders", "name": "orders"}]}, s)

    edits = [c for c in fake.calls if c[0] == "edit_draft"]
    assert edits == [("edit_draft", DRAFT, 1, [{"op": "edit", "question_id": "q1", "turn": 2, "expected_sources": [
        {"kind": "table_or_metric_view", "ref": "main.sales.orders", "name": "orders"}]}], OWNER)]
    (q,) = out["draft"]["questions"]
    assert q["turns"][1]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.sales.orders",
                                                  "name": "orders"}]
    assert q["turns"][0]["expected_sources"] == [{"kind": "agent", "ref": AGENT, "name": "Sales agent"}]


def test_w8_a_turn_the_conversation_doesn_t_hold_is_refused_before_any_edit(fake):  # noqa: F811
    fake.draft.questions = [_conversation()]

    out = run("set_expected_sources", {"question_id": "q1", "turn": 3, "sources": [
        {"asset_kind": "table", "ref": "main.sales.orders"}]}, _session(draft_id=DRAFT, draft_revision=1))

    assert out["error"] == "no_such_turn"
    assert not [c for c in fake.calls if c[0] == "edit_draft"]


def test_w8_sources_or_tools_for_a_conversation_s_own_fields_are_refused_saying_where_they_are(fake):  # noqa: F811
    """A conversation holds no expectations of its own: an item-level write would set fields no grade reads."""
    fake.draft.questions = [_conversation()]
    s = _session(draft_id=DRAFT, draft_revision=1)

    sources = run("set_expected_sources", {"question_id": "q1", "sources": [
        {"asset_kind": "table", "ref": "main.sales.orders"}]}, s)
    tools = run("set_expected_tools", {"question_id": "q1", "tools": [{"name": "execute_sql", "kind": "tool"}]}, s)

    assert sources["error"] == tools["error"] == "conversation"
    assert "name the turn" in sources["message"]
    assert not [c for c in fake.calls if c[0] == "edit_draft"]


def test_w8_editing_a_turn_s_expected_answer_writes_that_turn(fake):  # noqa: F811
    fake.draft.questions = [_conversation()]
    _apply_turn_edits(fake)

    out = run("edit_question", {"question_id": "q1", "turn": 2, "expected_answer": "3.9 million dollars."},
              _session(draft_id=DRAFT, draft_revision=1))

    assert out["draft"]["questions"][0]["turns"][1]["expected_answer"] == "3.9 million dollars."
    assert [c[3] for c in fake.calls if c[0] == "edit_draft"] == [[{"op": "edit", "question_id": "q1", "turn": 2,
                                                                   "expected_answer": "3.9 million dollars."}]]


def test_w8_the_prompt_offers_no_judges_check_against_the_person_s_grades():
    """JUDGE-1: no run calibrates a judge, so the agent never offers the judges' check."""
    prompt = prompts.SYSTEM_PROMPT.lower()
    assert "judges are checked" not in prompt
    assert "check the judges" not in prompt
    assert not hasattr(prompts, "JUDGE_CHECK_MIN_GRADED")
