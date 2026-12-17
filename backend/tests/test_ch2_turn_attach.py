"""Chat's turn 2 attaches structurally, to its parent's item.

- add_turn {question_id, turn, observation_ref} adds a live follow-up as turn ``turn`` of the draft item named by
  question_id (the parent). A plain item becomes a conversation: its own question, ground truth and grade are turn 1,
  as they stand; the held turn is the next one. The draft holds one item with its turns, never a second question.
- The turn is read under accept_answer's rule (the asker only); its verdict sets its ground truth as add_conversation's
  turns do; a turn must be the next one of the item (turn 2 after turn 1, and so on).
- The chat agent's add_questions refuses a question whose text is a live follow-up turn's text in this session, and a
  live follow-up ask is remembered on the session (notes.apply, live_asked).
The rig is test_g1e_benchmarks' (fake draft store and datasets); the turn read is the live module's, stood in by turn.
"""

from __future__ import annotations

import pytest

from backend.models import ChatNote
from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_chat import draft_tools, notes
from backend.services.genie_one_eval_chat.session import ChatSession
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_adr113_drafts_conversation import REFS, TURNS, _held, _turn
from backend.tests.test_g1e_benchmarks import _draft, _edit, rig  # noqa: F401 - rig is a fixture

ANSWER = REFS[0]


def _plain(rig, draft, revision: int, expected: str | None = None):  # noqa: F811
    edit = {"op": "add", "question_id": "q1", "question": TURNS[0]}
    if expected is not None:
        edit["expected_answer"] = expected
    return _edit(rig, draft, revision, edit)


def _attach(rig, draft, revision: int, turn: int, ref: str):  # noqa: F811
    return _edit(rig, draft, revision, {"op": "add_turn", "question_id": "q1", "turn": turn, "observation_ref": ref})


def test_ch2_a_turn_two_attaches_to_turn_ones_item_as_its_second_turn(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    assert _plain(rig, draft, 1, expected="Turn one answer").status_code == 200

    response = _attach(rig, draft, 2, 2, REFS[1])

    assert response.status_code == 200, response.text
    (question,) = response.json()["questions"]  # one item, with its turns
    assert [t["question"] for t in question["turns"]] == TURNS[:2]
    assert [t["turn"] for t in question["turns"]] == [1, 2]
    assert question["turns"][0]["expected_answer"] == "Turn one answer"  # turn 1 keeps its own ground truth
    assert question["turns"][1]["expected_answer"] == "Answer 2: 3.9 million dollars."
    assert question["turns"][1]["graded_by"] == "42"
    assert (question["question"], question["expected_answer"], question["expected_facts"]) == (TURNS[0], None, [])


def test_ch2_a_third_turn_attaches_after_the_second_and_a_skipped_turn_is_refused(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    _plain(rig, draft, 1)
    _attach(rig, draft, 2, 2, REFS[1])

    skipped = _attach(rig, draft, 3, 4, REFS[2])  # turn 3 is the next one, not turn 4
    assert skipped.status_code == 422
    assert skipped.json()["detail"].startswith("edits[0].turn")
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 3

    response = _attach(rig, draft, 3, 3, REFS[2])
    assert response.status_code == 200, response.text
    assert [t["turn"] for t in response.json()["questions"][0]["turns"]] == [1, 2, 3]


def test_ch2_a_wrong_turn_attaches_as_waiting_for_facts(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k, verdict="wrong" if k == 2 else "right") for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    _plain(rig, draft, 1)

    response = _attach(rig, draft, 2, 2, REFS[1])

    assert response.status_code == 200, response.text
    turns = response.json()["questions"][0]["turns"]
    assert (turns[1]["needs_facts"], turns[1]["expected_answer"], turns[1]["graded_by"]) == (True, None, None)


def test_ch2_an_unknown_parent_or_a_run_answer_is_refused_and_nothing_is_written(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)

    no_parent = _attach(rig, draft, 1, 2, REFS[1])
    assert no_parent.status_code == 422 and no_parent.json()["detail"].startswith("edits[0].question_id")

    _plain(rig, draft, 1)

    def run_answer(settings, token, ref, **kw):
        raise live.LiveAskNotConversation()

    monkeypatch.setattr(live, "conversation_turn_for_caller", run_answer)
    refused = _attach(rig, draft, 2, 2, REFS[1])
    assert refused.status_code == 422 and refused.json()["detail"].startswith("edits[0].observation_ref")
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 2


async def test_ch2_add_questions_refuses_the_text_of_a_live_follow_up_in_this_session(monkeypatch):
    """The agent's add is refused in words, so no separate question can be added for a turn asked live."""
    async def no_write(*args, **kwargs):
        raise AssertionError("a refused add must not reach the draft")

    monkeypatch.setattr(draft_tools, "_edit", no_write)
    session = ChatSession(session_id="c" * 32, owner="42", draft_id="d-1", draft_revision=1, live_follow_ups=[TURNS[1]])

    result = await draft_tools.run("add_questions", {"questions": [{"question": f"  {TURNS[1]} "}]}, session)

    assert result["error"] == "live_follow_up"
    assert "follow-up" in result["message"]


async def test_ch2_a_bulk_add_with_a_live_follow_up_is_refused_too():
    session = ChatSession(session_id="c" * 32, owner="42", draft_id="d-1", draft_revision=1, live_follow_ups=[TURNS[2]])
    many = [{"question": f"Question {k}?"} for k in range(draft_tools.BULK_ADD_MAX)] + [{"question": TURNS[2]}]

    result = await draft_tools.run("add_questions", {"questions": many}, session)

    assert result["error"] == "live_follow_up" and "confirm" not in result


async def test_ch2_a_live_follow_up_ask_is_remembered_once_and_turn_one_is_not(monkeypatch):
    def read(settings, token, ref, **kw):
        question_id = "q1.cabc12.t2" if ref == ANSWER else "q1"
        return {"ref": ref, "question_id": question_id, "question": TURNS[1] if ref == ANSWER else TURNS[0]}

    monkeypatch.setattr(notes.live_ask, "read_answer_for_caller", read)
    session = ChatSession(session_id="c" * 32, owner="42")
    follow_up = ChatNote.model_validate({"kind": "live_asked", "question_id": "q1.cabc12.t2", "observation_ref": ANSWER})
    turn_one = ChatNote.model_validate({"kind": "live_asked", "question_id": "q1", "observation_ref": REFS[1]})

    await notes.apply(session, [follow_up], user_token="tok")
    await notes.apply(session, [follow_up], user_token="tok")
    await notes.apply(session, [turn_one], user_token="tok")

    assert session.live_follow_ups == [TURNS[1]]


def test_ch2_the_live_follow_up_texts_survive_a_session_read_back():
    session = ChatSession(session_id="c" * 32, owner="42", live_follow_ups=[TURNS[1]])

    back = ChatSession.from_state({"session_id": "c" * 32, "owner": "42"}, None, session.state())

    assert back.live_follow_ups == [TURNS[1]]
