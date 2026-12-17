"""CV1 item G : a conversation's
turn's ground truth is edited in the draft as one edit with ``turn`` (contract api 1.204): edit names the item
and the turn, and changes that turn's expected answer, facts or sources. The item's own fields and the other turns are
unchanged; a single question, a turn out of range, or a turn's personas or question are refused, naming the field.
The rig is test_g1e_benchmarks' (fake draft store and datasets); the held turns are test_adr113_drafts_conversation's.
"""

from __future__ import annotations

from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_adr113_drafts_conversation import REFS, TURNS, _held, _turn
from backend.tests.test_ch2_turn_attach import _attach, _plain
from backend.tests.test_g1e_benchmarks import _draft, _edit, rig  # noqa: F401 - rig is a fixture


def _conversation(rig, monkeypatch):  # noqa: F811
    """A draft holding one conversation item q1 of two turns, turn 1 and turn 2 each with its own ground truth."""
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    assert _plain(rig, draft, 1, expected="Turn one answer").status_code == 200
    response = _attach(rig, draft, 2, 2, REFS[1])
    assert response.status_code == 200, response.text
    return draft, 3


def _turn_edit(rig, draft, revision, turn, **fields):  # noqa: F811
    return _edit(rig, draft, revision, {"op": "edit", "question_id": "q1", "turn": turn, **fields})


def test_cv1_g_an_edit_with_a_turn_changes_only_that_turn_s_ground_truth(rig, monkeypatch):  # noqa: F811
    draft, revision = _conversation(rig, monkeypatch)
    before = [dict(t) for t in rig.drafts.rows[draft["draft_id"]]["questions"][0]["turns"]]

    response = _turn_edit(rig, draft, revision, 2, expected_answer="Corrected turn two answer.",
                          expected_facts=["2025 is the year"])

    assert response.status_code == 200, response.text
    (question,) = response.json()["questions"]
    assert question["turns"][1]["expected_answer"] == "Corrected turn two answer."
    assert question["turns"][1]["expected_facts"] == ["2025 is the year"]
    assert question["turns"][0] == before[0]  # turn 1 is untouched
    assert (question["question"], question["expected_answer"], question["expected_facts"]) == (TURNS[0], None, [])


def test_cv1_g_a_turn_s_sources_are_edited_and_its_grade_is_dropped_as_a_person_s_edit(rig, monkeypatch):  # noqa: F811
    draft, revision = _conversation(rig, monkeypatch)
    source = {"kind": "table_or_metric_view", "ref": "main.syn.flight_ops", "name": "Flight ops"}

    response = _turn_edit(rig, draft, revision, 2, expected_sources=[source])

    assert response.status_code == 200, response.text
    turn = response.json()["questions"][0]["turns"][1]
    assert turn["expected_sources"] == [source]
    assert turn["graded_by"] is None  # a person's edit: no verdict kept it (as a single question's edit)


def test_cv1_g_a_turn_out_of_range_is_refused_with_nothing_written(rig, monkeypatch):  # noqa: F811
    draft, revision = _conversation(rig, monkeypatch)
    response = _turn_edit(rig, draft, revision, 3, expected_answer="x")
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].turn")
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == revision


def test_cv1_g_a_single_question_has_no_turns_to_edit(rig):  # noqa: F811
    draft = _draft(rig)
    assert _plain(rig, draft, 1, expected="One answer").status_code == 200
    response = _turn_edit(rig, draft, 2, 1, expected_answer="x")
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].turn")


def test_cv1_g_a_turn_has_no_personas_or_question_of_its_own_to_edit(rig, monkeypatch):  # noqa: F811
    draft, revision = _conversation(rig, monkeypatch)
    response = _turn_edit(rig, draft, revision, 2, personas={"analyst": None})
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].personas")
    response = _turn_edit(rig, draft, revision, 2, question="Changed question")
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].question")


def test_cv1_g_a_turn_s_expected_answer_keeps_its_bound(rig, monkeypatch):  # noqa: F811
    from backend.services.genie_one_eval_drafts import EXPECTED_ANSWER_MAX_CHARS

    draft, revision = _conversation(rig, monkeypatch)
    response = _turn_edit(rig, draft, revision, 2, expected_answer="x" * (EXPECTED_ANSWER_MAX_CHARS + 1))
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].expected_answer")
