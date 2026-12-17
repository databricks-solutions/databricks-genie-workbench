"""Exercise Chat's edit and save requests against the real draft service and offline benchmark store."""

import copy

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.tests import _g1e_fakes, test_g1e_benchmarks
from backend.tests._g1e_fakes import MEMBER
from backend.tests.test_adr113_drafts_conversation import (
    REFS,
    _add_conversation,
    _held,
    _turn,
)
from backend.tests.test_g1e_benchmarks import REF, _add, _answer, _draft, _edit, _save

# Register the same offline route fixtures as the benchmark screen tests.
g1e = _g1e_fakes.g1e
rig = test_g1e_benchmarks.rig


@pytest.mark.parametrize("clear_facts", [True, False])
def test_reopen_chat_question_replaces_only_the_reviewed_ground_truth_in_the_next_version(rig, monkeypatch, clear_facts):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(expected_answer="3.9 million", expected_facts=["3.9 million"]),
          _add("q-orders", question="How many orders shipped?", expected_answer="15"))
    first = _save(rig, draft, 2).json()
    before = copy.deepcopy(rig.datasets.by_name[first["question_set_ref"]])
    reopened = _draft(rig, benchmark_id="finance_checks")
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda *args, **kw: _answer(final_answer="4.2 million"))
    edits = [{"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF}]
    if clear_facts:
        edits.append({"op": "edit", "question_id": "q-net-revenue", "expected_facts": []})
    response = _edit(rig, reopened, 1, *edits)
    assert response.status_code == 200, response.text
    assert len(rig.datasets.writes) == 1
    second = _save(rig, reopened, 2, name=None).json()
    assert second["version"] == 2 and second["benchmark_id"] == first["benchmark_id"]
    assert rig.datasets.by_name[first["question_set_ref"]] == before
    records = rig.get("/benchmarks/finance_checks/versions/2/items", headers=MEMBER).json()
    by_id = {item["question_id"]: item for item in records}
    assert len(records) == 2 and by_id["q-orders"]["expected_answer"] == "15"
    changed = by_id["q-net-revenue"]
    assert changed["expected_answer"] == "4.2 million"
    assert changed["expected_facts"] == ([] if clear_facts else ["3.9 million"])
    assert changed["verdict_trace_id"] == "tr-1" and changed["saved_grade"]["verdict"] == "right"


def test_add_after_save_then_grade_after_save_preserves_both_snapshots(rig, monkeypatch):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add("q-orders", question="How many orders shipped?", expected_answer="15"))
    assert _save(rig, draft, 2).json()["version"] == 1
    assert _edit(rig, draft, 2, _add()).status_code == 200
    assert _save(rig, draft, 3, name=None).json()["version"] == 2
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda *args, **kw: _answer())
    review = {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF}
    assert _edit(rig, draft, 3, review).status_code == 200
    assert len(rig.datasets.writes) == 2
    assert _save(rig, draft, 4, name=None).json()["version"] == 3
    assert _save(rig, draft, 4, name=None).json()["version"] == 3
    assert len(rig.datasets.writes) == 3

    def items(version):
        result = rig.get(f"/benchmarks/finance_checks/versions/{version}/items", headers=MEMBER)
        return {item["question_id"]: item for item in result.json()}

    assert set(items(1)) == {"q-orders"}
    assert items(2)["q-net-revenue"]["expected_answer"] is None
    assert items(3)["q-net-revenue"]["expected_answer"] == _answer()["final_answer"]


@pytest.mark.parametrize("first_grade", ["right", "wrong", None])
def test_reopening_to_add_a_question_preserves_an_existing_conversation(rig, monkeypatch, first_grade):
    turns = {ref: _turn(n, tools=[{"tool": "orders"}]) for n, ref in enumerate(REFS, 1)}
    turns[REFS[0]] = _turn(1, verdict=first_grade)
    _held(monkeypatch, turns)
    draft = _draft(rig)
    assert _add_conversation(rig, draft, 1, goal="Compare sales").status_code == 200
    revision = 2
    if first_grade == "wrong":
        fix = {"op": "edit", "question_id": "conv-revenue", "turn": 1, "expected_facts": ["4.2 million"]}
        assert _edit(rig, draft, revision, fix).status_code == 200
        revision += 1
    first = _save(rig, draft, revision).json()
    (before,) = rig.datasets.by_name[first["question_set_ref"]]
    reopened = _draft(rig, benchmark_id=first["benchmark_id"])
    assert len(reopened["questions"][0]["turns"]) == 3
    assert _edit(rig, reopened, 1, _add()).status_code == 200
    second = _save(rig, reopened, 2, name=None).json()
    assert before in rig.datasets.by_name[second["question_set_ref"]]


@pytest.mark.parametrize("change_turn", [False, True])
def test_wrong_conversation_keeps_its_original_grader_only_when_unchanged(rig, monkeypatch, change_turn):
    turns = {ref: _turn(n) for n, ref in enumerate(REFS, 1)}
    turns[REFS[0]] = _turn(1, verdict="wrong")
    _held(monkeypatch, turns)
    monkeypatch.setattr(live, "principal_id", lambda *args, **kwargs: "42")
    draft = _draft(rig)
    assert _add_conversation(rig, draft, 1, goal="Compare sales").status_code == 200
    fix = {"op": "edit", "question_id": "conv-revenue", "turn": 1, "expected_facts": ["4.2 million"]}
    assert _edit(rig, draft, 2, fix, _add("q-extra", needs_facts=True, expected_facts=["42"])).status_code == 200

    def conversation(saved):
        return next(r for r in rig.datasets.by_name[saved["question_set_ref"]] if r["tags"].get("item_kind") == "conversation")

    first = _save(rig, draft, 3).json()
    assert conversation(first)["tags"]["graded_wrong_by"] == "42"
    monkeypatch.setattr(live, "principal_id", lambda *args, **kwargs: "99")
    reopened = _draft(rig, benchmark_id=first["benchmark_id"])
    edit = {**fix, "expected_facts": ["4.5 million"]} if change_turn else _add()
    assert _edit(rig, reopened, 1, edit).status_code == 200
    second = _save(rig, reopened, 2, name=None).json()
    assert conversation(second)["tags"].get("graded_wrong_by") == (None if change_turn else "42")


@pytest.mark.parametrize("other", ["absent", "remove", "correct", "unchanged"])
@pytest.mark.parametrize("saver", ["42", "99", None])
def test_wrong_conversation_in_the_same_draft_is_independent_of_another_question(rig, monkeypatch, other, saver):
    turns = {ref: _turn(n) for n, ref in enumerate(REFS, 1)}
    turns[REFS[1]] = _turn(2, verdict="wrong")
    _held(monkeypatch, turns)
    monkeypatch.setattr(live, "principal_id", lambda *args, **kwargs: "42")
    draft = _draft(rig)
    assert _add_conversation(rig, draft, 1).status_code == 200
    edits = [{"op": "edit", "question_id": "conv-revenue", "turn": 2, "expected_facts": ["4.2 million"]}]
    if other != "absent":
        edits.append(_add("q-extra", needs_facts=True, expected_facts=["42"]))
    corrected = _edit(rig, draft, 2, *edits)
    assert corrected.status_code == 200, corrected.text

    def conversation(revision):
        result = _save(rig, draft, revision)
        assert result.status_code == 200, result.text
        records = rig.datasets.by_name[result.json()["question_set_ref"]]
        return next(r for r in records if r["tags"].get("item_kind") == "conversation")

    original = copy.deepcopy(conversation(3))
    assert original["tags"].get("graded_wrong_by") == "42"
    monkeypatch.setattr(live, "principal_id", lambda *args, **kwargs: saver)
    change = {"remove": {"op": "remove", "question_id": "q-extra"},
              "correct": {"op": "edit", "question_id": "q-extra", "needs_facts": False}}.get(other, _add())
    assert _edit(rig, draft, 3, change).status_code == 200
    assert conversation(4) == original
