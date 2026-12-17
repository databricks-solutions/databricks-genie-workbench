"""The Benchmarks screen's reads (api 1.103): when each benchmark's latest version was saved, its questions by
origin, and whether an item's grader is the caller. The rig is test_g1e_benchmarks'."""

from __future__ import annotations

from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _save, _scope, rig  # noqa: F401 - rig is a fixture


def test_the_list_shows_when_the_latest_version_was_saved_and_its_questions_by_origin(rig):
    _scope(rig, benchmark_version=1)
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(), _add("q-orders", question="How many orders shipped?", origin="csv"),
          _add("q-margin", question="What was gross margin?", origin="csv"))
    _save(rig, draft, 2)
    listed = {b["benchmark_id"]: b for b in rig.get("/benchmarks", headers=MEMBER).json()}
    authored, generated = listed["finance_checks"], listed["finance_revenue"]
    assert authored["origin_counts"] == {"chat": 1, "csv": 2, "generated": 0, "corrected": 0}
    assert authored["saved_at"] is not None
    assert generated["origin_counts"] == {"chat": 0, "csv": 0, "generated": 1, "corrected": 0}
    assert generated["saved_at"] is not None


def test_a_benchmark_with_no_version_has_no_saved_time_or_counts(rig):
    rig.post("/benchmarks", json={"name": "empty checks"}, headers=MEMBER)
    (listed,) = rig.get("/benchmarks", headers=MEMBER).json()
    assert (listed["saved_at"], listed["origin_counts"]) == (None, None)


def test_an_item_says_whether_the_caller_graded_it(rig, monkeypatch):
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda settings, token, ref, **kw: {
        "final_answer": "Net revenue was 3.9 million dollars.", "citations": [], "trace_id": "tr-1",
        "assessment_id": "a-1", "graded_by": "42"})
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(), _add("q-other", question="How many orders shipped?"))
    _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": "r:q:1"})
    _save(rig, draft, 3)
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    items = {i["question_id"]: i for i in rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()}
    assert items["q-net-revenue"]["graded_by_you"] is True
    assert items["q-other"]["graded_by_you"] is False
    monkeypatch.setattr(live, "principal_id", lambda token: "43")
    items = {i["question_id"]: i for i in rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()}
    assert items["q-net-revenue"]["graded_by_you"] is False
