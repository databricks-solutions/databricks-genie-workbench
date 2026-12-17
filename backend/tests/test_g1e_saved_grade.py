"""A re-run of a saved benchmark marks where the judges disagree with the grade the person
gave when saving (api 1.111: QuestionResult and QuestionDetail saved_grade and disagrees).

- A Chat question saved Right (accept_answer) or graded Wrong and saved with facts carries that grade in its record;
  a draft reopened from the version keeps the Wrong grade.
- A run of the version reads each question's saved grade once from the version's records, says whether the grader is
  the caller, and flags where the answer verdict (rules/answer.py) differs.
- A generated benchmark's run and an ungraded question carry none.

The rig is test_g1e_benchmarks' (fake warehouse, drafts store and MLflow datasets). Synthetic data only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import CATALOG, MEMBER, RUN_A, SCHEMA, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _save, rig  # noqa: F401 - rig is a fixture
from genie_one_eval.datasets import mlflow_uc

REF = f"{CATALOG}.{SCHEMA}.benchmark_finance_checks__b1"
OBS = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b:q-right:1"


@pytest.fixture
def saved(rig, monkeypatch):
    """Version 1 of finance_checks, saved from Chat: q-right accepted Right, q-wrong graded Wrong with facts, q-plain
    ungraded. The saver is Databricks user 42."""
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda settings, token, ref, **kw: {
        "final_answer": "Net revenue was 3.9 million dollars.", "citations": [], "trace_id": "tr-1",
        "assessment_id": "a-1", "graded_by": "42"})
    draft = _draft(rig)
    _edit(rig, draft, 1, _add("q-right"), _add("q-wrong", needs_facts=True), _add("q-plain", expected_answer="About 4 million."))
    _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-right", "observation_ref": OBS},
          {"op": "edit", "question_id": "q-wrong", "expected_facts": ['the region was "EMEA"']})
    assert _save(rig, draft, 3).json()["question_set_ref"] == REF
    return draft


def _run(rig, *, verdicts):
    """A finished run of REF; ``verdicts`` maps a question to its correctness (pass | fail) or facts_match fail."""
    w = rig.warehouse
    w.create_runs_table()
    w.create_job_tables()
    w.insert("runs", run_id=RUN_A, question_set_ref=REF, question_set_version="e3b0" * 16, status="succeeded",
             phase="publish", triggered_by="member@example.com", eval_identity="app", repeats=1,
             started_at="2026-12-04T10:00:00+00:00", finished_at="2026-12-04T10:09:00+00:00")
    for qid, verdict in verdicts.items():
        facts = qid == "q-wrong"
        expectations = ({"expected_facts": ['the region was "EMEA"']} if facts
                        else {"expected_answer": "Net revenue was 3.9 million dollars."})
        w.insert("questions", run_id=RUN_A, question_id=qid, kind="target", question=f"Question {qid}?",
                 expectations_json=json.dumps({"schema_version": 1, **expectations}))
        if facts and verdict == "fail":
            rows = [("facts_match", "fail", "expected_value_missing", None)]
        elif facts:
            rows = [("facts_match", "not_evaluable", "values_found", None), ("correctness", "pass", None, {"verdicts": {"1": "pass"}})]
        else:
            rows = [("correctness", verdict, None, {"verdicts": {"1": verdict}})]
        for check_id, outcome, reason, evidence in rows:
            w.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id=check_id, outcome=outcome, reason=reason,
                     grader_kind="ai" if check_id == "correctness" else "exact",
                     evidence_json=None if evidence is None else json.dumps(evidence))


def _grades(rig) -> dict[str, tuple]:
    detail = rig.get(f"/runs/{RUN_A}", headers=MEMBER)
    assert detail.status_code == 200, detail.text
    return {q["question_id"]: (q["saved_grade"], q["disagrees"]) for q in detail.json()["questions"]}


def test_a_re_run_of_a_saved_version_marks_where_the_judges_disagree_with_the_saved_grade(rig, saved):
    _run(rig, verdicts={"q-right": "fail", "q-wrong": "fail", "q-plain": "pass"})
    assert _grades(rig) == {
        "q-right": ({"verdict": "right", "graded_by_you": True}, True),   # saved Right, the judges say wrong
        "q-wrong": ({"verdict": "wrong", "graded_by_you": True}, False),  # saved Wrong with facts, the judges agree
        "q-plain": (None, False),                                         # never graded: nothing to compare
    }
    one = rig.get(f"/runs/{RUN_A}/questions/q-right", headers=MEMBER).json()
    assert (one["saved_grade"], one["disagrees"]) == ({"verdict": "right", "graded_by_you": True}, True)


def test_another_persons_saved_grade_is_not_theirs(rig, saved, monkeypatch):
    _run(rig, verdicts={"q-right": "pass"})
    monkeypatch.setattr(live, "principal_id", lambda token: "43")
    assert _grades(rig)["q-right"] == ({"verdict": "right", "graded_by_you": False}, False)


def test_q17_a_versions_items_carry_the_saved_grade_wrong_included(rig, saved):
    """(chat-3u): the Benchmarks screen's items read the grade the record was saved with, so a question
    graded Wrong and saved with facts says so, as Chat does."""
    response = rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER)
    assert response.status_code == 200, response.text
    items = {i["question_id"]: i for i in response.json()}
    assert items["q-wrong"]["saved_grade"] == {"verdict": "wrong", "graded_by_you": True}
    assert items["q-right"]["saved_grade"] == {"verdict": "right", "graded_by_you": True}
    assert items["q-plain"]["saved_grade"] is None


def test_a_draft_reopened_from_the_version_keeps_the_wrong_grade(rig, saved):
    reopened = _draft(rig, name="finance checks again", benchmark_id="finance_checks")
    by_id = {q["id"]: q for q in reopened["questions"]}
    assert by_id["q-wrong"]["needs_facts"] is True and by_id["q-right"]["graded_by"] == "42"
    assert by_id["q-plain"]["needs_facts"] is False


def test_a_generated_benchmarks_run_carries_no_saved_grade_and_reads_no_dataset(rig, monkeypatch):
    """No authored benchmark holds the key, so the dataset is a generated one (its scope's): never read here."""
    def never(name):
        raise AssertionError("a generated run's records are not read for saved grades")

    rig.warehouse.create_contract_tables("benchmarks")
    monkeypatch.setattr(mlflow_uc, "benchmark_records", never)
    _run(rig, verdicts={"q-right": "fail"})
    assert _grades(rig) == {"q-right": (None, False)}
