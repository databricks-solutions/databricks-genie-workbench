"""a draft's input bounds, one check in the drafts core (question_set draft.bounds).

A question is at most 2,000 characters, the one question bound for the whole product (a question asked live can always
be saved). An expected answer is at most 16,000, a fact 1,000, at most 50 facts, a draft at most 1,000 questions. Each
refusal is 422 naming the field and the limit in words; a CSV row over a bound is refused alone, its report naming the
column. Only the fields an edit sets are held to them, and only a change that adds questions to the draft's size.
Synthetic only."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from backend.models import LiveAskRequest
from backend.services import genie_one_eval_drafts as drafts
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import FakeDraftStore

FACT = "net revenue last quarter was about 3.9 million"  # checkable: it holds a figure


@pytest.fixture
def rig(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    store = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: store)
    g1e.drafts = store
    return g1e


def _draft(rig) -> dict:
    response = rig.post("/question-sets/drafts", json={"name": "finance checks"}, headers=MEMBER)
    assert response.status_code == 201, response.text
    return response.json()


def _edit(rig, draft, revision, edits):
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/edits", json={"revision": revision, "edits": edits},
                    headers=MEMBER)


def _add(qid="q-1", question="What was net revenue last quarter?", **extra) -> dict:
    return {"op": "add", "question_id": qid, "question": question, **extra}


def _stored(n: int) -> list[dict]:
    return [{"id": f"q-{i}", "question": f"What was net revenue in week {i}?", "expected_answer": None,
             "expected_facts": [], "expected_sources": [], "expected_tools": [], "origin": "chat", "needs_facts": False,
             "graded_by": None, "verdict_trace_id": None, "verdict_assessment_id": None, "personas": {}} for i in range(n)]


def _refused(response, field: str, limit: str):
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert detail.startswith(f"{field}: ") and limit in detail, detail


def test_the_live_ask_and_the_draft_share_one_question_bound(rig):
    longest = LiveAskRequest.model_fields["question"].metadata
    bound = next(m.max_length for m in longest if getattr(m, "max_length", None) is not None)
    assert bound == 2000
    with pytest.raises(ValidationError):
        LiveAskRequest(question="x" * (bound + 1))
    draft = _draft(rig)
    assert _edit(rig, draft, 1, [_add(question="Q" * bound)]).status_code == 200
    _refused(_edit(rig, draft, 2, [_add("q-2", "Q" * (bound + 1))]), "edits[0].question", "2,000 characters")


@pytest.mark.parametrize("extra,field,limit", [
    ({"expected_answer": "A" * 16001}, "edits[0].expected_answer", "16,000 characters"),
    ({"expected_facts": [FACT + " " + "x" * 1000]}, "edits[0].expected_facts[0]", "1,000 characters"),
    ({"expected_facts": [f"{FACT} in week {i}" for i in range(51)]}, "edits[0].expected_facts", "50 facts"),
    ({"personas": {"cfo": {"expect": "answer", "expected_answer": "A" * 16001}}},
     "edits[0].personas.cfo.expected_answer", "16,000 characters"),
])
def test_each_bound_is_a_422_naming_the_field_and_the_limit_and_nothing_is_written(rig, extra, field, limit):
    draft = _draft(rig)
    _refused(_edit(rig, draft, 1, [_add(**extra)]), field, limit)
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_values_at_the_bounds_are_kept(rig):
    draft = _draft(rig)
    response = _edit(rig, draft, 1, [_add(expected_answer="A" * 16000, expected_facts=[f"{FACT} in week {i}" for i in range(50)])])
    assert response.status_code == 200, response.text


def test_a_draft_holds_at_most_1000_questions_but_a_larger_one_is_still_corrected(rig):
    draft = _draft(rig)
    rig.drafts.rows[draft["draft_id"]]["questions"] = _stored(1000)
    _refused(_edit(rig, draft, 1, [_add("q-new")]), "questions", "1,000 questions")
    rig.drafts.rows[draft["draft_id"]]["questions"] = _stored(1001)  # e.g. opened from a large generated benchmark
    fixed = _edit(rig, draft, 1, [{"op": "edit", "question_id": "q-3", "expected_answer": "About 3.9 million."}])
    assert fixed.status_code == 200, fixed.text


def test_a_stored_question_over_a_bound_never_blocks_an_edit_of_another_field(rig):
    draft = _draft(rig)
    long = _stored(1)
    long[0]["question"] = "Q" * 2500  # stored before the bound
    rig.drafts.rows[draft["draft_id"]]["questions"] = long
    response = _edit(rig, draft, 1, [{"op": "edit", "question_id": "q-0", "expected_answer": "About 3.9 million."}])
    assert response.status_code == 200, response.text


def _upload(rig, draft, revision, text: str):
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/csv?revision={revision}", content=text.encode(),
                    headers={**MEMBER, "Content-Type": "text/csv"})


def test_a_csv_row_over_a_bound_is_refused_alone_naming_the_column_and_the_limit(rig):
    draft = _draft(rig)
    body = _upload(rig, draft, 1, "question,expected_answer\n"
                                  f"{'Q' * 2001},\n"
                                  f"What was revenue?,{'A' * 16001}\n"
                                  "How many orders shipped?,About 12 thousand.\n").json()
    assert [r["status"] for r in body["rows"]] == ["refused", "refused", "added"]
    assert body["rows"][0]["reason"].startswith("question: ") and "2,000 characters" in body["rows"][0]["reason"]
    assert body["rows"][1]["reason"].startswith("expected_answer: ") and "16,000 characters" in body["rows"][1]["reason"]
    assert "Q" * 50 not in str(body["rows"])  # never the cell's text


def test_a_csv_into_a_full_draft_says_which_rows_went_over(rig):
    draft = _draft(rig)
    rig.drafts.rows[draft["draft_id"]]["questions"] = _stored(999)
    body = _upload(rig, draft, 1, "question\nWhat was revenue?\nHow many orders shipped?\n").json()
    assert [r["status"] for r in body["rows"]] == ["added", "refused"]
    assert "1,000 questions" in body["rows"][1]["reason"]
