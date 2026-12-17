"""phase 1b: a CSV of questions into a draft (question_set draft.csv, api importQuestionSetDraftCsv).

Each row is an add edit with origin csv through the draft's own check; a bad row is refused alone, with its row number and
a reason in words; a file that can't be read as a whole (too big, not UTF-8, no question column) is 422 and adds nothing.
The Lakebase draft store is test_g1e_benchmarks' fake."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_benchmark_csv as benchmark_csv
from backend.services import genie_one_eval_drafts as drafts
from backend.tests._g1e_fakes import MEMBER, OTHER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import FakeDraftStore


@pytest.fixture
def rig(g1e, monkeypatch):
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    store = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: store)
    g1e.drafts = store
    return g1e


def _draft(rig) -> dict:
    response = rig.post("/question-sets/drafts", json={"name": "finance checks"}, headers=MEMBER)
    assert response.status_code == 201, response.text
    return response.json()


def _upload(rig, draft, revision, content: bytes | str, headers=MEMBER):
    body = content.encode("utf-8") if isinstance(content, str) else content
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/csv?revision={revision}", content=body,
                    headers={**headers, "Content-Type": "text/csv"})


def test_rows_become_csv_questions_with_their_answers_and_sources(rig):
    draft = _draft(rig)
    csv_text = ("Question,Expected_Answer,EXPECTED_SOURCES,notes\n"
                "What was net revenue last quarter?,About 3.9 million dollars.,main.finance.revenue; agent:" + "a" * 32 + "\n"
                "\"How many orders shipped, by region?\",,\n")
    response = _upload(rig, draft, 1, "﻿" + csv_text)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["revision"] == 2
    assert [r["status"] for r in body["rows"]] == ["added", "added"]
    first, second = body["questions"]
    assert first["origin"] == "csv" and second["origin"] == "csv"
    assert first["expected_answer"] == "About 3.9 million dollars."
    assert first["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue", "name": "main.finance.revenue"},
                                         {"kind": "agent", "ref": "a" * 32}]
    assert second["question"] == "How many orders shipped, by region?"
    assert second["expected_answer"] is None and second["expected_sources"] == []
    assert [r["question_id"] for r in body["rows"]] == [first["id"], second["id"]]


def test_a_bad_row_is_refused_alone_with_its_row_number(rig):
    draft = _draft(rig)
    csv_text = ("question,expected_sources\n"
                "What was net revenue last quarter?,\n"
                ",main.finance.revenue\n"                       # row 2: no question
                "Which region grew most?,not a source\n"          # row 3: a source that can't be read
                "What was gross margin?,snippet:s-1\n"            # row 4:, a snippet is refused
                "What was net revenue last quarter?,\n")          # row 5: a duplicate of row 1
    body = _upload(rig, draft, 1, csv_text).json()
    rows = {r["row"]: r for r in body["rows"]}
    assert rows[1]["status"] == "added"
    assert {n for n, r in rows.items() if r["status"] == "refused"} == {2, 3, 4, 5}
    for n in (2, 3, 4, 5):
        assert rows[n]["reason"] and rows[n]["question_id"] is None
    assert "not a source" not in rows[3]["reason"]  # the reason names the column, never the cell
    assert "expected_sources" in rows[4]["reason"] and "s-1" not in rows[4]["reason"]
    assert [q["question"] for q in body["questions"]] == ["What was net revenue last quarter?"]


@pytest.mark.parametrize("content", [
    b"question\n" + b"x" * (benchmark_csv.MAX_BYTES + 1),
    b"question\n" + "\n".join(f"Question {i}?" for i in range(benchmark_csv.MAX_ROWS + 1)).encode(),
    "question\nWhat was net revenue?\n".encode("utf-16"),
    b"expected_answer\nAbout 3.9 million\n",
    b"",
])
def test_a_file_that_cant_be_read_as_a_whole_is_422_and_adds_nothing(rig, content):
    draft = _draft(rig)
    response = _upload(rig, draft, 1, content)
    assert response.status_code == 422, response.text
    assert isinstance(response.json()["detail"], str) and response.json()["detail"]
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_a_stale_revision_or_someone_elses_draft_adds_nothing(rig):
    draft = _draft(rig)
    assert _upload(rig, draft, 2, "question\nWhat was net revenue?\n").status_code == 409
    other = {**OTHER, "X-Forwarded-Groups": "users, genie-evaluators"}
    assert _upload(rig, draft, 1, "question\nWhat was net revenue?\n", headers=other).status_code == 404
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1
