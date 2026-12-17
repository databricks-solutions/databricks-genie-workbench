"""Chat request p (api 1.89): GET /question-sets/drafts lists the caller's own drafts, newest first.

Owner-only: nobody else's draft is ever listed, an admin's included. Without Lakebase it answers 503. The Lakebase
store is the draft tests' fake, with ``list_for`` added. Synthetic data only.
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.services import lakebase
from backend.tests._g1e_fakes import ADMIN, MEMBER, contract, validate_against
from backend.tests.test_genie_one_eval_drafts import (  # noqa: F401 - the rig and helpers are the draft tests'
    FakeDraftStore,
    _create,
    _edit,
    _question,
    evaluators,
    g1e,
)


class ListingStore(FakeDraftStore):
    """The draft store's contract, plus ``list_for``: the owner's rows, newest first, as summaries."""

    async def list_for(self, owner: str, limit: int) -> list[dict]:
        rows = sorted((r for r in self.rows.values() if r["owner"] == owner), key=lambda r: r["updated_at"],
                      reverse=True)
        return [{"draft_id": r["draft_id"], "name": r["name"], "revision": r["revision"],
                 "saved_revision": r.get("saved_revision"),
                 "question_count": len(r["questions"]), "updated_at": r["updated_at"]} for r in rows[:limit]]


@pytest.fixture
def listing(monkeypatch) -> ListingStore:
    """One store for the test: every request reads and writes the same drafts."""
    fake = ListingStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    return fake


def _listing(evaluators) -> list[dict]:
    response = evaluators.get("/question-sets/drafts", headers=MEMBER)
    assert response.status_code == 200, response.text
    return response.json()


def test_the_list_is_the_callers_own_drafts_only_an_admins_are_not_listed(evaluators, listing):
    mine = _create(evaluators, headers=MEMBER, name="mine")
    _create(evaluators, headers=ADMIN, name="admins")

    listed = _listing(evaluators)

    assert [d["draft_id"] for d in listed] == [mine["draft_id"]]


def test_the_list_is_newest_first_and_takes_a_limit(evaluators, listing):
    first = _create(evaluators, headers=MEMBER, name="first")
    second = _create(evaluators, headers=MEMBER, name="second")
    third = _create(evaluators, headers=MEMBER, name="third")

    assert [d["draft_id"] for d in _listing(evaluators)] == [third["draft_id"], second["draft_id"], first["draft_id"]]
    limited = evaluators.get("/question-sets/drafts?limit=2", headers=MEMBER)
    assert [d["draft_id"] for d in limited.json()] == [third["draft_id"], second["draft_id"]]


def test_a_summary_carries_the_question_count_and_no_questions_and_matches_the_contract(evaluators, listing):
    draft = _create(evaluators, headers=MEMBER, name="finance revenue checks")
    assert _edit(evaluators, draft["draft_id"], 1, [_question("q1"), _question("q2")]).status_code == 200

    [summary] = _listing(evaluators)

    assert (summary["name"], summary["revision"], summary["question_count"]) == ("finance revenue checks", 2, 2)
    assert "questions" not in summary and "owner" not in summary
    validate_against(contract("api/openapi.yaml"), "DraftSummary", summary)


def test_only_the_exact_saved_revision_needs_a_fresh_draft_for_another_calculation(evaluators, listing):  # noqa: F811 - fixture
    draft = _create(evaluators, headers=MEMBER, name="Sales")
    key = draft["draft_id"]
    assert _listing(evaluators)[0]["revision_saved"] is False
    listing.rows[key]["saved_revision"] = 1
    assert _listing(evaluators)[0]["revision_saved"] is True
    assert _edit(evaluators, key, 1, [_question("q1")]).status_code == 200
    assert _listing(evaluators)[0]["revision_saved"] is False


def test_a_draft_read_says_whether_its_exact_revision_is_saved_and_matches_the_contract(evaluators, listing):  # noqa: F811 - fixture
    """api 1.227: the read carries the summary's revision_saved, so a Save reply of base_version is confirmable."""
    key = _create(evaluators, headers=MEMBER, name="Sales")["draft_id"]

    def read() -> dict:
        response = evaluators.get(f"/question-sets/drafts/{key}", headers=MEMBER)
        assert response.status_code == 200, response.text
        validate_against(contract("api/openapi.yaml"), "Draft", response.json())
        return response.json()

    assert read()["revision_saved"] is False
    listing.rows[key]["saved_revision"] = 1
    assert read()["revision_saved"] is True
    edited = _edit(evaluators, key, 1, [_question("q1")])
    assert edited.status_code == 200 and edited.json()["revision_saved"] is False
    assert read()["revision_saved"] is False


def test_an_empty_list_is_empty_not_an_error(evaluators, listing):
    assert _listing(evaluators) == []


def test_no_lakebase_the_list_answers_503(evaluators, monkeypatch):
    monkeypatch.setattr(lakebase, "_lakebase_available", False)
    monkeypatch.setattr(lakebase, "_pool", None)

    response = evaluators.get("/question-sets/drafts", headers=MEMBER)

    assert response.status_code == 503
    assert response.json()["detail"] == "Drafts need Lakebase, which isn't connected"
