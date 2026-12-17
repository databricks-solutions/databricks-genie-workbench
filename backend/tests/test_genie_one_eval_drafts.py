"""The draft question set (api 1.86).

A draft lives in Lakebase only (the app's genie schema). save writes its benchmark's next version as an MLflow
dataset (test_g1e_benchmarks.py), no longer a YAML file. The Lakebase store is a fake here (the seam
``drafts._lakebase_store``). Nothing falls back to memory: with no Lakebase the draft routes answer 503 (see
test_no_lakebase_refuses_every_draft_route)."""

from __future__ import annotations

import copy

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.services import lakebase
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    MEMBER,
    OTHER,
    g1e,
)


class FakeDraftStore:
    """The store's contract, in memory: insert, get, and a compare-and-set replace on the revision."""

    def __init__(self):
        self.rows: dict[str, dict] = {}

    async def insert(self, row: dict) -> None:
        self.rows[row["draft_id"]] = copy.deepcopy(row)

    async def get(self, draft_id: str):
        row = self.rows.get(draft_id)
        return None if row is None else copy.deepcopy(row)

    async def replace(self, draft_id: str, expected_revision: int, questions: list, updated_at) -> bool:
        row = self.rows.get(draft_id)
        if row is None or row["revision"] != expected_revision:
            return False
        row.update(questions=copy.deepcopy(questions), revision=row["revision"] + 1, updated_at=updated_at)
        return True

    async def experiment_keys(self, except_draft):
        return {r["experiment_key"] for d, r in self.rows.items() if d != except_draft and r.get("experiment_key")}

    async def set_experiment_key(self, draft_id, key):
        self.rows[draft_id]["experiment_key"] = key


@pytest.fixture
def evaluators(g1e, monkeypatch):
    """The rig with the evaluation group configured: MEMBER is in it, OTHER is not."""
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    return g1e


@pytest.fixture
def store(monkeypatch) -> FakeDraftStore:
    fake = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    return fake


def _question(qid="q-net-revenue", **extra) -> dict:
    body = {"question_id": qid, "op": "add", "question": "What was net revenue last quarter?"}
    body.update(extra)
    return body


def _create(evaluators, headers=MEMBER, name="finance revenue checks") -> dict:
    response = evaluators.post("/question-sets/drafts", json={"name": name}, headers=headers)
    assert response.status_code == 201, response.text
    return response.json()


def _edit(evaluators, draft_id, revision, edits, headers=MEMBER):
    return evaluators.post(f"/question-sets/drafts/{draft_id}/edits", json={"revision": revision, "edits": edits},
                    headers=headers)


def _save(evaluators, draft_id, revision, headers=MEMBER):
    return evaluators.post(f"/question-sets/drafts/{draft_id}/save", json={"revision": revision}, headers=headers)


# --- ownership and revisions -------------------------------------------------------------------------

def test_create_returns_an_empty_draft_at_revision_1_owned_by_the_caller(evaluators, store):
    draft = _create(evaluators)
    assert draft["owner"] == "member@example.com"
    assert draft["revision"] == 1
    assert draft["questions"] == []
    assert store.rows[draft["draft_id"]]["owner"] == "member@example.com"


def test_only_the_owner_reads_a_draft_anyone_else_is_404_even_an_admin(evaluators, store):
    draft = _create(evaluators)
    path = f"/question-sets/drafts/{draft['draft_id']}"
    assert evaluators.get(path, headers=MEMBER).status_code == 200
    assert evaluators.get(path, headers=ADMIN).status_code == 404  # an admin is not the owner
    assert evaluators.get(path, headers=OTHER).status_code == 403  # outside the group: the gate, before the owner check


def test_another_user_cannot_edit_or_save_a_draft(evaluators, store):
    draft = _create(evaluators)
    assert _edit(evaluators, draft["draft_id"], 1, [_question()], headers=ADMIN).status_code == 404
    assert _save(evaluators, draft["draft_id"], 1, headers=ADMIN).status_code == 404
    assert store.rows[draft["draft_id"]]["revision"] == 1


def test_an_edit_writes_the_next_revision_and_a_stale_one_is_409_with_nothing_written(evaluators, store):
    draft = _create(evaluators)
    first = _edit(evaluators, draft["draft_id"], 1, [_question()])
    assert first.status_code == 200, first.text
    assert first.json()["revision"] == 2
    stale = _edit(evaluators, draft["draft_id"], 1, [_question("q-other")])
    assert stale.status_code == 409
    assert stale.json()["detail"] == "stale_revision"
    row = store.rows[draft["draft_id"]]
    assert row["revision"] == 2
    assert [q["id"] for q in row["questions"]] == ["q-net-revenue"]


def test_save_on_a_stale_revision_is_409(evaluators, store):
    draft = _create(evaluators)
    _edit(evaluators, draft["draft_id"], 1, [_question()])
    assert _save(evaluators, draft["draft_id"], 1).status_code == 409


# --- the fact rule, both faces -----------------------------------------------------------------------

def test_an_uncheckable_fact_is_refused_naming_the_field_and_nothing_is_written(evaluators, store):
    draft = _create(evaluators)
    response = _edit(evaluators, draft["draft_id"], 1,
                     [_question(expected_facts=["the top region is EMEA"])])
    assert response.status_code == 422
    assert response.json()["detail"].startswith("questions[0].expected_facts[0]: ")
    assert store.rows[draft["draft_id"]]["revision"] == 1


def test_a_checkable_fact_is_accepted(evaluators, store):
    draft = _create(evaluators)
    response = _edit(evaluators, draft["draft_id"], 1,
                     [_question(expected_facts=["net revenue last quarter was 3.9 million"])])
    assert response.status_code == 200, response.text
    assert response.json()["questions"][0]["expected_facts"] == ["net revenue last quarter was 3.9 million"]


def test_edit_remove_and_unknown_question_ids(evaluators, store):
    draft = _create(evaluators)
    _edit(evaluators, draft["draft_id"], 1, [_question()])
    assert _edit(evaluators, draft["draft_id"], 2, [{"op": "remove", "question_id": "nope"}]).status_code == 422
    assert _edit(evaluators, draft["draft_id"], 2, [{"op": "edit", "question_id": "nope", "question": "x?"}]).status_code == 422
    removed = _edit(evaluators, draft["draft_id"], 2, [{"op": "remove", "question_id": "q-net-revenue"}])
    assert removed.status_code == 200
    assert removed.json()["questions"] == []


# --- save (the benchmark's next version, test_g1e_benchmarks.py) ------------------------------

def test_a_draft_with_no_question_does_not_save(evaluators, store):
    draft = _create(evaluators)
    response = _save(evaluators, draft["draft_id"], 1)
    assert response.status_code == 422
    assert "questions" in response.json()["detail"]


# --- Lakebase only ----------------------------------------------------------------------------------

def test_no_lakebase_refuses_every_draft_route_and_keeps_nothing(evaluators, monkeypatch):
    monkeypatch.setattr(lakebase, "_lakebase_available", False)
    monkeypatch.setattr(lakebase, "_pool", None)
    created = evaluators.post("/question-sets/drafts", json={"name": "finance revenue checks"}, headers=MEMBER)
    assert created.status_code == 503
    assert created.json()["detail"] == "Drafts need Lakebase, which isn't connected"
    draft_id = "0" * 32
    assert evaluators.get(f"/question-sets/drafts/{draft_id}", headers=MEMBER).status_code == 503
    assert _edit(evaluators, draft_id, 1, [_question()]).status_code == 503
    assert _save(evaluators, draft_id, 1).status_code == 503
    assert not evaluators.ws.uploads


def test_ensure_table_creates_the_draft_table_in_the_genie_schema(monkeypatch):
    statements: list[str] = []

    class _Conn:
        async def execute(self, sql, *args):
            statements.append(" ".join(sql.split()))

    class _Acquire:
        async def __aenter__(self):
            return _Conn()

        async def __aexit__(self, *exc):
            return False

    class _Pool:
        def acquire(self):
            return _Acquire()

    import asyncio

    monkeypatch.setattr(lakebase, "_lakebase_available", True)
    monkeypatch.setattr(lakebase, "_pool", _Pool())
    asyncio.run(drafts.ensure_table())
    joined = " ".join(statements)
    assert "CREATE TABLE IF NOT EXISTS genie.question_set_drafts" in joined
    assert "draft_id TEXT PRIMARY KEY" in joined


def test_ensure_table_without_lakebase_does_nothing(monkeypatch):
    import asyncio

    monkeypatch.setattr(lakebase, "_lakebase_available", False)
    monkeypatch.setattr(lakebase, "_pool", None)
    asyncio.run(drafts.ensure_table())  # no error, no statement


# --- the public refusals (Chat's names) ----------------------------------------------------

def test_the_public_refusals_are_named_classes_with_their_statuses():
    assert drafts.DraftNotFound().status == 404
    assert drafts.StaleRevision().status == 409
    assert drafts.DraftsUnavailable().status == 503
    invalid = drafts.DraftInvalid("questions[0].expected_facts[0]", "must name a number")
    assert invalid.status == 422
    assert invalid.field == "questions[0].expected_facts[0]"
    assert invalid.detail == "questions[0].expected_facts[0]: must name a number"
    for cls in (drafts.DraftNotFound, drafts.StaleRevision, drafts.DraftInvalid, drafts.DraftsUnavailable):
        assert issubclass(cls, drafts.DraftError)
