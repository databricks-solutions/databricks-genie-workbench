"""phase 2b: a draft on a generated benchmark, saved as a curated version.

An owner of the scope opens a draft from the generated benchmark's newest version; an edit of an item's expected answer,
facts or sources is saved as that item's correction in the curated version N+1 (package/benchmark.yaml §11), never as a
fork: no question is added, removed or rewritten. Anyone else is 403, for the draft and the items alike. The store's
write is the engine's (generate/store.py store_curated_version), with a fake warehouse and MLflow."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.generate.store import dataset_record, item_row

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    CATALOG,
    MEMBER,
    SCHEMA,
    contract,
    g1e,
)
from backend.tests.test_g1e_benchmarks import NOW, rig  # noqa: F401 - rig is a fixture

OWNER = {"X-Forwarded-Groups": "users, genie-evaluators", "X-Forwarded-Email": "owner@example.com"}
SCOPE, KEY = "finance-revenue", "finance_revenue"
ITEM = "g-0000000000000001"
OTHER_ITEM = "g-0000000000000002"


def _name(n: int) -> str:
    return f"{CATALOG}.{SCHEMA}.benchmark_{KEY}__b{n}"


@pytest.fixture
def generated(rig, monkeypatch):  # noqa: F811
    rig.warehouse.create_contract_tables("scopes", "benchmark_items", "generate_runs")
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=1, definition_json="{}", created_by="owner@example.com",
                         created_at=NOW.isoformat())
    example = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]
    source = [{"kind": "metric_view", "ref": "main.sales.orders"}]
    example["golden_route"].update(asset_refs=source, accepted_sources=source)
    records = []
    for item_id, question in [(ITEM, "How many orders shipped?"), (OTHER_ITEM, "How many returns?")]:
        item = BenchmarkItem.model_validate({**example, "scope_id": SCOPE, "scope_version": 1, "item_id": item_id,
                                             "question": question, "benchmark_version": 1, "holdout": False})
        row = item_row(item, version=1, holdout=False)
        rig.warehouse.insert("benchmark_items", **{**row, "created_at": NOW.isoformat()})
        records.append(dataset_record(item))
    rig.datasets.by_name[_name(1)] = records
    rig.curated = []
    monkeypatch.setattr(scopes, "_sp", lambda: rig.ws)  # the hold's held check reads Jobs only for an old row

    publish = benchmarks.store_curated

    def store(settings, scope_id, version, corrections):
        rig.curated.append((scope_id, version, corrections))
        return publish(settings, scope_id, version, corrections)

    monkeypatch.setattr(benchmarks, "store_curated", store)
    return rig


def _open(rig, headers=OWNER):  # noqa: F811
    return rig.post("/question-sets/drafts", json={"name": "revenue fixes", "benchmark_id": KEY}, headers=headers)


def _edit(rig, draft, revision, *edits, headers=OWNER):  # noqa: F811
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/edits", json={"revision": revision, "edits": list(edits)},
                    headers=headers)


def _save(rig, draft, revision, headers=OWNER):  # noqa: F811
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/save", json={"revision": revision}, headers=headers)


def test_an_owner_opens_a_draft_from_the_generated_benchmarks_newest_version(generated):
    response = _open(generated)
    assert response.status_code == 201, response.text
    draft = response.json()
    assert (draft["benchmark_id"], draft["base_version"]) == (KEY, 1)
    assert [(q["id"], q["origin"]) for q in draft["questions"]] == [(ITEM, "generated"), (OTHER_ITEM, "generated")]
    assert draft["questions"][0]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.sales.orders"}]


def test_someone_who_isnt_an_owner_of_the_scope_gets_403_for_the_draft_and_the_items(generated):
    assert _open(generated, headers=MEMBER).status_code == 403
    assert generated.get(f"/benchmarks/{KEY}/versions/1/items", headers=MEMBER).status_code == 403
    items = generated.get(f"/benchmarks/{KEY}/versions/1/items", headers=OWNER)
    assert items.status_code == 200, items.text
    assert [(i["question_id"], i["origin"]) for i in items.json()] == [(ITEM, "generated"), (OTHER_ITEM, "generated")]


def test_an_edit_is_saved_as_the_items_correction_in_the_curated_version(generated):
    draft = _open(generated).json()
    edited = _edit(generated, draft, 1, {"op": "edit", "question_id": ITEM, "expected_answer": "1,204 orders shipped.",
                                         "expected_facts": ["1,204 orders shipped"]})
    assert edited.status_code == 200, edited.text
    saved = _save(generated, draft, 2)
    assert saved.status_code == 200, saved.text
    assert saved.json()["benchmark_id"] == KEY and saved.json()["version"] == 2
    ((scope_id, version, corrections),) = generated.curated
    assert (scope_id, version) == (SCOPE, 2)
    assert set(corrections) == {ITEM}  # the untouched item carries as generate wrote it
    fixed = corrections[ITEM]
    assert (fixed.expected_answer, fixed.expected_facts) == ("1,204 orders shipped.", ["1,204 orders shipped"])
    assert fixed.corrected_by == "owner@example.com"


@pytest.mark.parametrize("edit", [
    {"op": "add", "question_id": "q-new", "question": "What was gross margin?"},
    {"op": "remove", "question_id": ITEM},
    {"op": "edit", "question_id": ITEM, "question": "How many orders were cancelled?"},
])
def test_a_generated_question_is_never_added_removed_or_rewritten(generated, edit):
    draft = _open(generated).json()
    response = _edit(generated, draft, 1, edit)
    assert response.status_code == 422
    assert generated.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_a_save_while_generate_runs_or_on_a_stale_version_writes_nothing(generated, monkeypatch):
    draft = _open(generated).json()
    _edit(generated, draft, 1, {"op": "edit", "question_id": ITEM, "expected_answer": "1,204 orders shipped."})
    live = str(uuid.uuid4())  # a generate run's row, just started, no job run yet: it holds the scope
    generated.warehouse.insert("generate_runs", generate_run_id=live, scope_id=SCOPE, scope_version=1, plan_version=1,
                               status="queued", triggered_by="someone@example.com", started_at=datetime.now(UTC).isoformat())
    assert _save(generated, draft, 2).status_code == 409
    generated.warehouse.db.execute("UPDATE generate_runs SET status = 'succeeded' WHERE generate_run_id = ?", (live,))
    generated.warehouse.db.commit()
    generated.warehouse.insert(
        "benchmark_items", item_id=ITEM, scope_id=SCOPE, scope_version=1, benchmark_version=2,
        question="How many orders?", restatement="orders", item_kind="keyed", expect="answer", key_strength="governed",
        provenance="{}", pattern_id="orders:count", holdout=False, review="auto_qualified",
        qualification_json='{"state": "qualified"}', created_at=NOW.isoformat())  # a newer version landed
    assert _save(generated, draft, 2).status_code == 409
    assert generated.curated == []


CORRECTION = ('{"corrected_at": "2026-12-04T09:00:00Z", "corrected_by": "owner@example.com", "expected_answer": '
              '"1,204 orders shipped.", "expected_facts": [], "expected_sources": null}')


def test_a_curated_versions_items_show_their_correction_and_the_list_counts_them(generated):
    """A curated version's items are its carried items, so they count as generated; corrected says how many a
    person changed, and each corrected item's record item carries the correction."""
    for item_id, correction in ((ITEM, CORRECTION), (OTHER_ITEM, None)):
        generated.warehouse.insert(
            "benchmark_items", item_id=item_id, scope_id=SCOPE, scope_version=1, benchmark_version=2,
            question="How many orders?", restatement="orders", item_kind="keyed", expect="answer",
            key_strength="governed", provenance="{}", pattern_id="orders:count", holdout=False, review="auto_qualified",
            qualification_json='{"state": "qualified"}', created_at=NOW.isoformat(), correction_json=correction)
    generated.datasets.by_name[_name(2)] = generated.datasets.by_name[_name(1)]
    listed = {b["benchmark_id"]: b for b in generated.get("/benchmarks", headers=OWNER).json()}[KEY]
    assert listed["latest_version"] == 2
    assert listed["origin_counts"] == {"chat": 0, "csv": 0, "generated": 2, "corrected": 1}
    items = {i["question_id"]: i for i in generated.get(f"/benchmarks/{KEY}/versions/2/items", headers=OWNER).json()}
    assert items[ITEM]["correction"]["corrected_by"] == "owner@example.com"
    assert items[OTHER_ITEM]["correction"] is None
