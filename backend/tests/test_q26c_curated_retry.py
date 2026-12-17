"""(pre-walk review 4.13; package/benchmark.yaml curated_version.identity and retry): a curated save whose
version was written but whose draft wasn't moved onto it (the draft store's set_target failed) is saved again from the
same draft and revision: the newest version names this draft and revision on its corrections, so the save answers it,
writing nothing. A newest version another save made is 409 stale_version as before. The draft identity is never shown.

The engine writes both halves of the version against the fake warehouse and datasets."""

from __future__ import annotations

import json

from backend.tests import test_g1e_generated_drafts as generated_drafts
from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests.test_g1e_benchmarks import rig  # noqa: F401 - a fixture
from backend.tests.test_g1e_generated_drafts import (
    ITEM,
    KEY,
    OWNER,
    _edit,
    _name,
    _open,
    _save,
)

curated = generated_drafts.generated


def _fail_set_target_once(app):
    real, failed = app.drafts.set_target, []

    async def set_target(*args):
        if not failed:
            failed.append(args)
            raise RuntimeError("the draft store dropped the connection")
        return await real(*args)

    app.drafts.set_target = set_target
    return failed


def _edited_draft(app) -> dict:
    draft = _open(app).json()
    assert _edit(app, draft, 1, {"op": "edit", "question_id": ITEM, "expected_answer": "1,204 orders shipped."}).status_code == 200
    return draft


def test_q26c_each_correction_names_the_draft_and_revision_that_saved_it(curated):
    draft = _edited_draft(curated)
    assert _save(curated, draft, 2).status_code == 200
    ((_, _, corrections),) = curated.curated
    assert (corrections[ITEM].draft_id, corrections[ITEM].draft_revision) == (draft["draft_id"], 2)


def test_q26c_a_save_retried_after_its_draft_wasnt_moved_answers_the_version_it_wrote(curated):
    draft = _edited_draft(curated)
    failed = _fail_set_target_once(curated)
    first = _save(curated, draft, 2)
    assert first.status_code >= 500 and failed  # the version is written; the draft still points at version 1
    assert curated.drafts.rows[draft["draft_id"]]["base_version"] == 1
    retried = _save(curated, draft, 2)
    assert retried.status_code == 200, retried.text
    assert (retried.json()["benchmark_id"], retried.json()["version"]) == (KEY, 2)
    assert retried.json()["question_set_ref"] == _name(2)
    assert len(curated.curated) == 1  # nothing written again
    row = curated.drafts.rows[draft["draft_id"]]
    assert (row["base_version"], row["saved_revision"]) == (2, 2)


def test_q26c_a_newest_version_another_save_made_is_still_409(curated):
    draft = _edited_draft(curated)
    other = _edited_draft(curated)
    assert _save(curated, other, 2).status_code == 200  # another draft saved version 2
    assert _save(curated, draft, 2).status_code == 409  # this draft's base is stale, and version 2 isn't its save
    assert len(curated.curated) == 1


def test_q26c_the_same_draft_at_another_revision_is_still_409(curated):
    draft = _edited_draft(curated)
    failed = _fail_set_target_once(curated)
    assert _save(curated, draft, 2).status_code >= 500 and failed
    again = _edit(curated, draft, 2, {"op": "edit", "question_id": ITEM, "expected_answer": "1,205 orders shipped."})
    assert again.status_code == 200, again.text
    assert _save(curated, draft, 3).status_code == 409  # version 2 is revision 2's save, not revision 3's


def test_q26c_the_draft_identity_is_never_shown_on_the_items(curated):
    draft = _edited_draft(curated)
    assert _save(curated, draft, 2).status_code == 200
    items = curated.get(f"/benchmarks/{KEY}/versions/2/items", headers=OWNER)
    assert items.status_code == 200, items.text
    text = json.dumps(items.json())
    assert "draft_id" not in text and "draft_revision" not in text
    assert [i["correction"]["expected_answer"] for i in items.json() if i["correction"]] == ["1,204 orders shipped."]
    # The scope's items route reads the same column through scopes._item: the API's ItemCorrection takes no draft.
    from backend.models import ItemCorrection
    from backend.services import genie_one_eval_scopes as scopes
    (row,) = [r for r in curated.warehouse.rows("benchmark_items") if r["benchmark_version"] == 2 and r["correction_json"]]
    shown = scopes._shown_correction(json.loads(row["correction_json"]))
    assert ItemCorrection.model_validate(shown).expected_answer == "1,204 orders shipped."
    assert scopes._shown_correction(None) is None
