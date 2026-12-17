"""(review of the draft routes: save, CSV import, accept_answer): a failure that isn't one of the draft's own
refusals (the draft store, the warehouse or MLflow raising outside them) answers 502 naming the step and the failure's
class, as every other Genie One Eval route does, never a bare 500 and never the failure's message. Synthetic only."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 (the fixture)

DRAFT = "0123456789abcdef0123456789abcdef"
SECRET = "lakebase-host.internal refused the login for app-sp"


def _broken(*args, **kwargs):
    async def fail():
        raise ConnectionError(SECRET)

    return fail()


@pytest.mark.parametrize("method,path,body", [
    ("get", f"/question-sets/drafts/{DRAFT}", None),
    ("post", f"/question-sets/drafts/{DRAFT}/save", {"revision": 1}),
    ("post", f"/question-sets/drafts/{DRAFT}/edits", {"revision": 1, "edits": [{"op": "remove", "question_id": "q1"}]}),
])
def test_a_draft_routes_unexpected_failure_is_a_502_naming_its_class_only(g1e, monkeypatch, method, path, body):  # noqa: F811
    for name in ("read_draft", "save_draft", "edit_draft"):
        monkeypatch.setattr(drafts, name, _broken)
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER's group
    g1e.client.raise_server_exceptions = False
    response = g1e.get(path, headers=MEMBER) if method == "get" else g1e.post(path, json=body, headers=MEMBER)
    assert response.status_code == 502, response.text
    assert "ConnectionError" in response.json()["detail"] and SECRET not in response.text
