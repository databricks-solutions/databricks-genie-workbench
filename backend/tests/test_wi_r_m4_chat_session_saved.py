"""Chat request m (api 1.88): ``ChatSession.saved`` mirrors the contract field for field."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from backend.models import ChatSession, ChatSessionSaved
from backend.tests._g1e_fakes import contract


def test_wi_r_m4_chat_session_fields_match_the_contract():
    schemas = contract("api/openapi.yaml")["components"]["schemas"]
    assert set(ChatSession.model_fields) == set(schemas["ChatSession"]["properties"])
    assert set(ChatSessionSaved.model_fields) == set(schemas["ChatSessionSaved"]["properties"])


def test_wi_r_m4_saved_is_null_before_a_save_and_the_draft_version_after():
    base = {"session_id": "c" * 32, "history": [], "draft_id": None, "run_ids": []}
    assert ChatSession(**base).saved is None
    assert "saved" not in ChatSession(**base).model_dump(exclude_none=True)
    assert ChatSession(**base, saved={"revision": 2, "question_set_ref": "ref"}).saved == ChatSessionSaved(
        revision=2, question_set_ref="ref")


@pytest.mark.parametrize("saved", [{"revision": 0, "question_set_ref": "r"}, {"revision": 1},
                                   {"revision": 1, "question_set_ref": "r", "extra": 1}])
def test_wi_r_m4_saved_rejects_what_the_contract_rejects(saved):
    with pytest.raises(ValidationError):
        ChatSessionSaved(**saved)
