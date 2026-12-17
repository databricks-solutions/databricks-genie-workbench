"""(review): one person is one draft owner on both faces. Chat names its caller by the forwarded email
lowercased (agent_runtime.caller_of); the eval router names them by the header as sent (_caller). A mixed-case
forwarded email made a Chat draft 404 in the panel's own routes, and a panel draft "no such draft" to Chat's notes.
The drafts core now compares owners as the same person: case and surrounding space aside. Synthetic only."""

from __future__ import annotations

import asyncio

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_keys as keys
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests.test_genie_one_eval_drafts import FakeDraftStore

AS_SENT = "Jane.Doe@Example.com"  # the router's caller: the header as forwarded
AS_CHAT = "jane.doe@example.com"  # Chat's caller: the same header, lowercased


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh-1")


def _no_benchmarks(monkeypatch) -> None:
    """Creating a draft checks its key against the scopes and benchmarks (MX-1 G2): none exist in these fakes."""
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: None)
    monkeypatch.setattr(keys, "benchmark_holds", lambda settings, key: False)


def test_a_draft_one_face_made_is_the_same_persons_on_the_other(monkeypatch):
    fake = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    _no_benchmarks(monkeypatch)
    chats = asyncio.run(drafts.create_draft(_settings(), AS_CHAT, "Chat questions"))
    panels = asyncio.run(drafts.create_draft(_settings(), AS_SENT, "finance checks"))
    assert asyncio.run(drafts.read_draft(_settings(), chats.draft_id, AS_SENT)).draft_id == chats.draft_id
    assert asyncio.run(drafts.read_draft(_settings(), panels.draft_id, AS_CHAT)).draft_id == panels.draft_id


def test_another_person_is_still_not_the_owner(monkeypatch):
    fake = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    _no_benchmarks(monkeypatch)
    draft = asyncio.run(drafts.create_draft(_settings(), AS_SENT, "finance checks"))
    try:
        asyncio.run(drafts.read_draft(_settings(), draft.draft_id, "john.doe@example.com"))
    except drafts.DraftNotFound:
        return
    raise AssertionError("another person read the draft")
