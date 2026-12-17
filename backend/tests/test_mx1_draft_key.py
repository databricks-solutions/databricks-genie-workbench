"""MX-1 G2, option A (mlflow_conventions experiment.key.draft): a draft's experiment key is fixed when the draft is created,
checked against scopes, benchmarks, reserved keys and other drafts' keys; a live ask with a draft uses it, one with no
draft uses chat.asks; a retarget moves it for later asks only; an ask's question records the key it was asked under."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_genie_one_eval_drafts import FakeDraftStore
from genie_one_eval.contracts.run import ASKS_KEY

SETTINGS = SimpleNamespace(catalog="main", schema="genie_one_eval", experiment_folder="/Users/x/genie-one-eval")
OWNER = "member@example.com"
NOW = datetime(2026, 12, 6, 9, tzinfo=UTC)


class _Store(FakeDraftStore):
    async def set_target(self, draft_id, benchmark_id, base_version, saved_revision):
        self.rows[draft_id].update(benchmark_id=benchmark_id, base_version=base_version, saved_revision=saved_revision)


@pytest.fixture
def store(monkeypatch) -> FakeDraftStore:
    fake = _Store()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: None)
    monkeypatch.setattr(keys, "benchmark_holds", lambda settings, key: False)
    return fake


def _create(name: str, benchmark_id: str | None = None):
    return asyncio.run(drafts.create_draft(SETTINGS, OWNER, name, benchmark_id=benchmark_id))


def _seed(store: FakeDraftStore, draft_id: str, **extra) -> None:
    row = {"draft_id": draft_id, "name": "legacy", "owner": OWNER, "revision": 1, "questions": [], "created_at": NOW,
           "updated_at": NOW, "benchmark_id": None, "base_version": None, "saved_revision": None, **extra}
    store.rows[draft_id] = row


def test_a_new_draft_takes_its_names_key_at_creation(store):
    draft = _create("Finance Checks")
    assert store.rows[draft.draft_id]["experiment_key"] == "finance_checks"


def test_a_second_draft_of_the_same_name_takes_the_suffixed_key(store):
    first = _create("Finance Checks")
    second = _create("Finance Checks")
    key = store.rows[second.draft_id]["experiment_key"]
    assert key == f"finance_checks_{second.draft_id[:8]}" and key != store.rows[first.draft_id]["experiment_key"]


def test_a_scope_or_a_reserved_key_holding_the_name_is_taken(store, monkeypatch):
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: "finance-checks" if key == "finance_checks" else None)
    draft = _create("Finance Checks")
    assert store.rows[draft.draft_id]["experiment_key"] == f"finance_checks_{draft.draft_id[:8]}"
    imported = f"set_{hashlib.sha256(b'x').hexdigest()[:12]}"  # an imported set's key is reserved
    other = _create(imported)
    assert store.rows[other.draft_id]["experiment_key"] != imported


def test_both_keys_held_is_a_409_and_nothing_is_stored(store, monkeypatch):
    draft_id = "0123456789abcdef0123456789abcdef"
    fresh = benchmarks.draft_key_candidates("Finance Checks", draft_id)[1]
    monkeypatch.setattr(keys, "scope_holder",
                        lambda settings, key: "finance-checks" if key in ("finance_checks", fresh) else None)
    with pytest.raises(drafts.DraftError) as refused:
        asyncio.run(drafts._fresh_draft_key(SETTINGS, store, "Finance Checks", draft_id))
    assert refused.value.status == 409
    assert refused.value.detail == f"benchmark_exists: scope finance-checks already holds the key {fresh}"


def test_a_draft_opened_from_a_benchmark_takes_that_benchmarks_key(store, monkeypatch):
    monkeypatch.setattr(drafts, "_opened_from", lambda settings, benchmark_id, viewer: (1, []))
    draft = _create("anything", benchmark_id="airline")
    assert store.rows[draft.draft_id]["experiment_key"] == "airline"


def test_an_ask_with_a_draft_uses_its_key_and_a_legacy_draft_takes_one_once(store):
    _seed(store, "a" * 32, experiment_key="finance_checks")
    assert asyncio.run(drafts.experiment_key_for_ask(SETTINGS, "a" * 32, OWNER)) == "finance_checks"
    _seed(store, "b" * 32, benchmark_id="airline")  # a row from before the column, saved into a benchmark
    assert asyncio.run(drafts.experiment_key_for_ask(SETTINGS, "b" * 32, OWNER)) == "airline"
    _seed(store, "c" * 32)  # from before both: takes its name's key at its first ask, stored
    assert asyncio.run(drafts.experiment_key_for_ask(SETTINGS, "c" * 32, OWNER)) == "legacy"
    assert store.rows["c" * 32]["experiment_key"] == "legacy"


def test_an_ask_by_anyone_else_is_refused_as_an_unknown_draft(store):
    _seed(store, "a" * 32, experiment_key="finance_checks")
    with pytest.raises(drafts.DraftNotFound):
        asyncio.run(drafts.experiment_key_for_ask(SETTINGS, "a" * 32, "someone@example.com"))


def test_a_retarget_moves_the_key_for_later_asks(store, monkeypatch):
    _seed(store, "a" * 32, experiment_key="finance_checks", revision=1)
    monkeypatch.setattr(drafts, "_opened_from", lambda settings, benchmark_id, viewer: (1, []))
    monkeypatch.setattr(benchmarks, "read", lambda settings, key: SimpleNamespace(source="authored"))
    asyncio.run(drafts.retarget_draft(SETTINGS, "a" * 32, 1, "airline", OWNER))
    assert store.rows["a" * 32]["experiment_key"] == "airline"


def test_retargeting_to_none_takes_a_fresh_key_not_its_own_old_one(store):
    _seed(store, "a" * 32, experiment_key="finance_checks", name="Finance Checks", benchmark_id="airline", revision=1)
    asyncio.run(drafts.retarget_draft(SETTINGS, "a" * 32, 1, None, OWNER))
    assert store.rows["a" * 32]["experiment_key"] == "finance_checks"  # its own key is free to take again


def test_the_draft_key_never_reaches_the_api_reply(store):
    draft = _create("Finance Checks")
    assert "experiment_key" not in draft.model_dump()


def test_an_ask_with_no_draft_is_asked_under_chat_asks_and_the_question_records_it():
    config = live.with_experiment_key({"mode": "interactive"}, "ask-1", ASKS_KEY)
    assert config[live.EXPERIMENT_KEYS] == {"ask-1": ASKS_KEY}
    assert live.with_experiment_key(config, "ask-2", "finance_checks")[live.EXPERIMENT_KEYS] == {
        "ask-1": ASKS_KEY, "ask-2": "finance_checks"}


def test_a_missing_trace_is_re_read_from_the_key_its_question_was_asked_under(monkeypatch):
    import json

    import backend.services.genie_one_eval_store as store_module

    config = live.with_experiment_key({"mode": "interactive"}, "ask-1", "finance_checks")
    monkeypatch.setattr(store_module, "run_config", lambda settings, run_id: json.dumps(config))
    obs = SimpleNamespace(run_id="3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", question_id="ask-1")
    assert live._asked_under(SETTINGS, obs) == "finance_checks"
    assert live._asked_under(SETTINGS, SimpleNamespace(run_id=obs.run_id, question_id="ask-9")) == ASKS_KEY
