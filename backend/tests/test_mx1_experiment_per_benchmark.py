"""MX-1 (gaps G1 to G4), the backend's side: a run records the benchmark key its experiment is named by, read by the
one reader's rule (benchmarks.run_key, the same grouping GET /benchmarks lists by); a dataset of an imported version
records its file's key (file_of_version); reserved names are taken; Chat's asks outside any benchmark use chat.asks."""

from __future__ import annotations

import asyncio
import hashlib
from types import SimpleNamespace

import pytest

from backend.models import QuestionSetInfo
from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_question_sets as question_sets
from genie_one_eval.contracts.run import ASKS_KEY, imported_key

DRAFT = "0123456789abcdef0123456789abcdef"
LEGACY = f"/Volumes/main/genie_one_eval/question_sets/draft-{DRAFT}-r2.yaml"
PLAIN = "/Volumes/main/genie_one_eval/question_sets/finance-revenue.yaml"
SETTINGS = SimpleNamespace(catalog="main", schema="genie_one_eval")
SHA = hashlib.sha256(b"the file").hexdigest()


def _info(ref: str, version: str | None, error: str | None = None) -> QuestionSetInfo:
    return QuestionSetInfo(ref=ref, name=ref.rsplit("/", 1)[-1], scope=None, kind=None, question_count=None,
                           version=version, error=error)


def test_a_legacy_chat_file_takes_its_authored_benchmarks_key(monkeypatch):
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: {"benchmark_id": key} if key == "airline" else None)
    assert benchmarks.run_key(SETTINGS, LEGACY, {DRAFT: "airline"}) == "airline"


def test_a_legacy_file_whose_draft_names_no_listed_benchmark_is_its_own_imported_set(monkeypatch):
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: None)  # the target is gone
    assert benchmarks.run_key(SETTINGS, LEGACY, {DRAFT: "airline"}) == imported_key(LEGACY)
    assert benchmarks.run_key(SETTINGS, LEGACY, None) == imported_key(LEGACY)  # the drafts store unreadable


def test_an_imported_set_takes_its_imported_key(monkeypatch):
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: pytest.fail("no draft, no row read"))
    assert benchmarks.run_key(SETTINGS, PLAIN, {}) == imported_key(PLAIN)


def test_a_dataset_of_an_imported_version_is_its_files_key(monkeypatch):
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [
        _info(PLAIN, SHA), _info("/Volumes/main/genie_one_eval/question_sets/other.yaml", "f" * 64)])
    name = f"main.genie_one_eval.dataset_finance_revenue__v{SHA[:8]}"
    assert benchmarks.file_of_version(SETTINGS, name) == PLAIN
    assert benchmarks.file_of_version(SETTINGS, name + "__must_never_break") == PLAIN


def test_a_dataset_no_listed_file_has_is_left_to_the_engine(monkeypatch):
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(PLAIN, SHA, error="file: bad")])
    assert benchmarks.file_of_version(SETTINGS, f"main.genie_one_eval.dataset_finance_revenue__v{SHA[:8]}") is None


def test_a_plain_or_generated_dataset_lists_no_file(monkeypatch):
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: pytest.fail("a plain name lists no file"))
    assert benchmarks.file_of_version(SETTINGS, "main.genie_one_eval.dataset_finance_revenue") is None
    assert benchmarks.file_of_version(SETTINGS, "main.genie_one_eval.benchmark_airline__b2") is None


def test_a_volume_that_cant_be_listed_leaves_the_dataset_its_own_key(monkeypatch):
    def unlisted(settings):
        raise RuntimeError("no volume")

    monkeypatch.setattr(question_sets, "_list_files", unlisted)
    assert benchmarks.file_of_version(SETTINGS, f"main.genie_one_eval.dataset_finance_revenue__v{SHA[:8]}") is None


def test_the_router_records_the_set_key_for_a_legacy_file(monkeypatch):
    async def targets(draft_ids):
        return {d: "airline" for d in draft_ids}

    monkeypatch.setattr(drafts, "draft_targets", targets)
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: {"benchmark_id": key} if key == "airline" else None)
    assert asyncio.run(router._run_key(SETTINGS, LEGACY)) == "airline"


def test_the_router_records_nothing_for_a_plain_dataset(monkeypatch):
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [])
    assert asyncio.run(router._run_key(SETTINGS, "main.genie_one_eval.dataset_finance_revenue")) is None


def test_an_imported_set_key_is_reserved_against_an_authored_benchmark(monkeypatch):
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: None)
    monkeypatch.setattr(keys, "benchmark_holds", lambda settings, key: False)
    assert keys.key_taken(SETTINGS, imported_key(PLAIN))
    assert keys.key_taken(SETTINGS, ASKS_KEY)
    assert not keys.key_taken(SETTINGS, "chat")  # a benchmark may be named Chat; its key is chat, not chat.asks


def test_chats_asks_outside_any_benchmark_use_the_reserved_key():
    assert live.SCOPE == ASKS_KEY == "chat.asks"
