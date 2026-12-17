"""L2 Bug A: a question set's ref maps to the REAL scope_id, not to the lossy scope key.

A scope's key is its scope_id with ``-`` written as ``_`` (contracts.run.scope_key). A generated benchmark's dataset
names the key (``benchmark_persona_walk__b1``), so the start used ``persona_walk`` as the scope ID: the access read
(scopes.group_unreadable) found no scope and the personas' asking groups (personas.role_groups) found nothing, for every
hyphenated scope. The start now maps the ref through the scopes table (keys.scope_holder) to ``persona-walk``.
"""

from __future__ import annotations

from types import SimpleNamespace

from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes

BENCHMARK_REF = "main.genie_one_eval.benchmark_persona_walk__b1"
DATASET_REF = "main.genie_one_eval.dataset_persona_walk__v0a1b2c3d"
SETTINGS = SimpleNamespace(configured=True)


def _holder(monkeypatch, scope_ids):
    """keys.scope_holder as the scopes table would answer it: the scope whose key matches, else None."""
    def holder(settings, key):
        return next((s for s in scope_ids if s.replace("-", "_") == key), None)
    monkeypatch.setattr(keys, "scope_holder", holder)


def test_l2_a_a_hyphenated_benchmark_ref_maps_to_the_real_scope_id(monkeypatch):
    _holder(monkeypatch, ["persona-walk", "finance"])
    assert asking.scope_of(SETTINGS, BENCHMARK_REF) == "persona-walk"


def test_l2_a_a_dataset_ref_maps_to_the_real_scope_id_too(monkeypatch):
    _holder(monkeypatch, ["persona-walk"])
    assert asking.scope_of(SETTINGS, DATASET_REF) == "persona-walk"


def test_l2_a_a_ref_with_no_scope_or_no_holder_maps_to_none(monkeypatch):
    _holder(monkeypatch, ["finance"])
    assert asking.scope_of(SETTINGS, BENCHMARK_REF) is None
    assert asking.scope_of(SETTINGS, "/Volumes/main/genie_one_eval/question_sets/other.yaml") is None


def test_l2_a_b_the_start_reads_access_and_personas_by_the_real_scope_id(monkeypatch):
    _holder(monkeypatch, ["persona-walk"])
    read_scopes, role_scopes = [], []

    def unreadable(settings, scope_id, group, scope_version):
        read_scopes.append(scope_id)
        return []

    monkeypatch.setattr(scopes, "group_unreadable", unreadable)
    # The start reads the benchmark's pinned scope version (here the benchmark's items name version 1)
    monkeypatch.setattr(scopes, "benchmark_scope_version", lambda settings, scope_id, benchmark_version: 1)
    monkeypatch.setattr(personas, "role_groups", lambda settings, scope_id: role_scopes.append(scope_id) or ["ops-team"])
    monkeypatch.setattr(scopes, "scope_asking_group", lambda settings, named, key: ("finance-analysts", "chosen"))
    monkeypatch.setattr(router, "_check_asking", lambda settings, request, picks: (picks, None))

    asks, refusal = router._start_asking(SETTINGS, None, None, BENCHMARK_REF)
    assert refusal is None
    assert role_scopes == ["persona-walk"]
    assert router._asking_group_unreadable(SETTINGS, BENCHMARK_REF, asks) is None
    assert read_scopes == ["persona-walk"]
    assert [group for group, _ in asks] == ["finance-analysts", "ops-team"]
