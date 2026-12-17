"""One scope-owner read for the backend. scope_owner_viewer: the scope's newest version's
owners list, its creator, or an admin; an owners list that can't be read grants nothing (fail closed). Its callers
(benchmarks.is_owner, the estate map's check) keep a wiring test each. Behaviour only. Synthetic names only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_scope_owners as owners
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the rig
from genie_one_eval.scope_ownership import Viewer

SCOPE = "syn-sales"
CREATOR = "creator@example.com"


@pytest.fixture
def rig(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables("scopes")
    return g1e


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="main", schema="g1e", job_id=1, warehouse_id="wh-1")


def _scope(rig, version: int = 1, *, owners_list=None, creator: str = CREATOR, raw: str | None = None):
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=version, created_by=creator, created_at=f"2026-11-0{version}T09:00:00+00:00",
                         definition_json=raw if raw is not None else json.dumps({"owners": owners_list or []}))


def _may(viewer: Viewer | None) -> bool:
    return owners.scope_owner_viewer(_settings(), SCOPE, viewer)


def test_the_creator_owns_the_scope(rig):
    _scope(rig)
    assert _may(Viewer(user=CREATOR)) is True


def test_a_listed_user_owns_it_and_anyone_else_does_not(rig):
    _scope(rig, owners_list=["user:listed@example.com"])
    assert _may(Viewer(user="listed@example.com")) is True
    assert _may(Viewer(user="other@example.com")) is False


def test_a_listed_group_owns_it_through_its_members(rig):
    _scope(rig, owners_list=["group:syn-curators"])
    assert _may(Viewer(user="member@example.com", groups=frozenset({"syn-curators"}))) is True
    assert _may(Viewer(user="member@example.com", groups=frozenset({"users"}))) is False


def test_an_admin_owns_every_scope_even_one_with_no_row(rig):
    assert _may(Viewer(user="admin@example.com", is_admin=True)) is True
    assert _may(Viewer(user="member@example.com")) is False  # no row: nobody else


def test_the_newest_version_decides(rig):
    _scope(rig, 1, owners_list=["user:former@example.com"])
    _scope(rig, 2, owners_list=["user:current@example.com"])
    assert _may(Viewer(user="current@example.com")) is True
    assert _may(Viewer(user="former@example.com")) is False


@pytest.mark.parametrize("raw", ["not json", "[1, 2]", '{"owners": 7}'])
def test_an_owners_list_it_cant_read_grants_nothing_but_the_creator_still_owns(rig, raw):
    _scope(rig, raw=raw)
    assert _may(Viewer(user="listed@example.com")) is False
    assert _may(Viewer(user=CREATOR)) is True


def test_no_viewer_or_no_name_owns_nothing(rig):
    _scope(rig)
    assert _may(None) is False
    assert _may(Viewer(user="")) is False


# --- the callers' wiring ---------------------------------------------------------------------------------------------


def test_a_generated_benchmarks_owner_check_is_the_one_read(monkeypatch):
    seen = []
    monkeypatch.setattr(owners, "scope_owner_viewer", lambda settings, scope_id, viewer: seen.append(scope_id) or True)
    benchmark = type("B", (), {"source": "generated", "scope_id": SCOPE})()
    assert benchmarks.is_owner(_settings(), benchmark, Viewer(user="anyone@example.com")) is True
    assert seen == [SCOPE]


def test_the_estate_maps_owner_check_is_the_one_read(monkeypatch):
    from backend.services import genie_one_eval_estate as estate

    seen = []
    monkeypatch.setattr(owners, "scope_owner_viewer", lambda settings, scope_id, viewer: seen.append(scope_id) or False)
    assert estate.may_read_estate(_settings(), SCOPE, Viewer(user="anyone@example.com")) is False
    assert seen == [SCOPE]


def test_an_authored_benchmark_needs_no_scope_read(monkeypatch):
    monkeypatch.setattr(owners, "scope_owner_viewer", lambda *a: pytest.fail("no scope to read"))
    benchmark = type("B", (), {"source": "authored", "scope_id": None})()
    assert benchmarks.is_owner(_settings(), benchmark, Viewer(user="anyone@example.com")) is True
