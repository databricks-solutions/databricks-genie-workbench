"""The Owners section's read (api 1.156; Accepted). It was the Setup
page's Owners setting (AC-WI-M3-22.7 and 22.9, api 1.70, uc 1.35, : source 3).

GET /owners reads the Domains list (GET /api/2.0/domains) with the caller's own token, so the platform decides what
the caller sees: a curator sees every domain, drafts included, and anyone else what the platform lets them. Each
domain shows its own Business and Technical owners, named when the caller's directory read finds them ("an owner the
app can't name" otherwise), with its Catalog Explorer link. The app's added owners (scope_owner_entries) are
retired: listed once to set in Catalog Explorer, they grant nothing, and nothing adds or ends one. Synthetic only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_owner_entries as entries
from backend.services import genie_one_eval_scope_owners as owners
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import ADMIN, MEMBER, g1e  # noqa: F401 - g1e is a fixture
from genie_one_eval.scope_ownership import Viewer

DOMAIN, KEY = "dom-finance", "syn_finance"
OWNER = "owner@example.com"
SCOPE = "syn-finance"
HOST = "https://workspace.example.test"
LISTED = [{"domain_id": DOMAIN, "tag_key": KEY, "name": "Synthetic finance",
           "business_owner_ids": ["111", "222"], "technical_owner_ids": ["333"]},
          {"domain_id": "dom-draft", "tag_key": "syn_draft", "name": "Draft"}]
NAMES = {"111": "fin-leads", "333": "data-eng"}  # 222 resolves to nothing the caller can read


@pytest.fixture
def rig(g1e, monkeypatch):  # noqa: F811
    g1e.warehouse.create_contract_tables("scope_owner_entries", "scopes")
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER's group
    g1e.listed = list(LISTED)
    g1e.reads = []

    def caller_domains():
        g1e.reads.append("domains")
        if isinstance(g1e.listed, Exception):
            raise g1e.listed
        return list(g1e.listed)

    monkeypatch.setattr(entries, "_caller_domains", caller_domains)
    monkeypatch.setattr(entries, "_caller_names", lambda ids: {i: NAMES.get(i) for i in ids})
    monkeypatch.setattr(entries, "_host", lambda: HOST)
    return g1e


def _list(rig, headers=MEMBER):
    response = rig.get("/owners", headers=headers)
    assert response.status_code == 200, response.text
    return response.json()


def _entry(rig, **over):
    row = {"entry_id": "5f0c3c9a-8f4e-4a1b-9c2d-1e2f3a4b5c6d", "domain_id": DOMAIN, "tag_key": KEY,
           "principal_kind": "user", "principal": OWNER, "added_by": "admin@example.com",
           "added_at": "2026-11-20T10:00:00+00:00", "expires_at": None, "ended_by": None, "ended_at": None, **over}
    rig.warehouse.insert("scope_owner_entries", **row)
    return row


def test_q26k_the_owners_read_lists_the_callers_domains_with_their_owners_and_catalog_explorer_link(rig):
    listed = _list(rig)
    assert rig.reads == ["domains"]  # one read, as the caller
    assert listed["domains_readable"] is True and listed["domains_unreadable"] is None
    finance, draft = listed["domains"]
    assert (finance["domain_id"], finance["tag_key"], finance["name"]) == (DOMAIN, KEY, "Synthetic finance")
    assert finance["business_owners"] == [{"id": "111", "name": "fin-leads"}, {"id": "222", "name": None}]
    assert finance["technical_owners"] == [{"id": "333", "name": "data-eng"}]
    assert finance["catalog_explorer_url"] == f"{HOST}/one/discover/domains/{DOMAIN}"
    # The platform showed this caller a draft domain (a curator): it's listed, with no owners set.
    assert (draft["business_owners"], draft["technical_owners"]) == ([], [])


@pytest.mark.parametrize("failure, reason", [(entries.UserTokenMissing("user_token"), "no_user_token"),
                                             (PermissionError("domains refused"), "refused")])
def test_q26k_a_domains_list_the_caller_cant_read_says_why_and_lists_none(rig, failure, reason):
    rig.listed = failure
    listed = _list(rig)
    assert (listed["domains_readable"], listed["domains"], listed["domains_unreadable"]) == (False, None, reason)


def test_q26k_the_retired_entries_are_listed_once_and_grant_nothing(rig):
    _entry(rig)
    listed = _list(rig)
    assert [e["principal"] for e in listed["entries"]] == [OWNER]
    _scope(rig, (KEY,))
    assert _owns(OWNER) is False  # source 3 is retired: an entry never owns a scope
    assert _owns("creator@example.com") is True


@pytest.mark.parametrize("path", ["/owners", "/owners/5f0c3c9a-8f4e-4a1b-9c2d-1e2f3a4b5c6d/end"])
def test_q26k_nothing_adds_or_ends_an_owner_entry(rig, path):
    body = {"domain_id": DOMAIN, "principal_kind": "user", "principal": OWNER}
    response = rig.post(path, json=body, headers=ADMIN)
    assert response.status_code in (404, 405), response.text
    assert rig.warehouse.rows("scope_owner_entries") == []


# --- GET /config: each owner source's state --------------------------------------


def test_q26k_config_names_the_owner_sources_without_the_retired_setting(rig):
    response = rig.get("/config", params={"refresh": "true"}, headers=ADMIN)
    assert response.status_code == 200, response.text
    sources = {s["source"]: (s["state"], s["reason"]) for s in response.json()["owner_sources"]}
    assert list(sources) == ["owners_list", "domain_owners", "creator"]
    assert sources["domain_owners"] == ("out", "domains_scope_missing")


# --- the one owner read --------------------------------------------------------------------------------


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="main", schema="g1e", job_id=1, warehouse_id="wh-1")


def _scope(rig, keys: tuple[str, ...]):
    resolution = {"schema_version": 1, "scope_version": 1, "excluded": [], "assets": [
        {"ref": f"main.fin.t{i}", "kind": "table", "included_because": [{"via": "domain", "ref": key}]}
        for i, key in enumerate(keys)]}
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=1, created_by="creator@example.com",
                         created_at="2026-11-01T09:00:00+00:00", definition_json=json.dumps({"owners": []}),
                         resolved_assets_json=json.dumps(resolution))


def _owns(user: str, groups=frozenset()) -> bool:
    return owners.scope_owner_viewer(_settings(), SCOPE, Viewer(user=user, groups=frozenset(groups)))
