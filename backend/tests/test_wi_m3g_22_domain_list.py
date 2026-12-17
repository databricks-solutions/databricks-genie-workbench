""" (amended 2026-11-12): the By domain lens lists only the domains the app service principal's Domains
list returns (GET only, every page, P-01/P-02 shape) whose tag key is assigned to at least one asset this
workspace can see (table_tags, read as the app service principal). A domain the list doesn't return is never listed,
and nothing is listed as a domain from a tag name alone.

Fakes: the Domains list is the recorded shape (domains[] with domain_id, name, tag_key, parent_domain_id, ...,
next_page_token); table_tags is the tag-name rows the SP reads."""

from __future__ import annotations

import json
from types import SimpleNamespace

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import rig  # noqa: F401 - a fixture


def _domain(domain_id: str, tag_key: str, parent: str | None = None, *, subtitle: str = "",
            description: str = "synthetic") -> dict:
    """The recorded shape: ``name`` is the resource path (``domains/<id>``), never a display name; the name a
    person reads is the tag key (a sub-domain's is its path, ``Parent/Child``)."""
    return {"domain_id": domain_id, "name": f"domains/{domain_id}", "tag_key": tag_key, "description": description,
            "parent_domain_id": parent, "effective_draft": False, "icon": {"name": "synthetic"}, "subtitle": subtitle,
            "create_time": "2026-11-01T00:00:00Z", "update_time": "2026-11-01T00:00:00Z"}


def _domains_api(rig, *pages) -> list:
    """The Domains list as the SP sees it: page i for token ``t<i>``, page 0 for no token."""
    calls = []

    def do(method, path, query=None, **kwargs):
        calls.append((method, path, dict(query or {})))
        token = (query or {}).get("page_token")
        return pages[0 if token is None else int(token[1:])]

    rig.ws.api_client = SimpleNamespace(do=do)
    return calls


def _tag_names(rig, *names: str) -> None:
    """table_tags' distinct tag names, as the SP reads them; every other SQL read gets nothing."""
    def rows(settings, sql, params):
        return [{"tag_name": n} for n in names] if "table_tags" in sql else []

    rig.monkeypatch.setattr(scopes, "_system_rows", rows)


def _domain_options(rig) -> list[tuple[str, str, str]]:
    response = rig.get("/scopes/assets", params={"kind": "domain"})
    assert response.status_code == 200, response.text
    return [(o["kind"], o["ref"], o["name"]) for o in response.json()]


def test_wi_m3g_22_a_domain_with_no_table_tags_row_is_not_listed(rig):  # noqa: F811
    calls = _domains_api(rig, {"domains": [_domain("d1", "Finance"), _domain("d2", "ghost_key")]})
    _tag_names(rig, "Finance")  # no asset is tagged ghost_key, so it's not listed
    assert _domain_options(rig) == [("domain", "Finance", "Finance")]
    assert [c[:2] for c in calls] == [("GET", "/api/2.0/domains")]


def test_wi_m3_22_7_a_listed_domain_names_its_domain_id_for_the_owners_setting(rig):  # noqa: F811
    """(api 1.118): the Owners page adds an entry by domain_id, so the list carries it."""
    _domains_api(rig, {"domains": [_domain("d1", "Finance")]})
    _tag_names(rig, "Finance")
    (option,) = rig.get("/scopes/assets", params={"kind": "domain"}).json()
    assert (option["ref"], option["domain_id"]) == ("Finance", "d1")


def test_wi_m3g_22_a_tag_with_no_listed_domain_is_not_listed_by_name(rig):  # noqa: F811
    _domains_api(rig, {"domains": [_domain("d1", "Finance")]})
    _tag_names(rig, "Finance", "marketing")  # marketing is a tag the list doesn't return: never a domain
    assert _domain_options(rig) == [("domain", "Finance", "Finance")]


# ── a domain's name is its tag key's last segment, never the resource path ──

COMMERCIAL, LOYALTY, CARGO = "Example Airline Commercial", "Example Airline Commercial/Loyalty", "Example Airline Cargo"


def _airline(rig) -> None:
    _domains_api(rig, {"domains": [
        _domain("d1", COMMERCIAL, subtitle="Revenue, loyalty & reservations"),
        _domain("d2", LOYALTY, parent="d1", subtitle="Members and miles", description="A long account.\nOf miles."),
        _domain("d3", CARGO),
    ]})
    _tag_names(rig, COMMERCIAL, LOYALTY, CARGO)


def test_q26_a_domain_is_named_by_its_tag_keys_last_segment_never_its_resource_path(rig):  # noqa: F811
    _airline(rig)
    rows = rig.get("/scopes/assets", params={"kind": "domain"}).json()
    assert [(o["ref"], o["name"], o.get("parent_ref")) for o in rows] == [
        (CARGO, "Example Airline Cargo", None),  # by name: Cargo, then Commercial, then Loyalty
        (COMMERCIAL, "Example Airline Commercial", None),
        (LOYALTY, "Loyalty", COMMERCIAL),
    ]
    assert not any("domains/" in json.dumps(o) for o in rows)


def test_q26_a_domain_carries_its_subtitle_and_description_and_leaves_out_unset_ones(rig):  # noqa: F811
    _airline(rig)
    by = {o["ref"]: o for o in rig.get("/scopes/assets", params={"kind": "domain"}).json()}
    assert (by[LOYALTY]["subtitle"], by[LOYALTY]["description"]) == ("Members and miles", "A long account.\nOf miles.")
    assert "subtitle" not in by[CARGO]  # an empty subtitle is left out
    assert by[CARGO]["description"] == "synthetic"


def test_q26_a_tag_key_with_no_segment_falls_back_to_its_subtitle_never_the_resource_path(rig):  # noqa: F811
    _domains_api(rig, {"domains": [_domain("d1", "/", subtitle="Shown instead"), _domain("d2", " / ")]})
    _tag_names(rig, "/", " / ")
    assert sorted(o["name"] for o in rig.get("/scopes/assets", params={"kind": "domain"}).json()) == [
        "Shown instead", scopes.UNNAMED_DOMAIN]


def test_q26_search_finds_a_sub_domain_by_name_and_a_domain_by_subtitle(rig):  # noqa: F811
    _airline(rig)
    found = rig.get("/scopes/assets", params={"kind": "domain", "q": "loyalty"}).json()
    assert [(o["ref"], o["name"]) for o in found] == [(COMMERCIAL, "Example Airline Commercial"), (LOYALTY, "Loyalty")]
    scopes.read_cache.clear_all()
    found = rig.get("/scopes/assets", params={"kind": "domain", "q": "miles"}).json()
    assert [o["ref"] for o in found] == [LOYALTY]
    scopes.read_cache.clear_all()
    assert rig.get("/scopes/assets", params={"kind": "domain", "q": "domains/"}).json() == []  # never the resource path
