""" (api 1.51): the Domains probe reads every page of the app service principal's list, GET only, and
counts the domains it returns, so the Setup row says some domains (n), or granted, no domain readable on a 200 that
lists none. A page off the listed shape, a repeated page token or more pages than the cap is unknown; a refusal is
missing. No row carries a domain's name, key or owner, and no other row carries a count."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import PermissionDenied

from backend.services import genie_one_eval_grants as grants
from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests.test_wi_m2_35_grants import DOMAINS, _config, _row, m2  # noqa: F401 - m2 is a fixture


def _dom(n: int) -> dict:
    return {"tag_key": f"key_{n}", "name": f"Name {n}", "owners": [f"owner{n}"]}


def _pages(rig, *pages) -> list:
    """The list as ``pages``: the first page for no token, page i for token ``t<i>``."""
    calls = []

    def do(method, path, query=None, **kw):
        if path != "/api/2.0/domains":  # the Genie One preview probe's read is another path, not this list
            raise RuntimeError("not the domains list")
        calls.append((method, path, dict(query or {})))
        token = (query or {}).get("page_token")
        return pages[0 if token is None else int(token[1:])]

    rig.ws.api_client = SimpleNamespace(do=do)
    return calls


def test_wi_m3g_22_the_probe_counts_every_page_with_get_only(m2):
    calls = _pages(m2, {"domains": [_dom(1), _dom(2)], "next_page_token": "t1"}, {"domains": [_dom(3)]})
    row = _row(m2, DOMAINS)
    assert (row["status"], row.get("domains_readable")) == ("ok", 3)
    assert [c[:2] for c in calls] == [("GET", "/api/2.0/domains")] * 2
    assert "page_token" not in calls[0][2] and calls[1][2]["page_token"] == "t1"


@pytest.mark.parametrize("page", [{"domains": []}, {}, {"domains": [], "next_page_token": ""}])
def test_wi_m3g_22_a_200_listing_none_is_granted_with_no_domain_readable(m2, page):
    calls = _pages(m2, page)
    row = _row(m2, DOMAINS)
    assert (row["status"], row.get("domains_readable")) == ("ok", 0)
    assert len(calls) == 1


@pytest.mark.parametrize("pages", [
    (None,),
    ({"domains": {}},),
    ({"domains": [_dom(1), "not a domain"]},),
    ({"domains": [_dom(1)], "next_page_token": 7},),
    ({"domains": [_dom(1)], "next_page_token": "t1"}, {"domains": [_dom(2)], "next_page_token": "t1"}),
], ids=["not_a_page", "not_a_list", "not_a_domain", "token_not_text", "token_repeated"])
def test_wi_m3g_22_a_page_off_the_shape_or_a_repeated_token_is_not_checked(m2, pages):
    calls = _pages(m2, *pages)
    row = _row(m2, DOMAINS)
    assert (row["status"], row.get("domains_readable")) == ("unknown", None)
    assert len(calls) == len(pages)  # it stops at the page off the shape, never reads on


def test_wi_m3g_22_more_pages_than_the_cap_is_not_checked(m2):
    calls = []

    def endless(method, path, query=None, **kw):
        if path != "/api/2.0/domains":  # the Genie One preview probe's read is another path
            raise RuntimeError("not the domains list")
        calls.append(query)
        return {"domains": [_dom(len(calls))], "next_page_token": f"t{len(calls)}"}

    m2.ws.api_client = SimpleNamespace(do=endless)
    row = _row(m2, DOMAINS)
    assert (row["status"], row.get("domains_readable")) == ("unknown", None)
    assert len(calls) == grants.DOMAIN_PAGES_MAX == 20


def test_wi_m3g_22_a_refusal_is_missing_with_no_count(m2):
    def refused(*a, **k):
        raise PermissionDenied("not authorized to access domains")

    m2.ws.api_client = SimpleNamespace(do=refused)
    row = _row(m2, DOMAINS)
    assert (row["status"], row.get("domains_readable")) == ("missing", None)


def test_wi_m3g_22_no_other_row_carries_a_count_and_none_names_a_domain(m2):
    _pages(m2, {"domains": [_dom(1), _dom(2)]})
    config = _config(m2)
    assert [g["id"] for g in config["grants"] if g.get("domains_readable") is not None] == [DOMAINS]
    text = json.dumps(config)
    assert not any(word in text for word in ("key_1", "Name 1", "owner1", "key_2", "Name 2", "owner2"))
