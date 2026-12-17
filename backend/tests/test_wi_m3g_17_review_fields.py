"""api 1.63: a card's section, approval reasons, checks, domains and cross-asset flag, and
the version's set aside, each read from stored data.

The fixtures and row builders are test_wi_m3g_17_review's. ``section`` and ``approval_reasons`` follow the
contract's rule: Inferred (the level map, benchmark §1b) and one ``repaired:<check>`` per failed-before check,
needs_approval without matching member evidence. The domains come from the item's scope version's stored resolution.
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, SECRET, rig  # noqa: F401
from backend.tests.test_wi_m3g_17_review import (  # noqa: F401 - the fixtures and the row builders
    ALL_CHECKS,
    API,
    ITEM,
    MARGIN,
    MV_REF,
    REVENUE,
    _decision_row,
    _decisions_table,
    _qualified,
    _row,
    _seed,
    _set_aside,
    merging,
)

ORDERS_PATTERN = "orders.order_count:aggregation"
ORDERS_REF = "main.demo.orders"


@pytest.mark.parametrize("strength, failed_before, decision, section, reasons", [
    ("governed", [], None, "ready", []),
    ("certified", [], None, "ready", []),
    ("defined", [], None, "ready", []),
("corroborated", [], None, "needs_approval", ["inferred"]), # corroborated reads as Inferred (benchmark §1b)
    ("draft", [], None, "ready", []),  # Not scored is not Inferred, and no check flagged it: Ready
    ("governed", ["round_trip"], None, "needs_approval", ["repaired:round_trip"]),
    ("corroborated", ["round_trip", "quality"], None, "needs_approval",
     ["inferred", "repaired:round_trip", "repaired:quality"]),  # inferred first, then the repairs in order
    ("corroborated", [], "approve", "needs_approval", ["inferred"]),  # a legacy decision proves no members
    ("corroborated", [], "reject", "ready", ["inferred"]),  # a rejected card is listed, with its decision
])
def test_wi_m3g_17_1_63_section_and_approval_reasons_follow_the_contract(
        rig, merging, strength, failed_before, decision, section, reasons):  # noqa: F811
    row = _row(1, REVENUE, strength=strength)
    if failed_before:
        row = _qualified(row, repair={"attempted": True, "failed_before": failed_before, "outcome": "repaired"})
    _seed(rig, row)
    if decision is not None:
        _decisions_table(rig, _decision_row(REVENUE, decision))
    body = rig.get(f"/scopes/{SCOPE}/patterns").json()
    card = body["patterns"][0]
    assert (card["section"], card["approval_reasons"]) == (section, reasons)
    validate_against(contract("api/openapi.yaml"), "PatternList", body)


def test_wi_m3g_17_1_63_checks_are_the_qualification_checks_in_contract_order(rig, merging):  # noqa: F811
    row = _row(1, REVENUE)
    checks = list(reversed(json.loads(row["qualification_json"])["checks"]))
    checks[0] = {**checks[0], "outcome": "not_run", "reason": "routing_item"}  # the reversed first is leaks_context
    _seed(rig, _qualified(row, checks=checks))
    card = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]
    assert [c["check"] for c in card["checks"]] == list(ALL_CHECKS)
    assert card["checks"][-1] == {"check": "leaks_context", "outcome": "not_run", "reason": "routing_item"}


def test_wi_m3g_17_1_63_check_order_is_the_contracts(rig):  # noqa: F811
    contract_checks = [c["id"] for c in contract("package/benchmark.yaml")["qualification_checks"]]
    assert list(ALL_CHECKS) == contract_checks


def test_wi_m3g_17_1_63_domains_and_cross_asset_come_from_the_scope_versions_resolution(rig):  # noqa: F811
    rig.resolved()  # a real scope version 1 with its stored resolution
    resolution = {"schema_version": 1, "scope_id": SCOPE, "scope_version": 1, "resolved_at": "2026-11-05T09:00:00Z",
                  "assets": [
                      {"ref": MV_REF, "kind": "metric_view", "included_because": [{"via": "domain", "ref": "finance"}],
                       "certification": {"status": "none", "source": None}, "has_comment": True, "use_30d": 4,
                       "status": "ok", "read_as": "app_sp"},
                      {"ref": ORDERS_REF, "kind": "table", "included_because": [
                          {"via": "domain", "ref": "sales"}, {"via": "domain", "ref": "finance"},
                          {"via": "explicit", "ref": ORDERS_REF}],
                       "certification": {"status": "none", "source": None}, "has_comment": True, "use_30d": 4,
                       "status": "ok", "read_as": "app_sp"}],
                  "excluded": [], "error": None}
    rig.warehouse.db.execute("UPDATE scopes SET resolved_assets_json = ? WHERE scope_id = ? AND version = 1",
                             (json.dumps(resolution), SCOPE))
    rig.warehouse.db.commit()
    two_assets = {**ITEM["golden_route"], "accepted_sources": [
        {"kind": "table", "ref": ORDERS_REF}, {"kind": "metric_view", "ref": MV_REF}]}  # unsorted on purpose
    _seed(rig,
          _row(1, REVENUE, scope_version=1, route=two_assets),
          _row(2, MARGIN, scope_version=1))
    cards = {c["pattern_id"]: c for c in rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]}
    assert (cards[REVENUE]["domains"], cards[REVENUE]["cross_asset"]) == (["finance", "sales"], True)
    assert (cards[MARGIN]["domains"], cards[MARGIN]["cross_asset"]) == (["finance"], False)


def test_wi_m3g_17_1_63_a_card_with_no_stored_resolution_has_no_domains(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, scope_version=7))  # no scopes row at version 7: no resolution, no domains
    card = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]
    assert (card["domains"], card["cross_asset"]) == ([], False)


def test_wi_m3g_17_1_63_cross_asset_counts_data_assets_only(rig, merging):  # noqa: F811
    agent = "0123456789abcdef0123456789abcdef"
    _seed(rig, _row(1, REVENUE, route={**ITEM["golden_route"], "accepted_sources": [
        {"kind": "metric_view", "ref": MV_REF}, {"kind": "genie_agent", "ref": agent}]}))
    card = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]
    assert card["cross_asset"] is False  # one data asset and an agent: not cross-asset


def test_wi_m3g_17_1_63_set_aside_lists_every_excluded_item_held_out_included_retired_out(rig, merging):  # noqa: F811
    two = {**ITEM["golden_route"], "accepted_sources": [
        {"kind": "table", "ref": ORDERS_REF}, {"kind": "metric_view", "ref": MV_REF}]}
    _seed(rig,
          _row(1, REVENUE),  # runnable: not set aside
          _row(2, REVENUE, state="excluded", holdout=True, question="Held-out set aside?", route=two),
          _row(3, MARGIN, state="excluded", retired="stale"),  # retired: the Benchmark lists it, not the review
          _row(4, ORDERS_PATTERN, state="excluded", question="No route?", route=None),
          _qualified(_row(5, ORDERS_PATTERN, state="excluded", question="Two reasons?"),
                     reasons=["round_trip:key_not_reproduced", "quality:judged_ambiguous"]))
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["set_aside"] == [
        _set_aside(2, "Held-out set aside?", refs=(MV_REF, ORDERS_REF)),
        _set_aside(4, "No route?", refs=()),
        _set_aside(5, "Two reasons?"),  # its first reason only
    ]
    validate_against(contract(API), "PatternList", body)


def test_wi_m3g_17_1_63_an_excluded_item_with_an_unreadable_route_is_502_without_its_text(rig):  # noqa: F811
    from backend.tests.test_g1e_w3_read_speed import _seed_patterns

    _seed_patterns(rig)
    row = _row(30, ORDERS_PATTERN, state="excluded")
    _seed(rig, {**row, "golden_route_json": "{" + SECRET})
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the patterns failed: ValueError"})
    assert SECRET not in response.text


