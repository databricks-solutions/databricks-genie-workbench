""" (api 1.56): a pattern card's ``expected_inventory``.

The card's inventory is the representative item's expected answer inventory, in this order: a
fact line from its key (columns and the key's full row_count; absent without a key), a read line
per golden_route.accepted_sources, a query line for a query route (its sql, measure, group_by and
time_grain), an agent line for an agent route (its agent_id), and a behaviour line from its
expect. Every field a kind doesn't name is null or []. The rig and helpers are 's
(test_wi_m3g_17_review.py); the body is validated against the contract.
"""

from __future__ import annotations

import copy

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_m3g_17_review import (  # noqa: F401 - merging is a fixture
    ITEM,
    MARGIN,
    REVENUE,
    _key,
    _row,
    _seed,
    merging,
)

API = "api/openapi.yaml"
MV = "main.demo.mv_revenue"


def _line(**fields) -> dict:
    line = {"kind": None, "ref": None, "asset_kind": None, "columns": [], "row_count": None,
            "sql": None, "measure": None, "group_by": [], "time_grain": None, "behaviour": None,
            "values": []}  # api 1.58: a fact line's figures, empty unless a fact states some
    line.update(fields)
    return line


def _fact(key: dict) -> dict:
    return _line(kind="fact", columns=[c["name"] for c in key["columns"]], row_count=key["row_count"])


def _route(**fields) -> dict:
    route = copy.deepcopy(ITEM["golden_route"])
    route.update(fields)
    return route


def _agent_route() -> dict:
    return _route(kind="agent", asset_refs=[{"kind": "genie_agent", "ref": "sales-agent"}], sql=None, measure=None,
                  group_by=[], filters=[], time_grain=None, curated=None, corroboration=None,
                  agent={"agent_id": "sales-agent", "conversation_id": "conv-1", "message_id": "msg-1"},
                  accepted_sources=[{"kind": "genie_agent", "ref": "sales-agent"}])


def _card(rig, pattern_id: str = REVENUE) -> dict:  # noqa: F811
    cards = {c["pattern_id"]: c for c in rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]}
    return cards[pattern_id]


def _body(rig) -> dict:  # noqa: F811
    response = rig.get(f"/scopes/{SCOPE}/patterns")
    assert response.status_code == 200, response.text
    validate_against(contract(API), "PatternList", response.json())
    return response.json()


def test_wi_ux2_11_36_the_card_carries_the_representatives_inventory_in_contract_order(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    key = ITEM["qualification"]["key_at_generate"]
    expected = [
        _fact(key),
        _line(kind="read", ref=MV, asset_kind="metric_view"),
        _line(kind="query", sql=ITEM["golden_route"]["sql"], measure="net_revenue", group_by=["region"],
              time_grain="quarter"),
        _line(kind="behaviour", behaviour="answer"),
    ]
    assert _card(rig)["expected_inventory"] == expected
    _body(rig)


def test_wi_ux2_11_36_the_fact_line_has_the_keys_full_row_count_and_the_preview_is_five_rows(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, key=_key(7)))
    card = _card(rig)
    assert len(card["key_preview"]["rows_sample"]) == 5
    assert card["expected_inventory"][0] == _line(kind="fact", columns=["region", "fiscal_quarter", "net_revenue"],
                                                  row_count=7)
    _body(rig)


def test_wi_ux2_11_36_no_key_no_fact_line(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, key=None))
    inventory = _card(rig)["expected_inventory"]
    assert [line["kind"] for line in inventory] == ["read", "query", "behaviour"]
    _body(rig)


def test_wi_ux2_11_36_reads_are_the_accepted_sources_one_line_each(rig, merging):  # noqa: F811
    route = _route(accepted_sources=[{"kind": "metric_view", "ref": MV},
                                     {"kind": "table", "ref": "main.demo.sales_facts"}])
    _seed(rig, _row(1, REVENUE, route=route))
    reads = [line for line in _card(rig)["expected_inventory"] if line["kind"] == "read"]
    assert reads == [_line(kind="read", ref=MV, asset_kind="metric_view"),
                     _line(kind="read", ref="main.demo.sales_facts", asset_kind="table")]
    _body(rig)


def test_wi_ux2_11_36_an_agent_route_has_an_agent_line_and_no_query_line(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, route=_agent_route()))
    key = ITEM["qualification"]["key_at_generate"]
    assert _card(rig)["expected_inventory"] == [
        _fact(key),
        _line(kind="read", ref="sales-agent", asset_kind="genie_agent"),
        _line(kind="agent", ref="sales-agent", asset_kind="genie_agent"),
        _line(kind="behaviour", behaviour="answer"),
    ]
    _body(rig)


def test_wi_ux2_11_36_a_null_route_has_a_fact_and_a_behaviour_line_only(rig, merging):  # noqa: F811
    _seed(rig, _row(1, MARGIN, route=None))
    assert [line["kind"] for line in _card(rig, MARGIN)["expected_inventory"]] == ["fact", "behaviour"]
    _body(rig)


def test_wi_ux2_11_36_the_behaviour_line_is_the_items_expect(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, state="ambiguity_test"))
    inventory = _card(rig)["expected_inventory"]
    assert inventory[-1] == _line(kind="behaviour", behaviour="clarify")
    _body(rig)


def test_wi_ux2_11_36_the_inventory_is_the_representatives_not_the_first_items(rig, merging):  # noqa: F811
    held_out = _row(1, REVENUE, holdout=True)
    held_out["expect"] = "refusal"
    _seed(rig, held_out, _row(2, REVENUE))
    assert _card(rig)["expected_inventory"][-1] == _line(kind="behaviour", behaviour="answer")
    _body(rig)
