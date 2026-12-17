"""Cross-asset family 1, the stored item (benchmark 1.31): a cross item is a BenchmarkItem whose golden route is kind
cross_asset, with its parts, shared dimension, join and ratio; it round-trips through the store's ``benchmark_items``
row (generate/store.py ``item_row`` and ``item_from_row``); its key strength is the route's level, shown as the item's.
Synthetic data only."""

from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.benchmark import BenchmarkItem, Check
from genie_one_eval.generate import cross_asset as X
from genie_one_eval.generate import store as S
from genie_one_eval.generate.route import CrossSpec, cross_route

from . import crossfixture as fx

SPEC = CrossSpec(first=fx.REVENUE, first_measure="net_revenue", second=fx.ORDERS, second_measure="order_count",
                 shared="region", filters=())
WHEN = datetime(2026, 11, 22, 9, 0, tzinfo=UTC)


def _checks(state):
    """The checks a qualified item carries, or the round trip's key_not_reproduced for an ambiguity test."""
    rt = ({"check": "round_trip", "outcome": "pass", "reason": None, "detail": {}} if state == "qualified" else
          {"check": "round_trip", "outcome": "fail", "reason": "key_not_reproduced", "detail": {}})
    base = [{"check": c, "outcome": "pass", "reason": None, "detail": {}}
            for c in ("deterministic", "non_empty", "row_cap")]
    return [Check.model_validate(c) for c in (*base, rt)]


def _stored(evidence=("name_match", "uc_key"), certs=None, state="qualified"):
    route, key, level = cross_route(SPEC, semantics=fx.semantics(), certification=certs or fx.certified(),
                                    evidence=list(evidence), execute=fx.FakeWarehouse(), run_as="app_sp",
                                    as_of=None, timezone=fx.TZ)
    checks = _checks(state)
    return X.cross_item(SPEC, route, key, level, "For each region, how much net revenue per order?", checks, state,
                        scope_id="scope-cross", scope_version=1, benchmark_version=1, when=WHEN), level


def test_a_cross_item_is_a_benchmark_item_with_a_cross_asset_route_and_its_parts():
    item, level = _stored()
    assert isinstance(item, BenchmarkItem) and item.item_kind == "keyed" and item.expect == "answer"
    route = item.golden_route
    assert route.kind == "cross_asset" and route.cross is not None
    assert [(p.asset_ref, p.measure) for p in route.cross.parts] == [(fx.REVENUE, "net_revenue"),
                                                                    (fx.ORDERS, "order_count")]
    assert route.cross.shared == "region" and route.cross.join.evidence == "uc_key"


def test_both_views_are_in_the_accepted_sources_and_the_item_is_a_multi_asset_route():
    item, _ = _stored()
    assert [(a.kind, a.ref) for a in item.golden_route.accepted_sources] == [
        ("metric_view", fx.REVENUE), ("metric_view", fx.ORDERS)]


def test_the_item_level_is_the_route_level_and_never_certified():
    item, level = _stored()
    assert item.key_strength == level == "defined"
    inferred, _ = _stored(evidence=("name_match",))
    assert inferred.key_strength == "inferred"


def test_a_cross_item_round_trips_through_the_benchmark_items_row():
    item, _ = _stored()
    row = S.item_row(item, version=1, holdout=False, created_at=WHEN)
    assert S.item_from_row(row) == item


def test_the_stored_row_holds_the_cross_route_with_its_sql_and_its_ratio():
    item, _ = _stored()
    row = S.item_row(item, version=1, holdout=False, created_at=WHEN)
    assert "cross" in row["golden_route_json"] and "ROUND(" in row["golden_route_json"]


def test_an_ambiguity_test_cross_item_is_an_ambiguous_item_expecting_a_clarification():
    item, _ = _stored(state="ambiguity_test")
    assert item.item_kind == "ambiguous" and item.expect == "clarify"


def test_a_cross_item_is_never_certified_in_the_contract():
    item, _ = _stored()
    payload = item.model_dump(mode="json") | {"key_strength": "certified"}
    with pytest.raises(ValueError):
        BenchmarkItem.model_validate(payload)


def test_the_pattern_id_is_the_contracts_shape():
    item, _ = _stored()
    import re
    assert re.fullmatch(r"^[a-z0-9_.]{1,200}:(aggregation|lookup|comparison|time_filter|top_n)$", item.pattern_id)
