"""Cross-asset family 1 in the review (lane W item 1; api 1.63, benchmark 1.31): a stored cross item's card has
``cross_asset`` true, both views in its expected path, and the level its route fixes (``strength_of``), never certified.
Synthetic data only; the rows are the review test's builders with a cross route."""

from __future__ import annotations

import pytest
from genie_one_eval.contracts.benchmark import GoldenRoute, strength_of
from genie_one_eval.generate.cross_asset import pattern_of

from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_m3g_17_review import MV_REF, _row, _seed

SECOND_REF = "main.demo.mv_orders"
CROSS_PATTERN = pattern_of(MV_REF, "net_revenue", SECOND_REF, "order_count")


def _cross_route(part_level="defined", join_level="defined", evidence="owner_join_edge"):
    return {
        "schema_version": 1, "kind": "cross_asset",
        "asset_refs": [{"kind": "metric_view", "ref": MV_REF}, {"kind": "metric_view", "ref": SECOND_REF}],
        "sql": "WITH part_1 AS (SELECT 1) SELECT 1", "measure": "net_revenue", "group_by": ["region"], "filters": [],
        "time_grain": None, "as_of": None, "timezone": "America/New_York", "run_as": "app_sp", "curated": None,
        "corroboration": None, "agent": None,
        "accepted_sources": [{"kind": "metric_view", "ref": MV_REF}, {"kind": "metric_view", "ref": SECOND_REF}],
        "flags": [],
        "cross": {"parts": [{"asset_ref": MV_REF, "measure": "net_revenue", "level": part_level},
                            {"asset_ref": SECOND_REF, "measure": "order_count", "level": part_level}],
                  "shared": "region", "join": {"evidence": evidence, "level": join_level},
                  "combination": {"op": "ratio"}},
    }


@pytest.mark.parametrize("part_level, join_level, evidence, level", [
    ("certified", "defined", "uc_key", "defined"),  # a Defined join never certifies a cross answer (the ceiling)
    ("defined", "defined", "owner_join_edge", "defined"),
    ("defined", "inferred", "name_match", "inferred"),
])
def test_wi_cross_05_1_a_cross_item_card_has_both_views_and_the_level_its_route_fixes(
        rig, part_level, join_level, evidence, level):  # noqa: F811
    route = _cross_route(part_level, join_level, evidence)
    assert strength_of("keyed", GoldenRoute.model_validate(route)) == level
    rig.resolved()  # scope version 1 with its stored resolution, as the card reads it
    _seed(rig, _row(1, CROSS_PATTERN, scope_version=1, route=route, strength=level))
    body = rig.get(f"/scopes/{SCOPE}/patterns").json()
    card = body["patterns"][0]
    assert card["cross_asset"] is True
    assert {ref["ref"] for ref in card["expected_path"]} == {MV_REF, SECOND_REF}
    assert card["key_strength"] == level
