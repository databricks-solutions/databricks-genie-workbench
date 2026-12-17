"""Cross-asset family 1, the level rules (benchmark 1.31 §1, scope 1.26 forecast_reason): a join is Defined when a Unity
Catalog key or an owner's join edge backs it, Inferred on a name match alone; a cross answer's level is the weakest of
its two parts and the join, and never Certified (the human's ceiling). Both the planner and the route read
``levels.cross_forecast``, so the forecast and the written level cannot disagree."""

import pytest
from genie_one_eval.generate import levels


def test_a_name_match_alone_is_an_inferred_join():
    assert levels.join_level(["name_match"]) == "inferred"


@pytest.mark.parametrize("evidence", [["name_match", "uc_key"], ["owner_join_edge", "name_match"],
                                      ["name_match", "uc_key", "owner_join_edge"]])
def test_a_uc_key_or_an_owner_join_edge_backs_the_join_defined(evidence):
    assert levels.join_level(evidence) == "defined"


@pytest.mark.parametrize("evidence", [[], ["guess"], ["name_match", "model_says"], None])
def test_no_join_evidence_or_an_unknown_word_is_refused(evidence):
    with pytest.raises(ValueError):
        levels.join_level(evidence or [])


@pytest.mark.parametrize("cert, level, reason", [
    ("certified", "certified", "certified_metric_view"),
    ("none", "defined", "uncertified_metric_view"),
    ("unknown", "inferred", "certification_unknown"),
    ("deprecated", "inferred", "deprecated_asset"),
])
def test_a_metric_view_part_forecasts_as_its_single_asset_route_does(cert, level, reason):
    assert levels.part_forecast(cert) == (level, reason)


@pytest.mark.parametrize("parts, evidence, level, reason", [
    # both parts certified, a UC key backs the join: Defined, never Certified (the ceiling)
    ([("certified", "certified_metric_view")] * 2, ["name_match", "uc_key"], "defined", "join_backed"),
    # an owner's join edge backs it, one part uncertified: still Defined
    ([("certified", "certified_metric_view"), ("defined", "uncertified_metric_view")],
     ["name_match", "owner_join_edge"], "defined", "join_backed"),
    # a name match alone: Inferred, whatever the parts
    ([("certified", "certified_metric_view")] * 2, ["name_match"], "inferred", "join_name_match"),
    ([("defined", "uncertified_metric_view")] * 2, ["name_match"], "inferred", "join_name_match"),
    # one part's certification unknown: the part's reason, whatever the join
    ([("certified", "certified_metric_view"), ("inferred", "certification_unknown")],
     ["name_match", "uc_key"], "inferred", "certification_unknown"),
    ([("inferred", "deprecated_asset"), ("certified", "certified_metric_view")],
     ["name_match"], "inferred", "deprecated_asset"),
])
def test_a_cross_answer_is_its_weakest_part_or_its_join_capped_at_defined(parts, evidence, level, reason):
    assert levels.cross_forecast(parts, evidence) == (level, reason)


def test_a_cross_level_is_never_above_its_weakest_part():
    # the spike's rule: min of the parts and the join by rank; a plant that takes the max breaks this
    for parts_levels in (["certified", "inferred"], ["defined", "inferred"], ["inferred", "inferred"]):
        parts = [(lvl, "x") for lvl in parts_levels]
        level, _ = levels.cross_forecast(parts, ["name_match", "uc_key"])
        assert levels.RANK[level] <= min(levels.RANK[lvl] for lvl in parts_levels)


def test_a_cross_level_is_never_certified():
    level, _ = levels.cross_forecast([("certified", "certified_metric_view")] * 2,
                                     ["name_match", "uc_key", "owner_join_edge"])
    assert level == "defined"
