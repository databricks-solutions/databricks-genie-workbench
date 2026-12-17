"""Lane K (benchmark 1.29 ``approval``, the human's decision 4 and choice 3): the one approval rule, read by the backend's
review and by prepare. Pure: the rule's reasons, its section, the representative and which patterns wait. Synthetic
rows only; no model, no warehouse."""

import json
from pathlib import Path

import pytest
from genie_one_eval import review_rule as rule
from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH
from hypothesis import given
from hypothesis import strategies as st

from .contract_yaml import load_yaml
from .test_wi_m3g_11_benchmark_prepare import ITEMS, benchmark_item


def _item(item_id, pattern_id="revenue.net:lookup", *, holdout=False, key="governed", failed=(), runnable=True):
    return rule.Item(item_id=item_id, pattern_id=pattern_id, holdout=holdout, key_strength=key,
                     failed_before=tuple(failed), runnable=runnable, benchmark_version=1, signature="a" * 64)


@pytest.mark.parametrize("key, failed, reasons", [
    ("governed", (), []),
    ("certified", (), []),
    ("defined", (), []),
    ("trusted", (), []),
    ("draft", (), []),  # Not scored is not Inferred
    ("routing", (), []),  # Hand-off check has no level
    ("corroborated", (), ["inferred"]),
    ("inferred", (), ["inferred"]),
    ("governed", ("round_trip",), ["repaired:round_trip"]),
    ("corroborated", ("round_trip", "quality"), ["inferred", "repaired:round_trip", "repaired:quality"]),
    ("governed", ("quality", "quality"), ["repaired:quality"]),  # each reason once
])
def test_lane_k_reasons_are_inferred_then_each_repair_in_order_once(key, failed, reasons):
    assert rule.approval_reasons(key, failed) == reasons


def test_lane_k_the_reason_words_are_the_contracts():
    contract = load_yaml(Path(__file__).resolve().parents[4] / "contracts" / "package"
                         / "benchmark.yaml")
    assert contract["approval"]["reasons"] == ["inferred", "repaired:<check>"]
    assert rule.INFERRED == "inferred" and rule.REPAIRED == "repaired:"


def test_lane_k_the_rule_reads_levels_through_the_one_map():
    # benchmark §1b: corroborated and inferred read as Inferred; governed and trusted as Certified; no other word does.
    assert {k for k, v in LEVEL_OF_STRENGTH.items() if v == "inferred"} == {"corroborated", "inferred"}
    assert rule.LEVEL_OF_STRENGTH is LEVEL_OF_STRENGTH


@pytest.mark.parametrize("reasons, decided, section", [
    (["inferred"], False, "needs_approval"),
    (["repaired:round_trip"], False, "needs_approval"),
    (["inferred"], True, "ready"),  # approved or rejected: the reasons stay, the section is ready
    ([], False, "ready"),
    ([], True, "ready"),
])
def test_lane_k_a_card_needs_approval_exactly_when_it_has_reasons_and_no_decision(reasons, decided, section):
    assert rule.section_of(reasons, decided) == section
    assert rule.waits(reasons, decided) == (section == "needs_approval")


def test_lane_k_the_representative_is_the_lowest_item_id_outside_the_holdout():
    items = [_item("g-0000000000000003", holdout=True), _item("g-0000000000000009"), _item("g-0000000000000002")]
    assert rule.representative(items).item_id == "g-0000000000000002"
    only_held = [_item("g-0000000000000003", holdout=True), _item("g-0000000000000001", holdout=True)]
    assert rule.representative(only_held).item_id == "g-0000000000000001"


def test_lane_k_the_representative_is_among_the_runnable_items_only():
    items = [_item("g-0000000000000001", key="inferred", runnable=False), _item("g-0000000000000005")]
    waiting = rule.waiting_patterns([i for i in items if i.runnable], decided=())
    assert waiting == frozenset()  # the excluded inferred item isn't the representative, so nothing waits


def test_lane_k_a_pattern_waits_when_its_representative_needs_approval():
    items = [
        _item("g-0000000000000001", "orders.count:aggregation", key="corroborated"),
        _item("g-0000000000000002", "orders.count:aggregation", key="governed"),
        _item("g-0000000000000003", "revenue.net:lookup", key="governed", failed=("round_trip",)),
        _item("g-0000000000000004", "margin.pct:top_n", key="governed"),
    ]
    assert rule.waiting_patterns(items, decided=()) == frozenset({"orders.count:aggregation", "revenue.net:lookup"})


def test_lane_k_pattern_id_alone_is_not_proof():
    items = [_item("g-0000000000000001", "orders.count:aggregation", key="corroborated")]
    assert rule.waiting_patterns(items, decided={"orders.count:aggregation"}) == {"orders.count:aggregation"}


def test_a_request_to_edit_cannot_restore_automatic_eligibility():
    item = _item(ITEMS[0])
    assert not rule.pending(item, None)
    assert rule.pending(item, rule.Decision("edit"))


@given(st.permutations(ITEMS))
def test_coverage_is_canonical_by_member_not_order_or_execution_time(ids):
    def member(qid):
        return rule.member(benchmark_item(qid, key_strength="inferred", pattern_id="orders.count:aggregation"))
    seen = [member(qid) for qid in ids]
    coverage = rule.coverage_json(seen)
    assert coverage == rule.coverage_json([member(qid) for qid in ITEMS])
    doc = json.loads(coverage)
    assert doc == {"schema_version": 1, "benchmark_version": 2, "members": {i.item_id: i.signature for i in seen}}
    assert all(len(digest) == 64 for digest in doc["members"].values())


@pytest.mark.parametrize("change", ["scope_id", "scope_version", "question", "restatement", "timezone", "as_of",
                                    "accepted_sources", "time_grain", "measure", "filters", "repair"])
def test_material_signature_binds_every_meaning_field(change):
    old = benchmark_item(ITEMS[1], key_strength="inferred")
    doc = old.model_dump(mode="json")
    if change == "repair":
        doc["qualification"]["repair"] = {"attempted": True, "failed_before": ["quality"], "outcome": "repaired"}
    elif change in doc:
        doc[change] = 9 if change == "scope_version" else "different"
    else:
        doc["golden_route"][change] = {
            "timezone": "Europe/Paris", "as_of": "2026-01-01", "accepted_sources": [], "time_grain": "month",
            "measure": "different", "filters": [{"dimension": "region", "op": "eq", "values": ["West"]}],
        }[change]
    assert rule.member(type(old).model_validate(doc)).signature != rule.member(old).signature


@pytest.mark.parametrize("op,retained", [("in", True), ("between", False)])
def test_only_unordered_filter_values_can_be_reordered(op, retained):
    item = benchmark_item(ITEMS[0], key_strength="inferred")
    doc = item.model_dump(mode="json")
    values = ["2025", "2026"]
    doc["golden_route"]["filters"] = [{"dimension": "year", "op": op, "values": values}]
    old = rule.member(type(item).model_validate(doc))
    values.reverse()
    new = rule.member(type(item).model_validate(doc))
    assert rule.Decision("approve", rule.coverage_json([old])).covers(new) is retained


def test_a_duplicate_member_or_invalid_version_invalidates_the_entire_proof():
    item = rule.member(benchmark_item(ITEMS[0], key_strength="inferred"))
    proof = rule.coverage_json([item])
    key = json.dumps(item.item_id) + ":"
    duplicate = proof.replace(key, key + json.dumps("a" * 64) + "," + key)
    for bad in [duplicate, proof.replace('"schema_version":1', '"schema_version":true'),
                proof.replace('"benchmark_version":2', '"benchmark_version":0')]:
        assert bad != proof and rule.pending(item, rule.Decision("approve", bad))


def test_a_follow_up_repair_or_route_change_invalidates_the_member_but_a_preview_refresh_does_not():
    item = benchmark_item(ITEMS[0], key_strength="inferred")
    doc = item.model_dump(mode="json")
    turn = {"turn": 2, "question": "And in March?", "restatement": "For March",
            "qualification": item.qualification.model_dump(mode="json"),
            "golden_route": item.golden_route.model_dump(mode="json")}
    doc.update(item_kind="follow_up", turns=[turn])
    old = rule.member(type(item).model_validate(doc))
    approval = rule.Decision("approve", rule.coverage_json([old]))
    turn["qualification"]["key_at_generate"]["rows_sample"] = []
    assert approval.covers(rule.member(type(item).model_validate(doc)))
    turn["golden_route"]["sql"] = "SELECT 5"
    assert not approval.covers(rule.member(type(item).model_validate(doc)))
    turn["golden_route"]["sql"] = item.golden_route.sql
    turn["qualification"]["repair"] = {"attempted": True, "failed_before": ["quality"], "outcome": "repaired"}
    assert not approval.covers(rule.member(type(item).model_validate(doc)))
