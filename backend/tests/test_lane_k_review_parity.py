"""Lane K (benchmark 1.29 ``approval``, api 1.63 ``PatternCard.section``): the backend's review calls the engine's one
approval rule (genie_one_eval.review_rule), and its level map is the engine's package/benchmark.yaml §1b, derived, not
a second copy. The parity grid reads the card the route returns and compares it with the rule, so a backend that
computes its own section and diverges is caught here."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from genie_one_eval import review_rule

from backend.services import genie_one_eval_levels as levels
from backend.services import genie_one_eval_review as review
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - a fixture the rig needs
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3g_17_review import (  # noqa: F401 - the fixtures and the row builders
    ITEM,
    REVENUE,
    _decide,
    _decision_row,
    _decisions_table,
    _iid,
    _qualified,
    _reviews,
    _row,
    _seed,
    merging,
)

GRID = [
    ("governed", [], None), ("certified", [], None), ("defined", [], None), ("draft", [], None),
    ("corroborated", [], None), ("corroborated", [], "approve"), ("corroborated", [], "reject"),
    ("governed", ["round_trip"], None), ("governed", ["round_trip"], "edit"),
    ("corroborated", ["round_trip", "quality"], None), ("routing", ["quality"], None),
]


@pytest.mark.parametrize("strength, failed_before, decision", GRID)
def test_lane_k_the_backend_card_is_the_rules_reasons_and_section(rig, merging, strength, failed_before, decision):  # noqa: F811
    row = _row(1, REVENUE, strength=strength)
    if failed_before:
        row = _qualified(row, repair={"attempted": True, "failed_before": failed_before, "outcome": "repaired"})
    _seed(rig, row)
    if decision is not None:
        _decisions_table(rig, _decision_row(REVENUE, decision))
    card = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]
    reasons = review_rule.approval_reasons(strength, failed_before)
    assert card["approval_reasons"] == reasons
    assert card["section"] == review_rule.section_of(reasons, decision == "reject")
    assert card["waiting_count"] == int(bool(reasons) and decision != "reject")


def test_mixed_automatic_and_inferred_have_distinct_pending_flags(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, strength="governed"), _row(2, REVENUE, strength="corroborated"))
    card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
    assert card["waiting_count"] == 1
    items = rig.get(f"/scopes/{SCOPE}/benchmarks/1/items").json()
    assert {i["item_id"]: i["awaiting_approval"] for i in items} == {_iid(1): False, _iid(2): True}


@pytest.mark.parametrize("current,recorded", [(REVENUE, "mv_" + REVENUE), ("mv_" + REVENUE, REVENUE)])
@pytest.mark.parametrize("value", ["approve", "reject"])
def test_a_historical_decision_keeps_its_stored_id_in_review(rig, merging, current, recorded, value):  # noqa: F811
    """The client must read this shape, but a write must still echo the exact requested pattern."""
    _seed(rig, _row(1, recorded, strength="inferred"))
    assert _decide(rig, recorded, value, benchmark_version=1).status_code == 200
    _seed(rig, _row(1, current, version=2, strength="inferred"))
    card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
    assert card["pattern_id"] == current
    assert card["section"] == "ready"  # no longer waiting; the decision separates rejected from eligible
    assert card["decision"]["pattern_id"] == recorded
    assert card["decision"]["decision"] == value


def test_version_approval_survives_refresh_only_for_covered_members(rig, merging):  # noqa: F811
    def card():
        return rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]

    _seed(rig, _row(1, strength="inferred"), _row(2, strength="inferred"))
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 200
    decision, = rig.warehouse.rows("benchmark_decisions")
    proof = json.loads(decision["coverage_json"])
    assert set(proof) == {"schema_version", "benchmark_version", "members"}
    assert (proof["schema_version"], proof["benchmark_version"]) == (1, 1)
    assert set(proof["members"]) == {_iid(1), _iid(2)}
    assert all(len(value) == 64 for value in proof["members"].values())
    assert "coverage_json" not in card()["decision"]
    refreshed = {**ITEM["qualification"]["key_at_generate"], "rows_hash": "refreshed", "rows_sample": []}
    changed = {**ITEM["golden_route"], "sql": "SELECT 5 AS net_revenue"}
    _seed(rig, _row(1, version=2, strength="inferred", key=refreshed),
          _row(2, version=2, strength="inferred", route=changed), _row(3, version=2),
          _row(4, version=2, state="ambiguity_test"))
    pending = card()
    assert (pending["item_count"], pending["waiting_count"], pending["approval_blocked"]) == (4, 2, False)
    assert pending["section"] == "needs_approval" and pending["decision"] is None
    assert pending["question"].startswith("Question 2")
    assert _reviews(rig, 2) == {_iid(1): "reviewed", _iid(2): "auto_qualified",
                               _iid(3): "auto_qualified", _iid(4): "auto_qualified"}
    assert _decide(rig, REVENUE, "approve", benchmark_version=2).status_code == 200
    assert card()["waiting_count"] == 0
    assert _reviews(rig, 2)[_iid(2)] == "reviewed"


@pytest.mark.parametrize("version", [None, 1, 3])
def test_a_missing_or_stale_version_cannot_approve(rig, merging, version):  # noqa: F811
    _seed(rig, _row(1), _row(1, version=2))
    fields = {} if version is None else {"benchmark_version": version}
    result = rig.put(f"/scopes/{SCOPE}/patterns/{REVENUE}/decision", json={"decision": "approve", **fields})
    assert result.status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


def test_newer_version_without_a_dataset_still_invalidates_approval(rig, merging):  # noqa: F811
    _seed(rig, _row(1, strength="inferred"), _row(1, version=2, state="excluded"))
    assert rig.get(f"/scopes/{SCOPE}/patterns").json()["benchmark_version"] == 1
    for version in (1, 2):
        assert _decide(rig, REVENUE, "approve", benchmark_version=version).status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


@pytest.mark.parametrize("damage", ["before_correction_row", "missing", "empty", "partial", "different", "duplicate", None])
def test_approval_requires_the_entire_published_version(rig, merging, monkeypatch, damage):  # noqa: F811
    from genie_one_eval.datasets import mlflow_uc
    from genie_one_eval.generate import store

    from backend.tests._g1e_fakes import CATALOG, SCHEMA
    from backend.tests.test_g1e_benchmarks import FakeDatasets

    rows = [_row(1, version=2), _row(2, "revenue.net:aggregation", version=2, holdout=True)]
    rows[1]["correction_json"] = json.dumps({
        "expected_answer": None, "expected_facts": [], "expected_sources": [],
        "corrected_by": "owner", "corrected_at": "2026-11-05T00:00:00Z", "draft_id": "draft", "draft_revision": 3,
    })
    _seed(rig, *(rows[:1] if damage == "before_correction_row" else rows))
    datasets = FakeDatasets()
    monkeypatch.setattr(mlflow_uc, "benchmark_state", datasets.state)
    name = mlflow_uc.benchmark_ref(CATALOG, SCHEMA, SCOPE, 2)
    if damage not in ("before_correction_row", "missing"):
        records = [store.dataset_record(store.item_from_row(r)) for r in rows]
        if damage == "different":
            records[1]["expectations"]["expected_sources"] = [{"kind": "page", "ref": "another"}]
        elif damage == "duplicate":
            records[1] = records[0]
        elif damage in ("empty", "partial"):
            records = records[:int(damage == "partial")]
        datasets.by_name[name] = records[::-1]
    result = _decide(rig, REVENUE, "approve", benchmark_version=2)
    if damage:
        assert result.status_code == 409 and result.json()["code"] == "approval_blocked"
        assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)
    else:
        assert result.status_code == 200, result.text


@pytest.mark.parametrize("visible", [True, False])
def test_unreviewable_members_never_supply_or_receive_new_approval(rig, merging, visible):  # noqa: F811
    _seed(rig, _row(1, holdout=True, strength="inferred", question="Never display this"))
    if visible:
        _seed(rig, _row(2))
    response = rig.get(f"/scopes/{SCOPE}/patterns")
    assert "Never display this" not in response.text
    card, = response.json()["patterns"]
    assert (card["waiting_count"], card["approval_blocked"]) == (1, True)
    if not visible:
        assert card["key_preview"] is None and not card["expected_inventory"]
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


@pytest.mark.parametrize("missing", ["key", "route"])
def test_missing_evidence_cannot_be_approved_or_silently_run(rig, merging, missing):  # noqa: F811
    _seed(rig, _row(1, **{missing: None}))
    card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
    assert card["section"] == "needs_approval" and card["approval_blocked"]
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


@pytest.mark.parametrize("fault", [None, "route", "hidden_source", "missing_source"])
def test_approval_and_prepare_hash_the_same_visible_meaning_not_private_draft_identity(rig, merging, fault):  # noqa: F811
    from genie_one_eval.contracts.benchmark import GoldenRoute
    from genie_one_eval.contracts.rows import rows_hash
    from genie_one_eval.generate import recurring, store

    route = {**ITEM["golden_route"], "group_by": [], "filters": [], "time_grain": None,
             "sql": "SELECT MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`demo`.`mv_revenue`"}
    columns = [{"name": "net_revenue", "type_text": "BIGINT"}]
    key = {**ITEM["qualification"]["key_at_generate"], "columns": columns, "row_count": 1,
           "rows_sample": [["42"]], "rows_hash": rows_hash(columns, [["42"]])}
    digest = recurring.route_hash(GoldenRoute.model_validate(route))
    correction = {
        "expected_answer": "Net of returns", "expected_facts": [], "expected_sources": None,
        "corrected_at": "2026-11-05T00:00:00Z", "corrected_by": "owner", "draft_id": "draft", "draft_revision": 3,
        "calculation": {"schema_version": 1, "base_version": 1, "source_item_id": _iid(10),
                        "route_hash": "a" * 64 if fault == "route" else digest},
    }
    raw = {**_row(1, version=2, route=route, key=key), "correction_json": json.dumps(correction)}
    _seed(rig, raw)
    if fault != "missing_source":
        source = _row(10, "revenue.net:aggregation", version=2, route=route, key=key, holdout=fault == "hidden_source")
        _seed(rig, {**source, "restatement": raw["restatement"]})
    response = _decide(rig, REVENUE, "approve", benchmark_version=2)
    if fault:
        assert response.status_code == 502 and not any(sql.startswith("MERGE") for sql, _ in merging.calls)
        return
    stored = store.item_from_row(raw)
    assert response.status_code == 200, response.text
    row, = rig.warehouse.rows("benchmark_decisions")
    assert review_rule.Decision("approve", row["coverage_json"]).covers(review_rule.member(stored))


def test_mixed_approval_carries_no_hidden_sibling_and_cannot_approve_it_on_retry(rig, merging):  # noqa: F811
    _seed(rig, _row(1, strength="inferred"), _row(2, strength="inferred", holdout=True))
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 200
    assert _reviews(rig, 1) == {_iid(1): "reviewed", _iid(2): "auto_qualified"}
    card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
    assert (card["waiting_count"], card["approval_blocked"]) == (1, True)
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 409


def test_review_and_prepare_agree_across_rotation_and_renewal(rig, merging):  # noqa: F811
    from genie_one_eval.pipeline import _awaiting_approval
    from genie_one_eval.store.ddl import BENCHMARK_DECISIONS

    _seed(rig, _row(1), _row(2))
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 200
    # A covered member rotates out of sight. Another rotates with a different formula but the same preview.
    changed = {**ITEM["golden_route"], "sql": "SELECT 0 AS net_revenue"}
    rows = [_row(1, version=2, holdout=True), _row(2, version=2, holdout=True, route=changed), _row(3, version=2)]
    _seed(rig, *rows)

    def select(table, *, scope_id):
        assert table == BENCHMARK_DECISIONS and scope_id == SCOPE
        return rig.warehouse.rows("benchmark_decisions")

    version = SimpleNamespace(scope_id=SCOPE, benchmark_version=2)
    services = SimpleNamespace(store=SimpleNamespace(select=select))
    questions = [SimpleNamespace(id=r["item_id"]) for r in rows]
    for ready, blocked in [({_iid(1)}, False), ({_iid(1), _iid(3)}, True)]:
        card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
        kept, skipped = _awaiting_approval(version, rows, questions, services)
        items = rig.get(f"/scopes/{SCOPE}/benchmarks/2/items").json()
        assert {q.id for q in kept} == {i["item_id"] for i in items if not i["awaiting_approval"]} == ready
        assert {i["item_id"] for i in items if i["review"] == "reviewed"} == ready
        assert card["item_count"] - card["waiting_count"] == len(ready)
        assert card["approval_blocked"] is blocked
        assert skipped == {"awaiting_approval": {"items": card["waiting_count"], "pattern_ids": [REVENUE]}}
        assert _decide(rig, REVENUE, "approve", benchmark_version=2).status_code == (409 if blocked else 200)


def test_hidden_key_viewer_cannot_approve_even_by_calling_the_api(rig, merging):  # noqa: F811
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    _seed(rig, _row(1, strength="inferred"))
    card, = rig.get(f"/scopes/{SCOPE}/patterns", headers=MEMBER).json()["patterns"]
    assert card["approval_blocked"] and card["key_preview"] is None
    assert _decide(rig, REVENUE, "approve", headers=MEMBER, benchmark_version=1).status_code == 403
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


def test_rejected_spelling_wins_and_cannot_be_silently_renewed(rig, merging):  # noqa: F811
    _seed(rig, _row(1, strength="inferred"))
    _decisions_table(rig, _decision_row("mv_" + REVENUE, "reject"), _decision_row(REVENUE, "approve"))
    card, = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]
    assert card["decision"]["decision"] == "reject" and card["waiting_count"] == 0
    assert _decide(rig, REVENUE, "approve", benchmark_version=1).status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


def test_edit_cannot_erase_a_rejection(rig, merging):  # noqa: F811
    _seed(rig, _row(1, strength="inferred"))
    _decisions_table(rig, _decision_row(REVENUE, "reject"))
    assert _decide(rig, REVENUE, "edit").status_code == 409
    assert not any(sql.startswith("MERGE") for sql, _ in merging.calls)


def test_lane_k_the_backend_review_calls_the_engines_rule_and_holds_no_copy():
    assert review.review_rule is review_rule
    assert not hasattr(review, "LEVEL_OF_STRENGTH")  # the level map is read through the levels module, one source


def test_lane_k_the_backend_level_map_is_the_engines_section_1b():
    from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH as engine

    # Certified and Defined and Inferred; routing is a Hand-off check and draft is Not scored (their display names).
    expected = {**{k: v for k, v in engine.items() if v is not None},
                "routing": "handoff_check", "draft": "not_scored"}
    assert levels.LEVEL_OF_STRENGTH == expected
    assert {k for k, v in levels.LEVEL_OF_STRENGTH.items() if v == "inferred"} == {"corroborated", "inferred"}
