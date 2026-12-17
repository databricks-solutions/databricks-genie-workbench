"""Distinguish a fresh batch's duplicate rule, the store's carry rule and the decision prepare actually uses."""

import json

import pytest
from genie_one_eval import pipeline, review_rule
from genie_one_eval.generate import cross_asset
from genie_one_eval.generate import store as gs
from genie_one_eval.generate.route import CrossSpec, cross_route
from genie_one_eval.rules.answer import checks_of
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS, GENERATE_RUNS

from . import crossfixture as cross
from . import test_wi_m3g_08_gate_qualify as gate
from . import test_wi_m3g_11_benchmark_prepare as bench
from ._generation_sales import (
    FILTERS,
    GROSS,
    NET,
    ORDERS,
    OTHER,
    PAID,
    QUESTION,
    RAW,
    Ledger,
    candidate,
    qualify,
    route,
    sales_cell,
)
from ._run_config import run_config
from .fake_workspace import FakeWorkspaceClient
from .test_lane_k_approval_prepare import Q01, Q02, Q13, _decision
from .test_wi_m1_08_job_phases import RUN_1, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401
from .test_wi_m3g_05_route import writers
from .test_wi_m3g_09_store import CAT, SCH, SCOPE

PATTERN = "orders.net_sales:aggregation"
ALIAS = "mv_" + PATTERN


def _check_reuse(previous, current, *, retained=False):
    """Compare two independently qualified candidates at the rule boundary, before carry selects a winner."""
    assert previous.pattern_id == current.pattern_id
    row = gs.item_row(current, version=2, holdout=False)
    assert gs.item_from_row(row).golden_route == current.golden_route
    member = pipeline._rule_item(row)
    assert review_rule.waiting_patterns([member], ()) == {current.pattern_id}
    old = pipeline._rule_item(gs.item_row(previous, version=1, holdout=False))
    decision = review_rule.Decision("approve", review_rule.coverage_json([old]))
    expected = set() if retained else {current.pattern_id}
    assert review_rule.waiting_patterns([member], {previous.pattern_id: decision}) == expected


@pytest.mark.parametrize("sql,refund,expected", [
    pytest.param(NET, 300_000, "4200000", id="unchanged"),
    pytest.param(NET, 450_000, "4050000", id="ordinary-refresh"),
    pytest.param(GROSS, 300_000, "4500000", id="formula-changed"),
])
def test_pattern_approval_distinguishes_a_data_refresh_from_a_changed_calculation(sql, refund, expected):
    def proposed(statement, amount):
        ledger = Ledger((*PAID[:2], PAID[2]._replace(refund=amount), *OTHER))
        asked = candidate(route(ledger, record=RAW, writers=writers(statement, statement)))
        checked, = qualify(ledger, asked, reader=statement)
        assert checked.qualification.state == "qualified"
        return gate.item(checked)

    old = proposed(NET, 300_000)
    new = proposed(sql, refund)
    assert old.qualification.key_at_generate.rows_sample == [["4200000"]]
    assert new.qualification.key_at_generate.rows_sample == [[expected]]
    assert new.item_id == old.item_id
    assert (new.golden_route.sql == old.golden_route.sql) is (sql == NET)
    _check_reuse(old, new, retained=sql == NET)


@pytest.mark.parametrize("first_evidence,dimension", [
    pytest.param("name_match", "product_line", id="join-changed"),
    pytest.param("uc_key", "region", id="join-proof-lost"),
])
def test_pattern_key_omits_the_join_dimension_and_its_provenance(first_evidence, dimension):
    def proposed(shared, evidence, version):
        spec = CrossSpec(cross.REVENUE, "net_revenue", cross.ORDERS, "order_count", shared)
        inputs = {
            "semantics": cross.semantics(), "certification": cross.certified(), "evidence": [evidence],
            "execute": cross.FakeWarehouse(), "run_as": "app_sp", "as_of": None, "timezone": cross.TZ,
        }
        joined, key, strength = cross_route(spec, **inputs)
        question = f"What was net revenue per order by {shared.replace('_', ' ')}?"
        reader = cross.FakeModel(cross.round_trip_plan(group_by=[shared]))
        state, checks = cross_asset.qualify_cross(spec, key, question, **inputs, round_trip_complete=reader)
        assert state == "qualified"
        return cross_asset.cross_item(spec, joined, key, strength, question, checks, state, scope_id=SCOPE,
                                      scope_version=1, benchmark_version=version, when=cross.NOW)

    old = proposed("region", first_evidence, 1)
    new = proposed(dimension, "name_match", 2)
    assert old.key_strength == ("defined" if first_evidence == "uc_key" else "inferred")
    assert new.key_strength == "inferred"
    assert (new.item_id == old.item_id) is (dimension == "region")
    assert [row[0] for row in new.qualification.key_at_generate.rows_sample] == (
        ["North", "South"] if dimension == "region" else ["A", "B"])
    # An earlier decision may exist even if the older member alone didn't need one. No claim about default yield.
    _check_reuse(old, new)


def test_gate_deduplicates_fresh_siblings_but_not_a_distinct_route_beside_a_carried_one():
    ledger = Ledger()
    owner = candidate(route(ledger))
    model = candidate(route(ledger, record=RAW, writers=writers(NET, NET)))
    assert owner.pattern_id == model.pattern_id == PATTERN and owner.item_id != model.item_id
    assert (owner.key_strength, model.key_strength) == ("defined", "inferred")
    for pair in ((owner, model), (model, owner)):
        results = sorted(qualify(ledger, *pair), key=lambda q: q.candidate.item_id)
        assert results[0].qualification.state == "qualified"
        assert results[1].qualification.reasons == ["duplicate:duplicate_of"]
        assert gate.checks(results[1])["duplicate"].detail["duplicate_of"] == results[0].candidate.item_id
    duplicate, fresh = qualify(ledger, owner, model, carried={owner.item_id})
    assert duplicate.qualification.reasons == ["duplicate:duplicate_of"]
    assert fresh.qualification.state == "qualified"


@pytest.mark.parametrize("first_key,second_key,repairs,held,representative,waiting_id", [
    ("defined", "inferred", (), (), Q01, Q02),
    ("inferred", "defined", (), (), Q01, Q01),
    ("defined", "defined", ("quality",), (), Q01, Q02),
    ("defined", "defined", ("quality",), (Q01,), Q02, Q02),
    ("inferred", "defined", (), (Q01, Q02), Q01, Q01),
    ("defined", "inferred", (), (Q01, Q02), Q01, Q02),
])
def test_stored_member_order_and_holdout_never_mask_a_risky_member(
        fake_mlflow, first_key, second_key, repairs, held, representative, waiting_id):  # noqa: F811
    # Persisted shape controls: permute the risks across the lower/higher IDs, not just the input order.
    # The independent third item lets prepare record skipped counts even when the whole group waits.
    rows = [bench._item(Q13),
            bench._item(Q02, pattern_id=PATTERN, key_strength=second_key, failed_before=repairs, holdout=Q02 in held),
            bench._item(Q01, pattern_id=PATTERN, key_strength=first_key, holdout=Q01 in held)]
    bench._seed(fake_mlflow(), bench.BENCH, rows)
    s, config = bench._run(_workspace(), bench.BENCH, rows)
    members = [pipeline._rule_item(row) for row in s.store.benchmark_items_at(2) if row["pattern_id"] == PATTERN]
    assert review_rule.representative(members).item_id == representative
    assert review_rule.waiting_patterns(reversed(members), ()) == {PATTERN}
    pipeline.run_phase("prepare", RUN_1, config, s)
    assert {r["question_id"] for r in s.store.questions(RUN_1)} == {Q01, Q02, Q13} - {waiting_id}
    logged = json.loads(s.store.get_run(RUN_1)["config_json"])
    assert logged.get("awaiting_approval") == {"items": 1, "pattern_ids": [PATTERN]}


@pytest.mark.parametrize("decisions,ready", [
    ({}, False), ({ALIAS: "approve"}, True), ({ALIAS: "reject"}, False),
    ({PATTERN: "approve", ALIAS: "reject"}, False), ({PATTERN: "reject", ALIAS: "approve"}, False),
])
def test_previous_decision_never_covers_the_new_filter_and_repair(fake_mlflow, decisions, ready):  # noqa: F811
    """The gate and store admit these two siblings across versions. This isn't a claim about default-plan yield."""
    fake_mlflow(readback="uc_observed")
    ledger = Ledger()
    workspace = FakeWorkspaceClient(ledger)
    store = Store(ledger, CAT, SCH)
    store.ensure_tables()

    def save(q, version):
        item = gs.item_from_qualified(q, scope_id=SCOPE, scope_version=3, version=version)
        return gs.store_version(store, catalog=CAT, schema=SCH, experiment_id="100", scope_id=SCOPE,
                                scope_version=3, version=version, target=version, fresh=[item], seed=4, share=0.5,
                                retire={}, rejected=gs.rejected_patterns(store, SCOPE))

    def record(decision):
        for pattern, value in decisions.items():
            if value == decision:
                seen = store.benchmark_items_at(1) if value == "approve" else []
                store.insert_new(BENCHMARK_DECISIONS, [{**_decision(pattern, value, seen), "scope_id": SCOPE}])

    first = candidate(route(ledger, record=RAW, writers=writers(NET, NET)))
    before, = qualify(ledger, first)
    one, = save(before, 1).items
    record("approve")  # the reviewer has only seen the Northeast calculation
    west = sales_cell(filters=[{**FILTERS[0], "values": ["West"]}, *FILTERS[1:]])
    sql = GROSS.replace("Northeast", "West")
    second = candidate(route(ledger, record=RAW, plan=west, writers=writers(sql, sql)),
                       plan=west, question="What did we sell in the West?")
    helper = gate.helper(quality=[gate.UNREALISTIC, gate.GOOD],
                         repair=gate.answer(question=QUESTION.replace("Northeast", "West")))
    after, = qualify(ledger, second, reader=sql, carried={one.item_id}, repair=helper, quality=helper)
    assert after.qualification.repair.failed_before == ["quality"]
    assert after.qualification.state == "qualified"
    assert len(helper.asked("repair_question")) == 1
    assert [p["question"] for p in helper.asked("question_quality")] == [
        "What did we sell in the West?", QUESTION.replace("Northeast", "West")]
    assert after.candidate.item_id != one.item_id and after.candidate.pattern_id == one.pattern_id == PATTERN
    assert after.candidate.key.rows_sample == [["400000"]]
    assert route(ledger, plan=west).key.rows_sample == [["350000"]]  # $400k less the $50k West refund
    version = save(after, 2)
    assert {i.item_id: i.holdout for i in version.items} == {one.item_id: False, second.item_id: True}
    record("reject")
    store.insert_new(GENERATE_RUNS, [bench._generate_run(SCOPE, 2)])
    config = run_config(question_set_ref=version.dataset_name, experiment_folder=FOLDER, repeats=1)
    s = _start(workspace, config=config)
    s.metadata = bench.DemoContexts({ORDERS: "Bookings."})
    if ready:
        pipeline.run_phase("prepare", RUN_1, config, s)
        assert checks_of(store.questions(RUN_1)) == {one.item_id: "rows_match"}
        assert json.loads(store.get_run(RUN_1)["config_json"])["awaiting_approval"] == {
            "items": 1, "pattern_ids": [PATTERN]}
    else:
        with pytest.raises(pipeline.PreflightError, match="^benchmark_items nothing_ready$"):
            pipeline.run_phase("prepare", RUN_1, config, s)
        assert store.questions(RUN_1) == []
    # A rejection on either spelling wins for prepare and subsequent carry.
    next_items, _ = gs.build_version(version=3, scope_version=3, previous=version.items, fresh=[], retire={},
                                     rejected=gs.rejected_patterns(store, SCOPE), target=2, seed=4, share=0.5)
    assert {i.retired_reason for i in next_items} == ({"rejected"} if "reject" in decisions.values() else {None})


def test_a_disagreed_calculation_can_represent_a_pattern_even_with_a_repaired_sibling():
    ledger = Ledger()
    weak = candidate(route(ledger, record=RAW, writers=writers(GROSS, NET)))
    weak_result, = qualify(ledger, weak)
    draft = gate.item(weak_result)
    assert draft.key_strength == "draft" and draft.qualification.state == "qualified"
    assert draft.golden_route.sql == GROSS and draft.qualification.key_at_generate is None
    sibling = candidate(route(ledger), question="How much did we book?")
    repair = gate.helper(quality=[gate.UNREALISTIC, gate.GOOD], repair=gate.answer(question=QUESTION))
    repaired, = qualify(ledger, sibling, carried={draft.item_id}, quality=repair, repair=repair)
    items, _ = gs.build_version(version=2, scope_version=1, previous=[draft], fresh=[gate.item(repaired)],
                                retire={}, rejected=set(), target=2, seed=0, share=0.5)
    members = [pipeline._rule_item(gs.item_row(i, version=2, holdout=i.holdout)) for i in items]
    assert {i.pattern_id for i in members if i.runnable} == {PATTERN}
    assert review_rule.representative(members).key_strength == "draft"
    assert any(i.holdout and i.failed_before == ("quality",) for i in members)
    assert review_rule.waiting_patterns(members, ()) == {PATTERN}
