"""Provisional synthetic G1/G7 labels, not owner sign-off or an estimate of accuracy on live questions.

One Northeast paid order per booking, calendar Q1 2026 inclusive, USD. The replica is acceptable for an
answer; a citation requirement is a separate question. Missing refunds are unknown, not zero. In the
paired cases the candidate is the *first* writer's calculation. Vary only the indicated data or reply.
"""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest
from genie_one_eval import review_rule
from genie_one_eval.contracts.rows import reference_spec, rows_hash
from genie_one_eval.generate import levels
from genie_one_eval.generate.cross_asset import qualify_cross
from genie_one_eval.generate.curated_sql import CuratedSource
from genie_one_eval.generate.phrase import PhraseError, phrase, phrase_input
from genie_one_eval.generate.plan import period_filter
from genie_one_eval.generate.route import CrossKeyError, CrossSpec, cross_route
from genie_one_eval.generate.store import dataset_record
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.rules.answer import answer_check
from hypothesis import given, settings
from hypothesis import strategies as st

from . import test_wi_m3g_08_gate_qualify as gate
from ._generation_sales import (
    BASE,
    CHANNELS,
    FILTERS,
    GROSS,
    METADATA,
    NET,
    NOW,
    ORDERS,
    OTHER,
    OWNER,
    PAID,
    QUESTION,
    RAW,
    TZ,
    WHERE,
    Ledger,
    candidate,
    qualify,
    route,
    sales_cell,
)
from .test_wi_m3g_05_route import writers
from .test_wi_m3g_26_table_sql import FIELD, SNIPPET, defined

BOOKS = PAID + OTHER
ZERO_REFUNDS = (*PAID[:2], PAID[2]._replace(refund=0), *OTHER)
MISSING_REFUND = (*PAID[:2], PAID[2]._replace(refund=None), *OTHER)
EQUIVALENT = f"SELECT SUM(net_sales) AS total FROM {ORDERS} {WHERE}"
NO_CANCEL_FILTER = NET.replace(" AND status = 'paid'", "")
WEB_ONLY = NET + " AND channel = 'web'"
EARLY_CLOSE = NET.replace("03-31", "03-30")


@pytest.mark.parametrize("orders,dollars", [
    pytest.param(BOOKS, "4200000", id="4500000-gross-minus-300000-refunds"),
    pytest.param(ZERO_REFUNDS, "4500000", id="coincident-gross"),
    pytest.param((*PAID[:2], PAID[2]._replace(refund=450000), *OTHER), "4050000", id="larger-refund"),
    pytest.param((*BOOKS, PAID[0]._replace(amount=-120000)), "4080000", id="signed-reversal"),
    pytest.param((*BOOKS, PAID[1]._replace(amount=50000)), "4250000", id="late-booking"),
    pytest.param((*PAID, OTHER[0]._replace(amount=9000000), *OTHER[1:]), "4200000", id="irrelevant-cancellation"),
    pytest.param((*PAID[:2], PAID[2]._replace(date="2026-04-01"), *OTHER), "3500000", id="past-close"),
    pytest.param((PAID[0]._replace(refund=2500000),), "0", id="all-returned-not-null"),
])
def test_owner_calculation_survives_the_independent_read_of_the_final_wording(orders, dollars):
    ledger = Ledger(orders)
    models = writers(GROSS, GROSS)
    keyed = route(ledger, writers=models, certification="certified")
    assert (keyed.route.kind, keyed.key_strength, keyed.definition_source) == ("table_sql", "defined", SNIPPET)
    assert all(not w.calls for w in models)  # asset certification alone is not a certified measure
    assert keyed.key.rows_sample == [[dollars]]
    asked = candidate(keyed)
    assert asked.question == QUESTION
    assert phrase_input(asked.route, []) == {
        "measure": "net_sales", "dimensions": [], "filters": [*FILTERS[:2], {**FILTERS[2], "op": "between"}],
        "time_period": {"time_grain": None, "as_of": None, "timezone": TZ}, "style_examples": [],
    }
    quality = gate.helper()
    metadata = {ORDERS: {**METADATA[ORDERS], "definitions": levels.owner_definitions(as_asset_semantics(OWNER))}}
    result, = qualify(ledger, asked, quality=quality, metadata=metadata)
    assert result.qualification.state == "qualified" and result.qualification.key_at_generate == keyed.key
    assert quality.asked("question_quality")[0]["measure"] == {
        "name": "net_sales", "definition": "SUM(`amount`) - SUM(`refund`)"}
    assert ledger.reads.count(keyed.route.sql) == 2 and NET in ledger.reads


@pytest.mark.parametrize("orders,proposal,peer,reader,label,actual", [
    pytest.param(BOOKS, NET, EQUIVALENT, NET, "4200000", "4200000", id="equivalent"),
    pytest.param(ZERO_REFUNDS, GROSS, NET, NET, "4500000", "4500000", id="coincidental"),
    pytest.param(BOOKS, GROSS, GROSS, GROSS, "4200000", "4500000", id="shared-gross-error"),
    pytest.param(BOOKS, NO_CANCEL_FILTER, NO_CANCEL_FILTER, NO_CANCEL_FILTER, "4200000", "4900000", id="cancelled"),
    pytest.param(BOOKS, WEB_ONLY, WEB_ONLY, WEB_ONLY, "4200000", "3200000", id="hidden-segment"),
    pytest.param(BOOKS, EARLY_CLOSE, EARLY_CLOSE, EARLY_CLOSE, "4200000", "3500000", id="off-by-one-day"),
    pytest.param(MISSING_REFUND, NET, NET, NET, None, "3500000", id="unknown-refund-skipped"),
])
def test_three_agreeing_readers_support_inference_not_confirmation(orders, proposal, peer, reader, label, actual):
    ledger = Ledger(orders)
    pair = writers(proposal, peer)
    proposal_key = route(ledger, record=RAW, writers=pair, certification="certified")
    assert proposal_key.route.kind == "corroborated_sql" and proposal_key.route.corroboration.agreed
    assert proposal_key.definition_source.kind == "table_columns"
    assert [len(w.calls) for w in pair] == [1, 1]
    result, = qualify(ledger, candidate(proposal_key), reader=reader)
    item = gate.item(result)
    assert item.qualification.state == "qualified" and item.key_strength == "inferred"
    assert review_rule.approval_reasons(item.key_strength, ()) == ["inferred"]
    assert answer_check(dataset_record(item)["expectations"]) == "rows_match"
    assert item.qualification.key_at_generate.rows_sample == [[actual]]
    if label is not None:
        # The independently defined measure and the generated reference are not interchangeable.
        assert route(ledger).key.rows_sample == [[label]]
    else:
        # Both SQL formulations return a number. Neither establishes the missing refund's amount.
        assert route(ledger).key.rows_sample == [["4500000"]]
        assert item.qualification.key_at_generate.rows_sample != [["4500000"]]


@pytest.mark.parametrize("first,second,reader,reason", [
    (GROSS, NET, NET, "writers"),     # withhold a bad candidate
    (NET, GROSS, NET, "writers"),     # lose a valid candidate
    (GROSS, GROSS, NET, "reader"),    # withhold a bad candidate, keep as clarification
    (NET, NET, GROSS, "reader"),      # lose a valid calculation to a mistaken reader
])
def test_disagreement_is_not_an_answer_key(first, second, reader, reason):
    ledger = Ledger()
    outcome = route(ledger, record=RAW, writers=writers(first, second))
    assert ledger.execute(first).rows == ([["4500000"]] if first == GROSS else [["4200000"]])
    model = gate.round_tripper(gate.answer(sql=reader))
    checked, = qualify(ledger, candidate(outcome), rt=model)
    item = gate.item(checked)
    assert item.golden_route.sql == first and item.key_strength == "draft"
    assert answer_check(dataset_record(item)["expectations"]) is None
    if reason == "writers":
        assert (outcome.key, item.qualification.state, model.calls) == (None, "qualified", [])
        assert gate.outcome(gate.checks(checked)["round_trip"]) == ("not_run", "no_key")
    else:
        assert (item.qualification.state, item.item_kind, item.expect) == ("ambiguity_test", "ambiguous", "clarify")
        assert item.qualification.reasons == ["round_trip:key_not_reproduced"]


@settings(max_examples=16, deadline=None, derandomize=True)
@given(st.integers(min_value=1, max_value=1_500_000))
def test_one_refund_breaks_the_coincidence_but_not_the_owner_calculation(refund):
    ledger = Ledger((*PAID[:2], PAID[2]._replace(refund=refund), *OTHER))
    assert route(ledger).key.rows_sample == [[str(4_500_000 - refund)]]
    candidate_key = route(ledger, record=RAW, writers=writers(GROSS, NET))
    assert (candidate_key.key_strength, candidate_key.key) == ("draft", None)


def test_a_reader_from_the_phraser_family_cannot_confirm_the_reference():
    ledger = Ledger()
    echo = gate.Model(gate.PHRASER, round_trip_sql=gate.answer(sql=NET))
    result, = qualify(ledger, candidate(route(ledger)), rt=echo)
    assert not echo.calls and result.qualification.state == "excluded"
    assert gate.checks(result)["round_trip"].detail["undecidable"] == "round_trip_model_missing"


def test_unpinned_last_quarter_and_timezone_drift_are_refused_before_reading_an_answer():
    keyed = route(Ledger())
    with pytest.raises(PhraseError, match="bad_as_of"):
        candidate(keyed, question="What were Northeast net sales last quarter?")
    model = gate.Model(gate.PHRASER, phrase_question=gate.answer(question=QUESTION))
    with pytest.raises(PhraseError, match="timezone_mismatch"):
        phrase(keyed.route, key=keyed.key, scope_timezone="UTC", complete=model)
    assert not model.calls


def test_calendar_close_depends_on_local_day_and_a_fiscal_label_is_not_a_calendar_definition():
    table = as_asset_semantics(table_semantics(ORDERS, [{"name": "fiscal_quarter", "type": "STRING"}]))
    periods = {"fiscal_quarter": ["2025-Q4", "2026-Q1", "2026-Q2"]}
    midnight = datetime(2026, 4, 1, 2, tzinfo=UTC)
    assert period_filter(table, periods, midnight.astimezone(ZoneInfo(TZ)).date())["values"] == ["2025-Q4"]
    assert period_filter(table, periods, midnight.date())["values"] == ["2026-Q1"]
    # Finance's hypothetical February-start fiscal Q1 ends April 30, not March 31. No fiscal calendar is an input.
    assert period_filter(table, periods, NOW.date()) == {"dimension": "fiscal_quarter", "op": "eq",
                                                         "values": ["2026-Q1"]}
    assert period_filter(table, periods, None) is None
    dates = table_semantics(ORDERS, [{"name": n, "type": "DATE"} for n in ("order_date", "settled_date")])
    assert period_filter(as_asset_semantics(dates), {}, NOW.date()) is None


@pytest.mark.parametrize("name,formula,expected", [
    ("bookings", "COUNT(*)", 3),
    ("buyers", "COUNT(DISTINCT `customer_id`)", 2),
    ("returned_percent", "100.0 * SUM(`refund`) / SUM(`amount`)", 100 * 300_000 / 4_500_000),
    ("mean_order_percent", "AVG(100.0 * `refund` / `amount`)", 10),
])
def test_booking_grain_and_dollar_weighted_refund_rate(name, formula, expected):
    ledger = Ledger()
    out = route(ledger, record=defined(BASE, name, formula), plan=sales_cell(measure=name))
    assert out.key_strength == "defined" and out.route.measure == name
    assert float(out.key.rows_sample[0][0]) == pytest.approx(expected)


@pytest.mark.parametrize("amount,correct", [
    ("2.68", True), ("2.675", True), ("2.685", True), ("2.686", False), ("268", False), (None, False),
])
def test_reference_precision_is_not_permission_to_confuse_dollars_with_cents(amount, correct):
    columns = [{"name": "net_dollars", "type_text": "DECIMAL(18,2)"}]
    dollars = [["2.68"]]
    spec = reference_spec(columns, dollars)
    assert spec == [{"type_text": "DECIMAL(18,2)", "scale": 2}]
    assert (rows_hash(columns, [[amount]], spec=spec) == rows_hash(columns, dollars, spec=spec)) is correct


def _sales_probe(final, orders, dollars):
    """Only the local synthetic ledger. No counterfactual data is ever written to a workspace."""
    if dollars is None or not final.sql:
        return "insufficient"
    observed = Ledger(orders).execute(final.sql).rows
    return "consistent" if observed == [[str(dollars)]] else "contradiction"


def _sales_drift(plan, saved, wording):
    """Compare structured evidence for this single-table family. A match says nothing about the formula."""
    different = {name for name in ("measure", "group_by", "time_grain") if getattr(saved, name) != getattr(plan, name)}
    if [a.ref for a in saved.asset_refs] != [plan.asset_ref]:
        different.add("asset")
    if saved.timezone != TZ:
        different.add("timezone")
    planned = [(f.dimension, "between" if f.op == "range" else f.op, f.values) for f in plan.filters]
    if sorted(planned) != sorted((f.dimension, f.op, f.values) for f in saved.filters):
        different.add("filters")
    if wording is None:
        different.add("insufficient")
    elif phrase_input(saved, []) != wording:
        different.add("wording")
    return different


@pytest.mark.parametrize("sql,expected", [
    (NET, "consistent"), (EQUIVALENT.replace("AS total", "AS net_sales"), "consistent"),
    (EQUIVALENT, "consistent"),
    (GROSS, "contradiction"), (WEB_ONLY, "contradiction"), (EARLY_CLOSE, "contradiction"),
    (NO_CANCEL_FILTER, "contradiction"),
], ids=["subtract", "computed-column", "alias", "gross", "hidden-segment", "early-close", "cancelled"])
def test_shadow_probe_of_the_final_sql_with_independent_business_totals(sql, expected):
    plan = sales_cell()
    ledger = Ledger(ZERO_REFUNDS)
    first = route(ledger, record=RAW, plan=plan, writers=writers(sql, sql))
    checked, = qualify(ledger, candidate(first, plan=plan), reader=sql)
    if sql == EQUIVALENT:
        # 'total' works as a reader alias but not as the candidate's measure column. Count that lost coverage.
        assert checked.qualification.state == "excluded"
        assert gate.checks(checked)["degenerate_key"].detail["undecidable"] == "no_measure_column"
    else:
        assert checked.qualification.state == "qualified", checked.qualification.reasons
    assert checked.candidate.key_strength == "inferred"
    final = checked.candidate.route
    # The same net-sales labels and the same phrasing fields can accompany the wrong calculation.
    assert _sales_drift(plan, final, phrase_input(final, [])) == set()
    assert _sales_probe(final, ZERO_REFUNDS, 4_500_000) == ("consistent" if sql == GROSS else expected)
    assert _sales_probe(final, BOOKS, 4_200_000) == expected
    assert _sales_probe(final, MISSING_REFUND, None) == "insufficient"
    # This shadow read never changes the run, eligibility, or the stored generator state.
    assert review_rule.approval_reasons(checked.candidate.key_strength, ()) == ["inferred"]


def test_structured_drift_between_plan_route_and_phraser_is_distinct_from_missing_evidence():
    plan = sales_cell()
    saved = route(Ledger(), plan=plan).route
    wording = phrase_input(saved, [])
    assert _sales_drift(plan, saved, wording) == set()
    for field, change in [("measure", "amount"), ("filters", saved.filters[:-1]), ("timezone", "UTC"),
                          ("group_by", ["channel"]), ("time_grain", "month")]:
        different = saved.model_copy(update={field: change})
        assert _sales_drift(plan, different, phrase_input(different, [])) == {field}
    assert _sales_drift(plan, saved, {**wording, "dimensions": ["channel"]}) == {"wording"}
    assert _sales_drift(plan, saved, None) == {"insufficient"}
    alternate = saved.asset_refs[0].model_copy(update={"ref": "main.demo.gross_receipts"})
    assert _sales_drift(plan, saved.model_copy(update={"asset_refs": [alternate]}), wording) == {"asset"}


def test_unseen_region_empty_set_and_null_amount_are_not_zero():
    ledger = Ledger()
    absent = sales_cell(filters=[{**FILTERS[0], "values": ["Northwest"]}, *FILTERS[1:]])
    empty = route(ledger, plan=absent)
    assert empty.key.rows_sample == [[None]]
    checked, = qualify(ledger, candidate(empty, plan=absent, question=QUESTION.replace("Northeast", "Northwest")),
                       reader=NET.replace("Northeast", "Northwest"))
    assert checked.qualification.state == "excluded"
    assert gate.checks(checked)["literal_values"].detail["missing"] == ["Northwest"]
    assert gate.checks(checked)["degenerate_key"].detail["undecidable"] == "all_measures_null"
    grouped = sales_cell(group_by=["channel"], filters=[f.model_dump() for f in absent.filters])
    no_groups = route(ledger, plan=grouped)
    assert no_groups.key.row_count == 0 and no_groups.key.rows_sample == []
    checked, = qualify(ledger, candidate(no_groups, plan=grouped, question="Net sales by channel in the Northwest?"))
    assert gate.checks(checked)["non_empty"].reason == "no_rows" and checked.qualification.state == "excluded"


def test_the_same_business_name_can_refer_to_different_definitions():
    ledger = Ledger()
    snippet = route(ledger, record=OWNER)
    dashboard = route(ledger, record=defined(BASE, "net_sales", "SUM(`amount`)", FIELD))
    assert snippet.key_strength == dashboard.key_strength == "defined"
    assert (snippet.definition_source, dashboard.definition_source) == (SNIPPET, FIELD)
    assert snippet.key.rows_sample == [["4200000"]] and dashboard.key.rows_sample == [["4500000"]]
    assert candidate(snippet).item_id == candidate(dashboard).item_id
    result, = qualify(ledger, candidate(dashboard), reader=NET)
    assert result.qualification.state == "ambiguity_test"


def test_curated_owner_standing_changes_the_level_but_not_the_numbers_and_conflict_stops_before_sql():
    ledger = Ledger(PAID)
    plan = sales_cell(group_by=["channel"], measure="amount", filters=[])
    sql = f"SELECT channel, SUM(amount) AS amount FROM {ORDERS} GROUP BY channel"
    dashboard = CuratedSource("dashboard_dataset", "board/sum", sql, "dashboard_dataset:board/sum")
    for standing, level in [("domain", "defined"), ("found_from_table", "inferred")]:
        out = route(ledger, plan=plan, curated=[dashboard], standings={"board": standing})
        assert (out.route.kind, out.route.curated.ref, out.key_strength) == ("curated_sql", "board/sum", level)
        assert sorted(out.key.rows_sample) == [["store", "1000000"], ["web", "3500000"]]
    other = CuratedSource("agent_benchmark", "agent/mean", sql.replace("SUM", "AVG"), "agent_benchmark:agent/mean")
    ledger.reads.clear()
    assert route(ledger, plan=plan, curated=[dashboard, other]).excluded == "route_error:AmbiguousCurated"
    assert ledger.reads == []


@pytest.mark.parametrize("shape,expected", [("aggregation", "qualified"), ("top_n", "ambiguity_test")])
def test_tied_channels_in_opposite_orders_and_with_reordered_columns(shape, expected):
    ledger = Ledger((PAID[0]._replace(amount=1000000), PAID[1]))
    plan = sales_cell(shape=shape, group_by=["channel"])
    sql = (f"SELECT channel, SUM(amount - refund) AS net_sales FROM {ORDERS} {WHERE} "
           "GROUP BY channel ORDER BY net_sales DESC, channel ASC")
    other = (f"SELECT SUM(net_sales) AS total, channel AS medium FROM {ORDERS} {WHERE} "
             "GROUP BY channel ORDER BY total DESC, medium DESC")
    outcome = route(ledger, record=RAW, plan=plan, writers=writers(sql, sql))
    assert outcome.key.rows_sample == [["store", "1000000"], ["web", "1000000"]]
    assert ledger.execute(other).rows == [["1000000", "web"], ["1000000", "store"]]
    prompt = "Rank the two channels by net sales" if shape == "top_n" else "What were net sales by channel"
    asked = candidate(outcome, plan=plan, question=prompt + " for paid Northeast orders in Q1 2026?")
    checked, = qualify(ledger, asked, reader=other)
    assert checked.qualification.state == expected
    assert gate.checks(checked)["round_trip"].reason == (None if shape == "aggregation" else "key_not_reproduced")


def test_a_single_channel_is_not_a_meaningful_breakdown_even_if_the_reader_reproduces_it():
    ledger = Ledger((PAID[0], PAID[2]))
    plan = sales_cell(group_by=["channel"])
    asked = candidate(route(ledger, plan=plan), plan=plan, question="How much net sales did each channel book?")
    checked, = qualify(ledger, asked, reader=f"SELECT channel, SUM(amount - refund) FROM {ORDERS} GROUP BY channel")
    assert checked.qualification.state == "excluded"
    assert gate.checks(checked)["degenerate_key"].reason == "single_value"
    assert gate.checks(checked)["round_trip"].outcome == "pass"


SPEC = CrossSpec(ORDERS, "net_sales", CHANNELS, None, "channel", kind="grouped_by", attribute="segment")
SEGMENTS = table_semantics(CHANNELS, [{"name": n, "type": "STRING"} for n in ("channel", "segment")])


def _join_inputs(ledger, evidence):
    tables = {ORDERS: OWNER, CHANNELS: SEGMENTS}
    return {"tables": tables, "semantics": {k: as_asset_semantics(v) for k, v in tables.items()},
            "certification": {ORDERS: "certified", CHANNELS: "none"}, "evidence": [evidence],
            "execute": ledger.key, "run_as": "app_sp", "timezone": TZ, "as_of": None}


@pytest.mark.parametrize("segments,evidence,rows,level,reason", [
    ([("web", "Online"), ("store", "Retail")], "uc_key", [["Online", "3200000"], ["Retail", "1000000"]],
     "defined", "join_backed"),
    ([("web", "Online"), ("store", "Retail"), ("web", "Online")], "owner_join_edge",
     [["Online", "3200000"], ["Retail", "1000000"]], "defined", "join_backed"),
    ([("web", "Online"), ("store", "Retail")], "name_match", [["Online", "3200000"], ["Retail", "1000000"]],
     "inferred", "join_name_match"),
    ([("web", "Online")], "uc_key", [["Online", "3200000"]], "defined", "join_backed"),
])
def test_preaggregation_prevents_duplicate_credit_but_unmatched_bookings_disappear(segments, evidence, rows,
                                                                                  level, reason):
    ledger = Ledger(PAID, segments)
    inputs = _join_inputs(ledger, evidence)
    joined, key, strength = cross_route(SPEC, **inputs)
    assert sorted(key.rows_sample) == rows and strength == level
    assert joined.cross.join.evidence == evidence and joined.cross.join.level == level
    parts = [levels.table_part_forecast(as_asset_semantics(OWNER), "net_sales", "certified"),
             levels.lookup_part_forecast("none")]
    assert levels.cross_forecast(parts, [evidence]) == (level, reason)
    plan = gate.answer(numerator={"asset": ORDERS, "measure": "net_sales"}, denominator=None,
                       group_by=["segment"], filters=[])
    state, checks = qualify_cross(SPEC, key, "Net sales by channel segment?", **inputs,
                                  round_trip_complete=lambda *_: plan)
    assert state == "qualified" and all(c.outcome == "pass" for c in checks)
    assert ledger.reads.count(joined.sql) == 3
    # The business total includes *every* booking. Missing dimension coverage loses $1M silently.
    missing = 4_200_000 - sum(int(v) for _, v in key.rows_sample)
    assert missing == (0 if ("store", "Retail") in segments else 1_000_000)


def test_a_closed_cross_reader_cannot_supply_its_own_sql():
    ledger = Ledger(PAID)
    inputs = _join_inputs(ledger, "uc_key")
    _, key, _ = cross_route(SPEC, **inputs)
    state, checks = qualify_cross(SPEC, key, "Net sales by segment?", **inputs,
                                  round_trip_complete=lambda *_: gate.answer(sql=GROSS))
    assert state == "excluded" and checks[-1].reason == "undecidable"
    assert checks[-1].detail == {"undecidable": "unusable_answer"} and GROSS not in ledger.reads


def test_two_web_orders_times_two_segments_is_refused_before_the_many_to_many_join():
    ledger = Ledger(PAID, [("web", "Online"), ("web", "Wholesale"), ("store", "Retail")])
    with pytest.raises(CrossKeyError, match="fan_out"):
        cross_route(SPEC, **_join_inputs(ledger, "uc_key"))
    assert len(ledger.reads) == 1 and "HAVING COUNT(DISTINCT" in ledger.reads[0]
