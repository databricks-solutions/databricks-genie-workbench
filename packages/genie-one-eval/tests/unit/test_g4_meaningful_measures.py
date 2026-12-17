"""G4 (the lead's walk): generate's questions for a table were a count of records per identifier, and a cross
question was a count per count. From first principles: a table's measures are its numeric columns (SUM, or AVG for a rate),
agreed by two writers; identifiers (ids, codes, numbers, tickets) are never summed or grouped by; a ratio is planned only
where its parts make a quantity a business user asks for (never the same measure, two counts, or an average). The judge and
the phraser are told the same rules (question_quality@3, phrase_question@2). Synthetic tables only; no model is called."""

from __future__ import annotations

import pytest
from genie_one_eval.contracts.scope import TableMeasure, TableSemantics
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import route as R
from genie_one_eval.generate.phrase import PHRASE_V1, PHRASE_V2
from genie_one_eval.generate.qualify import QUALITY_V3
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.table_semantics import aggregate_for, as_asset_semantics, identifier_like, table_semantics

DEFINITION = {"scope_id": "scope-g4", "personas": [], "rubric_items": [],
              "cost_cap": {"asks": None, "model_calls": None}}
REVENUE = [{"name": "region", "type": "STRING"}, {"name": "carrier_name", "type": "STRING"},
           {"name": "total_operating_revenue", "type": "DECIMAL(18,2)"}, {"name": "load_factor", "type": "DECIMAL(5,4)"},
           {"name": "ticket_number", "type": "STRING"}, {"name": "carrier_code", "type": "STRING"}]
# The two facts carry one entity key (carrier_code), so they are related and their ratio is planned
PASSENGERS = [{"name": "region", "type": "STRING"}, {"name": "carrier_name", "type": "STRING"},
              {"name": "passengers_booked", "type": "BIGINT"}, {"name": "booking_code", "type": "STRING"},
              {"name": "carrier_code", "type": "STRING"}]
DIMS_ONLY_A = [{"name": "region", "type": "STRING"}, {"name": "carrier_name", "type": "STRING"}]
DIMS_ONLY_B = [{"name": "region", "type": "STRING"}, {"name": "carrier_name", "type": "STRING"},
               {"name": "ticket_number", "type": "STRING"}]
REV, PAX, COUNT_A, COUNT_B = "main.demo.t_revenue", "main.demo.t_passengers", "main.demo.t_dims_a", "main.demo.t_dims_b"


def _table(ref, columns, use=4):
    """(the asset as the resolution lists it, its semantics as the planner reads them) for a table of ``columns``, read by
    the table reader with no owner's definition (every numeric column is a candidate, Inferred)."""
    record = table_semantics(ref, columns)
    asset = {"ref": ref, "kind": "table", "status": "ok", "certification": {"status": "none"}, "use_30d": use}
    return asset, as_asset_semantics(record)


def _plan(*entries):
    resolution = {"scope_version": 1, "error": None, "assets": [a for a, _ in entries]}
    semantics = [s for _, s in entries]
    return P.default_plan(DEFINITION, resolution, semantics, created_by="t", created_at="2026-12-07T00:00:00Z").plan


def _cross(plan):
    return [c for c in plan["cells"] if c["route_type"] == "cross_asset"]


# --- the identifier and aggregate rules ----------------------------------------------------------------------------------

@pytest.mark.parametrize("name", ["ticket_number", "customer_id", "Invoice_Number", "carrierCode", "booking_code",
                                  "pnr", "flight_no", "sku"])
def test_an_identifier_is_recognised_by_its_name(name):
    assert identifier_like(name)


@pytest.mark.parametrize("name", ["total_operating_revenue", "passengers_booked", "load_factor", "fare_amount",
                                  "region"])
def test_a_business_quantity_is_not_an_identifier(name):
    assert not identifier_like(name)


def test_a_rate_is_averaged_and_an_amount_is_summed():
    assert aggregate_for("load_factor") == "AVG" and aggregate_for("total_operating_revenue") == "SUM"
    assert aggregate_for("passengers_booked") == "SUM"


def test_the_reader_skips_identifiers_and_proposes_the_numeric_amounts_as_measures():
    record = table_semantics(REV, REVENUE)
    measures = {m.name: m for m in record.measures}
    assert list(measures) == ["COUNT(*)", "total_operating_revenue", "load_factor"]  # COUNT(*) first, no identifier
    assert measures["total_operating_revenue"].expr == "SUM(total_operating_revenue)"
    assert measures["load_factor"].expr == "AVG(load_factor)"
    assert measures["total_operating_revenue"].source.kind == "table_columns"  # Inferred: no owner's definition
    skipped = {s.name: s.reason for s in record.skipped}
    assert skipped["ticket_number"] == "identifier" and skipped["carrier_code"] == "identifier"
    assert "ticket_number" not in [d.name for d in record.dimensions]  # never a dimension
    assert "region" in [d.name for d in record.dimensions]


def test_a_cell_is_planned_on_the_amount_not_on_a_row_count_and_never_by_an_identifier():
    asset, sem = _table(REV, REVENUE)
    cells = P.candidate_cells(REV, asset, sem)
    measures = {c["measure"] for c in cells if c["measure"] is not None}
    assert "COUNT(*)" not in measures and {"total_operating_revenue", "load_factor"} <= measures
    grouped = {d for c in cells for d in c["group_by"]}
    assert "ticket_number" not in grouped and "carrier_code" not in grouped and "region" in grouped


# --- the cross pairs: meaningful ratios are planned, the others are refused -------------------------------------------

def test_revenue_per_passenger_is_planned_across_two_amount_tables():
    plan = _plan(_table(REV, REVENUE), _table(PAX, PASSENGERS))
    cells = _cross(plan)
    assert len(cells) == 1
    (c,) = cells
    assert {c["asset_ref"], c["cross"]["second"]} == {REV, PAX}
    assert {c["measure"], c["cross"]["second_measure"]} == {"total_operating_revenue", "passengers_booked"}
    assert c["group_by"] == ["region"]


def test_two_count_tables_sharing_a_dimension_are_never_a_cross_cell():
    assert _cross(_plan(_table(COUNT_A, DIMS_ONLY_A), _table(COUNT_B, DIMS_ONLY_B))) == []  # a count per count


def test_a_ratio_over_the_same_measure_is_refused():
    same = [{"name": "region", "type": "STRING"}, {"name": "net_amount", "type": "DECIMAL(18,2)"}]
    other = [{"name": "region", "type": "STRING"}, {"name": "net_amount", "type": "DECIMAL(18,2)"}]
    assert _cross(_plan(_table(REV, same), _table(PAX, other))) == []  # the same measure over itself


def test_a_ratio_over_an_average_is_refused():
    columns = [{"name": "region", "type": "STRING"}, {"name": "load_factor", "type": "DECIMAL(5,4)"}]
    assert _cross(_plan(_table(REV, REVENUE), _table(COUNT_A, columns))) == []  # load_factor is an average


def test_the_meaningfulness_rule_itself():
    assert P._meaningful_ratio("total_operating_revenue", "passengers_booked", "SUM", "SUM")
    assert P._meaningful_ratio("passengers_booked", "total_operating_revenue", "COUNT", "SUM")  # a count of a sum
    assert not P._meaningful_ratio("a", "a", "SUM", "SUM")
    assert not P._meaningful_ratio("COUNT(*)", "COUNT(*)", "COUNT", "COUNT")
    assert not P._meaningful_ratio("load_factor", "passengers_booked", "AVG", "SUM")


def test_a_saved_cross_cell_that_makes_no_meaningful_ratio_is_refused():
    resolution = {"scope_version": 1, "error": None, "assets": [_table(REV, REVENUE)[0], _table(PAX, PASSENGERS)[0]]}
    semantics = [_table(REV, REVENUE)[1], _table(PAX, PASSENGERS)[1]]
    plan = _plan(_table(REV, REVENUE), _table(PAX, PASSENGERS))
    (c,) = _cross(plan)
    bad = {**c, "cross": {**c["cross"], "second_measure": c["measure"]}}  # the same measure
    with pytest.raises(P.PlanRefused) as err:
        P.validate_plan({**plan, "cells": [bad]}, resolution, semantics)
    assert err.value.code == P.BRIEF_INVALID


# --- the writer is sent the aggregate; the judge and the phraser are told the rules ---------------------------------------

def test_the_writer_is_sent_the_aggregate_its_measure_is_computed_with():
    _, rev = _table(REV, REVENUE)
    assert R.measure_aggregate(rev, "total_operating_revenue") == "SUM"
    assert R.measure_aggregate(rev, "load_factor") == "AVG"
    assert R.measure_aggregate(rev, "COUNT(*)") == "COUNT"
    mv = metric_view_semantics("main.demo.mv", "version: 1.1\nsource: main.demo.t\nmeasures:\n  - name: m\n    expr: SUM(x)\n",
                               column_types={"x": "DECIMAL(18,2)"})
    assert R.measure_aggregate(mv, "m") is None  # a metric view's own measure is no aggregate here
    assert R.ROUTE_SQL_V5.ref == "route_sql@5" and "aggregate" in R.ROUTE_SQL_V5.text


def test_the_quality_judge_rejects_a_count_of_records_a_count_per_identifier_and_a_count_over_a_count():
    text = QUALITY_V3.text
    assert QUALITY_V3.ref == "question_quality@3"
    for rule in ("count of records", "count per identifier", "count divided by a count", "a ratio that means nothing"):
        assert rule in text, rule
    assert "in the asset's own words" in text and "judged_unrealistic" in text


def test_the_phraser_names_the_measure_in_business_words_and_never_calls_a_count_records():
    assert PHRASE_V2.ref == "phrase_question@2" and PHRASE_V1.ref == "phrase_question@1"
    assert "business words" in PHRASE_V2.text and "\"records\"" in PHRASE_V2.text
    assert PHRASE_V2.text.startswith(PHRASE_V1.text.removesuffix(
        'Reply with one JSON object and nothing else: {"question": "the question"}.'))


def test_the_planned_cells_of_the_synthetic_tables_never_count_rows(capsys):
    plan = _plan(_table(REV, REVENUE), _table(PAX, PASSENGERS))
    planned = [c for c in plan["cells"] if c["target_count"] >= 1 and c["route_type"] in ("table_sql", "cross_asset")]
    for c in planned:  # printed for the hand-back: the cells the synthetic scope asks
        print("G4 SAMPLE", c["asset_ref"], c["route_type"], c["measure"], (c.get("cross") or {}).get("second_measure"),
              c["group_by"], c["forecast_strength"])
    measures = {c["measure"] for c in planned} | {(c.get("cross") or {}).get("second_measure") for c in planned}
    assert planned and "COUNT(*)" not in measures  # a table's question is its amount, never its row count
    assert "G4 SAMPLE" in capsys.readouterr().out
