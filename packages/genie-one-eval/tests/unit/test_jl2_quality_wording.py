"""JL-2 (one owner for each judgment): wording belongs to the quality judge, judged against the
planner's definition. question_quality@5 keeps the four choices and judges wording only (whether a person would ask it
in these words, whether it has one reading given the measure's definition, whether it hints at the answer); its input
gains the measure's name and its owner's definition text, read from the asset's semantics (``levels.owner_definitions``,
where the table builder's and the metric view's definitions come from), and nothing else. Synthetic airline assets."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.scope import SemanticSource
from genie_one_eval.generate import levels
from genie_one_eval.generate import qualify as gate
from genie_one_eval.generate.semantics import AssetSemantics, Field, metric_view_semantics
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.jobs import generate_entry as rg

from .test_wi_m3g_08_gate_qualify import METADATA, MV, candidate, helper, run

LEGS = "main.air.mv_legs"
LEGS_YAML = """
version: 1.1
source: main.air.flight_legs
dimensions:
  - name: origin
    expr: origin
measures:
  - name: flights_operated
    expr: COUNT(DISTINCT flight_number) FILTER (WHERE status = 'Operated')
  - name: seats_flown
    expr: SUM(seats)
"""
DEFINED = "COUNT(DISTINCT flight_number) FILTER (WHERE status = 'Operated')"


# --- question_quality@5: the four choices, wording only --------------------------------------------------------------

def test_jl2_2a_qualify_sends_question_quality_v5_with_the_four_choices():
    assert gate.QUALITY is gate.QUALITY_V5
    assert gate.QUALITY_V5.ref == "question_quality@5"
    assert gate.QUALITY_V5.choices == gate.QUALITY_CHOICES == ("pass", "judged_unrealistic", "judged_ambiguous",
                                                               "hints_answer")
    assert "{{ inputs }}" in gate.QUALITY_V5.text


@pytest.mark.parametrize("structural", [
    "a count of records, rows or", "a count per identifier", "a count divided by a count", "degenerate count",
    "ratio of two counts", "ratio that means nothing"])
def test_jl2_2a_question_quality_v5_holds_no_structural_rule(structural):
    assert structural not in gate.QUALITY_V5.text


def test_jl2_2a_question_quality_v5_judges_against_the_definition():
    text = gate.QUALITY_V5.text
    assert "definition" in text and "in these words" in text
    assert "states or implies the answer" in text  # hints_answer as before


def test_jl2_2a_the_generate_job_registers_the_v5_pin():
    assert gate.QUALITY_V5 in rg.GENERATE_PROMPTS
    assert not {p.ref for p in rg.GENERATE_PROMPTS} & {"question_quality@4", "question_quality@3"}


# --- the definition's one source -------------------------------------------------------------------------------------

def test_jl2_2b_a_metric_views_measures_are_defined_by_its_own_expressions():
    sem = metric_view_semantics(LEGS, LEGS_YAML, column_types={"origin": "STRING"})
    assert levels.owner_definitions(sem) == {"flights_operated": DEFINED, "seats_flown": "SUM(seats)"}


def test_jl2_2b_a_tables_owner_measure_is_defined_and_a_candidate_from_its_columns_is_not():
    snippet = SemanticSource(kind="genie_snippet", id="space-air/agent-1")
    by_columns = SemanticSource(kind="table_columns", id="main.air.t_fares")
    sem = AssetSemantics("main.air.t_fares", (Field("revenue", "DECIMAL(18,2)"), Field("fare_amount", "DECIMAL(18,2)"),
                                              Field("COUNT(*)", "BIGINT")), (Field("cabin", "STRING"),), (),
                         kind="table", sources=(("revenue", snippet), ("fare_amount", by_columns),
                                                ("COUNT(*)", by_columns)),
                         exprs=(("revenue", "SUM(fare_amount) - SUM(refund_amount)"), ("fare_amount", "SUM(fare_amount)"),
                                ("COUNT(*)", "COUNT(*)")))
    assert levels.owner_definitions(sem) == {"revenue": "SUM(fare_amount) - SUM(refund_amount)"}
    plain = as_asset_semantics(table_semantics("main.air.t_bags", [{"name": "bag_weight", "type": "DOUBLE"}]))
    assert levels.owner_definitions(plain) == {}
    assert levels.owner_definitions(None) == {}


def _phases():
    info = SimpleNamespace(comment=None, columns=[SimpleNamespace(name=n, type_text=t, comment=None) for n, t in
                                                  (("origin", "STRING"), ("flights_operated", "BIGINT"),
                                                   ("seats_flown", "BIGINT"))])
    return rg.GeneratePhases(SimpleNamespace(tables=SimpleNamespace(get=lambda full_name: info)))


def _execute(sql, run_as):
    return SimpleNamespace(row_count=0, rows_sample=[])


def test_jl2_2b_qualify_metadata_carries_the_assets_owner_definitions():
    sem = metric_view_semantics(LEGS, LEGS_YAML, column_types={"origin": "STRING"})
    meta, _ = _phases()._asset(LEGS, "metric_view", {LEGS: sem}, _execute)
    assert meta["definitions"] == {"flights_operated": DEFINED, "seats_flown": "SUM(seats)"}


# --- quality_input: the measure's name and definition, nothing else --------------------------------------------------

DEFINED_METADATA = {MV: {**METADATA[MV], "definitions": {"net_revenue": "SUM(amount) - SUM(refunds)"}}}
ASSET = {"name": MV, "columns": METADATA[MV]["columns"]}


def test_jl2_2c_the_judge_gets_the_cells_measure_and_its_definition():
    c = candidate()
    assert gate.quality_input(c, DEFINED_METADATA) == {
        "question": c.question, "asset": ASSET,
        "measure": {"name": "net_revenue", "definition": "SUM(amount) - SUM(refunds)"}}


def test_jl2_2c_a_measure_with_no_owner_definition_is_sent_with_none():
    c = candidate()
    assert gate.quality_input(c, METADATA)["measure"] == {"name": "net_revenue", "definition": None}


def test_jl2_2c_a_question_with_no_route_or_no_measure_sends_no_measure():
    assert gate.quality_input(candidate(route=None), DEFINED_METADATA)["measure"] is None


def test_jl2_2c_the_judges_recorded_payload_is_quality_input_and_the_round_trip_gets_no_definition():
    h = helper()
    c = candidate()
    run([c], repair=h, metadata=DEFINED_METADATA)
    assert h.asked("question_quality") == [gate.quality_input(c, DEFINED_METADATA)]
    assert "definitions" not in gate.round_trip_input(c, DEFINED_METADATA)["asset"]


@pytest.mark.parametrize("bad", [["SUM(amount)"], {"net_revenue": 3}, {"": "SUM(amount)"}])
def test_jl2_2c_a_definitions_entry_off_its_shape_is_refused_before_the_call(bad):
    with pytest.raises(gate.MetadataError):
        gate.quality_input(candidate(), {MV: {**METADATA[MV], "definitions": bad}})
