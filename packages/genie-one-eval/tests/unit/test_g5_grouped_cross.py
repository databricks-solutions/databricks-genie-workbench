"""G5 (the lead's walk; benchmark 1.52, scope 1.41): a numeric time part (year, quarter, month, ...) is a dimension and never a
measure, so with no date column it is the table's grain; a fact paired with a dimension table plans a grouped_by cross (the
fact's measure per the dimension table's attribute, joined on the shared key, with no second measure); two facts with
meaningful measures still plan a ratio. Synthetic names and values only; the warehouse is a fake in this file."""

from datetime import UTC, datetime

import pytest

from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import cross_asset as X
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import route as R
from genie_one_eval.generate.route import key_from_result
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.store.sql import SqlResult

from . import test_wi_cross_07_tables as t7

NOW = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)
FACT = t7.TBL  # an owner's measure net_total over COLUMNS (region, product_line, order_id, amount)
DIM = t7.TBL_PLAIN  # a dimension table: no measure, keyed by region, with product_line as its attribute
DIM_COLUMNS = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"}]
TIME_COLUMNS = [{"name": "region", "type": "STRING"}, {"name": "fiscal_year", "type": "INT"},
                {"name": "quarter", "type": "INT"}, {"name": "month", "type": "INT"},
                {"name": "amount", "type": "DECIMAL(18,2)"}]
WALK_FACT = "main.demo.t_carrier_financials"  # the walk's fact: candidate measures, no owner's definition
WALK_DIM = "main.demo.t_carriers"  # the walk's dimension table: string attributes and the carrier code
WALK_FACT_COLUMNS = [{"name": "carrier_code", "type": "STRING"}, {"name": "fiscal_year", "type": "INT"},
                     {"name": "quarter", "type": "INT"}, {"name": "revenue", "type": "DECIMAL(18,2)"},
                     {"name": "passengers", "type": "BIGINT"}]
WALK_DIM_COLUMNS = [{"name": "carrier_code", "type": "STRING"}, {"name": "alliance", "type": "STRING"},
                    {"name": "carrier_type", "type": "STRING"}]


# --- the time part -------------------------------------------------------------------------------------------------------

def test_a_numeric_time_part_is_a_dimension_and_never_a_measure():
    record = table_semantics(FACT, TIME_COLUMNS)
    assert [m.name for m in record.measures] == ["COUNT(*)", "amount"]  # the time parts sum to nothing
    assert {d.name for d in record.dimensions} >= {"region", "fiscal_year", "quarter", "month"}
    assert {(s.name, s.reason) for s in record.skipped} == {
        ("fiscal_year", "time_part"), ("quarter", "time_part"), ("month", "time_part")}


def test_a_time_part_with_no_date_column_is_the_grain_of_the_plan_and_never_a_measure():
    resolution, semantics = t7._scope(t7.table(FACT, record=t7.table_record(FACT, TIME_COLUMNS)))
    plan = t7._plan(resolution, semantics)
    P.validate_plan(plan, resolution, semantics)
    assert all(c["measure"] not in ("fiscal_year", "quarter", "month") for c in plan["cells"])
    assert ["fiscal_year"] in [c["group_by"] for c in plan["cells"] if c["asset_ref"] == FACT]


# --- the grouped_by pairing ----------------------------------------------------------------------------------------------

def _fact_and_dimension_table():
    return t7._scope(t7.table(FACT), t7.table(DIM, record=t7.table_record(DIM, DIM_COLUMNS, measure=None)))


def test_a_fact_and_a_dimension_table_plan_grouped_by_with_the_attribute_and_no_second_measure():
    resolution, semantics = _fact_and_dimension_table()
    cells = t7._cross(t7._plan(resolution, semantics))
    assert len(cells) == 1
    cell = cells[0]
    assert (cell["asset_ref"], cell["measure"], cell["group_by"]) == (FACT, "net_total", ["product_line"])
    assert cell["cross"] == {"second": DIM, "second_measure": None, "shared": "region", "kind": "grouped_by"}


def test_a_dimension_table_with_no_attribute_beside_the_key_gets_no_cross_cell():
    key_only = [{"name": "region", "type": "STRING"}]
    resolution, semantics = t7._scope(t7.table(FACT), t7.table(DIM, record=t7.table_record(DIM, key_only, measure=None)))
    assert t7._cross(t7._plan(resolution, semantics)) == []


def test_an_owned_table_fact_is_never_grouped_by_an_identifier_key_the_table_sql_cannot_group_by():
    # the shared identifier (order_id) is a key of the owned fact, not a dimension: no grouped_by cell is planned for it
    resolution, semantics = t7._scope(t7.table(FACT), t7.table(t7.TBL_PLAIN, record=t7.table_record(
        t7.TBL_PLAIN, measure=None)))
    assert t7._cross(t7._plan(resolution, semantics)) == []


def test_two_facts_with_meaningful_measures_still_plan_a_ratio():
    resolution, semantics = t7._scope(t7.table(FACT), t7.table(t7.TBL2))
    cells = t7._cross(t7._plan(resolution, semantics))
    assert len(cells) == 1
    assert cells[0]["cross"] == {"second": t7.TBL2, "second_measure": "net_returns", "shared": "region", "kind": "ratio"}


# --- the grouped_by route -------------------------------------------------------------------------------------------------

class _Warehouse:
    """Answers the grouped route's two statements: the fan-out probe (``probe_rows`` rows) and the composed statement, whose
    columns are the attribute and ``value``. Every statement sent is recorded."""

    def __init__(self, probe_rows: int = 0):
        self.probe_rows = probe_rows
        self.statements: list[str] = []

    def __call__(self, sql: str, *, run_as: str):
        self.statements.append(sql)
        if "HAVING COUNT(DISTINCT" in sql:
            return key_from_result(SqlResult(columns=[{"name": "region", "type_text": "STRING"}],
                                             rows=[["North"]] * self.probe_rows), executed_at=NOW)
        return key_from_result(SqlResult(
            columns=[{"name": "product_line", "type_text": "STRING"}, {"name": "value", "type_text": "DECIMAL(38,2)"}],
            rows=[["A", "270"], ["B", "100"]]), executed_at=NOW)


def _grouped_spec():
    resolution, semantics = _fact_and_dimension_table()
    return R.spec_of(PlanCell.model_validate(t7._cross(t7._plan(resolution, semantics))[0]))


def _route(spec, warehouse):
    records = {FACT: t7.table_record(FACT), DIM: t7.table_record(DIM, DIM_COLUMNS, measure=None)}
    semantics = {ref: as_asset_semantics(rec) for ref, rec in records.items()}
    return R.cross_route(spec, semantics=semantics, certification={FACT: "none", DIM: "none"}, evidence=t7.ALL_EVIDENCE,
                         execute=warehouse, run_as="app_sp", as_of=None, timezone="America/New_York", tables=records)


def test_the_grouped_route_joins_the_fact_to_the_dimension_on_the_shared_key_and_groups_by_the_attribute():
    warehouse = _Warehouse()
    route, key, _level = _route(_grouped_spec(), warehouse)
    probe, composed = warehouse.statements
    assert "HAVING COUNT(DISTINCT `product_line`) > 1" in probe
    assert "INNER JOIN part_2 ON part_1.`region` = part_2.`region`" in composed
    assert "SUM(part_1.`net_total`) AS `value`" in composed
    assert composed.endswith("GROUP BY part_2.`product_line`")
    assert [c.name for c in key.columns] == ["product_line", "value"]
    assert route.group_by == ["product_line"] and route.cross.parts[1].measure is None
    assert route.cross.combination.op == "grouped_by"


def test_a_key_with_two_attributes_is_refused_before_the_join_runs():
    warehouse = _Warehouse(probe_rows=1)
    with pytest.raises(R.CrossKeyError) as err:
        _route(_grouped_spec(), warehouse)
    assert err.value.args[0] == "fan_out"
    assert len(warehouse.statements) == 1  # only the probe ran


# --- the walk-like scope -------------------------------------------------------------------------------------------------

def test_the_walk_like_scope_plans_a_fact_per_a_carrier_attribute_and_its_time_parts_are_grain():
    resolution, semantics = t7._scope(
        t7.table(WALK_FACT, record=table_semantics(WALK_FACT, WALK_FACT_COLUMNS)),
        t7.table(WALK_DIM, record=table_semantics(WALK_DIM, WALK_DIM_COLUMNS)))
    plan = t7._plan(resolution, semantics)
    P.validate_plan(plan, resolution, semantics)
    cross = t7._cross(plan)
    assert len(cross) == 1
    cell = cross[0]
    assert cell["asset_ref"] == WALK_FACT and cell["measure"] in ("revenue", "passengers")
    assert cell["group_by"] == ["alliance"]
    assert cell["cross"] == {"second": WALK_DIM, "second_measure": None, "shared": "carrier_code", "kind": "grouped_by"}
    assert cell["forecast_strength"] == "inferred"  # the fact's measure has no owner's definition
    assert all(c["measure"] not in ("fiscal_year", "quarter") for c in plan["cells"])
    assert ["fiscal_year"] in [c["group_by"] for c in plan["cells"] if c["asset_ref"] == WALK_FACT]


# --- the phrase, the round trip and the pattern of a grouped_by question ----------------------------------------------

def _grouped_key():
    return key_from_result(SqlResult(
        columns=[{"name": "product_line", "type_text": "STRING"}, {"name": "value", "type_text": "DECIMAL(38,2)"}],
        rows=[["ZX9", "270"]]), executed_at=NOW)


def _semantics():
    return {ref: as_asset_semantics(rec) for ref, rec in ((FACT, t7.table_record(FACT)),
                                                          (DIM, t7.table_record(DIM, DIM_COLUMNS, measure=None)))}


def test_a_grouped_question_is_phrased_with_its_measure_by_the_attribute_and_no_second_measure():
    spec = _grouped_spec()
    sent = {}

    def complete(prompt, payload):
        sent["prompt"], sent["payload"] = prompt, payload
        return '{"question": "What is the net total for each product line?"}'

    X.phrase_cross(spec, _grouped_key(), scope_timezone="America/New_York", complete=complete)
    assert (sent["prompt"].id, sent["prompt"].version) == ("phrase_cross_asset", 2)
    assert sent["payload"]["measures"] == ["net_total"]
    assert sent["payload"]["dimensions"] == ["product_line"]
    assert sent["payload"]["combination"] == "grouped_by"


def test_a_grouped_question_reads_back_as_a_grouped_spec_and_a_ratio_shape_does_not():
    import json

    spec = _grouped_spec()
    grouped_read = json.dumps({"numerator": {"asset": FACT, "measure": "net_total"}, "denominator": None,
                               "group_by": ["product_line"], "filters": []})
    read = X.round_trip_cross("What is the net total for each product line?", spec, _semantics(),
                              lambda prompt, payload: grouped_read)
    assert (read.kind, read.attribute, read.second_measure, read.shared) == ("grouped_by", "product_line", None, "region")
    ratio_shape = json.dumps({"numerator": {"asset": FACT, "measure": "net_total"},
                              "denominator": {"asset": DIM, "measure": "net_total"},
                              "group_by": ["product_line"], "filters": []})
    assert X.round_trip_cross("q", spec, _semantics(), lambda prompt, payload: ratio_shape) is None


def test_a_grouped_pattern_names_the_measure_by_the_attribute_not_a_second_measure():
    pattern = X.pattern_of_spec(_grouped_spec())
    assert "_by_" in pattern and "_per_" not in pattern and pattern.endswith(":aggregation")
