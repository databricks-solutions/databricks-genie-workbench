"""G9 (the lead's dev walk; benchmark 1.54, scope 1.43, mlflow_conventions 1.54): a route's own refusal is excluded with its
closed code (route_error:RouteRefused:<code>, route_error:CrossKeyError:<code>), never a message or a value; a grouped_by
dimension with validity columns (a current flag, an end date) is joined on its current row, the filter named in the SQL;
the personal-name rule: a column that names a person is never planned as a lookup, grouping, comparison, filter or grouped
attribute; question_quality@4 rejects a degenerate count. Synthetic names and values only."""

from __future__ import annotations

import pytest

from genie_one_eval.generate import plan as P
from genie_one_eval.generate import route as R
from genie_one_eval.generate.qualify import QUALITY_V4
from genie_one_eval.generate.table_semantics import (
    as_asset_semantics,
    current_flag_like,
    current_row_sql,
    personal_name_like,
    table_semantics,
    validity_end_like,
)

from . import test_g5_grouped_cross as g5

FACT, DIM = g5.FACT, g5.DIM


# --- the refusal's code -----------------------------------------------------------------------------------------

def test_a_refusal_with_a_code_is_excluded_as_its_class_and_code():
    assert R.route_error_reason(R._Stop("RouteRefused", "view_not_read")) == "RouteRefused:view_not_read"


def test_a_refusal_without_a_code_is_excluded_as_its_class_alone():
    assert R.route_error_reason(R._Stop("IncompleteResult")) == "IncompleteResult"


def test_a_cross_key_refusal_is_excluded_with_its_code():
    assert R.route_error_reason(R.CrossKeyError("fan_out")) == "CrossKeyError:fan_out"


def test_a_statement_that_writes_is_refused_with_the_code_that_says_so():
    with pytest.raises(R._Stop) as err:
        R._reads("DELETE FROM main.demo.t_plain", {DIM}, DIM)
    assert R.route_error_reason(err.value) == "RouteRefused:statement_not_read_only"


def test_a_statement_reading_a_second_relation_is_refused_as_reads_outside_the_view():
    sql = "SELECT `region` FROM `main`.`demo`.`t_plain` JOIN `main`.`demo`.`t_other` ON `region` = `region`"
    with pytest.raises(R._Stop) as err:
        R._reads(sql, {DIM}, DIM)
    assert R.route_error_reason(err.value) == "RouteRefused:reads_outside_view"


# --- validity: the current row of a slowly changing dimension ---------------------------------------------------

@pytest.mark.parametrize("name", ["is_current", "current_flag", "carrier_current"])
def test_a_current_flag_is_named_by_its_word(name):
    assert current_flag_like(name)


@pytest.mark.parametrize("name", ["effective_to", "effective_to_date", "valid_to", "end_date", "end_dt"])
def test_an_end_of_validity_is_named_by_its_word_pair(name):
    assert validity_end_like(name)


@pytest.mark.parametrize("name", ["effective_from", "effective_from_date", "carrier_name", "alliance_membership"])
def test_a_start_or_a_plain_column_is_no_end_of_validity(name):
    assert not validity_end_like(name)


def test_a_boolean_current_flag_filters_the_current_row():
    assert current_row_sql([("carrier_id", "STRING"), ("is_current", "BOOLEAN")]) == "`is_current` = TRUE"


def test_an_end_date_keeps_the_open_or_future_row_and_the_flag_wins_over_it():
    assert current_row_sql([("effective_to", "DATE")]) == "(`effective_to` IS NULL OR `effective_to` > CURRENT_DATE)"
    assert current_row_sql([("effective_to", "DATE"), ("is_current", "BOOLEAN")]) == "`is_current` = TRUE"


def test_a_dimension_with_no_validity_column_gets_no_filter():
    assert current_row_sql([("carrier_id", "STRING"), ("alliance", "STRING")]) is None


def _scd_route(spec, warehouse, dim_columns):
    records = {FACT: g5.t7.table_record(FACT), DIM: g5.t7.table_record(DIM, dim_columns, measure=None)}
    semantics = {ref: as_asset_semantics(rec) for ref, rec in records.items()}
    return R.cross_route(spec, semantics=semantics, certification={FACT: "none", DIM: "none"},
                         evidence=g5.t7.ALL_EVIDENCE, execute=warehouse, run_as="app_sp", as_of=None,
                         timezone="America/New_York", tables=records)


def _grouped(dim_columns):
    return R.CrossSpec(FACT, "net_total", DIM, None, "region", (), "grouped_by", "product_line")


def _current_only(sql: str) -> bool:
    return "WHERE `is_current` = TRUE" in sql


def test_a_grouped_cross_on_a_dimension_with_history_reads_its_current_rows_and_names_the_filter():
    dim_columns = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"},
                   {"name": "is_current", "type": "BOOLEAN"}]
    warehouse = g5._Warehouse()  # the probe runs after the filter, so the current rows hold one attribute per key
    _route, key, _level = _scd_route(_grouped(dim_columns), warehouse, dim_columns)
    probe, composed = warehouse.statements
    assert _current_only(probe) and _current_only(composed)
    assert "`is_current` = TRUE" in composed  # the golden SQL names the filter
    assert [c.name for c in key.columns] == ["product_line", "value"]


def test_a_grouped_cross_on_history_with_no_validity_column_stays_refused_as_fan_out_when_a_key_repeats():
    dim_columns = [{"name": "region", "type": "STRING"}, {"name": "product_line", "type": "STRING"}]
    warehouse = g5._Warehouse(probe_rows=2)  # several rows per key, no marker: the probe refuses the join
    with pytest.raises(R.CrossKeyError) as err:
        _scd_route(_grouped(dim_columns), warehouse, dim_columns)
    assert R.route_error_reason(err.value) == "CrossKeyError:fan_out"
    assert len(warehouse.statements) == 1 and "WHERE" not in warehouse.statements[0]


# --- the personal-name rule and the planner -----------------------------------------------------------------------

@pytest.mark.parametrize("name", ["first_name", "last_name", "full_name", "passenger_name", "email", "phone_number",
                                  "customer_email", "date_of_birth_dob"])
def test_a_person_column_is_personal_by_its_name(name):
    assert personal_name_like(name)


@pytest.mark.parametrize("name", ["region", "carrier_name", "alliance_membership", "product_line", "name"])
def test_a_non_person_column_is_not_personal(name):
    assert not personal_name_like(name)


def _people(*columns):
    sem = as_asset_semantics(table_semantics("main.demo.t_people", list(columns)))
    return {"ref": "main.demo.t_people", "kind": "table"}, sem


def test_the_planner_never_plans_a_lookup_or_grouping_on_a_person_column():
    asset, sem = _people({"name": "first_name", "type": "STRING"}, {"name": "last_name", "type": "STRING"},
                         {"name": "region", "type": "STRING"}, {"name": "amount", "type": "DECIMAL(18,2)"})
    cells = P.candidate_cells("main.demo.t_people", asset, sem)
    grouped = {tuple(c["group_by"]) for c in cells if c["group_by"]}
    assert ("first_name",) not in grouped and ("last_name",) not in grouped
    assert ("region",) in grouped
    assert all(c["shape"] != "lookup" or c["group_by"] != ["first_name"] for c in cells)


def test_the_planner_never_filters_on_a_person_value():
    asset, sem = _people({"name": "first_name", "type": "STRING"}, {"name": "amount", "type": "DECIMAL(18,2)"})
    cells = P.candidate_cells("main.demo.t_people", asset, sem,
                              values={"first_name": ["Ada", "Grace"]})
    assert not [c for c in cells if c["filters"]]


def test_a_grouped_attribute_is_never_a_person_or_a_validity_column():
    dim = as_asset_semantics(table_semantics(DIM, [
        {"name": "region", "type": "STRING"}, {"name": "first_name", "type": "STRING"},
        {"name": "is_current", "type": "BOOLEAN"}, {"name": "alliance", "type": "STRING"}]))
    assert P._attribute(dim, "region") == "alliance"


# --- question_quality@4 ------------------------------------------------------------------------------------------------

def test_question_quality_v4_names_the_degenerate_count_and_is_the_prompt_in_force():
    assert QUALITY_V4.ref == "question_quality@4"
    assert "degenerate count" in QUALITY_V4.text and "no breakdown" in QUALITY_V4.text


def test_the_exclusion_is_the_class_and_code_never_the_rows_that_refused_it():
    warehouse = g5._Warehouse(probe_rows=1)  # the probe's rows name a value ("North") that must not reach the reason
    with pytest.raises(R.CrossKeyError) as err:
        g5._route(g5._grouped_spec(), warehouse)
    reason = R.route_error_reason(err.value)
    assert reason == "CrossKeyError:fan_out" and "North" not in reason
