"""G11 (the lead's dev walk; benchmark 1.54): a grouped_by cross's statements read exactly the fields the cross asks for: the
fact's measure, the join key on both sides, the dimension's attribute, and the validity column G9 adds when the dimension has
one. The walk's fact (carrier_financials: a candidate measure, carrier_id as its identifier key) is refused as RouteRefused
field_not_accounted before; the walk-like fixture now routes, with and without a validity column, and a stray field still
refuses. Synthetic names and values only."""

from __future__ import annotations

import pytest

from genie_one_eval.generate import route as R
from genie_one_eval.generate.route import key_from_result
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.store.sql import SqlResult

from . import test_g5_grouped_cross as g5

FACT = "main.demo.t_carrier_financials"
DIM = "main.demo.t_carriers"
MEASURE = "transported_passenger_revenue"
FACT_COLUMNS = [{"name": "carrier_id", "type": "STRING"}, {"name": "fiscal_year", "type": "INT"},
                {"name": MEASURE, "type": "DECIMAL(18,2)"}]
DIM_COLUMNS = [{"name": "carrier_id", "type": "STRING"}, {"name": "alliance_membership", "type": "STRING"},
               {"name": "carrier_type", "type": "STRING"}]
VALIDITY = [{"name": "is_current", "type": "BOOLEAN"}]


class Writer:
    """One of the two writers of a candidate part: its model's name, and the fact's statement it writes (the same one)."""

    def __init__(self, model):
        self.model = model

    def __call__(self, prompt, payload):
        table = "`" + "`.`".join(payload["asset"].split(".")) + "`"
        key = payload["group_by"][0]
        return f"SELECT `{key}`, SUM(`{MEASURE}`) AS `{MEASURE}` FROM {table} GROUP BY `{key}`"


class Executor:
    """Answers the statements the grouped route sends: a writer's statement (its key and measure), the fan-out probe (no
    rows: one attribute per key), and the composed statement (the attribute and ``value``). Every statement is recorded."""

    def __init__(self):
        self.statements: list[str] = []

    def __call__(self, sql, *, run_as):
        self.statements.append(sql)
        if sql.startswith("WITH part_1"):
            return key_from_result(SqlResult(columns=[{"name": "alliance_membership", "type_text": "STRING"},
                                                      {"name": "value", "type_text": "DECIMAL(38,2)"}],
                                             rows=[["Alliance A", "10"]]), executed_at=g5.NOW)
        if "HAVING COUNT(DISTINCT" in sql:
            return key_from_result(SqlResult(columns=[{"name": "carrier_id", "type_text": "STRING"}], rows=[]),
                                   executed_at=g5.NOW)
        return key_from_result(SqlResult(columns=[{"name": "carrier_id", "type_text": "STRING"},
                                                  {"name": MEASURE, "type_text": "DECIMAL(38,2)"}],
                                         rows=[["C1", "10"]]), executed_at=g5.NOW)


def _route(dim_columns):
    fact_rec = table_semantics(FACT, FACT_COLUMNS)
    dim_rec = table_semantics(DIM, dim_columns)
    semantics = {FACT: as_asset_semantics(fact_rec), DIM: as_asset_semantics(dim_rec)}
    spec = R.CrossSpec(FACT, MEASURE, DIM, None, "carrier_id", (), "grouped_by", "alliance_membership")
    execute = Executor()
    route, key, _level = R.cross_route(spec, semantics=semantics, certification={FACT: "none", DIM: "none"},
                                       evidence=g5.t7.ALL_EVIDENCE, execute=execute, run_as="app_sp", as_of=None,
                                       timezone="America/New_York", tables={FACT: fact_rec, DIM: dim_rec},
                                       writers=[Writer("claude-writer"), Writer("gpt-writer")], inferred={})
    return route, key, execute


def test_the_walk_like_grouped_cross_routes_without_a_validity_column():
    route, key, execute = _route(DIM_COLUMNS)
    assert route.group_by == ["alliance_membership"] and route.cross.parts[1].measure is None
    assert [c.name for c in key.columns] == ["alliance_membership", "value"]
    composed = next(s for s in execute.statements if s.startswith("WITH part_1"))
    assert "`carrier_id`" in composed and "`alliance_membership`" in composed and "`value`" in composed


def test_the_walk_like_grouped_cross_routes_with_a_validity_column_and_the_filter_is_named():
    route, _key, execute = _route(DIM_COLUMNS + VALIDITY)
    composed = next(s for s in execute.statements if s.startswith("WITH part_1"))
    assert "`is_current` = TRUE" in composed  # the golden SQL names the current-row filter
    assert route.cross.parts[1].measure is None


def test_the_checker_accepts_the_grouped_statement_the_route_builds():
    composed = (
        "WITH part_1 AS (SELECT `carrier_id`, SUM(`transported_passenger_revenue`) AS `transported_passenger_revenue` "
        "FROM `main`.`demo`.`t_carrier_financials` GROUP BY `carrier_id`), "
        "part_2 AS (SELECT `carrier_id`, `alliance_membership` FROM `main`.`demo`.`t_carriers` WHERE `is_current` = TRUE "
        "GROUP BY `carrier_id`, `alliance_membership`) "
        "SELECT part_2.`alliance_membership` AS `alliance_membership`, SUM(part_1.`transported_passenger_revenue`) AS `value` "
        "FROM part_1 INNER JOIN part_2 ON part_1.`carrier_id` = part_2.`carrier_id` GROUP BY part_2.`alliance_membership`")
    allowed = {MEASURE, "carrier_id", "alliance_membership", "is_current", "value", "main", "demo", "t_carrier_financials",
               "t_carriers"}
    assert R.grouped_fields_accounted(composed, allowed)
    assert not R.grouped_fields_accounted(composed, allowed - {"is_current"})  # the filter's column must be asked for
    stray = composed.replace("AS `value`", "AS `value`, `fiscal_year`", 1)  # the walk's fact field the cross never asks for
    assert not R.grouped_fields_accounted(stray, allowed)


@pytest.mark.parametrize("stray", ["passenger_name", "fiscal_year"])
def test_a_field_the_cross_never_asks_for_refuses_the_statement(stray):
    composed = (f"WITH part_1 AS (SELECT `carrier_id`, SUM(`{MEASURE}`) AS `{MEASURE}` FROM `m`.`s`.`f` GROUP BY `carrier_id`), "
                f"part_2 AS (SELECT `carrier_id`, `alliance_membership` FROM `m`.`s`.`d` "
                f"GROUP BY `carrier_id`, `alliance_membership`) "
                f"SELECT part_2.`alliance_membership` AS `alliance_membership`, SUM(part_1.`{MEASURE}`) AS `value`, "
                f"`{stray}` FROM part_1 INNER JOIN part_2 ON part_1.`carrier_id` = part_2.`carrier_id` "
                f"GROUP BY part_2.`alliance_membership`")
    assert not R.grouped_fields_accounted(composed, {MEASURE, "carrier_id", "alliance_membership", "value", "m", "s",
                                                     "f", "d"})


def test_a_bare_word_that_is_no_clause_or_alias_refuses_the_statement():
    assert not R.grouped_fields_accounted("SELECT region FROM `m`.`s`.`f`", {"m", "s", "f"})
