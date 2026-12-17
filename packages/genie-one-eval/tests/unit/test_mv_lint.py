"""The metric view lint, held to the conformance corpus the warehouse answered (package/benchmark.yaml 1.8).

tests/fixtures/metric_view_conformance.yaml is measured against a real metric view by tests/e2e/g1e/mv_conformance.py;
here every case's ``lint`` is held, with display names that need back-quotes, and the engine's own builders are held
to a clean lint.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from genie_one_eval.generate import mv_lint
from genie_one_eval.generate.measure_sql import measure_sql, values_sql
from genie_one_eval.generate.semantics import AssetSemantics, Field

CORPUS = yaml.safe_load((Path(__file__).resolve().parents[1] / "fixtures" / "metric_view_conformance.yaml").read_text())
REF = "main.demo.mv_revenue"
VIEW = "`main`.`demo`.`mv_revenue`"
NAMES = {"V": VIEW, "M": "Net Revenue", "M2": "order_count", "D": "Region", "T": "order_date"}
MEASURES = ("Net Revenue", "order_count")
DIMENSIONS = ("Region", "product_line", "order_date")
SEM = AssetSemantics(REF, measures=(Field("Net Revenue", "DECIMAL(18,2)"), Field("order_count", "BIGINT")),
                     dimensions=(Field("Region", "STRING"), Field("product_line", "STRING"),
                                 Field("order_date", "DATE")),
                     time_dimensions=(Field("order_date", "DATE"),))
GENERAL_SQL_ERRORS = ("MISSING_AGGREGATION",)  # refused on any relation, metric view or not


def lint(sql: str) -> list[str]:
    return list(mv_lint.lint(sql, asset_ref=REF, measures=MEASURES, dimensions=DIMENSIONS))


def test_mv_lint_the_corpus_is_whole():
    ids = [c["id"] for c in CORPUS["cases"]]
    assert len(ids) == len(set(ids))
    assert all(set(c) == {"id", "sql", "warehouse", "lint"} for c in CORPUS["cases"])
    assert all(set(c["lint"]) <= set(mv_lint.CODES) for c in CORPUS["cases"])
    # every code is measured: some case breaks each rule, and the warehouse refuses every case the lint flags; a
    # refusal it leaves to the warehouse is a general SQL error, never a metric view rule
    assert {code for c in CORPUS["cases"] for code in c["lint"]} == set(mv_lint.CODES)
    assert all(c["warehouse"] != "ok" for c in CORPUS["cases"] if c["lint"])
    assert all(c["warehouse"] in ("ok", *GENERAL_SQL_ERRORS) for c in CORPUS["cases"] if not c["lint"])


@pytest.mark.parametrize("case", CORPUS["cases"], ids=lambda c: c["id"])
def test_mv_lint_each_corpus_case_lints_as_the_corpus_says(case):
    assert lint(case["sql"].format(**NAMES)) == case["lint"]


@pytest.mark.parametrize("case", CORPUS["cases"], ids=lambda c: c["id"])
def test_mv_lint_names_compare_as_databricks_resolves_them(case):
    """Unity Catalog names are case-insensitive: the case of the written name never changes the verdict."""
    names = {k: (v if k == "V" else v.upper()) for k, v in NAMES.items()}
    assert lint(case["sql"].format(**names)) == case["lint"]


@pytest.mark.parametrize("sql", [
    measure_sql(SEM, "Net Revenue"),
    measure_sql(SEM, "Net Revenue", group_by=["Region"], filters=[{"dimension": "product_line", "op": "eq",
                                                                    "values": ["Hardware"]}]),
    measure_sql(SEM, "order_count", group_by=["Region"], time_grain="month"),
    measure_sql(SEM, "order_count", group_by=["order_date", "Region"], time_grain="week"),
    measure_sql(SEM, None, group_by=["Region"], filters=[{"dimension": "product_line", "op": "eq",
                                                           "values": ["Hardware"]}]),
    measure_sql(SEM, None, group_by=["order_date"], time_grain="month"),
    values_sql(REF, "Region", limit=51),
    values_sql(REF, "Region", values=["EMEA"]),
])
def test_mv_lint_the_builders_sql_is_clean(sql):
    assert lint(sql) == []


@pytest.mark.parametrize("sql", [
    "SELECT `Net Revenue` FROM `main`.`demo`.`other_view`",  # another relation: not this view's block
    "SELECT `Net Revenue` FROM a",  # a CTE or table named some other way
    "SELECT ${x} FROM `main`.`demo`.`mv_revenue`",  # untokenizable: the warehouse decides
    "",
])
def test_mv_lint_a_statement_without_a_block_on_the_view_gives_no_codes(sql):
    assert lint(sql) == []


def test_mv_lint_a_struct_field_or_another_relations_column_named_like_a_measure_is_not_the_measure():
    assert lint("SELECT x.`order_count` FROM `main`.`demo`.`mv_revenue` t GROUP BY ALL") == []
    assert lint("SELECT t.`order_count` FROM `main`.`demo`.`mv_revenue` t") == ["measure_unwrapped"]
    assert lint("SELECT mv_revenue.`order_count` FROM `main`.`demo`.`mv_revenue`") == ["measure_unwrapped"]


def test_mv_lint_a_grouping_bracket_doesnt_hide_a_reaggregation():
    assert lint("SELECT SUM((MEASURE(`order_count`))) AS x FROM `main`.`demo`.`mv_revenue`") == \
        ["measure_reaggregated"]
    assert lint("SELECT (MEASURE(`order_count`) + 1) * 2 AS x FROM `main`.`demo`.`mv_revenue`") == []


def test_mv_lint_each_block_is_its_own():
    """A misuse in a CTE that reads the view is found; the outer query reading the CTE's columns isn't checked."""
    sql = ("WITH a AS (SELECT `Region`, `order_count` FROM `main`.`demo`.`mv_revenue` GROUP BY ALL) "
           "SELECT SUM(`order_count`) FROM a")
    assert lint(sql) == ["measure_unwrapped"]
    union = ("SELECT MEASURE(`order_count`) FROM `main`.`demo`.`mv_revenue` UNION ALL "
             "SELECT `order_count` FROM `main`.`demo`.`mv_revenue`")
    assert lint(union) == ["measure_unwrapped"]


def test_mv_lint_the_rules_name_every_rule_the_lint_holds():
    text = mv_lint.RULES
    for phrase in ("MEASURE(`name`)", "SUM(MEASURE(`name`))", "GROUP BY ALL", "WHERE or GROUP BY", "HAVING",
                   "SELECT *", "join", "window function"):
        assert phrase in text
