"""Table_lint. Any statement over a table, built or written, is refused
before it runs when it reads more than one table, joins or opens a subquery, selects *, names anything but the
table's columns, or calls a function outside the allow-list. Each refusal is a reason code; a new rule is one code."""

from __future__ import annotations

import pytest
from genie_one_eval.generate import route, table_lint
from genie_one_eval.generate.table_lint import CODES, lint

REF = "main.demo.orders"
COLUMNS = ["order_id", "region", "channel", "status", "order_date", "amount", "refund"]


def codes(sql):
    return lint(sql, asset_ref=REF, columns=COLUMNS)


@pytest.mark.parametrize("sql", [
    "SELECT `region`, SUM(`amount`) AS `revenue` FROM `main`.`demo`.`orders` GROUP BY `region`",
    "SELECT region, SUM(amount) - SUM(refund) AS net FROM main.demo.orders WHERE channel IN ('web') GROUP BY region",
    "SELECT o.region, COUNT(*) FROM main.demo.orders o GROUP BY o.region ORDER BY 2 DESC LIMIT 5",
    "SELECT orders.region, COUNT(*) AS n FROM main.demo.orders GROUP BY orders.region ORDER BY n DESC",
    "SELECT DATE_TRUNC('MONTH', order_date) AS m, COUNT(DISTINCT order_id) FROM main.demo.orders GROUP BY 1",
    "SELECT SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) AS paid FROM main.demo.orders;",
    "SELECT CAST(amount AS DECIMAL(18, 2)) AS a FROM main.demo.orders WHERE order_date >= DATE '2026-01-01'",
    "SELECT region FROM main.demo.orders WHERE order_date <= CURRENT_DATE AND amount IS NOT NULL",
    "SELECT EXTRACT(YEAR FROM order_date) AS y, COUNT(*) FROM main.demo.orders GROUP BY 1",
    "SELECT COUNT(*) FILTER (WHERE status = 'paid') FROM main.demo.orders",
])
def test_wi_m3g_26_a_statement_over_the_table_alone_is_clean(sql):
    assert codes(sql) == ()


@pytest.mark.parametrize("sql,code", [
    ("SELECT * FROM main.demo.orders", "select_star"),
    ("SELECT o.* FROM main.demo.orders o", "select_star"),
    ("SELECT region FROM main.demo.orders JOIN main.demo.regions r ON r.code = region", "not_one_table"),
    ("SELECT region FROM main.demo.orders, main.demo.regions", "not_one_table"),
    ("SELECT region FROM main.demo.other", "not_one_table"),
    ("SELECT 1", "not_one_table"),
    ("SELECT region FROM main.demo.orders LATERAL VIEW explode(x) t AS y", "not_one_table"),
    ("SELECT region FROM (SELECT region FROM main.demo.orders)", "subquery"),
    ("SELECT region FROM main.demo.orders WHERE amount > (SELECT AVG(amount) FROM main.demo.orders)", "subquery"),
    ("WITH t AS (SELECT region FROM main.demo.orders) SELECT region FROM t", "subquery"),
    ("SELECT region FROM main.demo.orders UNION SELECT region FROM main.demo.orders", "set_operation"),
    ("SELECT price FROM main.demo.orders", "unknown_name"),
    ("SELECT x.region FROM main.demo.orders o", "unknown_name"),
    ("SELECT region FROM main.demo.orders WHERE secret_flag", "unknown_name"),
    ("SELECT my_udf(amount) FROM main.demo.orders", "function_not_allowed"),
    ("SELECT `sum`(amount) FROM main.demo.orders", "function_not_allowed"),
    ("SELECT cat.sch.fn(amount) FROM main.demo.orders", "function_not_allowed"),
    ("SELECT MEASURE(amount) FROM main.demo.orders", "function_not_allowed"),
    ("SELECT read_files('s3://x') FROM main.demo.orders", "function_not_allowed"),
    ("SELECT region FROM main.demo.orders -- a comment", "unreadable"),
    ("SELECT region FROM main.demo.orders; DROP TABLE x", "unreadable"),
    ('SELECT "region" FROM main.demo.orders', "unreadable"),
    ("SELECT region FROM main.demo.orders WHERE region = :r", "unreadable"),
    ("DELETE FROM main.demo.orders", "unreadable"),
    ("", "unreadable"),
])
def test_wi_m3g_26_each_rule_refuses_with_its_code(sql, code):
    assert code in codes(sql)


@pytest.mark.parametrize("sql", [
    "SELECT region FROM main.demo.orders /* a comment */",
    "SELECT region FROM main.demo.orders WHERE region = '--' -- a comment",
    "SELECT region FROM main.demo.orders WHERE region = 'a' /* 'a' */",
    "SELECT region FROM main.demo.orders WHERE region = '--'\n-- 'x'\nAND region = 'x'",
])
def test_wi_m3g_26_a_comment_anywhere_outside_a_literal_is_unreadable(sql):
    assert codes(sql) == ("unreadable",)


@pytest.mark.parametrize("sql", [
    "SELECT region FROM main.demo.orders WHERE region = '--'",
    "SELECT region FROM main.demo.orders WHERE region IN ('/*', '*/', '-- x')",
    "SELECT `region` FROM main.demo.orders WHERE region = '--'",
])
def test_wi_m3g_26_comment_text_inside_a_string_literal_is_only_a_value(sql):
    assert codes(sql) == ()


def test_wi_m3g_26_codes_come_in_their_order_and_from_the_closed_list():
    got = codes("SELECT *, price FROM main.demo.orders JOIN x ON 1 = 1 WHERE my_udf(amount)")
    assert got == ("not_one_table", "select_star", "unknown_name", "function_not_allowed")
    assert set(got) <= set(CODES) and list(got) == sorted(got, key=CODES.index)


def test_wi_m3g_26_names_compare_case_insensitively():
    assert codes("SELECT REGION, sum(Amount) FROM MAIN.DEMO.ORDERS GROUP BY Region") == ()


def test_wi_m3g_26_the_sql_words_are_the_routes_until_route_reads_this_lint():
    """One list of words a statement may hold; a parity test until the route's writer check reads table_lint."""
    assert table_lint.SQL_WORDS == route._SQL_WORDS
    assert table_lint.FUNCTIONS == route._CALLS - {"MEASURE"}


def test_wi_m3g_26_a_statement_the_routes_writer_check_accepts_is_clean_here_too():
    """The routes' writer check (route._fields_accounted) and the lint agree on writer-shaped SQL."""
    from genie_one_eval.generate.semantics import AssetSemantics, Field

    sem = AssetSemantics(REF, (Field("amount", "DOUBLE"),), (Field("region", "STRING"), Field("order_date", "DATE")),
                         (Field("order_date", "DATE"),))
    for sql in ["SELECT region, SUM(amount) AS total FROM main.demo.orders GROUP BY region",
                "SELECT o.region, COUNT(*) FROM main.demo.orders AS o GROUP BY o.region ORDER BY 2 DESC",
                "SELECT DATE_TRUNC('MONTH', order_date) AS m, SUM(amount) FROM main.demo.orders GROUP BY 1"]:
        assert route._fields_accounted(sql, sem, REF) and codes(sql) == ()
