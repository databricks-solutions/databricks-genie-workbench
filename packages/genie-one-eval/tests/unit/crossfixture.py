"""Shared fixtures for the cross-asset family (family 1: two metric views over a shared dimension, a ratio).

Synthetic data only. The warehouse and the models are fakes: ``FakeWarehouse`` answers the part statements
``measure_sql`` writes and the composed CTE statement the route writes, from in-memory rows, with the ratio at six
decimals (half up) and NULL on a zero or missing denominator. ``FakeModel`` returns canned text and records its calls.
Not a test module (pytest doesn't collect it).
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from genie_one_eval.contracts.benchmark import Key
from genie_one_eval.generate.route import key_from_result
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.store.sql import SqlResult

NOW = datetime(2026, 11, 22, 9, 0, tzinfo=UTC)
TZ = "America/New_York"
REVENUE, ORDERS = "main.demo.mv_revenue", "main.demo.mv_orders"
REVENUE_SOURCE, ORDERS_SOURCE = "main.demo.revenue_lines", "main.demo.orders"

REVENUE_YAML = f"""
version: 1.1
source: {REVENUE_SOURCE}
dimensions:
  - name: region
    expr: region
  - name: product_line
    expr: product_line
measures:
  - name: net_revenue
    expr: SUM(amount)
"""
ORDERS_YAML = f"""
version: 1.1
source: {ORDERS_SOURCE}
dimensions:
  - name: region
    expr: region
  - name: product_line
    expr: product_line
measures:
  - name: order_count
    expr: COUNT(DISTINCT order_id)
"""
REVENUE_TYPES = {"region": "STRING", "product_line": "STRING", "net_revenue": "DECIMAL(18,2)"}
ORDERS_TYPES = {"region": "STRING", "product_line": "STRING", "order_count": "BIGINT"}

# East has revenue and no orders (an inner join drops it); West has orders and no revenue.
REVENUE_ROWS = [
    {"region": "North", "product_line": "A", "net_revenue": 1000},
    {"region": "North", "product_line": "B", "net_revenue": 500},
    {"region": "South", "product_line": "A", "net_revenue": 900},
    {"region": "East", "product_line": "B", "net_revenue": 300},
]
ORDER_ROWS = [
    {"region": "North", "product_line": "A", "order_count": 40},
    {"region": "North", "product_line": "B", "order_count": 10},
    {"region": "South", "product_line": "A", "order_count": 30},
    {"region": "West", "product_line": "A", "order_count": 5},
]

MV = re.compile(r"MEASURE\(`([^`]+)`\)")
FROM = re.compile(r"FROM ((?:`[^`]+`\.?)+)")
GROUP = re.compile(r"GROUP BY `([^`]+)`")
WHERE = re.compile(r"`([^`]+)` = '([^']*)'")
COMPOSED = re.compile(r"^WITH part_1 AS \((SELECT .*?)\), part_2 AS \((SELECT .*?)\) SELECT .* FROM part_1 INNER JOIN part_2")


def semantics() -> dict:
    return {
        REVENUE: metric_view_semantics(REVENUE, REVENUE_YAML, column_types=REVENUE_TYPES),
        ORDERS: metric_view_semantics(ORDERS, ORDERS_YAML, column_types=ORDERS_TYPES),
    }


def certified() -> dict:
    return {REVENUE: "certified", ORDERS: "certified"}


TABLE_SUM = re.compile(r"SUM\((\w+)\) AS `([^`]+)`")  # A table part's definition as table_sql writes it
COUNT_ALL_AS = re.compile(r"COUNT\(\*\) AS `([^`]+)`")  # FD-10 follow-up: an unowned table's COUNT(*) part


def _part(sql: str, tables: dict, rows_override: dict) -> tuple[str, str, dict]:
    """One part statement's (shared, measure, {shared value: measure value}) over the view's rows. A metric view's part
    is ``MEASURE(`m`)``; a table's is ``SUM(column) AS `m` `` (the one definition the table tests use)."""
    view = FROM.search(sql).group(1).replace("`", "")
    group = GROUP.search(sql)
    measure = MV.search(sql)
    count_all = COUNT_ALL_AS.search(sql)
    if measure is not None:
        column, name = measure.group(1), measure.group(1)
    elif count_all is not None:  # FD-10 follow-up: an unowned table's COUNT(*), one per row
        column, name = None, count_all.group(1)
    else:
        table_sum = TABLE_SUM.search(sql)
        if table_sum is None:
            raise ValueError("unparsed statement")
        column, name = table_sum.group(1), table_sum.group(2)
    if view not in tables or group is None:
        raise ValueError("unparsed statement")
    rows = rows_override.get(view, tables[view])
    filters = WHERE.findall(sql)
    total: dict = {}
    for r in rows:
        if all(r[d] == v for d, v in filters):
            total[r[group.group(1)]] = total.get(r[group.group(1)], 0) + (1 if column is None else r[column])
    return group.group(1), name, total


class FakeWarehouse:
    """Answers each part statement, and the composed statement (the ratio of the two parts, inner-joined on the shared
    dimension). Anything else raises. ``statements`` records every statement it was sent."""

    def __init__(self, tables=None, rows_override=None, *, duplicate_shared: bool = False):
        self.tables = tables if tables is not None else {REVENUE: REVENUE_ROWS, ORDERS: ORDER_ROWS}
        self.rows_override = rows_override or {}
        self.duplicate_shared = duplicate_shared
        self.statements: list[str] = []

    def __call__(self, sql: str, *, run_as: str) -> Key:
        self.statements.append(sql)
        composed = COMPOSED.match(sql)
        if composed is None:
            shared, measure, total = _part(sql, self.tables, self.rows_override)
            result = SqlResult(columns=[{"name": shared, "type_text": "STRING"},
                                        {"name": measure, "type_text": "DECIMAL(38,2)"}],
                               rows=[[k, str(v)] for k, v in sorted(total.items())])
            return key_from_result(result, executed_at=NOW)
        shared, num, left = _part(composed.group(1), self.tables, self.rows_override)
        _, den, right = _part(composed.group(2), self.tables, self.rows_override)
        rows = []
        for value in sorted(set(left) & set(right), key=str):
            x, y = left[value], right[value]
            ratio = None if not y else str((Decimal(str(x)) / Decimal(str(y))).quantize(Decimal("0.000001"),
                                                                                      ROUND_HALF_UP))
            rows.append([value, str(x), str(y), ratio])
            if self.duplicate_shared:  # a fan-out: the same shared value twice
                rows.append([value, str(x), str(y), ratio])
        result = SqlResult(columns=[{"name": shared, "type_text": "STRING"},
                                    {"name": "numerator", "type_text": "DECIMAL(38,2)"},
                                    {"name": "denominator", "type_text": "DECIMAL(38,2)"},
                                    {"name": "ratio", "type_text": "DECIMAL(38,6)"}], rows=rows)
        return key_from_result(result, executed_at=NOW)


class FakeModel:
    """A canned completer: records every call (prompt id and payload) and returns its reply (or the reply's result)."""

    def __init__(self, reply):
        self.reply = reply
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, prompt, payload):
        self.calls.append((prompt.id, payload))
        return self.reply(prompt, payload) if callable(self.reply) else self.reply


def phrase_reply(question="For each region, how much net revenue does each order bring in?") -> str:
    return json.dumps({"question": question})


def round_trip_plan(numerator=REVENUE, num_measure="net_revenue", denominator=ORDERS, den_measure="order_count",
                    group_by=("region",), filters=()) -> str:
    return json.dumps({"numerator": {"asset": numerator, "measure": num_measure},
                       "denominator": {"asset": denominator, "measure": den_measure},
                       "group_by": list(group_by), "filters": [dict(f) for f in filters]})
