"""Synthetic orders for the generator and run rigs. SQLite executes the actual SELECTs, never a lookup by answer.

One order per row, USD, New York booking dates. Finance counts paid bookings less refunds in the calendar
quarter. The labels in the tests are hand calculations, not results of the SQL supplied to either writer.
"""

import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from typing import NamedTuple

from genie_one_eval.contracts.scope import PlanCell, ScopeDefinition
from genie_one_eval.generate.plan import cell_id
from genie_one_eval.generate.route import route_cell
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.jobs.generate_entry import RouteExecutor
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlResult

from . import test_wi_m3g_08_gate_qualify as gate
from . import test_wi_m3g_10_phases as phases
from .test_wi_m3g_05_route import cell
from .test_wi_m3g_26_table_sql import defined

ORDERS = "main.demo.orders"
CHANNELS = "main.demo.channel_segments"
TZ = "America/New_York"
NOW = datetime(2026, 4, 15, 12, tzinfo=UTC)
QUESTION = "What were Northeast net sales on paid orders from January through March 2026?"
FILTERS = [
    {"dimension": "region", "op": "eq", "values": ["Northeast"]},
    {"dimension": "status", "op": "eq", "values": ["paid"]},
    {"dimension": "order_date", "op": "range", "values": ["2026-01-01", "2026-03-31"]},
]
WHERE = "WHERE region = 'Northeast' AND status = 'paid' AND order_date BETWEEN '2026-01-01' AND '2026-03-31'"
GROSS = f"SELECT SUM(amount) AS net_sales FROM {ORDERS} {WHERE}"
NET = f"SELECT SUM(amount - refund) AS net_sales FROM {ORDERS} {WHERE}"
COLUMNS = {"order_date": "DATE", "region": "STRING", "status": "STRING", "channel": "STRING",
           "customer_id": "BIGINT", "amount": "BIGINT", "refund": "BIGINT", "net_sales": "BIGINT"}
METADATA = {ORDERS: {"name": ORDERS, "kind": "table",
                     "columns": [{"name": name, "type_text": t} for name, t in COLUMNS.items()]}}
RAW = table_semantics(ORDERS, [{"name": name, "type": t} for name, t in COLUMNS.items()])
BASE = table_semantics(ORDERS, [{"name": n, "type": t} for n, t in COLUMNS.items() if n != "net_sales"])
OWNER = defined(BASE, "net_sales", "SUM(`amount`) - SUM(`refund`)")


class Order(NamedTuple):
    date: str
    region: str
    status: str
    channel: str
    customer: int
    amount: int
    refund: int | None


PAID = (
    Order("2026-01-01", "Northeast", "paid", "web", 1, 2_500_000, 0),
    Order("2026-02-15", "Northeast", "paid", "store", 1, 1_000_000, 0),
    Order("2026-03-31", "Northeast", "paid", "web", 2, 1_000_000, 300_000),
)
OTHER = (
    Order("2026-01-02", "Northeast", "cancelled", "web", 3, 700_000, 0),
    Order("2026-03-01", "West", "paid", "web", 4, 400_000, 50_000),
    Order("2025-12-31", "Northeast", "paid", "store", 2, 80_000, 0),
    Order("2026-04-01", "Northeast", "paid", "web", 2, 600_000, 0),
)


def sales_cell(**changes) -> PlanCell:
    fields = cell("trusted").model_dump(exclude_unset=True)
    fields.update(measure="net_sales", group_by=[], filters=FILTERS, forecast_strength="inferred", target_count=1,
                  seeds=[])
    fields.update(changes)
    return PlanCell.model_validate({**fields, "cell_id": cell_id(fields)})


class Ledger(FakeSqlEngine):
    """Use the existing store fake for engine tables. Only unqualify the two synthetic data tables for SQLite."""

    def __init__(self, orders=PAID + OTHER, segments=(("web", "Online"), ("store", "Retail"))):
        super().__init__()
        self.orders, self.segments = orders, segments
        self.reads = []
        self.key = RouteExecutor(self, lambda: NOW)

    def execute(self, sql, params=()):
        local = sql
        for table in ("orders", "channel_segments"):
            local = local.replace(f"`main`.`demo`.`{table}`", table).replace(f"main.demo.{table}", table)
        if local == sql or not sql.startswith(("SELECT ", "WITH ", "EXPLAIN ")):
            return super().execute(sql, params)
        self.reads.append(sql)
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE orders(order_date, region, status, channel, customer_id, amount, refund, "
                       "net_sales AS (amount - refund))")
            db.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", self.orders)
            db.execute("CREATE TABLE channel_segments(channel, segment)")
            db.executemany("INSERT INTO channel_segments VALUES (?,?)", self.segments)
            cursor = db.execute(local)
            rows = cursor.fetchall()
            columns = []
            for index, (name, *_) in enumerate(cursor.description):
                value = next((r[index] for r in rows if r[index] is not None), None)
                kind = {str: "STRING", int: "BIGINT", float: "DOUBLE"}.get(type(value), COLUMNS.get(name, "STRING"))
                columns.append({"name": name, "type_text": kind})
            return SqlResult(columns, [[None if v is None else str(v) for v in row] for row in rows])


def route(ledger, *, record=OWNER, plan=None, writers=None, certification="none", curated=(), **options):
    return route_cell(plan or sales_cell(), semantics={ORDERS: as_asset_semantics(record)}, tables={ORDERS: record},
                      execute=ledger.key, writers=writers, run_as="app_sp", timezone=TZ, as_of=None,
                      certification=certification, curated=curated, **options)


def candidate(outcome, *, plan=None, question=QUESTION):
    """Let the production phraser bind the cell, wording, pattern and ID."""
    phrase = gate.Model(gate.PHRASER, phrase_question=gate.answer(question=question))
    run = phases._run(None, phases.completers(phrase=phrase))
    run.definition = ScopeDefinition.model_validate(phases.definition_doc(user_timezone=TZ))
    return phases.phases()._candidate(run, plan or sales_cell(), outcome)


def qualify(ledger, *candidates, reader=NET, **options):
    return gate.run(candidates, warehouse=ledger.key, contexts={ORDERS: "One row per order."},
                    **{"metadata": METADATA, "rt": gate.round_tripper(gate.answer(sql=reader)),
                       "quality": gate.helper(), "repair": None, **options})
