"""F-136 AC-WI-M3G-29.7: generate's qualify reads literal values through the shared per-asset reader
(generate.values.read_asset_values, scope 1.29), with no budget, and gets every row of its statement: an asset's one
statement can hold up to LOW_CARDINALITY + 1 rows per dimension, more than a Key's 200-row sample.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from genie_one_eval.generate.route import IncompleteResult
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.store.sql import SqlResult

from . import test_wi_m3g_10_phases as p10

ORDERS = "main.demo.orders"
DIMS = [f"attr_{i}" for i in range(5)]


def _asset(per_dimension: int):
    sem = AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),),
                         (*(Field(d, "STRING") for d in DIMS), Field("order_date", "DATE")), (), kind="table")
    info = SimpleNamespace(comment=None, columns=[p10.column(d, "STRING") for d in DIMS] + [p10.column("order_date", "DATE")])
    engine = p10.Warehouse(values={d: [f"{d}-{j:02d}" for j in range(per_dimension)] for d in DIMS})
    ph = p10.phases(p10.client(infos={ORDERS: info}))
    run = SimpleNamespace(store=SimpleNamespace(executor=engine))
    return ph._asset(ORDERS, "table", {ORDERS: sem}, ph.values_executor(run)), engine


def test_wi_m3g_29_qualify_reads_every_row_of_an_asset_with_five_string_dimensions_of_51():
    read, engine = _asset(51)  # 255 rows in one statement: every dimension is over the cap, and the asset is read
    assert read is not None
    meta, _ = read
    assert meta["values"] == {}
    assert len(engine.reads) == 1 and "order_date" not in engine.reads[0]  # one statement, no date column


def test_wi_m3g_29_qualify_keeps_every_dimension_of_50_from_one_statement():
    read, engine = _asset(50)  # 250 rows: each dimension at the cap keeps all of its values
    assert read is not None
    meta, _ = read
    assert meta["values"] == {d: [f"{d}-{j:02d}" for j in range(50)] for d in DIMS}
    assert len(engine.reads) == 1


def test_wi_m3g_29_qualify_values_executor_refuses_an_incomplete_result_and_any_identity_but_app_sp():
    class Truncated:
        def execute(self, sql, params=()):
            return SqlResult([{"name": "dimension", "type_text": "STRING"}, {"name": "value", "type_text": "STRING"}],
                             [["attr_0", "x"]], incomplete="truncated")

    class Recorded:
        def __init__(self):
            self.sql = []

        def execute(self, sql, params=()):
            self.sql.append(sql)
            return SqlResult([{"name": "dimension", "type_text": "STRING"}], [])

    with pytest.raises(IncompleteResult):
        rg.ValuesExecutor(Truncated())("SELECT 1", run_as=rg.RUN_AS)
    recorded = Recorded()
    with pytest.raises(PermissionError):
        rg.ValuesExecutor(recorded)("SELECT 1", run_as="obo")
    assert recorded.sql == []  # refused before a statement


def test_wi_m3g_29_qualify_reads_values_through_the_shared_reader(monkeypatch):
    calls = []
    real = rg.read_asset_values

    def spy(execute, ref, dimensions, *, run_as):
        calls.append((ref, list(dimensions), run_as))
        return real(execute, ref, dimensions, run_as=run_as)

    monkeypatch.setattr(rg, "read_asset_values", spy)
    read, _ = _asset(2)
    assert read is not None and calls == [(ORDERS, DIMS, rg.RUN_AS)]
