"""Wave C fix 3 (yield investigation cause 3): a table whose only measure is its row count plans its COUNT(*) as
aggregation cells alone (G7 decision 1, scope 1.47 no lookup). The planner also gave it a value-filtered count and a
time_filter count; those are counts of records ("how many rows where X") that qualify judges ambiguous or unrealistic
(95 stored row-count items: 13 ambiguous, 3 unrealistic). A count-only table keeps its grouped counts by a dimension,
nothing else; a table with a real measure is unchanged."""

from __future__ import annotations

from genie_one_eval.generate import plan as P
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

DIM = "main.demo.t_carriers"
FACT = "main.demo.t_flights"


def _table(ref, *columns):
    return {"ref": ref, "kind": "table"}, as_asset_semantics(table_semantics(ref, list(columns)))


def _shapes(cells):
    return {c["shape"] for c in cells}


def test_wc3_a_count_only_tables_value_filtered_count_is_not_planned():
    asset, sem = _table(DIM, {"name": "alliance", "type": "STRING"}, {"name": "carrier_type", "type": "STRING"})
    cells = P.candidate_cells(DIM, asset, sem, {"alliance": ["Star", "Oneworld"]})
    assert not [c for c in cells if c["filters"]]  # no count of a subset of the rows
    assert {tuple(c["group_by"]) for c in cells if c["shape"] == "aggregation"} == {("alliance",), ("carrier_type",)}


def test_wc3_a_count_only_tables_row_count_by_time_is_not_planned():
    asset, sem = _table(FACT, {"name": "flight_date", "type": "DATE"}, {"name": "carrier", "type": "STRING"})
    cells = P.candidate_cells(FACT, asset, sem, {"carrier": ["ABC", "XYZ"]})
    assert "time_filter" not in _shapes(cells)
    assert not [c for c in cells if c["filters"]]
    assert {tuple(c["group_by"]) for c in cells if c["shape"] == "aggregation"} == {("carrier",)}


def test_wc3_a_table_with_a_real_measure_keeps_its_filtered_and_time_cells():
    asset, sem = _table(FACT, {"name": "flight_date", "type": "DATE"}, {"name": "carrier", "type": "STRING"},
                        {"name": "amount", "type": "DECIMAL(18,2)"})
    cells = P.candidate_cells(FACT, asset, sem, {"carrier": ["ABC", "XYZ"]})
    assert "time_filter" in _shapes(cells)
    assert [c for c in cells if c["filters"]]
