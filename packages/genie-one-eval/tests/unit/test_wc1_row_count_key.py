"""Wave C fix 1 (yield investigation 2026-12-11, cause 2): a table's COUNT(*) key names its aggregate column by the
writer's own alias ("count"), not the measure's name ("COUNT(*)"), so degenerate_key read no_measure_column on 39 of
149 stored table items. The check accepts the one non-grouping column of a row-count key as the measure, because the
key's shape decides it and the writer's alias is not under the check's control."""

from __future__ import annotations

import copy

import pytest

from genie_one_eval.contracts.benchmark import GoldenRoute, Key, Provenance, parse
from genie_one_eval.generate.qualify_checks import Candidate, deterministic_checks

TABLE = "main.demo.carrier_financials"
SQL = f"SELECT COUNT(*) AS `count` FROM `main`.`demo`.`carrier_financials`"
ROUTE = {
    "schema_version": 1, "kind": "table_sql", "asset_refs": [{"kind": "table", "ref": TABLE}], "sql": SQL,
    "measure": "COUNT(*)", "group_by": [], "filters": [], "time_grain": None, "as_of": None,
    "timezone": "America/New_York", "run_as": "app_sp", "curated": None, "corroboration": None, "agent": None,
    "accepted_sources": [{"kind": "table", "ref": TABLE}],
}


def _key(rows, columns) -> Key:
    return parse(Key, {"columns": columns, "row_count": len(rows), "rows_hash": "b" * 64, "rows_sample": rows,
                       "executed_at": "2026-12-11T10:00:00Z"})


def _candidate(route_changes, key) -> Candidate:
    route = parse(GoldenRoute, {**copy.deepcopy(ROUTE), **route_changes})
    return Candidate(
        item_id="g-00000000000000c1", cell_id="cell-1", question="How many carrier financial records are there?",
        restatement="count of carrier financial records", item_kind="keyed", expect="answer", route=route, key=key,
        key_strength="defined", pattern_id="carrier_financials.count:aggregation",
        provenance=parse(Provenance, {"schema_version": 1, "origin": "generated", "source": None}), asset_ref=TABLE)


class _Executor:
    def __init__(self, key):
        self.key = key

    def __call__(self, sql, *, run_as):
        return self.key


def _degenerate(candidate, key):
    checks = deterministic_checks([candidate], execute=_Executor(key), contexts={})[candidate.item_id]
    return next(c for c in checks if c.check == "degenerate_key")


def test_wc1_a_row_count_named_count_is_read_as_the_measure():
    cols = [{"name": "count", "type_text": "BIGINT"}]
    key = _key([[1234]], cols)
    got = _degenerate(_candidate({}, key), key)
    assert (got.outcome, got.reason) == ("pass", None)


def test_wc1_a_grouped_row_count_reads_its_one_aggregate_column_beside_the_groups():
    cols = [{"name": "carrier_region", "type_text": "STRING"}, {"name": "n", "type_text": "BIGINT"}]
    key = _key([["EMEA", 120], ["APAC", 98]], cols)
    got = _degenerate(_candidate({"group_by": ["carrier_region"]}, key), key)
    assert (got.outcome, got.reason) == ("pass", None)


def test_wc1_a_grouped_row_count_whose_count_is_null_throughout_stays_all_measures_null():
    cols = [{"name": "carrier_region", "type_text": "STRING"}, {"name": "n", "type_text": "BIGINT"}]
    key = _key([["EMEA", None]], cols)
    got = _degenerate(_candidate({"group_by": ["carrier_region"]}, key), key)
    assert (got.outcome, got.detail) == ("fail", {"undecidable": "all_measures_null"})


@pytest.mark.parametrize("cols", [
    [{"name": "n", "type_text": "BIGINT"}, {"name": "m", "type_text": "BIGINT"}],  # two aggregate columns: a guess
    [{"name": "carrier_region", "type_text": "STRING"}, {"name": "n", "type_text": "BIGINT"},
     {"name": "m", "type_text": "BIGINT"}],
])
def test_wc1_a_row_count_key_with_more_than_one_candidate_column_is_still_undecidable(cols):
    key = _key([[1, 2]] if len(cols) == 2 else [["EMEA", 1, 2]], cols)
    got = _degenerate(_candidate({"group_by": ["carrier_region"]} if len(cols) == 3 else {}, key), key)
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": "no_measure_column"})
