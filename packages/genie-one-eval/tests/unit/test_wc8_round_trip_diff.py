"""Wave C fix 8 (yield investigation cause 8, instrumentation): a round trip that doesn't reproduce its key says how it
differs (detail.diff: the row check's closed class for the mismatch), so the next investigation can tell a phrasing
fault from a planner fault. The passing detail is unchanged. Synthetic data only."""

from __future__ import annotations

import pytest

from .test_wi_m3g_08_gate_qualify import MISS, RT_DETAIL, RT_KEY, RT_SQL, Warehouse, candidate, checks, key, round_tripper, run


def _round_trip(result):
    return checks(run([candidate()], warehouse=Warehouse(answers={RT_SQL: result}), rt=round_tripper())[0])["round_trip"]


@pytest.mark.parametrize("result,diff", [
    (key(rows=[["EMEA", 120.5]]), "row_count"),  # one row where the key has two
    (key(rows=[["EMEA"], ["APAC"]], columns=[{"name": "region", "type_text": "STRING"}]), "column_count"),
])
def test_wc8_a_round_trip_that_misses_says_how_it_differs(result, diff):
    got = _round_trip(result)
    assert (got.outcome, got.reason) == ("fail", "key_not_reproduced")
    assert got.detail["diff"] == diff


def test_wc8_a_value_mismatch_names_its_class_too():
    got = _round_trip(MISS)
    assert (got.outcome, got.reason) == ("fail", "key_not_reproduced")
    assert isinstance(got.detail.get("diff"), str) and got.detail["diff"]


def test_wc8_a_passing_round_trip_detail_is_unchanged():
    got = _round_trip(RT_KEY)
    assert got.outcome == "pass" and got.detail == RT_DETAIL
