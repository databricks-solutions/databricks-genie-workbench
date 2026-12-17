"""Reordering plan cells changes no item's qualification or key (core harness MR-BEN-01, benchmark 1.9).
Each case runs the real gate over every order of its candidates; only the completers and the warehouse are fakes."""

from __future__ import annotations

import itertools

import pytest

from .test_wi_m3g_08_gate_qualify import CONTEXTS, MV, candidate, key, keyless, run

SHARED = "revenue.m1:aggregation"
LEAKS = CONTEXTS[MV].rstrip(".")  # a question found in its asset's context


def verdicts(cands) -> dict:
    return {(q.candidate.item_id, q.candidate.cell_id): (q.qualification.state, tuple(q.qualification.reasons),
                                                         q.qualification.key_at_generate)
            for q in run(list(cands))}


CASES = {
    "distinct_patterns": [candidate(1), candidate(2), candidate(3, k=key(rows=[])), keyless(7)],
    "a_shared_pattern": [candidate(2, pattern=SHARED), candidate(1, pattern=SHARED), candidate(3), keyless(7)],
    # one item_id in two cells; the later cell's question sorts first and is found in the context
    "a_shared_item_id": [candidate(1, cell_id="cell-b", question=LEAKS), candidate(1, cell_id="cell-a"), candidate(2)],
}


@pytest.mark.parametrize("name", list(CASES))
def test_wi_m3g_08_gate_mr_ben_01_reordering_cells_changes_no_verdict_or_key(name):
    cands = CASES[name]
    first = verdicts(cands)
    for order in itertools.permutations(cands):
        assert verdicts(order) == first, [c.cell_id for c in order]


def test_wi_m3g_08_gate_the_first_of_a_pattern_or_an_item_id_is_by_item_id_then_cell_id():
    got = verdicts(CASES["a_shared_pattern"])
    assert got[(f"g-{1:016x}", "cell-1")][0] == "qualified"
    assert got[(f"g-{2:016x}", "cell-2")][:2] == ("excluded", ("duplicate:duplicate_of",))
    kept, later = (next(q for q in run(list(CASES["a_shared_item_id"])) if q.candidate.cell_id == cell)
                   for cell in ("cell-a", "cell-b"))
    assert (kept.qualification.state, kept.qualification.repair.attempted) == ("qualified", False)
    assert (later.qualification.state, later.qualification.reasons) == ("excluded", ["duplicate:duplicate_of"])
