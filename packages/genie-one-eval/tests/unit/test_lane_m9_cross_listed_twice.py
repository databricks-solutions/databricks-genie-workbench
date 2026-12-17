"""Lane M9 (item 2: a regenerate on Opus 5.5 refused StoreError listed_twice, 1 qualified and 1 duplicate:duplicate_of).

The version-1 rows held a qualified cross-asset item. A cross candidate is qualified by ``qualify_cross``, apart from
the single-asset gate, so the gate's two duplicate rules never reached it: a rebuild of a carried cross item, or a
second cross candidate of one ID, was a fresh item of a carried or repeated ID that wasn't its own duplicate, and the
store refused the version listed_twice. Now a cross candidate whose item_id the version carries, or an earlier
candidate holds, is excluded as its own duplicate with no check run, and the store keeps the one row its ID has.

Synthetic fixtures only (crossfixture, and test_wi_m3g_09_store's store)."""

from __future__ import annotations

import pytest

from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.jobs import generate_entry as rg

from . import crossfixture as fx
from .test_wi_cross_05_wiring import ORD_SOURCE, REV_SOURCE, SOURCES, _cross_run, _edge, _phases
from .test_wi_m3g_09_store import _refused, _rows, _store, engine, mlf  # noqa: F401 -- fixtures

SCOPE, SCOPE_VERSION = "finance-revenue", 3
CERTS = {fx.REVENUE: "certified", fx.ORDERS: "certified"}


def _candidates(n: int = 1):
    """``n`` cross candidates of one cell (one ID), routed and phrased as the job does, and the run they ride in."""
    joins = JoinInputs(sources=SOURCES, edges=[_edge(REV_SOURCE, ORD_SOURCE, ["region"], ["region"])])
    run, cell = _cross_run(joins)
    ph = _phases()
    run.routes = [ph._cross_outcome(run, cell, CERTS, fx.FakeWarehouse(), fx.TZ)] * n
    run.candidates = ph.phrase(run)
    return run, ph


def _items(run, version):
    return [rg.item_from_qualified(q, scope_id=SCOPE, scope_version=SCOPE_VERSION, version=version)
            for q in run.qualified]


def _own_duplicate(q) -> bool:
    return any(c.check == "duplicate" and c.outcome == "fail" and c.detail.get("duplicate_of") == q.candidate.item_id
               for c in q.qualification.checks)


def test_m9_a_cross_candidate_the_version_carries_is_excluded_as_its_own_duplicate_with_no_model_call():
    run, ph = _candidates()
    run.carried = frozenset({run.candidates[0].item_id})
    reads = len(run.completers.round_trip.calls)
    run.qualified = ph.qualify(run)
    (q,) = run.qualified
    assert q.qualification.state == "excluded" and _own_duplicate(q)
    assert "duplicate:duplicate_of" in q.qualification.reasons
    assert len(run.completers.round_trip.calls) == reads  # no round trip for a duplicate


def test_m9_two_cross_candidates_of_one_id_keep_the_first_and_exclude_the_later_as_its_own_duplicate():
    run, ph = _candidates(2)
    run.qualified = ph.qualify(run)
    first, later = run.qualified
    assert first.qualification.state == "qualified"
    assert later.qualification.state == "excluded" and _own_duplicate(later)


def test_m9_a_regenerate_that_rebuilds_a_carried_cross_item_stores_the_carried_row_once(engine, mlf):
    run, ph = _candidates()
    run.qualified = ph.qualify(run)
    _store(engine, mlf, fresh=_items(run, 1), target=3)  # version 1 holds the qualified cross item
    item_id = run.candidates[0].item_id

    again, ph2 = _candidates()
    again.carried = frozenset({item_id})
    again.qualified = ph2.qualify(again)
    out = _store(engine, mlf, version=2, fresh=_items(again, 2), target=3, carried=again.carried)
    v2 = [r for r in _rows(engine) if str(r["benchmark_version"]) == "2"]
    assert [r["item_id"] for r in v2] == [item_id]
    assert {i.item_id: i for i in out.items}[item_id].qualification.state == "qualified"  # the carried row


def test_m9_before_the_gate_names_it_the_store_refuses_such_a_rebuild(engine, mlf):
    # The shape the dev run stored: the carried cross item rebuilt and qualified again, not marked its own duplicate.
    run, ph = _candidates()
    run.qualified = ph.qualify(run)
    _store(engine, mlf, fresh=_items(run, 1), target=3)
    err = _refused(_store, engine, mlf, version=2, fresh=_items(run, 2), target=3)
    assert err.refusal == "listed_twice"  # the store's rule is unchanged: two live items of one ID are refused


@pytest.mark.parametrize("carried", [frozenset(), None])
def test_m9_a_cross_candidate_of_a_new_id_is_still_qualified(carried):
    run, ph = _candidates()
    run.carried = carried
    run.qualified = ph.qualify(run)
    assert [q.qualification.state for q in run.qualified] == ["qualified"]
