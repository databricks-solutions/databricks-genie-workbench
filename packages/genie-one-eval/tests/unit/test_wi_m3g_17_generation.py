"""WI-M3G-17, AC-WI-M3G-17.3 at generation: a rejected pattern isn't proposed again. Its fresh cells are
excluded at route (``pattern_rejected``), and, benchmark 1.10, the items the next version would carry are retired
``rejected``: stored, in no dataset, never carried again. The decisions are read once, at route; the store step
retires from that read, and a run that never read them stores nothing."""

import json
import uuid
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.benchmark import BenchmarkItem, GenerateSummary
from genie_one_eval.generate import store as gs
from genie_one_eval.generate.ported import concepts
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.store.ddl import GENERATE_RUNS

from .test_wi_m3g_09_store import SEED, _item
from .test_wi_m3g_10_phases import (  # noqa: F401 - mlf is a fixture
    AGGREGATION,
    RUN_ID,
    _argv,
    _run,
    _store,
    by_cell,
    client,
    completers,
    mlf,
    phases,
    reject,
    through,
)

SHARE = 0.2


def _carried(*ns):
    out = []
    for n in ns:
        item_id = f"g-{n:016x}"
        out.append(BenchmarkItem.model_validate(_item(n, holdout=gs.held_out(item_id, SEED, SHARE))))
    return out


def _version(previous, *, rejected, retire=None, fresh=(), target=3):
    items, _ = gs.build_version(version=2, scope_version=3, previous=previous, fresh=list(fresh), retire=retire or {},
                                rejected=rejected, target=target, seed=SEED, share=SHARE)
    return {i.item_id: i.retired_reason for i in items}


def test_wi_m3g_17_a_carried_item_of_a_rejected_pattern_retires_rejected():
    previous = _carried(1, 2, 3)

    assert _version(previous, rejected=frozenset({"revenue.m2:comparison"})) == {
        f"g-{1:016x}": None, f"g-{2:016x}": "rejected", f"g-{3:016x}": None}
    assert set(_version(previous, rejected=frozenset()).values()) == {None}


def test_wi_m3g_17_a_reason_the_run_gives_wins_and_retirement_frees_the_target():
    previous = _carried(1, 2)
    fresh = [BenchmarkItem.model_validate(_item(n, benchmark_version=2)) for n in (5, 6)]

    got = _version(previous, rejected=frozenset({"revenue.m1:comparison", "revenue.m2:comparison"}),
                   retire={f"g-{2:016x}": "stale"}, fresh=fresh, target=2)

    assert got == {f"g-{1:016x}": "rejected", f"g-{2:016x}": "stale", f"g-{5:016x}": None, f"g-{6:016x}": None}


def test_wi_m3g_17_a_retired_rejected_item_isnt_carried_again():
    v2 = [i.model_copy(update={"benchmark_version": 2, "retired_reason": r})
          for i, r in zip(_carried(1, 2), (None, "rejected"))]

    assert _version(v2, rejected=frozenset()) == {f"g-{1:016x}": None}


def test_wi_m3g_17_unread_decisions_are_never_no_rejections():
    with pytest.raises(gs.StoreError, match="decisions weren't read"):
        _version(_carried(1), rejected=None)


def test_wi_m3g_17_the_store_step_refuses_a_run_that_never_read_the_decisions(monkeypatch):
    _, store = _store(guarded=True)
    run = through(phases(), _run(store), "plan")  # route hasn't read the decisions
    run.qualified, run.carried, run.version = [], frozenset(), 1
    run.experiment_id = "exp-1"
    stored = []
    monkeypatch.setattr(rg, "store_version", lambda *a, **k: stored.append(k) or SimpleNamespace(dataset_name="d"))

    with pytest.raises(ValueError, match="^store: the rejected patterns weren't read at route$"):
        rg._phase_store(run, None)
    assert run.stored is None and stored == []

    # The same run may store after an actual read finding no rejections.
    run.rejected = gs.rejected_patterns(run.store, run.params.scope_id)
    rg._phase_store(run, None)
    assert [call["rejected"] for call in stored] == [frozenset()]


def test_wi_m3g_17_the_next_generate_retires_a_rejected_patterns_items_and_routes_none(mlf, monkeypatch):  # noqa: F811
    engine, store = _store(guarded=True)
    built = []
    monkeypatch.setattr(rg, "build_completers", lambda w, params, calls, prompts, sleep=None: built[-1])
    built.append(completers())
    assert rg.main(_argv(), store=store, workspace_client=client()) == 0
    v1 = {r["item_id"]: r for r in engine.table("benchmark_items").rows}
    live = sorted(i for i, r in v1.items() if json.loads(r["qualification_json"])["state"] in gs.RUNNABLE)
    gone = live[0]
    reject(store, v1[gone]["pattern_id"])

    second = str(uuid.uuid5(uuid.NAMESPACE_URL, "the second generate"))
    store.merge(GENERATE_RUNS, [{**rg.read_row(store, RUN_ID), "generate_run_id": second, "status": "queued",
                                 "phase": None, "benchmark_version": None, "summary_json": None, "finished_at": None,
                                 "error": None}])
    built.append(completers())
    assert rg.main(_argv(generate_run_id=second), store=store, workspace_client=client()) == 0

    row = rg.read_row(store, second)
    summary = GenerateSummary.model_validate(json.loads(row["summary_json"]))
    v2 = {r["item_id"]: r for r in engine.table("benchmark_items").rows if str(r["benchmark_version"]) == "2"}
    assert row["benchmark_version"] == 2
    assert v2[gone]["retired_reason"] == "rejected"
    assert {i: v2[i]["retired_reason"] for i in live if i != gone} == dict.fromkeys(set(live) - {gone})
    assert summary.excluded_by_reason.get("route_error:PatternRejected", 0) >= 1  # its cell isn't built again
    assert summary.retired_count >= 1
    dataset = mlf.datasets[gs.mlflow_uc.benchmark_ref("main", "genie_one_eval", "finance-revenue", 2)]
    # the version's dataset holds its runnable items: the carried ones, and the new ones it qualified (the grid's fresh
    # candidates, scope 1.27, may add one more than the first version held)
    runnable2 = {i for i, r in v2.items() if json.loads(r["qualification_json"])["state"] in gs.RUNNABLE
                 and r["retired_reason"] is None}
    assert sorted(r["inputs"]["question_id"] for r in dataset.rows) == sorted(runnable2)
    assert set(live) - {gone} <= runnable2 and len(runnable2 - set(live)) == summary.qualified
    # benchmark 1.23: the carried items the version can ask, apart from qualified; together, the version's size
    first = GenerateSummary.model_validate(json.loads(rg.read_row(store, RUN_ID)["summary_json"]))
    assert first.carried is not None and (first.carried.count, first.carried.strength_split) == (0, {})
    kept = [i for i in live if i != gone]
    assert summary.carried is not None and summary.carried.count == len(kept)
    assert sum(summary.carried.strength_split.values()) == summary.carried.count
    assert summary.qualified + summary.carried.count == len(dataset.rows)


# --- benchmark 1.21: decisions match by pattern key -------------------------------------

CERTIFICATIONS = ("certified", "none", "unknown", "deprecated")


@pytest.mark.parametrize("pattern_id,key", [
    ("mv_revenue.net_revenue:comparison", "revenue.net_revenue:comparison"),
    ("revenue.net_revenue:comparison", "revenue.net_revenue:comparison"),
    ("mv_revenue.lookup:lookup", "revenue.lookup:lookup"),
    ("orders.amount:aggregation", "orders.amount:aggregation"),
    ("agent.a1.mv_x:aggregation", "agent.a1.mv_x:aggregation"),  # only the concept's first part
    ("mv_.x:aggregation", "mv_.x:aggregation"),  # nothing left to name
    (None, None),
])
def test_wi_m3g_17_benchmark_1_21_a_pattern_key_drops_a_leading_mv_only(pattern_id, key):
    assert concepts.pattern_key(pattern_id) == key


def test_wi_m3g_17_mr_ben_1_21_a_cells_pattern_key_never_moves_with_its_views_certification():
    """Metamorphic: the route kind of a metric view's cell follows its certification (benchmark 1.20), so its
    pattern_id may move; its key doesn't, and a rejection under any certification's form rejects the cell under
    every other one."""
    _, store = _store()
    cells = [c for c in through(phases(), _run(store), "plan").plan.cells if c.route_type == "metric_view"]
    assert cells
    for cell in cells:
        ids = {cert: rg.predicted_pattern_id(cell, cert) for cert in CERTIFICATIONS}
        assert len({concepts.pattern_key(i) for i in ids.values()}) == 1, (cell.cell_id, ids)
        for recorded in ids.values():
            for cert, now in ids.items():
                assert concepts.is_rejected(now, frozenset({recorded})), (cell.cell_id, recorded, cert)


def test_wi_m3g_17_a_cells_pattern_id_did_move_with_certification():  # the control: the case is real
    _, store = _store()
    cells = through(phases(), _run(store), "plan").plan.cells
    comparison = next(c for c in cells if c.route_type == "metric_view" and c.shape == "comparison")
    assert rg.predicted_pattern_id(comparison, "certified") != rg.predicted_pattern_id(comparison, "unknown")


def test_wi_m3g_17_a_rejection_in_the_other_form_still_keeps_a_cell_from_being_routed():
    """A rejection recorded while the view was uncertified (the SQL rule's mv_ form) still excludes its cell once
    the view is certified and built."""
    engine, store = _store()
    control = through(phases(), _run(store), "route")
    statement = by_cell(control.routes)[AGGREGATION].route.sql  # the cell's own statement (1.27b's pick)
    assert statement in engine.reads  # the control: unrejected, the cell's key is read
    engine, store = _store()
    reject(store, "mv_revenue.net_revenue:aggregation", "mv_revenue.net_revenue:top_n")  # top_n reads it too
    engine.reads.clear()
    run = through(phases(), _run(store), "route")
    o = by_cell(run.routes)[AGGREGATION]
    assert (o.route, o.key, o.excluded) == (None, None, "route_error:PatternRejected")
    assert statement not in engine.reads  # excluded before it's routed, never after


def test_wi_m3g_17_a_route_built_in_the_other_form_still_meets_its_rejection(monkeypatch):
    _, store = _store()
    reject(store, "mv_revenue.order_count:comparison")
    monkeypatch.setattr(rg, "predicted_pattern_id", lambda cell, certification: None)  # the prediction misses it
    run = through(phases(), _run(store), "route")
    comparison = next(c.cell_id for c in run.plan.cells if c.shape == "comparison")
    assert by_cell(run.routes)[comparison].excluded == "route_error:PatternRejected"


@pytest.mark.parametrize("stored,recorded", [
    ("revenue.m2:comparison", "mv_revenue.m2:comparison"),
    ("mv_revenue.m2:comparison", "revenue.m2:comparison"),
])
def test_wi_m3g_17_a_carried_item_retires_rejected_under_either_form(stored, recorded):
    previous = [i.model_copy(update={"pattern_id": stored}) if i.item_id == f"g-{2:016x}" else i
                for i in _carried(1, 2, 3)]
    assert _version(previous, rejected=frozenset({recorded})) == {
        f"g-{1:016x}": None, f"g-{2:016x}": "rejected", f"g-{3:016x}": None}

