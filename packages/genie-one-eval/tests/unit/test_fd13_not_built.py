"""FD-13 (the human's decision 2026-12-07): a planned cell whose kind generate doesn't build is counted once as
``not_built``, never routed and never ``route_error:KindNotBuilt``; none_qualified never reads it; and the scope check's
not-built figure counts the same cells generate skips. One list (generate/kinds.py) is read by all three. Synthetic data."""

from types import SimpleNamespace

import pytest
from genie_one_eval.generate import kinds
from genie_one_eval.generate import scope_check as sc
from genie_one_eval.generate.store import EmptyVersion
from genie_one_eval.jobs import generate_entry as rg

MV = "main.demo.mv_revenue"


def _asset(ref=MV):
    return {"ref": ref, "kind": "metric_view", "status": "ok", "certification": {"status": "certified"}, "use_30d": 1,
            "measures": ["net_revenue"]}


def _cells(n, route_type, strength="governed", target=1):
    return [{"asset_ref": MV, "route_type": route_type, "forecast_strength": strength, "target_count": target}
            for _ in range(n)]


def test_fd13_one_list_of_built_kinds_for_the_job_and_the_scope_check():
    assert kinds.BUILT_KINDS == ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up",
                                 "out_of_scope", "ambiguous")  # scope 1.48: the special kinds are built
    assert rg.BUILT_KINDS == kinds.BUILT_KINDS and sc.BUILT_KINDS == kinds.BUILT_KINDS
    assert "persona" not in kinds.BUILT_KINDS  # F-080 retired: a persona's cell is never built


def test_fd13_a_cross_or_follow_up_cell_is_built_for_the_scope_check_as_generate_routes_it():
    plan = _cells(3, "cross_asset") + _cells(2, "follow_up") + _cells(4, "table_sql")
    got = sc.scope_check({"assets": [_asset()]}, plan)
    assert got["forecast"]["questions"] == 9 and got["forecast"]["not_built"] == 0


def test_fd13_the_retired_persona_kind_is_no_planned_route_so_it_is_never_planned():
    # L5 (scope 1.52, the human's persona model): the persona cell is retired; no planner route type names it
    from genie_one_eval.generate import plan as pl

    assert "persona" not in pl.ROUTE_TYPES


def test_fd13_a_stored_persona_cell_from_before_1_50_is_the_not_built_figure_and_out_of_scope_and_ambiguous_are_built():
    # a plan saved before scope 1.52 may still hold a persona cell: generate never routes it, the figure counts it
    plan = _cells(2, "cross_asset") + _cells(1, "out_of_scope") + _cells(1, "ambiguous") + _cells(1, "persona")
    got = sc.scope_check({"assets": [_asset()]}, plan)
    assert got["forecast"]["questions"] == 4 and got["forecast"]["not_built"] == 1  # scope 1.48
    assert any(r["code"] == "kinds_not_built" for r in got["reasons"])  # the reason the figure names


def _store_run(cells):
    """A stub run at the store step whose version holds nothing: store_version raises EmptyVersion."""
    params = SimpleNamespace(scope_id="scope-fd13", scope_version=1, experiment_folder="folder", catalog="c", schema="s",
                             holdout_seed=0, holdout_share=0.2)
    run = rg.Run(params=params, store=None, completers=None, calls=None)
    run.rejected, run.qualified, run.carried, run.version = frozenset(), [], (), 1
    run.experiment_id, run.store = "exp", None
    run.plan = SimpleNamespace(cells=cells)
    return run


@pytest.fixture
def empty_version(monkeypatch):
    def store_version(*args, **kwargs):
        raise EmptyVersion("no item")

    monkeypatch.setattr(rg, "store_version", store_version)
    monkeypatch.setattr(rg.generate_store, "key_wrong_retirements", lambda *a, **k: {})


def test_fd13_a_plan_of_only_kinds_generate_doesnt_build_fails_no_cells_not_none_qualified(empty_version):
    run = _store_run([SimpleNamespace(target_count=1, route_type="persona"),  # scope 1.48: the one kind not built
                      SimpleNamespace(target_count=2, route_type="persona")])
    with pytest.raises(rg.GenerateFailed) as err:
        rg._phase_store(run, SimpleNamespace())
    assert tuple(err.value.args) == ("plan", "no_cells")


def test_fd13_a_routable_plan_that_qualifies_nothing_is_still_none_qualified(empty_version):
    run = _store_run([SimpleNamespace(target_count=1, route_type="out_of_scope"),
                      SimpleNamespace(target_count=2, route_type="table_sql")])
    with pytest.raises(rg.GenerateFailed) as err:
        rg._phase_store(run, SimpleNamespace())
    assert tuple(err.value.args) == ("store", "none_qualified")

