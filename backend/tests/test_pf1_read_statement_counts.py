"""The statements the slow reads issue, pinned, and the list
reads' per-caller cache.

Each route runs on the scopes rig (the sqlite warehouse fake, the SP and user clients) over one seeded world: three
authored benchmarks with two versions each, one resolved scope with its benchmark version and a generated run, and
finished runs. Every statement the warehouse is sent is counted through ``store.execute`` (the one door to the
warehouse), in order.

What is pinned:
- the first read of each route (the statement count is a constant of the route, not of its rows: the list reads are
  batched per phase, and the phases are not repeated per benchmark or run);
- that a repeat list read by the same caller sends no statement (genie_one_eval_cache.list_read), and that another
  caller's first read, and that caller's own write, read afresh;
- that a list read in part is answered but not kept;
- that the count does not grow with more benchmarks and runs.
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, RUN_A, g1e, seed_completed_run  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scorecard_rig import TABLES as SCORECARD_TABLES, item_row, seed_run
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_q27h_benchmarks_latest_run import GENERATED_RUN, _run

AUTHORED = {"finance_checks": "Finance checks", "ops_checks": "Ops checks", "sales_checks": "Sales checks"}
VERSION_RUNS = [
    ("00000000-0000-4000-8000-0000000000d1", "finance_checks", 1, "2026-12-01T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000d2", "finance_checks", 2, "2026-12-02T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000d3", "ops_checks", 1, "2026-12-03T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000d4", "ops_checks", 2, "2026-12-04T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000d5", "sales_checks", 1, "2026-12-05T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000d6", "sales_checks", 2, "2026-12-06T09:00:00+00:00"),
]
# The statements each route sends on its first read in this world (PF1's measurement, before the cache: a miss costs the
# same statements it always did). The list reads don't grow with the benchmarks, versions or runs listed.
FIRST_READ_STATEMENTS = {
    "/benchmarks": 13,  # 20 before; the latest and the trend runs are summarised once (test_pf2_benchmarks_list_round_trips)
    "/benchmarks?runs=false": 4,
    "/benchmarks/finance_checks/versions": 1,
    "/benchmarks/finance_revenue/versions": 7,
    "/scopes": 13,
    "/runs": 8,
    "/runs?per_set=true": 10,
    "/runs/{run}": 12,  # The detail reader no longer retries on a pre-publication runs schema.
    "/runs/{run}/scorecard/by-level": 6,
    "/config": 6,  # SU-1 (b): the default asking group's setting is read for Setup's Act as rows (one SELECT on app_settings)
    "/question-sets": 3,
    "/availability": 0,
    "/scopes/finance-revenue/access": 9,  # DB1 (uc 1.79): the app SP's snapshot is read on every first access read (2 more); SU-1 (b): +1, the default group's read
}
# The list reads the cache keeps for the caller (a repeat by the same caller sends none of their statements).
CACHED_LISTS = ["/benchmarks", "/benchmarks?runs=false", "/benchmarks/finance_checks/versions", "/scopes", "/runs",
                "/runs?per_set=true"]
SECOND_ADMIN = {"X-Forwarded-Groups": "admins,users", "X-Forwarded-Email": "second-admin@example.com"}


def _name(key: str, n: int) -> str:
    return f"main.genie_one_eval.benchmark_{key}__b{n}"


def _versions_exist(names: set[str], monkeypatch) -> None:
    from genie_one_eval.datasets import mlflow_uc

    monkeypatch.setattr(mlflow_uc, "benchmark_exists", lambda name: name in names)


@pytest.fixture(autouse=True)
def _fresh_list_caches():
    read_cache.clear_all()
    yield
    read_cache.clear_all()


@pytest.fixture
def world(rig, monkeypatch):  # noqa: F811
    """Authored benchmarks (two versions each, runs on both), a resolved scope (one version, one generated run)."""
    rig.resolved(SCOPE)
    rig.warehouse.insert(
        "benchmark_items", item_id="g-1", scope_id=SCOPE, scope_version=1, benchmark_version=1,
        question="How many orders?", restatement="orders", item_kind="keyed", expect="answer",
        key_strength="governed", provenance="{}", pattern_id="orders:count", holdout=False, review="auto_qualified",
        qualification_json='{"state": "qualified"}', created_at="2026-11-20T09:00:00+00:00")
    for key, name in AUTHORED.items():
        assert rig.post("/benchmarks", json={"name": name}, headers=ADMIN).status_code == 201
    _versions_exist({_name(k, n) for k in AUTHORED for n in (1, 2)}, monkeypatch)
    monkeypatch.setattr(store, "warehouse_starting", lambda settings: False)
    # The synthetic runs carry no scored items, so their by-level figures are read as none (as the Benchmarks tests read
    # them); a figure that can't be read makes its list partial, and a partial list is not kept.
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    for run_id, key, version, started in VERSION_RUNS:
        _run(rig, run_id, _name(key, version), started_at=started)
    _run(rig, GENERATED_RUN, _name("finance_revenue", 1), started_at="2026-12-07T09:00:00+00:00", scope_id=SCOPE)
    return rig


def _counted(rig, monkeypatch, path: str, headers=ADMIN, method: str = "get", **kwargs):  # noqa: F811
    """(status, the SQL of every statement sent, in order) for one request."""
    sent: list[str] = []
    real = store.execute

    def spy(settings, sql, params=None):
        sent.append(sql)
        return real(settings, sql, params)

    monkeypatch.setattr(store, "execute", spy)
    try:
        response = getattr(rig, method)(path, headers=headers, **kwargs)
    finally:
        monkeypatch.setattr(store, "execute", real)
    return response.status_code, sent


@pytest.mark.parametrize("path", [
    "/benchmarks", "/benchmarks?runs=false", "/benchmarks/finance_checks/versions", "/benchmarks/finance_revenue/versions",
    "/scopes", "/runs", "/runs?per_set=true", "/config", "/question-sets", "/availability",
    "/scopes/finance-revenue/access",
])
def test_pf1_the_first_read_sends_the_pinned_statements(world, monkeypatch, path):  # noqa: F811
    status, sent = _counted(world, monkeypatch, path)
    assert status == 200, path
    assert len(sent) == FIRST_READ_STATEMENTS[path], (path, [" ".join(s.split())[:90] for s in sent])


def test_pf1_the_run_detail_sends_the_pinned_statements(rig, monkeypatch):  # noqa: F811
    seed_completed_run(rig.warehouse)
    status, sent = _counted(rig, monkeypatch, f"/runs/{RUN_A}")
    assert status == 200 and len(sent) == FIRST_READ_STATEMENTS["/runs/{run}"]


def test_pf1_the_by_level_scorecard_sends_the_pinned_statements(rig, monkeypatch):  # noqa: F811
    rig.warehouse.create_contract_tables(*(t for t in SCORECARD_TABLES if t != "benchmark_items"))  # the rig made it
    items = [item_row(f"c-{i}", "certified") for i in range(3)] + [item_row("d-0", "defined")]
    seed_run(rig.warehouse, items, {"c-0": "pass", "c-1": "fail", "c-2": "pass", "d-0": "pass"})
    status, sent = _counted(rig, monkeypatch, f"/runs/{RUN_A}/scorecard/by-level")
    assert status == 200 and len(sent) == FIRST_READ_STATEMENTS["/runs/{run}/scorecard/by-level"]


@pytest.mark.parametrize("path", CACHED_LISTS)
def test_pf1_wi_ux2_23_2_a_repeat_list_read_by_the_same_caller_sends_no_statement(world, monkeypatch, path):  # noqa: F811
    status, first = _counted(world, monkeypatch, path)
    assert status == 200 and len(first) == FIRST_READ_STATEMENTS[path]
    status, repeat = _counted(world, monkeypatch, path)
    assert status == 200 and repeat == [], path


@pytest.mark.parametrize("path", CACHED_LISTS)
def test_pf1_another_caller_never_gets_the_first_callers_list(world, monkeypatch, path):  # noqa: F811
    _counted(world, monkeypatch, path)
    status, other = _counted(world, monkeypatch, path, headers=SECOND_ADMIN)
    assert status == 200
    assert len(other) == FIRST_READ_STATEMENTS[path], path


def test_pf1_a_write_by_the_caller_reads_their_lists_afresh(world, monkeypatch):  # noqa: F811
    _counted(world, monkeypatch, "/benchmarks")
    assert _counted(world, monkeypatch, "/benchmarks")[1] == []
    assert world.post("/benchmarks", json={"name": "Sales checks two"}, headers=ADMIN).status_code == 201
    status, after = _counted(world, monkeypatch, "/benchmarks")
    assert status == 200 and len(after) == FIRST_READ_STATEMENTS["/benchmarks"]
    names = [b["name"] for b in world.get("/benchmarks", headers=ADMIN).json()]
    assert "Sales checks two" in names


def test_pf1_a_write_by_another_caller_does_not_reach_this_callers_list_before_its_ttl(world, monkeypatch):  # noqa: F811
    _counted(world, monkeypatch, "/scopes")
    assert world.post("/benchmarks", json={"name": "Other checks"}, headers=SECOND_ADMIN).status_code == 201
    assert _counted(world, monkeypatch, "/scopes")[1] == []


def test_pf1_a_list_read_in_part_is_answered_but_not_kept(world, monkeypatch):  # noqa: F811
    real = store.newest_runs_by_dataset_ref

    def refuse(settings, refs):
        raise RuntimeError("warehouse down")

    monkeypatch.setattr(store, "newest_runs_by_dataset_ref", refuse)
    status, partial = _counted(world, monkeypatch, "/benchmarks")
    assert status == 200 and partial
    monkeypatch.setattr(store, "newest_runs_by_dataset_ref", real)
    status, full = _counted(world, monkeypatch, "/benchmarks")
    assert status == 200 and len(full) == FIRST_READ_STATEMENTS["/benchmarks"], "the partial list was kept"


def test_pf1_the_count_does_not_grow_with_more_benchmarks_or_runs(world, monkeypatch):  # noqa: F811
    _, few = _counted(world, monkeypatch, "/benchmarks")
    _, few_scopes = _counted(world, monkeypatch, "/scopes")
    more = {f"extra_{n}": f"Extra {n} checks" for n in range(3)}
    for name in more.values():
        assert world.post("/benchmarks", json={"name": name}, headers=ADMIN).status_code == 201
    _versions_exist({_name(k, n) for k in list(AUTHORED) + list(more) for n in (1, 2)}, monkeypatch)
    for n, key in enumerate(more):
        _run(world, f"00000000-0000-4000-8000-0000000000e{n}", _name(key, 1), started_at="2026-12-08T09:00:00+00:00")
    read_cache.clear_all()
    _, many = _counted(world, monkeypatch, "/benchmarks")
    _, many_scopes = _counted(world, monkeypatch, "/scopes")
    assert len(many) == len(few) and len(many_scopes) == len(few_scopes)
