"""Walk 3 L3-50 (api 1.147 Benchmark.latest_run): GET /benchmarks carries each benchmark's latest version's
newest run that isn't a retest, in the Scopes list's ScopeSummaryRun shape (its strength headline and change against
the baseline), read for the whole list at once; null when that version never ran. The rig is test_g1e_benchmarks'."""

from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace

from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _name, _save, _scope, rig  # noqa: F401 - rig is a fixture

OLD, NEW, RETEST, OTHER_VERSION = (f"00000000-0000-4000-8000-0000000000{n}" for n in ("a1", "a2", "a3", "a4"))
GENERATED_RUN = "00000000-0000-4000-8000-0000000000c1"


def _run(rig, run_id, ref, *, status="succeeded", started_at, config=None, scope_id=None):  # noqa: F811
    try:
        rig.warehouse.rows("runs")
    except sqlite3.OperationalError:  # the first run's tables, as prepare creates them
        rig.warehouse.create_contract_tables("runs", "questions")
    rig.warehouse.insert("runs", run_id=run_id, question_set_ref=ref, status=status,
                         triggered_by=ADMIN["X-Forwarded-Email"], eval_identity="app", repeats=1,
                         config_json=json.dumps(config if config is not None else {"dataset_ref": ref}),
                         started_at=started_at, finished_at=started_at, scope=scope_id, scope_id=scope_id,
                         scope_version=1 if scope_id else None, benchmark_version=1 if scope_id else None)
    rig.warehouse.insert("questions", run_id=run_id, question_id="q-1", kind="target",
                         question="What was net revenue?", expectations_json="{}")


def _card(value):
    level = lambda name, v: SimpleNamespace(level=name, value=v, evaluable=4, total=4)  # noqa: E731
    return SimpleNamespace(ready=True, answers={"q-1": "pass"}, headline=SimpleNamespace(value=value, evaluable=20, total=23),
                           by_level=[level("certified", value), level("defined", value)])


def _listed(rig) -> dict[str, dict]:  # noqa: F811
    response = rig.get("/benchmarks", headers=MEMBER)
    assert response.status_code == 200, response.text
    return {b["benchmark_id"]: b for b in response.json()}


def _two_versions(rig):  # noqa: F811
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    _save(rig, draft, 2)
    _edit(rig, draft, 2, _add("q-orders", question="How many orders shipped?"))
    assert _save(rig, draft, 3).json()["version"] == 2


def test_l3_50_a_benchmark_carries_its_latest_versions_newest_run_that_isnt_a_retest(rig, monkeypatch):  # noqa: F811
    _two_versions(rig)
    v1, v2 = _name("finance_checks", 1), _name("finance_checks", 2)
    _run(rig, OTHER_VERSION, v1, started_at="2026-12-05T09:00:00+00:00")  # newer, but of the older version
    _run(rig, OLD, v2, started_at="2026-12-02T09:00:00+00:00")
    _run(rig, NEW, v2, started_at="2026-12-03T09:00:00+00:00")
    _run(rig, RETEST, v2, started_at="2026-12-04T09:00:00+00:00",
         config={"dataset_ref": v2, "retest": {"recommendation_ids": ["r-1"], "question_ids": ["q-1"]}})
    cards = {NEW: _card(0.85), OLD: _card(0.8), OTHER_VERSION: _card(0.7)}
    monkeypatch.setattr(scorecard, "level_strengths",
                        lambda settings, run_ids: {r: cards[r] for r in run_ids if r in cards})
    benchmark = _listed(rig)["finance_checks"]
    assert benchmark["latest_version"] == 2
    # (dev's recheck): an authored benchmark's latest run is its newest over every version, the retest aside.
    run = benchmark["latest_run"]
    assert (run["run_id"], run["status"]) == (OTHER_VERSION, "succeeded")
    assert run["headline"] == {"value": 0.7, "evaluable": 20, "total": 23}
    assert run["certified"] == {"value": 0.7, "evaluable": 4, "total": 4}
    assert benchmark["earlier_run"] is None  # its latest version ran


def test_l3_56_a_latest_version_never_run_carries_an_earlier_versions_newest_run(rig, monkeypatch):  # noqa: F811
    # Walk 3 L3-56 (api 1.148 Benchmark.earlier_run): "No run yet" was wrong where only the latest version hadn't run.
    _two_versions(rig)
    v1 = _name("finance_checks", 1)
    _run(rig, OLD, v1, started_at="2026-12-02T09:00:00+00:00")
    _run(rig, NEW, v1, started_at="2026-12-03T09:00:00+00:00")
    _run(rig, RETEST, v1, started_at="2026-12-04T09:00:00+00:00",
         config={"dataset_ref": v1, "retest": {"recommendation_ids": ["r-1"], "question_ids": ["q-1"]}})
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    benchmark = _listed(rig)["finance_checks"]
    # Its latest run is its newest over every version; earlier_run still says its latest version hasn't run.
    assert benchmark["latest_run"]["run_id"] == NEW
    earlier = benchmark["earlier_run"]
    assert (earlier["version"], earlier["run_id"]) == (1, NEW)
    assert earlier["started_at"].startswith("2026-12-03T09:00:00")


def test_l3_56_a_benchmark_whose_latest_version_ran_or_that_never_ran_has_no_earlier_run(rig, monkeypatch):  # noqa: F811
    _two_versions(rig)
    _run(rig, OLD, _name("finance_checks", 1), started_at="2026-12-02T09:00:00+00:00")
    _run(rig, NEW, _name("finance_checks", 2), started_at="2026-12-03T09:00:00+00:00")
    rig.post("/benchmarks", json={"name": "empty checks"}, headers=MEMBER)
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    listed = _listed(rig)
    assert listed["finance_checks"]["latest_run"]["run_id"] == NEW
    assert listed["finance_checks"]["earlier_run"] is None
    assert listed["empty_checks"]["earlier_run"] is None


def test_l3_50_a_generated_benchmarks_run_is_its_scopes_and_a_version_never_run_reads_null(rig, monkeypatch):  # noqa: F811
    _scope(rig, benchmark_version=1)
    rig.post("/benchmarks", json={"name": "empty checks"}, headers=MEMBER)
    _run(rig, GENERATED_RUN, _name("finance_revenue", 1), status="failed", started_at="2026-12-03T09:00:00+00:00",
         scope_id="finance-revenue")
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    listed = _listed(rig)
    generated = listed["finance_revenue"]["latest_run"]
    assert (generated["run_id"], generated["status"], generated["headline"]) == (GENERATED_RUN, "failed", None)
    assert listed["empty_checks"]["latest_run"] is None


def test_l3_50_the_runs_are_read_once_for_the_whole_list(rig, monkeypatch):  # noqa: F811
    _scope(rig, benchmark_version=1)
    _two_versions(rig)
    _run(rig, NEW, _name("finance_checks", 2), started_at="2026-12-03T09:00:00+00:00")
    _run(rig, GENERATED_RUN, _name("finance_revenue", 1), started_at="2026-12-03T10:00:00+00:00",
         scope_id="finance-revenue")
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {})
    calls = []
    real = store.newest_runs_by_dataset_ref
    monkeypatch.setattr(store, "newest_runs_by_dataset_ref", lambda settings, refs: calls.append(sorted(refs)) or real(settings, refs))
    listed = _listed(rig)
    # One statement for the latest versions and the earlier ones (the earlier_run's runs), side by side.
    assert calls == [sorted([_name("finance_checks", 1), _name("finance_checks", 2), _name("finance_revenue", 1)])]
    assert listed["finance_checks"]["latest_run"]["run_id"] == NEW
    assert listed["finance_revenue"]["latest_run"]["run_id"] == GENERATED_RUN
