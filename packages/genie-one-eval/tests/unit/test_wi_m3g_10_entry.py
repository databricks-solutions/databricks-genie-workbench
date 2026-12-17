"""The generate job's entry point (lanes/store/requirements.md W-05, R-04 to R-07).

The phases are doubles of the ``Phases`` seam, with benchmark.yaml's example item as their output; the production
phases are test_wi_m3g_10_phases.py's. The store (W-04), the generate_runs table and the dataset are
the real code over the fake engine and a fake MLflow."""

import ast
import copy
import json
import logging
from dataclasses import fields
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import mlflow.genai
import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.benchmark import (
    GENERATE_PHASES,
    MODEL_FAMILIES,
    GenerateSummary,
    GoldenRoute,
    Provenance,
    Qualification,
    model_family,
)
from genie_one_eval.contracts.scope import CostEstimate, Plan, Resolution
from genie_one_eval.generate.store import store_refusal
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.generate.phrase import PHRASE_V1
from genie_one_eval.scorers.ai import GenerateCallError, GenerateCompleter, GenerateJudge, ModelCalls
from genie_one_eval.contracts.mlflow_conventions import PROMPT_SHA256_TAG, PROMPT_VERSION_TAG
from genie_one_eval.scorers.prompts.registry import FakeRegistry, PromptRegistry, Stored, fake_registry
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import GENERATE_RUNS
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlError

from .test_wi_m3g_09_store import FakeMlflow

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts" / "package"
BENCH = load_yaml(CONTRACTS / "benchmark.yaml")
SCOPE = load_yaml(CONTRACTS / "scope.yaml")
RUN_ID = "0e7c1f5a-2b3d-4c6e-8f90-a1b2c3d4e5f6"
CANARY = "CANARY-f086"
ARGS = {"generate_run_id": RUN_ID, "catalog": "main", "schema": "genie_one_eval", "scope_id": "finance-revenue",
        "scope_version": "3", "plan_version": "2", "warehouse_id": "abcdef1234567890",
        "llm_endpoint": "databricks-claude-sonnet-4-5", "round_trip_endpoint": "databricks-gpt-oss-120b",
        "experiment_folder": "/Users/someone/genie-one-eval", "holdout_seed": "20261104"}


def _argv(**over):
    return [f"{k}={v}" for k, v in {**ARGS, **over}.items() if v is not None]


def _qualified(n, state="qualified", strength="governed", item_kind="keyed", run_as=None, reasons=None):
    item = copy.deepcopy(BENCH["examples"]["BenchmarkItem"])
    q = item["qualification"]
    if state != "qualified":
        q["state"], q["reasons"] = state, reasons or ["round_trip:key_not_reproduced"]
        q["checks"] = [{**c, "outcome": "fail", "reason": "key_not_reproduced"} if c["check"] == "round_trip" else c
                       for c in q["checks"]]
    if run_as is not None:
        item["golden_route"]["run_as"] = run_as
    if strength == "trusted":  # the route kind fixes the strength (benchmark.yaml)
        item["golden_route"].update(kind="curated_sql", asset_refs=[{"kind": "table", "ref": "main.demo.revenue"}],
                                    curated={"source": "agent_benchmark", "ref": "01ef/q1"})
    expect = "answer"
    if state == "ambiguity_test":  # the gate's conversion (benchmark.yaml §4)
        item_kind, expect, strength = "ambiguous", "clarify", "draft"
    candidate = SimpleNamespace(
        item_id=f"g-{n:016x}", cell_id=f"c-{n:016x}", question=f"How did net revenue compare, case {n}?",
        restatement=item["restatement"], item_kind=item_kind, expect=expect, route=GoldenRoute.model_validate(
            item["golden_route"]), key=None, key_strength=strength, pattern_id=f"revenue.m{n}:comparison",
        provenance=Provenance.model_validate(item["provenance"]), asset_ref="main.demo.mv_revenue")
    return SimpleNamespace(candidate=candidate, qualification=Qualification.model_validate(q))


def _plan(targets=(3, 2), over_cap=False):
    cell = SCOPE["examples"]["plan_cell"]
    cells = [{**cell, "cell_id": f"c-{i:016x}", "target_count": t} for i, t in enumerate(targets)]
    plan = Plan.model_validate({"schema_version": 1, "scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2,
                                "source": "default", "brief": None, "cells": cells, "rubric_items": [],
                                "created_by": "u", "created_at": "2026-11-04T10:00:00Z"})
    asks = sum(targets) * 2  # scope 1.52: no registered persona, so the base alone is asked: questions x repeats x 1
    estimate = CostEstimate.model_validate({
        "scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2, "questions": sum(targets), "repeats": 2,
        "personas": 0, "asks": asks, "model_calls": dict.fromkeys(
            ("planning", "phrasing", "corroboration", "round_trip", "quality", "repair", "rubric"), 0),
        "estimated_cost": {"amount": None, "unit": None, "label": "Proposed"}, "over_cap": over_cap})
    return plan, estimate


def _resolution(too_large=False):
    if too_large:
        return Resolution.model_validate(SCOPE["examples"]["resolution_too_large"])
    return Resolution.model_validate({"schema_version": 1, "scope_id": "finance-revenue", "scope_version": 3,
                                      "resolved_at": "2026-11-04T10:05:00Z", "assets": [], "excluded": [], "error": None})


class FakePhases:
    """The seam's double: records each call and the row's status and phase when it runs."""

    def __init__(self, store, *, resolution=None, plan=None, routes=(), qualified=None, raises=None, on=None):
        self.store, self.calls, self.seen = store, [], []
        self.resolution = resolution or _resolution()
        self.planned = plan or _plan()
        self.routes = list(routes)
        self.qualified_out = [_qualified(1), _qualified(2, "ambiguity_test", "trusted")] if qualified is None else qualified
        self.raises, self.on = raises or {}, on or {}

    def _enter(self, phase, run):
        self.calls.append(phase)
        row = rg.read_row(self.store, RUN_ID)
        self.seen.append((phase, row["status"], row["phase"], run.params.scope_version, run.params.plan_version))
        if phase in self.on:
            self.on[phase](self.store)
        if phase in self.raises:
            raise self.raises[phase]

    def resolve(self, run):
        self._enter("resolve", run)
        return self.resolution

    def plan(self, run):
        self._enter("plan", run)
        return self.planned

    def route(self, run):
        self._enter("route", run)
        run.rejected = frozenset()  # GeneratePhases.route reads the scope's decisions here
        return self.routes

    def phrase(self, run):
        self._enter("phrase", run)
        return [q.candidate for q in self.qualified_out]

    def qualify(self, run):
        self._enter("qualify", run)
        return self.qualified_out


@pytest.fixture
def mlf(monkeypatch):
    f = FakeMlflow()
    monkeypatch.setattr(mlflow.genai, "get_dataset", f.get_dataset)
    monkeypatch.setattr(mlflow.genai, "create_dataset", f.create_dataset)
    monkeypatch.setattr(rg.experiment, "ensure_experiment", lambda folder, scope: "exp-1")
    monkeypatch.setattr(rg.experiment, "activate", lambda experiment_id: None)
    monkeypatch.setattr(rg, "trace_items", lambda **kw: 0)  # the traces' own tests: test_wi_m3g_27_traces
    return f


def _store(status="queued", **over):
    engine = FakeSqlEngine()
    store = Store(engine, "main", "genie_one_eval")
    store.ensure_tables()
    row = {"generate_run_id": RUN_ID, "scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2,
           "benchmark_version": None, "status": status, "phase": None, "triggered_by": "demo-user", "job_run_id": None,
           "summary_json": None, "started_at": datetime(2026, 11, 5, tzinfo=timezone.utc), "finished_at": None,
           "error": None, **over}
    store.merge(GENERATE_RUNS, [row])
    engine.statements.clear()
    return engine, store


W = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"))


def _main(store, phases, **over):
    return rg.main(_argv(**over), store=store, phases=phases, workspace_client=W)


def _row(store):
    return rg.read_row(store, RUN_ID)


# --- AC-04 ----------------------------------------------------------------------------------------
def test_wi_m3g_10_a_run_starts_with_the_scope_version_and_plan(mlf):
    engine, store = _store()
    phases = FakePhases(store)
    assert _main(store, phases) == 0
    assert phases.calls == list(GENERATE_PHASES[:-1])  # store is the entry point's own
    assert {(v, p) for _, _, _, v, p in phases.seen} == {(3, 2)}
    row = _row(store)
    assert (row["status"], row["phase"], row["benchmark_version"], row["error"]) == ("succeeded", "store", 1, None)
    assert (row["triggered_by"], row["started_at"]) == ("demo-user", datetime(2026, 11, 5, tzinfo=timezone.utc))
    assert row["finished_at"] is not None


def test_wi_m3g_10_status_and_phase_move_like_a_runs(mlf):
    _, store = _store()
    phases = FakePhases(store)
    _main(store, phases)
    assert [(ph, st, at) for ph, st, at, _, _ in phases.seen] == [(p, "running", p) for p in GENERATE_PHASES[:-1]]
    assert (_row(store)["status"], _row(store)["phase"]) == ("succeeded", "store")  # GENERATE_STATUSES' end state
    # the router cancels while route runs: the run stops before phrase, and the row stays cancelled
    _, store = _store()

    def cancel(s):
        s.merge(GENERATE_RUNS, [{**rg.read_row(s, RUN_ID), "status": "cancelled"}])

    phases = FakePhases(store, on={"route": cancel})
    assert _main(store, phases) == 1
    assert phases.calls == ["resolve", "plan", "route"] and _row(store)["status"] == "cancelled"


# --- AC-05 ----------------------------------------------------------------------------------------
def _cell(i, excluded=None):
    return SimpleNamespace(cell_id=f"c-{i:016x}", excluded=excluded, excluded_detail=None)


def _summary_of(store):
    return GenerateSummary.model_validate(json.loads(_row(store)["summary_json"]))


def test_wi_m3g_10_the_summary_is_a_generate_summary_of_the_run(mlf):
    _, store = _store()
    routes = [_cell(0), _cell(1, "route_error:SqlError"), _cell(2), _cell(3), _cell(4)]
    qualified = [_qualified(0), _qualified(2, strength="trusted"), _qualified(3, "ambiguity_test"),
                 _qualified(4, "excluded")]  # one candidate per routed cell
    phases = FakePhases(store, routes=routes, qualified=qualified, plan=_plan((4, 3, 1, 1, 1)))
    assert _main(store, phases) == 0
    row = _row(store)
    summary = _summary_of(store)
    assert (summary.planned, summary.qualified) == (10, 3)
    assert summary.excluded_by_reason == {"route_error:SqlError": 3, "phrase:one_per_cell": 3,
                                          "round_trip:key_not_reproduced": 1}
    assert summary.planned == summary.qualified + sum(summary.excluded_by_reason.values())
    assert summary.strength_split == {"governed": 1, "trusted": 1, "draft": 1}  # an ambiguity test is draft
    assert (summary.holdout_seed, summary.holdout_share) == (20261104, 0.2)
    assert summary.status == row["status"] == "partial"  # a cell lost to a route error: partial, not succeeded


def test_wi_m3g_10_a_route_outcome_for_a_cell_the_plan_lacks_fails_the_route_phase(mlf):
    _, store = _store()
    _main(store, FakePhases(store, routes=[_cell(0), SimpleNamespace(cell_id="c-elsewhere", excluded=None, excluded_detail=None)],
                            plan=_plan((1,))))
    row = _row(store)
    assert (row["status"], row["error"]) == ("failed", "route: phase_error ValueError")
    assert _summary_of(store).excluded_by_reason == {}  # the outcomes were never kept


def test_wi_m3g_10_the_route_step_keeps_only_outcomes_for_the_plans_cells():
    plan, _ = _plan((1, 1))
    run = SimpleNamespace(plan=plan, routes=None)
    rg._phase_route(run, SimpleNamespace(route=lambda r: [_cell(1), _cell(0)]))
    assert [o.cell_id for o in run.routes] == [_cell(1).cell_id, _cell(0).cell_id]
    run.routes = None
    with pytest.raises(ValueError):
        rg._phase_route(run, SimpleNamespace(route=lambda r: [_cell(0), _cell(2)]))
    assert run.routes is None


def test_wi_m3g_10_a_rejected_pattern_alone_leaves_the_run_succeeded(mlf):
    for excluded, want in ((["route_error:PatternRejected"], "succeeded"),
                           (["route_error:PatternRejected", "not_built"], "partial")):
        _, store = _store()
        routes = [_cell(0)] + [_cell(n, e) for n, e in enumerate(excluded, start=1)]
        _main(store, FakePhases(store, routes=routes, qualified=[_qualified(0)], plan=_plan((1,) * len(routes))))
        assert _row(store)["status"] == want, excluded


def test_wi_m3g_10_the_summary_counts_each_planned_item_once(mlf):
    """AC-WI-M3G-10.4 (benchmark.yaml 1.5): planned = qualified + the reasons' counts + any over_target."""
    _, store = _store()
    routes = [_cell(0), _cell(1, "route_error:SqlError"), _cell(2)]
    qualified = [_qualified(0), _qualified(2, "excluded", reasons=["round_trip:key_not_reproduced",
                                                                    "degenerate_key:null_group_only"])]
    _main(store, FakePhases(store, routes=routes, qualified=qualified, plan=_plan((3, 2, 4))))
    summary = _summary_of(store)
    assert summary.excluded_by_reason == {
        "route_error:SqlError": 2,  # the excluded cell's whole target
        "phrase:one_per_cell": 2 + 3,  # each routed cell's targets beyond its one question
        "round_trip:key_not_reproduced": 1}  # the excluded item once, under its first reason
    assert summary.planned == 9 == summary.qualified + sum(summary.excluded_by_reason.values())
    assert summary.status == "partial"  # the route error, not the shortfall


def test_wi_m3g_10_the_one_per_cell_shortfall_alone_leaves_the_run_succeeded(mlf):
    _, store = _store()
    _main(store, FakePhases(store, routes=[_cell(0)], qualified=[_qualified(0)], plan=_plan((3,))))
    summary = _summary_of(store)
    assert (summary.status, summary.qualified, summary.excluded_by_reason) == (
        "succeeded", 1, {"phrase:one_per_cell": 2})


def test_wi_m3g_10_an_undecidable_second_reason_still_makes_the_run_partial(mlf):
    _, store = _store()
    qualified = [_qualified(0), _qualified(1, "excluded", reasons=["round_trip:key_not_reproduced",
                                                                    "degenerate_key:undecidable"])]
    _main(store, FakePhases(store, routes=[_cell(0), _cell(1)], qualified=qualified, plan=_plan((1, 1))))
    summary = _summary_of(store)
    assert summary.excluded_by_reason == {"round_trip:key_not_reproduced": 1}
    assert summary.status == "partial"


def test_wi_m3g_10_summary_status_equals_the_rows_status(mlf):
    for phases_kw, want in (({}, "succeeded"), ({"raises": {"route": SqlError("x")}}, "failed")):
        _, store = _store()
        _main(store, FakePhases(store, **phases_kw))
        row = _row(store)
        assert row["status"] == want == GenerateSummary.model_validate(json.loads(row["summary_json"])).status


def test_wi_m3g_10_every_item_reaches_the_store_and_only_runnable_ones_the_dataset(mlf):
    engine, store = _store()
    qualified = [_qualified(1), _qualified(2, "ambiguity_test", "trusted"), _qualified(3, "excluded")]
    _main(store, FakePhases(store, qualified=qualified))
    rows = {r["item_id"]: r for r in engine.table("benchmark_items").rows}
    assert sorted(rows) == [f"g-{n:016x}" for n in (1, 2, 3)]  # the excluded item too, with its reasons
    assert json.loads(rows[f"g-{3:016x}"]["qualification_json"])["reasons"] == ["round_trip:key_not_reproduced"]
    (dataset,) = mlf.datasets.values()
    assert sorted(r["inputs"]["question_id"] for r in dataset.rows) == [f"g-{n:016x}" for n in (1, 2)]


# --- R-04: parameters -----------------------------------------------------------------------------
@pytest.mark.parametrize("over, message", [
    ({"extra_key": "1"}, "extra_key: unknown key"),
    ({"scope_id": None}, "scope_id: required"),
    ({"schema": None}, "schema: required"),  # its default is advisory: never applied before the check
    ({"scope_version": "0"}, "scope_version: off its pattern"),
    ({"plan_version": "2\n"}, "plan_version: off its pattern"),
    ({"scope_id": f"{CANARY}/x"}, "scope_id: off its pattern"),
    ({"holdout_share": "1.0"}, "holdout_share: off its pattern"),
    ({"holdout_seed": "-1"}, "holdout_seed: off its pattern"),
    ({"experiment_folder": "/Shared/x"}, "experiment_folder: off its pattern"),
])
def test_wi_m3g_10_parameters_outside_the_contract_stop_before_any_read(mlf, capfd, over, message):
    engine, store = _store()
    phases = FakePhases(store)
    assert _main(store, phases, **over) == 1
    assert engine.statements == [] and phases.calls == [] and mlf.calls == []
    err = capfd.readouterr().err
    assert message in err and CANARY not in err


def test_wi_m3g_10_parameters_are_the_contracts_generate_job():
    job = load_yaml(CONTRACTS / "job_params.yaml")["generate_job"]["schema"]
    assert set(rg.REQUIRED) == set(job["required"])
    assert set(rg.REQUIRED) | set(rg.OPTIONAL) == set(job["properties"])
    assert rg.DEFAULTS == {k: v["default"] for k, v in job["properties"].items() if "default" in v}
    assert {k for k, v in job["properties"].items() if "pattern" in v} == set(rg.PATTERNS)
    families = load_yaml(CONTRACTS / "benchmark.yaml")["model_families"]
    assert MODEL_FAMILIES == tuple((f["family"], tuple(f["tokens"])) for f in families)
    assert rg.model_family is model_family  # one family rule: the contract module's (F-084 R4)
    assert rg.parse_params(dict(ARGS)).scope_version == 3


class _Widgets:
    def __init__(self, values):
        self.values = values

    def getAll(self):
        if isinstance(self.values, Exception):
            raise self.values
        return self.values


@pytest.mark.parametrize("widgets, message", [
    (_Widgets({**ARGS, "extra_key": "1"}), "extra_key: unknown key"),  # an unknown widget is seen, not dropped
    (_Widgets({k: v for k, v in ARGS.items() if k != "schema"}), "schema: required"),
    (_Widgets(RuntimeError(CANARY)), "parameters: unreadable"),
    (_Widgets(None), "parameters: unreadable"),
    (SimpleNamespace(get=lambda key: ARGS[key]), "parameters: unreadable"),  # no getAll: never key by key
], ids=["unknown", "missing", "raises", "not-a-mapping", "no-getall"])
def test_wi_m3g_10_the_widget_path_checks_every_widget_as_given(mlf, capfd, monkeypatch, widgets, message):
    import sys

    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=SimpleNamespace(widgets=widgets)))
    engine, store = _store()
    phases = FakePhases(store)
    assert rg.main(None, store=store, phases=phases, workspace_client=W) == 1
    assert engine.statements == [] and phases.calls == []
    err = capfd.readouterr().err
    assert message in err and CANARY not in err


def test_wi_m3g_10_the_widget_path_runs_with_the_jobs_parameters(mlf, monkeypatch):
    import sys

    widgets = _Widgets({**ARGS, "schema": "genie_one_eval"})
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=SimpleNamespace(widgets=widgets)))
    _, store = _store()
    assert rg.main(None, store=store, phases=FakePhases(store), workspace_client=W) == 0


# --- the notebook task (job_params generate_job: "one notebook task, jobs/run_generate.py") -------------
NOTEBOOK = Path(rg.__file__).with_name("run_generate.py")


def test_wi_m3g_10_the_task_is_a_notebook_that_runs_the_entry_point_only():
    source = NOTEBOOK.read_text()
    assert source.startswith("# Databricks notebook source\n")
    assert [ast.unparse(node) for node in ast.parse(source).body] == [
        "from genie_one_eval.jobs.generate_entry import run_notebook", "run_notebook()"]


def test_wi_m3g_10_run_notebook_fails_the_task_only_when_the_run_didnt_finish(mlf, monkeypatch):
    import sys

    _, store = _store()
    widgets = _Widgets({**ARGS, "schema": "genie_one_eval"})
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=SimpleNamespace(widgets=widgets)))
    assert rg.run_notebook(store=store, phases=FakePhases(store), workspace_client=W) is None
    assert _row(store)["status"] == "succeeded"
    _, store = _store()
    with pytest.raises(RuntimeError, match="^generate: the run didn't finish; its generate_runs row holds the status$"):
        rg.run_notebook(store=store, phases=FakePhases(store, raises={"route": SqlError(CANARY)}), workspace_client=W)
    assert _row(store)["status"] == "failed"


def test_wi_m3g_10_the_notebook_run_off_contract_fails_the_task_before_any_client(monkeypatch, capfd):
    import runpy
    import sys

    widgets = _Widgets({**ARGS, "extra_key": CANARY})
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=SimpleNamespace(widgets=widgets)))
    monkeypatch.setitem(sys.modules, "databricks.sdk", None)  # building a client would raise ImportError instead
    with pytest.raises(RuntimeError, match="^generate: the run didn't finish"):
        runpy.run_path(str(NOTEBOOK))
    err = capfd.readouterr().err
    assert "extra_key: unknown key" in err and CANARY not in err


# --- R-05: generate_runs ----------------------------------------------------------------------------
def test_wi_m3g_10_a_generate_runs_failure_stops_the_run(mlf):
    class Failing(FakeSqlEngine):
        def __init__(self, fail):
            super().__init__()
            self.fail = fail

        def execute(self, sql, params=()):
            if self.fail in sql and "generate_runs" in sql:
                raise SqlError("PERMISSION_DENIED " + CANARY)
            return super().execute(sql, params)

    for fail in ("SELECT", "UPDATE"):
        engine = Failing("NOTHING")
        store = Store(engine, "main", "genie_one_eval")
        store.ensure_tables()
        _, seeded = _store()
        engine.tables["`main`.`genie_one_eval`.`generate_runs`"] = seeded.executor.table("generate_runs")
        engine.fail = fail
        phases = FakePhases(Store(FakeSqlEngine(), "main", "genie_one_eval"))
        assert rg.main(_argv(), store=store, phases=phases, workspace_client=W) == 1
        assert phases.calls == []  # nothing runs when the run can't record itself


@pytest.mark.parametrize("case", ["missing", "other_scope", "other_plan", "finished"])
def test_wi_m3g_10_a_row_that_isnt_this_runs_is_refused(mlf, case):
    if case == "missing":
        engine = FakeSqlEngine()
        store = Store(engine, "main", "genie_one_eval")
        store.ensure_tables()
        engine.statements.clear()
    else:
        over = {"other_scope": {"scope_id": "other-scope"}, "other_plan": {"plan_version": 9},
                "finished": {"status": "succeeded"}}[case]
        engine, store = _store(**over)
    before = [dict(r) for r in engine.table("generate_runs").rows]
    phases = FakePhases(store)
    assert _main(store, phases) == 1
    assert phases.calls == [] and [dict(r) for r in engine.table("generate_runs").rows] == before  # never created or touched
    assert not [s for s, _ in engine.statements if s.startswith(("MERGE", "UPDATE"))]


# --- R-06: each phase's failure ----------------------------------------------------------------------
@pytest.mark.parametrize("kw, error, ran", [
    ({"raises": {"route": SqlError(f"{CANARY} lacks SELECT")}}, "route: phase_error SqlError", ["resolve", "plan", "route"]),
    ({"raises": {"resolve": KeyError(CANARY)}}, "resolve: phase_error KeyError", ["resolve"]),
    ({"raises": {"phrase": ZeroDivisionError(CANARY)}}, "phrase: phase_error other", ["resolve", "plan", "route", "phrase"]),
    ({"resolution": _resolution(too_large=True)}, "resolve: scope_too_large", ["resolve"]),
    ({"plan": _plan(())}, "plan: no_cells", ["resolve", "plan"]),
    ({"qualified": []}, "store: none_qualified", list(GENERATE_PHASES[:-1])),
])
def test_wi_m3g_10_a_phase_failure_ends_failed_with_the_phase_and_class_only(mlf, kw, error, ran):
    engine, store = _store()
    phases = FakePhases(store, **kw)
    assert _main(store, phases) == 1
    row = _row(store)
    assert (row["status"], row["error"]) == ("failed", error) and phases.calls == ran
    assert CANARY not in json.dumps({k: str(v) for k, v in row.items()})
    assert engine.table("benchmark_items").rows == [] and mlf.datasets == {}


class _EditedRegistry:
    """A registry whose every pin's version was registered with other text."""

    def versions(self, name):
        return [Stored(n, "edited by hand", {PROMPT_VERSION_TAG: str(n), PROMPT_SHA256_TAG: "0" * 64}) for n in (1, 2, 3)]

    def add(self, name, template, tags):
        raise AssertionError("never registered beside an edited version")

    def load(self, name, version):
        raise AssertionError("never loaded")


def test_wi_m3g_10_a_prompt_mismatch_fails_resolve_before_any_phase(mlf, monkeypatch):
    from genie_one_eval.scorers.prompts import registry

    monkeypatch.setattr(registry, "MlflowRegistry", _EditedRegistry)
    engine, store = _store()
    phases = FakePhases(store)
    assert _main(store, phases) == 1
    row = _row(store)
    assert (row["status"], row["error"], phases.calls) == ("failed", "resolve: prompt_mismatch", [])
    assert engine.table("benchmark_items").rows == [] and mlf.datasets == {}


def test_wi_m3g_10_a_registry_that_is_off_never_fails_resolve_and_records_each_pin(mlf, monkeypatch):
    # PR-1 (mlflow_conventions prompts.registry): off sends the pins' own text; the run goes on past resolve, and
    # generate_runs.config_json.prompts names each pin with the status off.
    from genie_one_eval.scorers.prompts import registry

    monkeypatch.setattr(registry, "MlflowRegistry", lambda: FakeRegistry(fail=True))
    _, store = _store()
    phases = FakePhases(store)
    _main(store, phases)
    row = _row(store)
    assert phases.calls[:2] == ["resolve", "plan"] and not str(row["error"] or "").startswith("resolve")
    prompts = json.loads(row["config_json"])["prompts"]
    assert prompts and {p["registry"] for p in prompts.values()} == {"off"}
    assert all(p["reason"] == "prompt_registry_unavailable" for p in prompts.values())


def test_wi_m3g_10_over_the_cost_cap_is_refused_before_any_model_call(mlf):
    _, store = _store()
    phases = FakePhases(store, plan=_plan(over_cap=True))
    assert _main(store, phases) == 1
    assert (_row(store)["status"], _row(store)["error"]) == ("failed", "plan: over_cost_cap")
    assert phases.calls == ["resolve", "plan"]


@pytest.mark.parametrize("over", [{"round_trip_endpoint": ""}, {"round_trip_endpoint": "databricks-claude-opus-4-1"},
                                  {"round_trip_endpoint": "my-house-model"}, {"llm_endpoint": "my-house-model"}],
                         ids=["empty", "same-family", "unknown-family", "phraser-unknown"])
def test_wi_m3g_10_a_missing_or_same_family_round_trip_model_fails_qualify(mlf, over):
    _, store = _store()
    phases = FakePhases(store)
    assert _main(store, phases, **over) == 1
    assert (_row(store)["status"], _row(store)["error"]) == ("failed", "qualify: round_trip_model_missing")
    assert "qualify" not in phases.calls  # never skipped, never sent


def test_wi_m3g_10_no_llm_endpoint_fails_phrase(mlf):
    _, store = _store()
    phases = FakePhases(store)
    assert _main(store, phases, llm_endpoint="") == 1
    assert _row(store)["error"] == "phrase: no_llm_endpoint" and "phrase" not in phases.calls


def test_wi_m3g_10_main_runs_the_production_phases_by_default(mlf):
    _, store = _store()  # no scopes row: the production resolve reads one and never resolves
    assert rg.main(_argv(), store=store, workspace_client=W) == 1
    assert (_row(store)["status"], _row(store)["error"]) == ("failed", "resolve: phase_error KeyError")
    assert "UnavailablePhases" not in dir(rg)


# --- review r1: the store step's outcomes, the codes, the row writes, the guard --------------------------
def test_wi_m3g_10_a_version_no_run_could_read_is_stored_and_the_run_fails(mlf):
    engine, store = _store()
    assert _main(store, FakePhases(store, qualified=[_qualified(1, "excluded"), _qualified(2, "excluded")])) == 1
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("failed", "store: none_qualified", 1)
    assert sorted(r["item_id"] for r in engine.table("benchmark_items").rows) == [f"g-{n:016x}" for n in (1, 2)]
    assert mlf.datasets == {}


def test_wi_m3g_10_qualified_items_beyond_the_target_are_stored_over_target(mlf):
    engine, store = _store()
    assert _main(store, FakePhases(store, qualified=[_qualified(n) for n in (1, 2, 3)], plan=_plan((2,)))) == 0
    reasons = {r["item_id"]: r["retired_reason"] for r in engine.table("benchmark_items").rows}
    assert reasons == {f"g-{1:016x}": None, f"g-{2:016x}": None, f"g-{3:016x}": "over_target"}
    (dataset,) = mlf.datasets.values()
    assert sorted(r["inputs"]["question_id"] for r in dataset.rows) == [f"g-{n:016x}" for n in (1, 2)]
    # batch 1 review P2-2 (benchmark 1.3): qualified and strength_split count the dataset's; retired_count the surplus
    summary = json.loads(_row(store)["summary_json"])
    assert (summary["qualified"], sum(summary["strength_split"].values()), summary["retired_count"]) == (2, 2, 1)


def test_wi_m3g_10_a_row_another_instance_finished_stops_the_run_at_the_next_phase(mlf, monkeypatch):
    """Batch 1 review P3-2: any status but running read back stops the run, not only cancelled."""
    engine, store = _store()
    real = rg._PHASE_STEPS["plan"]

    def finished_elsewhere(run, phases):
        real(run, phases)
        store.merge(GENERATE_RUNS, [{**rg.read_row(store, RUN_ID), "status": "succeeded"}])  # a duplicate instance

    monkeypatch.setitem(rg._PHASE_STEPS, "plan", finished_elsewhere)
    assert _main(store, FakePhases(store)) == 1
    assert _row(store)["status"] == "succeeded" and engine.table("benchmark_items").rows == [] and mlf.datasets == {}


def test_wi_m3g_10_a_persona_item_reaches_the_store_with_its_persona(mlf):
    engine, store = _store()
    persona = _qualified(1, item_kind="persona", run_as="persona:finance-analyst")
    assert _main(store, FakePhases(store, qualified=[persona])) == 0, _row(store)["error"]
    (row,) = engine.table("benchmark_items").rows
    assert row["item_kind"] == "persona" and json.loads(row["golden_route_json"])["run_as"] == "persona:finance-analyst"


@pytest.mark.parametrize("over, fail, error, version, rows", [
    ({"experiment_folder": ""}, None, "resolve: no_experiment_folder", None, 0),  # benchmark 1.11: before any MLflow call
    ({}, "create_dataset", "store: phase_error StoreError dataset_write_failed", 1, 2),  # its rows written, the dataset not
], ids=["nothing-written", "rows-written"])
def test_wi_m3g_10_a_failed_run_publishes_only_a_version_it_wrote_rows_for(mlf, over, fail, error, version, rows):
    engine, store = _store()
    if fail:
        mlf.fail.add(fail)
    assert _main(store, FakePhases(store), **over) == 1
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("failed", error, version)
    assert len(engine.table("benchmark_items").rows) == rows


def test_wi_m3g_10_a_store_step_that_wrote_nothing_publishes_no_version(mlf, monkeypatch):
    """benchmark 1.3 §7: the version assigned while the store step runs is never published on its own."""
    def refuse(s, **kw):
        raise store_refusal("benchmark_items: refused", "version_holds_other_rows")

    monkeypatch.setattr(rg, "store_version", refuse)
    engine, store = _store()
    assert _main(store, FakePhases(store)) == 1
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == (
        "failed", "store: phase_error StoreError version_holds_other_rows", None)
    assert engine.table("benchmark_items").rows == []


def test_wi_m3g_10_a_failed_version_lookup_ends_the_run_failed(mlf, monkeypatch):
    def unreadable(store, scope_id):
        raise store_refusal("benchmark_items: read failed", "items_unreadable")

    monkeypatch.setattr(rg.generate_store, "latest_version", unreadable)
    _, store = _store()
    assert _main(store, FakePhases(store)) == 1
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("failed", "store: phase_error StoreError items_unreadable", None)


def test_wi_m3g_10_a_cancel_during_the_store_step_is_never_overwritten(mlf, monkeypatch):
    engine, store = _store()
    real = rg.store_version

    def cancelling(s, **kw):
        out = real(s, **kw)
        s.merge(GENERATE_RUNS, [{**rg.read_row(s, RUN_ID), "status": "cancelled"}])  # the router, mid-store
        return out

    monkeypatch.setattr(rg, "store_version", cancelling)
    assert _main(store, FakePhases(store)) == 1
    row = _row(store)
    assert (row["status"], row["summary_json"], row["finished_at"]) == ("cancelled", None, None)
    updates = [s for s, _ in engine.statements if s.startswith("UPDATE")]
    assert updates and all(s.endswith("AND `status` IN ('queued', 'running')") for s in updates)


def test_wi_m3g_10_every_code_the_entry_point_raises_is_contracted():
    from genie_one_eval.contracts.benchmark import GENERATE_ERRORS
    from genie_one_eval.contracts.scope import RESOLUTION_ERRORS

    any_phase = {code for phase, code in GENERATE_ERRORS if phase == "*"}
    sites = [n for n in ast.walk(ast.parse(Path(rg.__file__).read_text()))
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "GenerateFailed"]
    for site in sites:
        phase, code = site.args
        if not isinstance(code, ast.Constant):  # a code read from a contract: the resolution's, or the registry's
            got = (ast.literal_eval(phase), ast.unparse(code))
            assert got in {("resolve", "run.resolution.error.code"), ("resolve", "exc.code")}, got
            # The registry being off is never a generate error; a mismatch still is
            assert {("resolve", c) for c in (*RESOLUTION_ERRORS, "prompt_mismatch")} <= set(GENERATE_ERRORS)
        elif isinstance(phase, ast.Constant):
            assert (phase.value, code.value) in GENERATE_ERRORS or code.value in any_phase, ast.unparse(site)
        else:
            assert code.value in any_phase, ast.unparse(site)
    assert len(sites) >= 8
    assert rg.error_class(ZeroDivisionError()) == rg.OTHER_ERROR == "other"


def test_wi_m3g_10_a_helper_error_leaving_a_phase_is_a_value_error_never_its_code():
    """The architect's answer (2026-11-05 request, generate helper error codes): the generate helpers' codes stay
    internal. One that leaves a phase is written as benchmark 1.3 §8's phase_error with its contracted class."""
    from genie_one_eval.generate.curated_sql import CuratedSqlError
    from genie_one_eval.generate.measure_sql import MeasureSqlError
    from genie_one_eval.generate.phrase import PhraseError
    from genie_one_eval.generate.semantics import SemanticsError

    for exc in (SemanticsError("missing_type"), MeasureSqlError("bad_name"), CuratedSqlError("key_partial"),
                PhraseError("bad_route")):
        assert rg.error_class(exc) == "ValueError", type(exc).__name__


ROGUE = ("MERGE INTO `main`.`other`.`t` AS t USING (SELECT * FROM VALUES (:a) AS v(`a`)) AS s ON t.`a` = s.`a` "
         "WHEN NOT MATCHED THEN INSERT *")


class RoguePhases(FakePhases):
    def route(self, run):
        self._enter("route", run)
        run.store.executor.execute(ROGUE)
        return self.routes


def test_wi_m3g_10_the_job_runs_every_statement_through_the_schema_guard(mlf, monkeypatch):
    from genie_one_eval.store import sql

    for phases_type, want in ((FakePhases, 0), (RoguePhases, 1)):
        engine, store = _store()
        monkeypatch.setattr(sql, "StatementExecutionExecutor", lambda w, warehouse_id, engine=engine: engine)
        assert rg.main(_argv(), phases=phases_type(store), workspace_client=W) == want
        assert ROGUE not in [s for s, _ in engine.statements]  # refused before the warehouse
    assert _row(store)["error"] == "route: phase_error SqlError"


# --- R-07: the completer --------------------------------------------------------------------------------
def _reply(content, finish="stop"):
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=None),
                                                    finish_reason=finish)])


class _Client:
    def __init__(self, answer, retries_off=True):
        self.answer, self.sent, self.retries_off = answer, [], retries_off
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 2

    def with_options(self, **options):
        if self.retries_off:
            self.max_retries = options.get("max_retries", self.max_retries)
        return self

    def _create(self, **kwargs):
        self.sent.append(kwargs)
        r = self.answer(len(self.sent))
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture
def client(monkeypatch):
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    holder = {}

    def get(w):
        if holder.get("c") is None:
            raise RuntimeError(f"no token {CANARY}")
        return holder["c"]

    monkeypatch.setattr(llm_client, "get_openai_client", get)

    def install(answer=None, **kw):
        holder["c"] = None if answer is None else _Client(answer, **kw)
        return holder["c"]

    return install


PROMPT = PHRASE_V1


def test_wi_m3g_10_the_completer_counts_every_attempt_with_the_sdks_retries_off(client):
    calls = ModelCalls()
    c = client(lambda n: TimeoutError("slow") if n == 1 else _reply("How did revenue change?"))
    complete = GenerateCompleter(W, "databricks-claude-sonnet-4-5", fake_registry(), kind="generate_phrase", calls=calls,
                                 run_id=RUN_ID)
    assert complete.model == "databricks-claude-sonnet-4-5"
    assert complete(PROMPT, {"measure": "net_revenue"}) == "How did revenue change?"
    assert c.sent[0]["messages"][0] == {"role": "system", "content": PHRASE_V1.text}  # the registry's text
    assert calls.take() == {"generate_phrase": 2} == {"generate_phrase": len(c.sent)} and c.max_retries == 0
    c = client(lambda n: _reply("") if n == 1 else _reply("ok"))  # an empty reply is a failed attempt, retried
    assert complete(PROMPT, {}) == "ok" and calls.take() == {"generate_phrase": 2}
    assert json.loads(c.sent[0]["messages"][1]["content"]) == {}  # the fields, and nothing else, as the user message


@pytest.mark.parametrize("setup, code, sent", [
    (dict(), "client_unavailable", 0),
    (dict(answer=lambda n: _reply("x"), retries_off=False), "sdk_retries_on", 0),
    (dict(answer=lambda n: RuntimeError(f"503 {CANARY}")), "exhausted", 2),
    (dict(answer=lambda n: _reply("cut", finish="length")), "exhausted", 2),
])
def test_wi_m3g_10_completer_errors_carry_a_code_only(client, setup, code, sent):
    calls = ModelCalls()
    c = client(**setup)
    complete = GenerateCompleter(W, "databricks-gpt-oss-120b", fake_registry(), kind="generate_round_trip",
                                 calls=calls, run_id=RUN_ID)
    with pytest.raises(GenerateCallError) as err:
        complete(PROMPT, {"question": "q"})
    assert err.value.args == (code,) and CANARY not in repr(err.value)
    assert calls.take().get("generate_round_trip", 0) == sent == (len(c.sent) if c else 0)
    for bad in (dict(endpoint=""), dict(endpoint="x", kind="other")):
        with pytest.raises(ValueError):
            GenerateCompleter(W, bad["endpoint"], fake_registry(), kind=bad.get("kind", "generate_phrase"), calls=calls,
                              run_id=RUN_ID)


def test_wi_m3g_10_a_registry_that_is_off_sends_the_pins_own_text(client):
    # Off is the pin's text, sent; the call's span records the pin's SHA-256 and the status off
    calls = ModelCalls()
    c = client(lambda n: _reply("sent"))
    complete = GenerateCompleter(W, "databricks-claude-sonnet-4-5", fake_registry(fail=True), kind="generate_phrase",
                                 calls=calls, run_id=RUN_ID)
    complete(PROMPT, {"measure": "net_revenue"})
    assert c.sent and c.sent[0]["messages"][0] == {"role": "system", "content": PROMPT.text}


def test_wi_m3g_10_a_prompt_mismatch_is_still_the_completers_code_before_anything_is_sent(client):
    calls = ModelCalls()
    c = client(lambda n: _reply("never sent"))
    complete = GenerateCompleter(W, "databricks-claude-sonnet-4-5", PromptRegistry("cat", "sch", backend=_EditedRegistry()),
                                 kind="generate_phrase", calls=calls, run_id=RUN_ID)
    with pytest.raises(GenerateCallError) as err:
        complete(PROMPT, {"measure": "net_revenue"})
    assert err.value.args == ("prompt_mismatch",) and c.sent == [] and calls.take() == {}


def test_wi_m3g_10_completer_slots_follow_the_families():
    calls = ModelCalls()
    prompts = fake_registry()
    c = rg.build_completers(W, rg.parse_params(dict(ARGS)), calls, prompts)
    assert c.phrase.model == c.repair.model == c.quality.model == "databricks-claude-sonnet-4-5"
    assert "plan" not in {f.name for f in fields(rg.Completers)}  # the saved plan is read: no planning call
    # Quality is its own judge on llm_endpoint, no longer the repair callable
    assert isinstance(c.quality, GenerateJudge) and c.quality is not c.repair
    assert (c.quality.judge.kind, c.quality.judge.prompts, c.quality.run_id) == (
        "generate_quality", prompts, rg.parse_params(dict(ARGS)).generate_run_id)
    assert all(m.prompts is prompts for m in (c.phrase, c.repair, c.round_trip, *c.writers))
    assert c.round_trip.model == "databricks-gpt-oss-120b"
    assert [w.model for w in c.writers] == ["databricks-claude-sonnet-4-5", "databricks-gpt-oss-120b"]
    assert {c.phrase.kind, c.round_trip.kind, c.writers[0].kind} == {"generate_phrase", "generate_round_trip",
                                                                       "generate_corroborate"}
    none = rg.build_completers(W, rg.parse_params({**ARGS, "llm_endpoint": ""}), calls, prompts)
    assert (none.phrase, none.writers, none.round_trip, none.repair, none.quality) == (None,) * 5
    assert (model_family("databricks-claude-sonnet-4-5"), model_family("databricks-gpt-oss-120b"),
            model_family("my-house-model"), model_family("databricks-meta-llama-3-3-70b")) == (
        "anthropic", "openai", None, "meta")


# --- the logging boundary ------------------------------------------------------------------------------
def test_wi_m3g_10_the_entry_point_leaks_nothing_through_any_logger(mlf, caplog, capfd):
    caplog.set_level(logging.DEBUG)
    for kw in ({"raises": {"route": SqlError(f"{CANARY} lacks SELECT")}}, {"raises": {"qualify": OSError(CANARY)}}, {}):
        _, store = _store()
        _main(store, FakePhases(store, **kw))
    _main(_store()[1], FakePhases(_store()[1]), scope_id=f"{CANARY}x")
    seen = capfd.readouterr()
    text = "\n".join([caplog.text, *(r.getMessage() for r in caplog.records), seen.out, seen.err])
    assert CANARY not in text


# --- F-128: quality is a pick-one judge ------------------------------------------------------------------------
def test_wi_m3g_10_the_quality_judge_gives_its_pick_from_the_registrys_text_and_counts_one_call():
    from genie_one_eval.generate.qualify import QUALITY, QUALITY_CHOICES
    from genie_one_eval.scorers.ai import GraderError, Judge

    built, answers = [], iter(["Judged_Ambiguous ", "maybe"])

    def build(w, model, prompt, text, *, run_id):
        built.append((model, prompt.ref, text, run_id))
        return lambda inputs: SimpleNamespace(value=next(answers), rationale="r", error=None)

    calls, prompts = ModelCalls(), fake_registry()
    judge = GenerateJudge(Judge(W, "databricks-claude-sonnet-4-5", prompts, calls=calls, kind="generate_quality",
                                build=build), run_id=RUN_ID)
    assert QUALITY.choices == QUALITY_CHOICES and judge.model == "databricks-claude-sonnet-4-5"
    assert judge(QUALITY, {"question": "q"}) == "judged_ambiguous"
    assert built == [("databricks-claude-sonnet-4-5", QUALITY.ref, QUALITY.text, RUN_ID)]
    assert calls.take() == {"generate_quality": 1}
    with pytest.raises(GraderError):  # off the choices: qualify reads it as undecidable, never a verdict
        judge(QUALITY, {"question": "q"})
