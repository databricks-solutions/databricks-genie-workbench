"""The generate job's production phases: resolve, plan, route, phrase, qualify, store.
The scope row is the real store over the fake engine; the warehouse's user-asset reads, the service principal's
``tables.get`` and the completers are fakes that record every input. The phase modules, the schema guard, the phrase
gate and qualify are the real ones."""

import copy
import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import mlflow.genai
import pytest
from databricks.sdk.service.catalog import ColumnInfo
from genie_one_eval.contracts.benchmark import (
    ITEM_ID_PATTERN,
    GenerateSummary,
    GoldenRoute,
    Key,
)
from genie_one_eval.contracts.scope import Plan, Resolution, ScopeDefinition
from genie_one_eval.generate import store as generate_store
from genie_one_eval.generate.curated_sql import CuratedSource
from genie_one_eval.generate.identity import item_id
from genie_one_eval.generate.phrase import restate
from genie_one_eval.generate.plan import REPEATS, PlanRefused, cell_id, default_plan
from genie_one_eval.generate.route import IncompleteResult
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.semantics_read import read_semantics
from genie_one_eval.generate import values as values_mod
from genie_one_eval.generate.store import StoreError
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers.ai import ModelCalls
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import (
    BENCHMARK_DECISIONS,
    BENCHMARK_ITEMS,
    GENERATE_RUNS,
    SCOPES,
    ensure_tables,
)
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.sql import SqlError, SqlResult

from .test_wi_m3g_08_gate_qualify import Model, answer, helper
from .test_wi_m3g_09_store import FakeMlflow
from .test_wi_m3g_10_entry import ARGS, BENCH, RUN_ID, SCOPE, _argv

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
YAML = (FIXTURES / "wi_m3g_03" / "mv_revenue.yaml").read_text()
TYPES = {"region": "STRING", "product_line": "STRING", "order_month": "DATE", "order_date": "DATE",
         "net_revenue": "DECIMAL(18,2)", "order_count": "BIGINT"}
COMMENTS = {"region": "Sales region", "net_revenue": "Revenue net of refunds"}
TZ = "America/New_York"
PHRASER, OTHER = ARGS["llm_endpoint"], ARGS["round_trip_endpoint"]
NOW = datetime(2026, 11, 8, 9, 30, tzinfo=UTC)
COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
ROWS = [["EMEA", "120.5"], ["APAC", "98.0"]]
VALUES = {"region": ["EMEA", "APAC"], "product_line": ["Hardware", "Services"],
          "order_month": ["2026-09-01", "2026-10-01"], "order_date": [f"2026-10-{d:02d}" for d in range(1, 32)]}
RT_SQL = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"
# A distinct-values read (LIMIT 51), or a governed lookup's: measure_sql.values_sql's shape either way.
VALUES_READ = re.compile(r"SELECT `([^`]+)` FROM `main`\.`demo`\.`(\w+)` GROUP BY `\1`(?: LIMIT 51)?")
# generate.values' per-asset read (scope 1.29): each part names its dimension as a literal.
ASSET_VALUES_READ = re.compile(r"SELECT '[^']+' AS `dimension`, `[^`]+` AS `value` FROM \(SELECT ")
ASSET_VALUES_PART = re.compile(r"SELECT '([^']+)' AS `dimension`")
# scope 1.52: the persona cell (c-dbfc9c6a069c51eb) is retired, so no default plan names a kind generate doesn't
# build. The two cells that remain here are the out_of_scope and ambiguous cells, routed with no call.
NOT_BUILT = ("c-cd84c5596e856358", "c-98979374438923f6")


# --- the fakes ------------------------------------------------------------------------------------
@pytest.fixture
def mlf(monkeypatch):
    f = FakeMlflow()
    monkeypatch.setattr(mlflow.genai, "get_dataset", f.get_dataset)
    monkeypatch.setattr(mlflow.genai, "create_dataset", f.create_dataset)
    monkeypatch.setattr(rg.experiment, "ensure_experiment", lambda folder, scope: "exp-1")
    monkeypatch.setattr(rg.experiment, "activate", lambda experiment_id: None)
    monkeypatch.setattr(rg, "trace_items", lambda **kw: 0)  # the traces' own tests: test_wi_m3g_27_traces
    return f


class Warehouse(FakeSqlEngine):
    """The store's engine and the warehouse: a MEASURE() read answers ``rows``; a distinct-values read answers
    ``values[dimension]`` (an exception is raised); anything else is the fake engine's."""

    def __init__(self, rows=ROWS, values=None):
        super().__init__()
        self.rows, self.values = rows, VALUES if values is None else values
        self.reads: list[str] = []

    def execute(self, sql, params=()):
        if ASSET_VALUES_READ.match(sql):  # scope 1.29: one asset's (dimension, value) rows, a part per dimension
            self.reads.append(sql)
            rows = []
            for dimension in ASSET_VALUES_PART.findall(sql):
                got = self.values.get(dimension, SqlError("unknown column"))
                if isinstance(got, BaseException):
                    raise got
                rows.extend([dimension, v] for v in got)
            return SqlResult([{"name": "dimension", "type_text": "STRING"}, {"name": "value", "type_text": "STRING"}],
                             rows)
        if m := VALUES_READ.fullmatch(sql):
            self.reads.append(sql)
            got = self.values.get(m.group(1), SqlError("unknown column"))
            if isinstance(got, BaseException):
                raise got
            return SqlResult([{"name": m.group(1), "type_text": "STRING"}], [[v] for v in got])
        if "MEASURE(" in sql:
            self.reads.append(sql)
            return SqlResult(copy.deepcopy(COLUMNS), copy.deepcopy(self.rows))
        return super().execute(sql, params)


class Tables:
    """``WorkspaceClient.tables``: ``get`` answers by full name; a missing name, or an exception answer, raises."""

    def __init__(self, infos):
        self.infos, self.calls = infos, []

    def get(self, full_name):
        self.calls.append(full_name)
        got = self.infos.get(full_name, PermissionError("not readable"))
        if isinstance(got, BaseException):
            raise got
        return got


def column(name, type_text, comment=None):
    return ColumnInfo(name=name, type_text=type_text, comment=comment)


def mv_info(comment="Revenue by region and product line."):
    return SimpleNamespace(view_definition=YAML, comment=comment,
                           columns=[column(n, t, COMMENTS.get(n)) for n, t in TYPES.items()])


def client(infos=None):
    return SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"),
                           tables=Tables({MV: mv_info()} if infos is None else infos))


def definition_doc(**over):
    return {**copy.deepcopy(SCOPE["examples"]["scope_definition"]), "scope_id": "finance-revenue", "version": 3,
            "assets": [{"kind": "metric_view", "ref": MV}], **over}


def resolution_doc(**over):
    return {"schema_version": 1, "scope_id": "finance-revenue", "scope_version": 3,
            "resolved_at": "2026-11-04T10:05:00Z", "assets": [copy.deepcopy(SCOPE["examples"]["resolved_asset"])],
            "excluded": [], "error": None, **over}


def _edited_lookup(cells: list[dict]) -> dict:
    """An edited plan may include a lookup of a data asset that the default plan would not. A lookup on a certified
    view is built as the builder intends. The view's lookup uses the dimension from the first grouped aggregation,
    with the forecast that cell carries."""
    base = next(c for c in cells if c["route_type"] == "metric_view" and c["shape"] == "aggregation" and c["group_by"])
    cell = {**copy.deepcopy(base), "shape": "lookup", "measure": None, "filters": [], "time_grain": None}
    return {**cell, "cell_id": cell_id(cell)}


def plan_doc(**over):
    sem = metric_view_semantics(MV, YAML, column_types=TYPES)
    plan = default_plan(definition_doc(), resolution_doc(), [sem], created_by="demo-user",
                        created_at="2026-11-04T10:00:00Z", plan_version=2).plan  # scope 1.50: no persona cell
    plan = {**plan, "cells": [*plan["cells"], _edited_lookup(plan["cells"])]}  # GQ-5 D4: a person's edited lookup
    return {**plan, **over}


def _planned(shape, measure, group_by=None):
    """The first planned metric-view cell of a shape on a measure (and grouping, when given): the picks decide which
    of the grid's cells a version holds, one per pattern key (scope 1.27b), so the test reads its cell from the plan."""
    return next(c["cell_id"] for c in plan_doc()["cells"] if c["shape"] == shape and c["measure"] == measure
                and (group_by is None or c["group_by"] == group_by) and c["route_type"] == "metric_view")


AGGREGATION = _planned("aggregation", "net_revenue")  # the plan's net_revenue aggregation cell
LOOKUP = _planned("lookup", None)  # the edited plan's lookup


def with_cells(plan, change):
    """The plan with ``change(cell)`` applied to each cell (a cell it returns None for is dropped)."""
    return {**plan, "cells": [c for c in (change(copy.deepcopy(cell)) for cell in plan["cells"]) if c is not None]}


def scope_row(definition=None, resolution=None, plan=None, **over):
    return {"scope_id": "finance-revenue", "version": 3,
            "definition_json": json.dumps(definition_doc() if definition is None else definition),
            "resolved_assets_json": json.dumps(resolution_doc() if resolution is None else resolution),
            "readiness_json": None, "plan_json": json.dumps(plan_doc() if plan is None else plan),
            "created_by": "demo-user", "created_at": datetime(2026, 11, 4, 10, tzinfo=UTC), **over}


def _store(row="default", *, warehouse=None, guarded=False, tables=None):
    engine = warehouse or Warehouse()
    executor = SchemaGuard(engine, "main", "genie_one_eval") if guarded else engine
    store = Store(executor, "main", "genie_one_eval")
    if tables is None:
        store.ensure_tables()
    else:
        ensure_tables(executor, "main", "genie_one_eval", tables)
    store.merge(GENERATE_RUNS, [{
        "generate_run_id": RUN_ID, "scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2,
        "benchmark_version": None, "status": "queued", "phase": None, "triggered_by": "demo-user",
        "job_run_id": None, "summary_json": None, "started_at": datetime(2026, 11, 5, tzinfo=UTC),
        "finished_at": None, "error": None}])
    if row is not None:
        store.merge(SCOPES, [scope_row() if row == "default" else row])
    engine.statements.clear()
    return engine, store


def reject(store, *patterns):
    store.merge(BENCHMARK_DECISIONS, [{"scope_id": "finance-revenue", "pattern_id": p, "decision": "reject",
                                       "reason": None, "decided_by": "demo-reviewer", "decided_at": NOW}
                                      for p in patterns])


def questions(n=20):
    return [answer(question=f"What was the business total for case {i} by area?") for i in range(1, n + 1)]


def completers(phrase=None, writers=None):
    repair = helper()
    follow_ups = [answer(question="And by region?"), answer(question="Split that by product line too.")]
    return rg.Completers(phrase=phrase or Model(PHRASER, phrase_question=questions(), phrase_follow_up=follow_ups),
                         writers=writers,
                         round_trip=Model(OTHER, round_trip_sql=answer(sql=RT_SQL)), repair=repair, quality=repair)


def _run(store, c=None, **params):
    return rg.Run(params=rg.parse_params({**ARGS, **params}), store=store, completers=c or completers(),
                  calls=ModelCalls())


def phases(w=None):
    return rg.GeneratePhases(client() if w is None else w, now=lambda: NOW)


def through(ph, run, last):
    """The phases in the entry point's order, up to and including ``last``."""
    run.resolution = ph.resolve(run)
    if last == "resolve":
        return run
    run.plan, run.estimate = ph.plan(run)
    if last == "plan":
        return run
    run.routes = ph.route(run)
    if last == "route":
        return run
    run.candidates = ph.phrase(run)
    if last == "phrase":
        return run
    run.qualified = ph.qualify(run)
    return run


def by_cell(outcomes):
    return {o.cell_id: o for o in outcomes}


# Resolve phase: reads the approved scope row
def test_wi_m3g_10_resolve_reads_the_scope_row_and_never_resolves():
    engine, store = _store()
    w = client()
    run = _run(store)
    resolution = phases(w).resolve(run)
    assert resolution == Resolution.model_validate(resolution_doc())
    assert run.definition == ScopeDefinition.model_validate(definition_doc())
    assert [s for s, _ in engine.statements] == [
        "SELECT * FROM `main`.`genie_one_eval`.`scopes` WHERE `scope_id` = :scope_id AND `version` = :version"]
    assert w.tables.calls == []  # no asset is read to resolve


def test_wi_m3g_10_a_missing_scope_row_fails_resolve_closed(mlf):
    _, store = _store(row=None)
    assert rg.main(_argv(), store=store, phases=phases(), workspace_client=client()) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "resolve: phase_error KeyError"
    with pytest.raises(rg.ScopeRowMissing):
        phases().resolve(_run(store))


def test_wi_m3g_10_another_versions_row_is_not_read():
    _, store = _store()
    with pytest.raises(rg.ScopeRowMissing):
        phases().resolve(_run(store, scope_version="4"))


@pytest.mark.parametrize("row", [
    scope_row(definition_json=""),
    scope_row(definition_json="{not json"),
    scope_row(definition=definition_doc(user_timezone=7)),  # off its contract
    scope_row(definition=definition_doc(version=2)),
    scope_row(definition=definition_doc(scope_id="other-scope")),
    scope_row(resolved_assets_json=None),  # never resolved
    scope_row(resolution=resolution_doc(scope_version=2)),
    scope_row(resolution={**resolution_doc(), "assets": [{"ref": MV}]}),
], ids=["empty-definition", "unparseable", "off-contract", "definition-version", "definition-scope", "unresolved",
        "resolution-version", "resolution-off-contract"])
def test_wi_m3g_10_a_scope_row_off_its_contract_fails_resolve_closed(mlf, row):
    _, store = _store(row=row)
    with pytest.raises(rg.ScopeRowInvalid):
        phases().resolve(_run(store))
    assert rg.main(_argv(), store=store, phases=phases(), workspace_client=client()) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "resolve: phase_error ValueError"


@pytest.mark.parametrize("rows", [[scope_row(), scope_row()], [scope_row(definition_json=None)],
                                  [scope_row(scope_id="other-scope")], [scope_row(version=2)]],
                         ids=["two-rows", "null-definition", "row-scope", "row-version"])
def test_wi_m3g_10_a_select_the_table_cant_hold_still_fails_resolve_closed(rows):
    store = SimpleNamespace(select=lambda table, **where: rows)
    with pytest.raises(rg.ScopeRowInvalid):
        phases().resolve(_run(store))


def test_wi_m3g_10_a_stored_too_large_resolution_still_fails_with_its_code(mlf):
    _, store = _store(row=scope_row(resolution=copy.deepcopy(SCOPE["examples"]["resolution_too_large"]) | {
        "scope_id": "finance-revenue", "scope_version": 3}))
    assert rg.main(_argv(), store=store, phases=phases(), workspace_client=client()) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "resolve: scope_too_large"


# Plan phase: reads the same row's plan and costs it
def test_wi_m3g_10_plan_is_the_rows_plan_costed_at_the_shared_repeats():
    _, store = _store()
    run = through(phases(), _run(store), "plan")
    assert run.plan == Plan.model_validate(plan_doc())
    assert REPEATS == 2 and run.estimate.repeats == REPEATS
    planned = sum(c.target_count for c in run.plan.cells)  # the grid holds fewer candidates than DEFAULT_TOTAL here
    assert (run.estimate.questions, run.estimate.asks) == (planned, planned * REPEATS)
    assert run.estimate.model_calls.phrasing == planned


@pytest.mark.parametrize("row,params,error", [
    (scope_row(plan_json=None), {}, rg.ScopeRowInvalid),  # no plan saved
    (scope_row(plan_json="[]"), {}, rg.ScopeRowInvalid),
    (scope_row(plan=plan_doc(plan_version=1)), {}, rg.ScopeRowInvalid),
    (scope_row(), {"plan_version": "3"}, rg.ScopeRowInvalid),
    (scope_row(plan=plan_doc(scope_version=2)), {}, rg.ScopeRowInvalid),
    (scope_row(plan=with_cells(plan_doc(), lambda c: {**c, "measure": "order_count"}
                               if c["cell_id"] == AGGREGATION else c)), {}, PlanRefused),  # a stale cell_id
], ids=["no-plan", "off-contract", "plan-version", "run-plan-version", "plan-scope-version", "stale-cell"])
def test_wi_m3g_10_a_plan_not_the_runs_fails_plan_closed(mlf, row, params, error):
    _, store = _store(row=row)
    run = _run(store, **params)
    run.resolution = phases().resolve(run)
    with pytest.raises(error):
        phases().plan(run)
    if not params:  # a run whose row holds another plan version is refused before any phase
        assert rg.main(_argv(), store=store, phases=phases(), workspace_client=client()) == 1
        assert rg.read_row(store, RUN_ID)["error"] == "plan: phase_error ValueError"


def test_m24j_plan_reads_the_copy_its_run_row_recorded_over_the_scope_rows_plan():
    """uc 1.59: the scopes row's plan is saved in place, so a run started from an older plan_version
    reads that plan from its own generate_runs row's copy, never the scope's draft."""
    _, store = _store(row=scope_row(plan=plan_doc(plan_version=5)))  # the scope's draft moved on to plan 5
    run = _run(store)
    run.run_row = {"plan_json": json.dumps(plan_doc())}
    through(phases(), run, "plan")
    assert run.plan == Plan.model_validate(plan_doc())
    # A row from before uc 1.59 has no copy: the scopes row's plan, which must then be the run's.
    _, store = _store()
    run = _run(store)
    run.run_row = {"plan_json": None}
    assert through(phases(), run, "plan").plan == Plan.model_validate(plan_doc())


def test_wi_m3g_10_the_entry_points_plan_checks_still_hold(mlf):
    _, store = _store(row=scope_row(definition=definition_doc(cost_cap={"asks": 10, "model_calls": None})))
    w = client()
    assert rg.main(_argv(), store=store, phases=phases(w), workspace_client=w) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "plan: over_cost_cap"
    assert w.tables.calls == [MV]  # the plan's live semantics read (review A P2-1); nothing routed
    _, store = _store(row=scope_row(plan=plan_doc(cells=[])))
    assert rg.main(_argv(), store=store, phases=phases(), workspace_client=client()) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "plan: no_cells"


# Rejected patterns are never routed
def test_wi_m3g_10_a_rejected_pattern_is_never_routed():
    engine, store = _store()
    reject(store, "revenue.net_revenue:aggregation", "revenue.net_revenue:top_n")
    engine.reads.clear()
    run = through(phases(), _run(store), "route")
    got = by_cell(run.routes)
    rejected = {c.cell_id for c in run.plan.cells if c.measure == "net_revenue" and c.route_type == "metric_view"
                and c.shape in ("aggregation", "top_n")}
    assert rejected  # every aggregation and top_n on net_revenue the plan holds (the picks decide how many)
    for cell_id in rejected:
        o = got[cell_id]
        assert (o.route, o.key, o.excluded) == (None, None, "route_error:PatternRejected")
    # For a rejected cell, every measure read belongs to a routed cell's own statement
    routed_sql = {o.route.sql for o in run.routes if o.route is not None}
    measure_reads = [r for r in engine.reads if "MEASURE(" in r]
    assert measure_reads and set(measure_reads) <= routed_sql


def test_wi_m3g_10_a_routed_cell_whose_pattern_was_rejected_is_dropped(monkeypatch):
    _, store = _store()
    reject(store, "revenue.order_count:comparison")
    monkeypatch.setattr(rg, "predicted_pattern_id", lambda cell, certification: None)  # the prediction misses it
    run = through(phases(), _run(store), "route")
    comparison = next(c.cell_id for c in run.plan.cells if c.shape == "comparison")
    o = by_cell(run.routes)[comparison]
    assert (o.route, o.key, o.excluded) == (None, None, "route_error:PatternRejected")
    assert by_cell(run.routes)[AGGREGATION].excluded is None


def test_wi_m3g_10_a_route_whose_pattern_cant_be_named_is_dropped(monkeypatch):
    _, store = _store()
    monkeypatch.setattr(rg.concepts, "pattern_id", lambda route, shape: None)
    run = through(phases(), _run(store), "route")
    measured = {c.cell_id for c in run.plan.cells if c.route_type == "metric_view" and c.shape != "time_filter"}
    got = by_cell(run.routes)
    named = sorted(measured - {LOOKUP})
    assert named and [(got[i].route is None, got[i].excluded) for i in named] == \
        [(True, "route_error:PatternUnnamed")] * len(named)


def test_wi_m3g_10_the_rejected_patterns_are_read_once_and_a_failed_read_fails_route(mlf, monkeypatch):
    _, store = _store()
    reads = []
    real = generate_store.rejected_patterns
    monkeypatch.setattr(generate_store, "rejected_patterns", lambda s, scope_id: reads.append(scope_id) or real(s, scope_id))
    through(phases(), _run(store), "route")
    assert reads == ["finance-revenue"]

    engine, store = _store()
    store.merge(BENCHMARK_DECISIONS, [{"scope_id": "finance-revenue", "pattern_id": "Not A Pattern",
                                       "decision": "reject", "reason": None, "decided_by": "r", "decided_at": NOW}])
    engine.reads.clear()
    with pytest.raises(StoreError):
        through(phases(), _run(store), "route")
    assert engine.reads == []
    w = client()
    assert rg.main(_argv(), store=store, phases=phases(w), workspace_client=w) == 1
    assert rg.read_row(store, RUN_ID)["error"] == "route: phase_error StoreError decisions_unreadable"
    # the plan phase reads the semantics once, live (review A P2-1); the failed route makes no SQL and no model call
    assert engine.reads == [] and w.tables.calls == ["main.demo.mv_revenue"]


def test_wi_m3g_10_route_creates_the_decision_ledger_and_items_tables_when_missing():
    engine, store = _store(tables=(GENERATE_RUNS, SCOPES))
    run = through(phases(), _run(store), "route")
    assert by_cell(run.routes)[AGGREGATION].excluded is None
    assert {BENCHMARK_DECISIONS.name, BENCHMARK_ITEMS.name} <= {n.split(".")[-1].strip("`") for n in engine.tables}


# Route phase: routes built kinds as app service principal in the scope's timezone
def test_wi_m3g_10_route_routes_built_kinds_as_app_sp_in_the_scopes_timezone(monkeypatch):
    _, store = _store()
    seen = []
    real = rg.route_cell
    monkeypatch.setattr(rg, "route_cell", lambda cell, **kw: seen.append((cell.cell_id, kw)) or real(cell, **kw))
    c = completers()
    run = through(phases(), _run(store, c), "route")
    assert [cell_id for cell_id, _ in seen] == [cell.cell_id for cell in run.plan.cells
                                                if cell.route_type == "metric_view"]
    for _, kw in seen:
        # no curated route is built: the estimate's corroboration line counts every table cell for it (scope 1.14)
        assert (kw["run_as"], kw["as_of"], kw["timezone"], kw["curated"], kw["certification"]) == (
            "app_sp", None, TZ, (), "certified")
        assert kw["writers"] is c.writers and set(kw["semantics"]) == {MV}
    got = by_cell(run.routes)
    o = got[AGGREGATION]
    assert (o.route.kind, o.route.run_as, o.route.as_of, o.route.timezone, o.key_strength, o.excluded) == (
        "metric_view", "app_sp", None, TZ, "certified", None)
    assert o.key.rows_sample == ROWS and o.key.executed_at == NOW
    o = got[LOOKUP]  # A lookup on a certified view is the builder's, with no writer
    assert (o.route.kind, o.route.measure, o.key_strength, o.excluded) == ("metric_view", None, "certified", None)
    lookup_dim = next(c for c in run.plan.cells if c.cell_id == LOOKUP).group_by[0]
    assert o.key.rows_sample == [[v] for v in VALUES[lookup_dim]]
    # two time dimensions: each time_filter names its own, and the version holds one per pattern key (1.27b: the
    # concept is the measure and shape, so the view's time cells on one measure share it; one is planned)
    times = [c for c in run.plan.cells if c.shape == "time_filter"]
    assert len(times) == 1 and times[0].group_by[0] in ("order_month", "order_date")
    assert all(got[c.cell_id].excluded is None for c in times)


@pytest.mark.parametrize("cert, kind, level", [("certified", "metric_view", "certified"),
                                               ("none", "metric_view", "defined"),
                                               ("unknown", "corroborated_sql", None)])
def test_wi_m3g_10_route_reads_each_cells_certification_from_the_resolution(monkeypatch, cert, kind, level):
    """Routing reads the asset's certification from the resolution, never from the plan's forecast word.
    The plan here was forecast over a certified view, and the prediction reads the certification as well."""
    asset = {**SCOPE["examples"]["resolved_asset"],
             "certification": {"status": cert, "source": None if cert in ("none", "unknown") else "certified_tag"}}
    _, store = _store(row=scope_row(resolution=resolution_doc(assets=[asset]), plan=plan_doc()))
    seen = []
    real = rg.route_cell
    monkeypatch.setattr(rg, "route_cell", lambda cell, **kw: seen.append(kw["certification"]) or real(cell, **kw))
    run = through(phases(), _run(store), "route")
    assert seen and set(seen) == {cert}
    cell = next(c for c in run.plan.cells if c.cell_id == AGGREGATION)
    assert cell.forecast_strength == "certified"
    o = by_cell(run.routes)[AGGREGATION]
    if level is None:  # a view whose certification couldn't be read is corroborated: never built, never above inferred
        assert o.route is None or (o.route.kind, o.key_strength) in ((kind, "inferred"), (kind, "draft"))
    else:
        assert (o.route.kind, o.key_strength, o.excluded) == (kind, level, None)
        assert rg.predicted_pattern_id(cell, cert) == rg.concepts.pattern_id(o.route, cell.shape)
    built = rg.predicted_pattern_id(cell, "certified")
    assert rg.predicted_pattern_id(cell, "none") == built
    assert rg.predicted_pattern_id(cell, "unknown") == rg.predicted_pattern_id(cell, "deprecated") != built


def test_wi_m3g_10_a_cell_over_an_asset_the_resolution_doesnt_hold_reads_as_unknown(monkeypatch):
    """Fail closed: a certification the job can't find is never read as one."""
    _, store = _store()
    seen = []
    monkeypatch.setattr(rg, "route_cell", lambda cell, **kw: seen.append(kw["certification"]) or rg.excluded(
        cell, rg.KindNotBuilt()))
    run = _run(store)
    run = through(phases(), run, "plan")
    run.resolution = run.resolution.model_copy(update={"assets": []})
    phases().route(run)
    assert seen and set(seen) == {"unknown"}


def test_wi_m3g_10_a_kind_not_built_is_excluded_with_no_call(monkeypatch):
    engine, store = _store()
    monkeypatch.setattr(rg, "route_cell", lambda cell, **kw: pytest.fail(f"routed {cell.route_type}"))
    run = through(phases(), _run(store), "plan")
    run.plan = run.plan.model_copy(update={"cells": [c for c in run.plan.cells if c.cell_id in NOT_BUILT]})
    engine.reads.clear()
    outcomes = phases().route(run)
    assert [o.cell_id for o in outcomes] == list(NOT_BUILT)
    kinds_of = {c.cell_id: c.route_type for c in run.plan.cells}
    # A kind not built (persona's) is counted once as not_built, never as a route error. scope 1.48:
    # out_of_scope and ambiguous are built with no route and no call; this rig's schema lists no asset outside the
    # scope, so the out_of_scope cell is excluded by name, and the ambiguous one waits for phrase
    want = {"persona": "not_built", "out_of_scope": "route_error:NoAssetOutsideScope", "ambiguous": None}
    assert [(o.route is None, o.key is None, o.excluded) for o in outcomes] == [
        (True, True, want[kinds_of[o.cell_id]]) for o in outcomes]
    assert engine.reads == []


def test_wi_m3g_10_a_reader_without_the_planned_builder_never_routes_the_cell(monkeypatch):
    # Since scope 1.52 the default plan no longer exercises the older-runner case.
    engine, store = _store()
    run = through(phases(), _run(store), "plan")
    cell = next(c for c in run.plan.cells if c.route_type == "metric_view" and c.target_count)
    run.plan = run.plan.model_copy(update={"cells": [cell]})
    monkeypatch.setattr(rg, "BUILT_KINDS", tuple(k for k in rg.BUILT_KINDS if k != cell.route_type))
    routed = []
    route = rg.route_cell
    monkeypatch.setattr(rg, "route_cell", lambda c, **kw: routed.append(c.cell_id) or route(c, **kw))
    engine.reads.clear()
    outcomes = phases().route(run)
    assert routed == []
    assert engine.reads == []
    assert [(o.cell_id, o.route, o.key, o.excluded) for o in outcomes] == [(cell.cell_id, None, None, "not_built")]


def test_wi_m3g_10_a_cell_with_no_target_is_not_routed():
    _, store = _store(row=scope_row(plan=with_cells(plan_doc(), lambda c: {**c, "target_count": 0}
                                                    if c["cell_id"] != AGGREGATION else c)))
    run = through(phases(), _run(store), "route")
    assert [o.cell_id for o in run.routes] == [AGGREGATION]


def test_wi_m3g_10_a_scope_with_no_timezone_fails_route_closed():
    _, store = _store(row=scope_row(definition=definition_doc(user_timezone=None)))
    with pytest.raises(rg.ScopeRowInvalid):
        through(phases(), _run(store), "route")


def test_wi_m3g_10_an_unreadable_metric_view_has_no_semantics_and_its_plan_is_refused_before_any_route(caplog):
    """The saved plan's cell on a view whose semantics don't read is refused at the plan phase, naming the view,
    before any route or SQL. The error details are never logged."""
    from genie_one_eval.generate.plan import PlanRefused

    engine, store = _store()
    with pytest.raises(PlanRefused) as e:
        through(phases(client(infos={MV: PermissionError("CANARY-f086 no select")})), _run(store), "route")
    assert (e.value.code, e.value.detail) == ("semantics_missing", MV)
    assert engine.reads == []
    assert "CANARY-f086" not in caplog.text and "PermissionError" in caplog.text


def test_wi_m3g_10_read_semantics_reads_only_the_ok_metric_views(caplog):
    w = client(infos={MV: mv_info(), "main.demo.mv_cost": ValueError("CANARY-f086")})
    resolution = {"assets": [
        {"ref": MV, "kind": "metric_view", "status": "ok"},
        {"ref": "main.demo.mv_cost", "kind": "metric_view", "status": "ok"},
        {"ref": "main.demo.mv_gone", "kind": "metric_view", "status": "unreadable"},
        {"ref": ORDERS, "kind": "table", "status": "ok"}]}
    got = read_semantics(w, resolution)
    assert got == [metric_view_semantics(MV, YAML, column_types=TYPES)]
    assert w.tables.calls == [MV, "main.demo.mv_cost"]
    assert "ValueError" in caplog.text and "CANARY-f086" not in caplog.text


def catalogued(name, type_text, role, expr, comment=None):
    """A column as ``tables.get`` gives a metric view's: its role and expression in the type_json metadata."""
    meta = {"metric_view.type": role, "metric_view.expr": expr, **({"comment": comment} if comment else {})}
    return ColumnInfo(name=name, type_text=type_text, comment=comment,
                      type_json=json.dumps({"name": name, "type": type_text, "nullable": True, "metadata": meta}))


def test_wi_m3g_10_adr055_read_semantics_takes_the_catalogs_roles_and_refuses_what_disagrees(caplog):
    roles = {"net_revenue": "measure", "order_count": "measure"}
    # The catalog's metric_view.expr is the view's own expression, which the semantics keep as its definition
    exprs = {"net_revenue": "SUM(amount) - SUM(refund_amount)", "order_count": "COUNT(DISTINCT order_id)"}
    good = SimpleNamespace(view_definition=YAML, comment=None, columns=[
        catalogued(n, t, roles.get(n, "dimension"), exprs.get(n, n)) for n, t in TYPES.items()])
    flipped = SimpleNamespace(view_definition=YAML, comment=None, columns=[
        catalogued(n, t, "dimension", n) for n, t in TYPES.items()])  # every measure reads as a dimension
    broken = SimpleNamespace(view_definition=YAML, comment=None, columns=[
        ColumnInfo(name="region", type_text="string", type_json="{not json")])
    w = client(infos={MV: good, "main.demo.mv_flip": flipped, "main.demo.mv_broken": broken})
    resolution = {"assets": [{"ref": r, "kind": "metric_view", "status": "ok"}
                             for r in (MV, "main.demo.mv_flip", "main.demo.mv_broken")]}
    (got,) = read_semantics(w, resolution)
    assert [f.name for f in got.measures] == ["net_revenue", "order_count"]
    assert got == metric_view_semantics(MV, YAML, column_types=TYPES)
    assert caplog.text.count("semantics unread (ValueError)") == 2  # catalog_yaml_disagree; the JSON error


# Executor: routes built kinds
@pytest.mark.parametrize("run_as", ["persona:analyst", "eval_sp", "APP_SP", ""])
def test_wi_m3g_10_the_executor_refuses_any_identity_but_app_sp_before_a_statement(run_as):
    engine = Warehouse()
    execute = rg.RouteExecutor(engine, lambda: NOW)
    with pytest.raises(PermissionError):
        execute("SELECT MEASURE(`net_revenue`) FROM `main`.`demo`.`mv_revenue`", run_as=run_as)
    assert engine.statements == [] and engine.reads == []


def test_wi_m3g_10_the_executor_returns_the_results_key():
    execute = rg.RouteExecutor(Warehouse(), lambda: NOW)
    key = execute("SELECT MEASURE(`net_revenue`) FROM `main`.`demo`.`mv_revenue`", run_as="app_sp")
    assert isinstance(key, Key) and (key.row_count, key.rows_sample, key.executed_at) == (2, ROWS, NOW)


def test_wi_m3g_10_the_executor_refuses_a_result_not_shown_complete():
    engine = FakeSqlEngine()
    engine.register_query("SELECT 1", SqlResult([{"name": "x", "type_text": "INT"}], [["1"]], incomplete="truncated"))
    with pytest.raises(IncompleteResult):
        rg.RouteExecutor(engine, lambda: NOW)("SELECT 1", run_as="app_sp")


def test_wi_m3g_10_the_schema_guard_admits_a_user_asset_read_and_refuses_a_write():
    engine = Warehouse()
    execute = rg.RouteExecutor(SchemaGuard(engine, "main", "genie_one_eval"), lambda: NOW)
    assert execute("SELECT MEASURE(`net_revenue`) FROM `main`.`demo`.`mv_revenue`", run_as="app_sp").row_count == 2
    with pytest.raises(OutsideSchemaError):
        execute("DELETE FROM `main`.`demo`.`orders`", run_as="app_sp")
    assert engine.reads == ["SELECT MEASURE(`net_revenue`) FROM `main`.`demo`.`mv_revenue`"]
    assert engine.statements == []  # the write never reached the engine


# Phrase phase: builds one candidate per routed cell
def test_wi_m3g_10_phrase_builds_one_candidate_per_routed_cell():
    _, store = _store()
    c = completers()
    run = through(phases(), _run(store, c), "phrase")
    routed = [o for o in run.routes if o.excluded is None]
    assert [x.cell_id for x in run.candidates] == [o.cell_id for o in routed]
    # target_count adds no item; the mandatory cells are KindNotBuilt, every other cell is routed
    assert len(c.phrase.asked("phrase_question")) == len(routed) == len(run.plan.cells) - len(NOT_BUILT)
    for cand, o in zip(run.candidates, routed):
        cell = next(x for x in run.plan.cells if x.cell_id == o.cell_id)
        if cell.route_type == "follow_up":
            continue  # its own candidate: test_wi_m3g_07_follow_up_generate
        assert cand.pattern_id == rg.concepts.pattern_id(o.route, cell.shape)
        assert cand.item_id == item_id(scope_id="finance-revenue", pattern_id=cand.pattern_id, item_kind="keyed",
                                       route=o.route)
        assert (cand.item_kind, cand.expect, cand.asset_ref) == ("keyed", "answer", MV)
        assert (cand.route, cand.key, cand.key_strength) == (o.route, o.key, o.key_strength)
        assert cand.restatement == restate(o.route)
        assert cand.provenance.model_dump() == {"schema_version": 1, "origin": "generated", "source": None}


def _seeded(question, source_ref="hist-01"):
    seed = {"question": question, "provenance": "history", "source_ref": source_ref}
    return scope_row(plan=with_cells(plan_doc(), lambda c: {**c, "seeds": [seed]} if c["cell_id"] == AGGREGATION
                                     else c))


def test_wi_m3g_10_a_seeded_cell_uses_its_first_seed_and_makes_no_phrase_call():
    # The seed names no period: the cell's route has no as_of, so a relative period would be refused.
    _, store = _store(row=_seeded("What was total net revenue overall?"))
    c = completers()
    run = through(phases(), _run(store, c), "phrase")
    cand = next(x for x in run.candidates if x.cell_id == AGGREGATION)
    assert cand.question == "What was total net revenue overall?"
    assert cand.provenance.model_dump() == {"schema_version": 1, "origin": "real", "source": "hist-01"}
    assert cand.restatement == restate(cand.route)
    assert len(c.phrase.asked("phrase_question")) == len(run.candidates) - 1


@pytest.mark.parametrize("question", ["Was net revenue 120.5 last quarter?", "How did EMEA do?",
                                      "One question\nand another?",
                                      "What was total net revenue last quarter?"])  # No as_of to pin it
def test_wi_m3g_10_a_seed_the_phrase_gate_refuses_drops_its_cell(mlf, question):
    _, store = _store(row=_seeded(question))
    c = completers()
    run = through(phases(), _run(store, c), "phrase")
    assert AGGREGATION not in {x.cell_id for x in run.candidates}
    assert by_cell(run.routes)[AGGREGATION].excluded.startswith("route_error:PhraseError:")  # Named
    assert len(c.phrase.asked("phrase_question")) == len(run.candidates)  # no call replaces the refused seed


def test_wi_m3g_10_a_phrase_failure_drops_the_cell_as_an_excluded_route(mlf):
    _, store = _store()
    # the first routed cell's question names EMEA, a value of its key, which no filter of its route covers: the phrase
    # gate refuses it (key_value_in_question), a PhraseError, which the route records by its code
    phrase = Model(PHRASER, phrase_question=[answer(question="Which regions besides EMEA?"), *questions()])
    c, ph = completers(phrase=phrase), phases()
    run = through(ph, _run(store, c), "route")
    special = {x.cell_id for x in run.plan.cells if x.route_type in ("out_of_scope", "ambiguous")}  # scope 1.48
    routed = [o.cell_id for o in run.routes if o.excluded is None and o.cell_id not in special]
    run.candidates = ph.phrase(run)
    dropped = [o for o in run.routes if o.excluded == "route_error:PhraseError:key_value_in_question"]
    assert len(dropped) == 1 and dropped[0].route is None and dropped[0].cell_id == routed[0]
    assert [x.cell_id for x in run.candidates] == routed[1:]  # the other routed cells keep their questions
    assert len(c.phrase.asked("phrase_question")) == len(routed)


# Item ID construction
def _canonical(doc):
    text = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "g-" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def test_wi_m3g_10_item_id_follows_section_5_and_the_examples_id():
    example = BENCH["examples"]["BenchmarkItem"]
    route = GoldenRoute.model_validate(example["golden_route"])
    got = item_id(scope_id=example["scope_id"], pattern_id=example["pattern_id"], item_kind=example["item_kind"],
                  route=route)
    r = example["golden_route"]
    assert got == _canonical({
        "scope_id": example["scope_id"], "pattern_id": example["pattern_id"], "item_kind": example["item_kind"],
        "route": {"kind": r["kind"], "asset_refs": sorted(r["asset_refs"], key=lambda a: (a["kind"], a["ref"])),
                  "measure": r["measure"], "group_by": sorted(r["group_by"]),
                  "filters": sorted(({**f, "values": f["values"] if f["op"] == "between" else sorted(f["values"])}
                                     for f in r["filters"]), key=lambda f: (f["dimension"], f["op"], f["values"])),
                  "time_grain": r["time_grain"], "run_as": r["run_as"]}})
    assert re.fullmatch(ITEM_ID_PATTERN, got) and re.fullmatch(ITEM_ID_PATTERN, example["item_id"])
    assert got == example["item_id"]  # benchmark 1.4: the example's ID is its own hash


def test_wi_m3g_10_item_id_holds_the_routes_meaning_only():
    r = {**BENCH["examples"]["BenchmarkItem"]["golden_route"], "group_by": ["region", "product_line"]}
    base = {"scope_id": "finance-revenue", "pattern_id": "revenue.net_revenue:comparison", "item_kind": "keyed"}
    one = item_id(**base, route=GoldenRoute.model_validate(r))
    same = GoldenRoute.model_validate({**r, "sql": r["sql"] + " ", "as_of": "2026-01-01", "timezone": "UTC",
                                       "group_by": ["product_line", "region"]})
    assert item_id(**base, route=same) == one
    assert item_id(**{**base, "scope_id": "other-scope"}, route=GoldenRoute.model_validate(r)) != one
    assert item_id(**base, route=GoldenRoute.model_validate({**r, "run_as": "persona:analyst"})) != one
    # benchmark 1.4: an in filter's values are a set; a between's two bounds are ordered
    permuted = [{**r["filters"][0], "values": list(reversed(r["filters"][0]["values"]))}]
    assert r["filters"][0]["op"] == "in" and len(r["filters"][0]["values"]) == 2
    assert item_id(**base, route=GoldenRoute.model_validate({**r, "filters": permuted})) == one
    between = [{"dimension": "order_date", "op": "between", "values": ["2026-01-01", "2026-03-31"]}]
    flipped = [{**between[0], "values": ["2026-03-31", "2026-01-01"]}]
    assert item_id(**base, route=GoldenRoute.model_validate({**r, "filters": between})) != \
        item_id(**base, route=GoldenRoute.model_validate({**r, "filters": flipped}))


def test_wi_m3g_10_item_id_of_an_out_of_scope_item_folds_its_question():
    base = {"scope_id": "finance-revenue", "pattern_id": "weather.lookup:lookup", "item_kind": "out_of_scope"}
    assert item_id(**base, question="What's  the\tWEATHER?") == item_id(**base, question="what's the weather?") == \
        _canonical({**base, "question": "what's the weather?"})
    for bad in ({**base, "question": "  "}, {**base, "item_kind": "keyed", "question": "x"},
                {**base, "item_kind": "follow_up", "question": "x"}, {**base, "item_kind": "nope", "question": "x"}):
        with pytest.raises(ValueError):
            item_id(**bad)


# Qualify phase: reads metadata, contexts, and values
def _qualify_inputs(monkeypatch, w=None, warehouse=None):
    seen, real = {}, rg.qualify

    def fake(candidates, **kw):  # the keyed candidates' call is recorded; a follow_up's turns go through the real gate
        if "candidates" in seen:
            return real(candidates, **kw)
        return seen.update(kw, candidates=candidates) or []

    monkeypatch.setattr(rg, "qualify", fake)
    _, store = _store(warehouse=warehouse)
    c = completers()
    run = through(phases(w), _run(store, c), "qualify")
    return seen, run, c


def test_wi_m3g_10_qualify_reads_metadata_contexts_and_values_as_the_sp(monkeypatch):
    seen, run, c = _qualify_inputs(monkeypatch)
    assert seen["candidates"] == [x for x in run.candidates if x.item_kind != "follow_up"]
    assert seen["metadata"] == {MV: {
        "name": MV, "kind": "metric_view",
        "columns": [{"name": n, "type_text": t, "comment": COMMENTS.get(n)} for n, t in TYPES.items()],
        "measures": ["net_revenue", "order_count"],  # the semantics' measures, for MEASURE() (finding C)
        # scope 1.29: the STRING plain dimensions only; order_month and order_date are DATE columns, never read
        "values": {d: sorted(VALUES[d]) for d in ("region", "product_line")},
        # The measures' owner definitions and the view's own expressions for the quality judge
        "definitions": {"net_revenue": "SUM(amount) - SUM(refund_amount)", "order_count": "COUNT(DISTINCT order_id)"}}}
    assert seen["contexts"] == {MV: "Revenue by region and product line.\nSales region\nRevenue net of refunds"}
    assert seen["phraser_model"] == PHRASER
    assert (seen["round_trip"], seen["repair"], seen["quality"]) == (c.round_trip, c.repair, c.quality)
    assert isinstance(seen["execute"], rg.RouteExecutor)


def test_wi_m3g_10_a_dimension_reaches_the_round_trip_only_up_to_50_values(monkeypatch):
    values = {**VALUES, "region": [f"r{i:02d}" for i in range(50)], "product_line": [f"p{i:02d}" for i in range(51)]}
    seen, _, _ = _qualify_inputs(monkeypatch, warehouse=Warehouse(values=values))
    got = seen["metadata"][MV]["values"]
    assert len(got["region"]) == rg.LOW_CARDINALITY == 50
    assert "product_line" not in got  # 51 read: above the bound
    assert "order_date" not in got and "order_month" not in got  # scope 1.29: a DATE column is never read


def test_wi_m3g_10_a_failed_values_read_leaves_the_asset_out(monkeypatch):
    # A partial literal-values read is undecidable; a dimension is never quietly omitted
    seen, run, _ = _qualify_inputs(monkeypatch, warehouse=Warehouse(values={**VALUES,
                                                                           "product_line": SqlError("CANARY-f086")}))
    assert run.candidates and (seen["metadata"], seen["contexts"]) == ({}, {})


def test_wi_m3g_10_a_partial_or_unquotable_values_read_leaves_the_asset_out(monkeypatch):
    semantics = {MV: metric_view_semantics(MV, YAML, column_types=TYPES)}
    partial = SimpleNamespace(row_count=3, rows_sample=[["region", "EMEA"], ["region", "APAC"]])
    ph = phases(client(infos={MV: mv_info()}))
    whole = SimpleNamespace(row_count=2, rows_sample=[["region", "EMEA"], ["region", "APAC"]])
    assert ph._asset(MV, "metric_view", semantics, lambda sql, run_as: whole) is not None
    assert ph._asset(MV, "metric_view", semantics, lambda sql, run_as: partial) is None
    monkeypatch.setattr(values_mod, "asset_values_sql", lambda ref, dimensions: None)  # the shared reader's quoting
    assert ph._asset(MV, "metric_view", semantics, lambda sql, run_as: pytest.fail("read")) is None


def test_wi_m3g_10_a_failed_metadata_read_leaves_the_asset_out(monkeypatch):
    class Flaky(Tables):
        def get(self, full_name):
            self.calls.append(full_name)
            if self.calls.count(full_name) > 1:  # semantics read first, at route
                raise TimeoutError("CANARY-f086")
            return mv_info()

    w = client()
    w.tables = Flaky({})
    seen, run, _ = _qualify_inputs(monkeypatch, w=w)
    assert run.candidates and (seen["metadata"], seen["contexts"]) == ({}, {})


@pytest.mark.parametrize("info", [
    SimpleNamespace(comment=None, columns=[column("region", None)]),
    SimpleNamespace(comment=7, columns=[column("region", "STRING")]),
    SimpleNamespace(comment=None, columns=[column(None, "STRING")]),
], ids=["type-missing", "comment-not-text", "name-missing"])
def test_wi_m3g_10_metadata_off_its_type_leaves_the_asset_out(info):
    ph = phases(client(infos={ORDERS: info}))
    assert ph._asset(ORDERS, "table", {}, rg.RouteExecutor(Warehouse(), lambda: NOW)) is None


def test_wi_m3g_10_a_table_reads_no_values_until_table_semantics_name_its_dimensions():
    info = SimpleNamespace(comment="", columns=[column("region", "STRING"), column("amount", "DECIMAL(18,2)"),
                                                column("status", "string", "Order status")])
    engine = Warehouse(values={"region": ["EMEA"], "status": ["open", "closed"]})
    meta, context = phases(client(infos={ORDERS: info}))._asset(ORDERS, "table", {},
                                                                 rg.ValuesExecutor(engine))
    assert meta["values"] == {} and [c["name"] for c in meta["columns"]] == ["region", "amount", "status"]
    assert (meta["kind"], meta["measures"]) == ("table", [])  # a table marks no measure
    assert context == "Order status"
    assert engine.reads == []


def test_wi_m3g_10_values_sql_quotes_or_refuses():
    # scope 1.29: the per-asset statement quotes a display name as values_sql did, or refuses
    assert rg.asset_values_sql(MV, ["Defect Status"]) == (
        "SELECT 'Defect Status' AS `dimension`, `Defect Status` AS `value` FROM (SELECT `Defect Status` FROM "
        "`main`.`demo`.`mv_revenue` WHERE `Defect Status` IS NOT NULL GROUP BY `Defect Status` LIMIT 51)")
    assert rg.asset_values_sql(MV, ["a`b"]) is None and rg.asset_values_sql("main.demo", ["region"]) is None
    assert rg.asset_values_sql("main.de`mo.x", ["region"]) is None


# Main: runs the production phases to a summary
def test_wi_m3g_10_main_runs_the_production_phases_to_a_summary(mlf, monkeypatch):
    engine, store = _store(guarded=True)
    c = completers()
    built = {}

    def build(w, params, calls, prompts, sleep=None):
        built["prompts"] = prompts
        return c

    monkeypatch.setattr(rg, "build_completers", build)
    w = client()
    status = rg.main(_argv(), store=store, workspace_client=w)
    names = {name for method, name in built["prompts"].backend.calls if method == "add"}
    assert names == {built["prompts"].name(p) for p in rg.GENERATE_PROMPTS}  # registered at resolve, once each
    row = rg.read_row(store, RUN_ID)
    summary = GenerateSummary.model_validate(json.loads(row["summary_json"]))
    assert (status, row["status"], row["error"]) == (0, "partial", None)  # a not_built cell: the plan asked for it, unmet
    # The lookup is governed and qualifies; each time dimension has its own cell
    planned = sum(c.target_count for c in Plan.model_validate(plan_doc()).cells)  # 1.27: one question per cell
    assert summary.planned == planned
    # benchmark.yaml 1.5: per item; the 4 mandatory cells, 1 each, are KindNotBuilt
    # Counted once, never a route error; scope 1.48: the persona cell is the one kind not built, and this
    # rig's out_of_scope cell finds no asset outside the scope (its schema lists none)
    assert "not_built" not in summary.excluded_by_reason  # scope 1.52: the default plan names no kind generate doesn't build
    assert summary.excluded_by_reason["route_error:NoAssetOutsideScope"] == 1
    assert not any(k.startswith("route_error:KindNotBuilt") for k in summary.excluded_by_reason)
    assert "phrase:one_per_cell" not in summary.excluded_by_reason  # no cell targets beyond its one question
    assert summary.planned == summary.qualified + sum(summary.excluded_by_reason.values())
    assert set(w.tables.calls) == {MV}
    items = engine.table("benchmark_items").rows
    routed = len(c.phrase.asked("phrase_question"))
    assert len(items) == routed == planned - len(NOT_BUILT)  # one item per routed cell
    assert all(re.fullmatch(ITEM_ID_PATTERN, i["item_id"]) for i in items)
    # one round trip per routed cell, and at most one more per reworded question (qualify's bounded repair pass)
    assert routed <= len(c.round_trip.asked("round_trip_sql")) <= 2 * routed


def test_wi_m3g_09_a_second_generate_carries_its_items_and_excludes_their_rebuilds(mlf, monkeypatch):
    # benchmark 1.7 §5: generate 4 of 4 on dev rebuilt carried items under their IDs, and the store refused the version
    engine, store = _store(guarded=True)
    built = []
    monkeypatch.setattr(rg, "build_completers", lambda w, params, calls, prompts, sleep=None: built[-1])
    built.append(completers())
    assert rg.main(_argv(), store=store, workspace_client=client()) == 0
    v1 = {r["item_id"]: r for r in engine.table("benchmark_items").rows}
    live = {i for i, r in v1.items() if json.loads(r["qualification_json"])["state"] in generate_store.RUNNABLE}
    routed = sum(c.target_count for c in Plan.model_validate(plan_doc()).cells) - len(NOT_BUILT)  # one per routed cell
    assert len(v1) == routed and live  # the first version holds an item per routed cell, some of them runnable

    second = "1f8d2e6b-3c4e-4d7f-9a01-b2c3d4e5f607"
    store.merge(GENERATE_RUNS, [{**rg.read_row(store, RUN_ID), "generate_run_id": second, "status": "queued",
                                 "phase": None, "benchmark_version": None, "summary_json": None, "finished_at": None,
                                 "error": None}])
    built.append(c := completers())
    assert rg.main(_argv(generate_run_id=second), store=store, workspace_client=client()) == 0
    row = rg.read_row(store, second)
    summary = GenerateSummary.model_validate(json.loads(row["summary_json"]))
    assert (row["status"], row["error"], row["benchmark_version"]) == ("partial", None, 2)
    # the carried live items are carried, not rebuilt, and each rebuild of one is a duplicate
    assert summary.carried.count == len(live)
    assert summary.excluded_by_reason["duplicate:duplicate_of"] == len(live)
    assert summary.planned == summary.qualified + sum(summary.excluded_by_reason.values())
    v2 = {r["item_id"]: r for r in engine.table("benchmark_items").rows if str(r["benchmark_version"]) == "2"}
    assert set(v2) == set(v1)  # the carried items once each, and the excluded ones built again
    assert {i: v2[i]["qualification_json"] for i in live} == {i: v1[i]["qualification_json"] for i in live}
    # only the items no version carries: one read-back each, and one more per later turn of a follow_up
    rebuilt = [r for i, r in v1.items() if i not in live]
    assert len(c.round_trip.asked("round_trip_sql")) == sum(1 + len(json.loads(r["turns_json"] or "[]"))
                                                            for r in rebuilt)
    dataset = mlf.datasets[generate_store.mlflow_uc.benchmark_ref("main", "genie_one_eval", "finance-revenue", 2)]
    runnable2 = {i for i, r in v2.items() if json.loads(r["qualification_json"])["state"] in generate_store.RUNNABLE}
    assert live <= runnable2 and len(runnable2) == summary.carried.count + summary.qualified  # carried, then new
    assert sorted(r["inputs"]["question_id"] for r in dataset.rows) == sorted(runnable2)


def test_wi_m3g_09_a_carried_items_excluded_rebuild_loses_no_machinery():
    # a duplicate is the version's own rule, not a lost route or check: a run with only those succeeds
    def excluded(*reasons):
        return SimpleNamespace(qualification=SimpleNamespace(state="excluded", reasons=list(reasons)))

    rebuilds = [excluded("duplicate:duplicate_of"), excluded("duplicate:duplicate_of")]
    assert rg._machinery_lost(SimpleNamespace(routes=[], qualified=rebuilds)) is False
    assert rg._machinery_lost(SimpleNamespace(routes=[], qualified=[*rebuilds, excluded("quality:undecidable")]))


def test_wi_m3g_36_route_hands_the_stored_curated_statements_to_route_cell_and_none_when_absent(monkeypatch):
    """F-150 (decision 6): generate routes with the statements resolve stored, as curated_sql.sources_of
    builds them (source:ref provenance), and with none when the stored resolution carries no curated block."""
    sql = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"
    curated = {"statements": [{"source": "agent_benchmark", "ref": "agent-finance-01/bench-7", "sql": sql}],
               "refused": [], "unread": []}
    expected = (CuratedSource("agent_benchmark", "agent-finance-01/bench-7", sql,
                              "agent_benchmark:agent-finance-01/bench-7"),)
    for resolution, want in ((resolution_doc(curated=curated), expected), (resolution_doc(), ())):
        _, store = _store(row=scope_row(resolution=resolution))
        seen = []
        real = rg.route_cell
        monkeypatch.setattr(rg, "route_cell", lambda cell, **kw: seen.append(kw["curated"]) or real(cell, **kw))
        through(phases(), _run(store), "route")
        assert seen and all(c == want for c in seen), want
        monkeypatch.undo()


def test_wi_m3g_36_a_curated_routes_item_carries_its_source_and_ref_as_provenance():
    """benchmark.yaml: a curated route's Provenance.source is <source>:<ref>, the statement the item keys on."""
    sql = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"
    curated = {"statements": [{"source": "agent_benchmark", "ref": "agent-finance-01/bench-7", "sql": sql}],
               "refused": [], "unread": []}
    _, store = _store(row=scope_row(resolution=resolution_doc(curated=curated)))
    ph = phases()
    run = through(ph, _run(store), "route")
    cells = {c.cell_id: c for c in run.plan.cells}
    curated_outcomes = [o for o in run.routes if o.route is not None and o.route.kind == "curated_sql"]
    assert curated_outcomes, "the stored statement keys a cell"
    for outcome in curated_outcomes:
        cand = ph._candidate(run, cells[outcome.cell_id], outcome)
        assert cand.provenance.source == "agent_benchmark:agent-finance-01/bench-7"
        assert outcome.route.curated.model_dump() == {"source": "agent_benchmark", "ref": "agent-finance-01/bench-7"}
