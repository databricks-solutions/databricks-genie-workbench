"""Fakes for the F-095 scope, plan and generate route tests.

The warehouse is ``_g1e_fakes.FakeWarehouse`` (SQLite with the uc contract's tables). Two
clients stand in for the two identities and record every call: ``ws`` (the rig's
``FakeWorkspace``, the app service principal, with Unity Catalog ``tables.get``) and
``user`` (the caller's token: Genie Agents and Lakeview dashboards). The engine's resolver,
planner and contract models run for real; only the warehouse executor the resolver builds
is replaced (``FakeExecutor``, which refuses), and the engine's process-wide diagnostics
install is a no-op so no test changes the log-record factory of the next.
"""

from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace
from typing import ClassVar

import pytest
from databricks.sdk.service.catalog import ColumnInfo

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import ADMIN, APP_ID, Rig, g1e  # noqa: F401 - g1e is a fixture

SCOPE = "finance-revenue"
CALLER = ADMIN["X-Forwarded-Email"]
MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
AGENT = "0123456789abcdef0123456789abcdef"
DASHBOARD = "01ef0123456789abcdef0123456789ab"
GENERATE_JOB_ID = 555000111
# package/job_params.yaml 1.5's example routes: anthropic and openai (benchmark 1.1 model_families).
PHRASE_ENDPOINT = "databricks-claude-sonnet-4-5"
ROUND_TRIP_ENDPOINT = "databricks-gpt-oss-120b"
# Sentinels: an upstream message, a body or a value that must never reach a reply or a log.
SECRET = "kestrel.vanmeer@corp.example secret-token-7f3a"

MV_YAML = """\
version: "1.1"
source: main.demo.orders
dimensions:
  - name: region
    expr: region
  - name: order_date
    expr: order_date
measures:
  - name: net_revenue
    expr: SUM(amount)
"""
MV_COLUMNS = {"region": "string", "order_date": "date", "net_revenue": "double"}


def definition_input(**overrides) -> dict:
    """What the scope screen sends: every input key but cost_cap (create omits it)."""
    doc = {"name": "Finance revenue", "domains": [],
           "assets": [{"kind": "metric_view", "ref": MV}],
           "personas": [], "owners": [], "rubric_items": [], "user_timezone": "Europe/London",
           "asset_cap": 500}
    doc.update(overrides)
    return doc


class UserClient:
    """The caller's own token: Genie Agents and dashboards, each call recorded."""

    def __init__(self):
        self.calls: list[str] = []
        self.spaces = [{"space_id": AGENT, "title": "Finance agent"}]
        self.dashboards = [{"dashboard_id": DASHBOARD, "display_name": "Revenue dashboard"}]
        self.fail: set[str] = set()
        self.domains: list[dict] | None = None  # None: the Domains API refuses this caller
        self.api_client = SimpleNamespace(do=self._do)
        self.genie = SimpleNamespace(get_space=self._get_space)
        self.lakeview = SimpleNamespace(get=self._get_dashboard)

    def _gate(self, key):
        if key in self.fail:
            raise RuntimeError(SECRET)

    def _do(self, method, path, query=None, **kwargs):
        self.calls.append(f"{method} {path}")
        assert method == "GET"
        if path == "/api/2.0/genie/spaces":
            self._gate("spaces")
            return {"spaces": list(self.spaces)}
        if path == "/api/2.0/lakeview/dashboards":
            self._gate("dashboards")
            return {"dashboards": list(self.dashboards)}
        if path == "/api/2.0/domains":  # lane Q26k (ADR-117 Q1): the caller's Domains list, when a test sets it
            self._gate("domains")
            if self.domains is None:
                raise PermissionError("domains refused")
            return {"domains": list(self.domains)}
        raise AssertionError(path)

    def _get_space(self, space_id, include_serialized_space=False):
        self.calls.append(f"genie.get_space {space_id}")
        self._gate("get_space")
        return SimpleNamespace(serialized_space=json.dumps({
            "data_sources": {"tables": [{"identifier": ORDERS}], "metric_views": [{"identifier": MV}]},
            "benchmarks": {"questions": [{"answer": [{"format": "SQL", "content": ["SELECT 1"]}]}]}}))

    def _get_dashboard(self, dashboard_id):  # the caller's token: refused by the app's user API scopes (scope 1.54)
        self.calls.append(f"lakeview.get {dashboard_id}")
        self._gate("dashboard")
        return dashboard_definition()


def dashboard_definition():
    """The rig's dashboard body, as the lakeview get answers it for either identity."""
    return SimpleNamespace(serialized_dashboard=json.dumps({
        "datasets": [{"name": "d1", "queryLines": [f"SELECT region FROM {ORDERS}"]}]}))


def table_info(ref: str):
    if ref == MV:
        return SimpleNamespace(
            full_name=ref, table_type="METRIC_VIEW", comment="Revenue",
            view_definition=MV_YAML,
            columns=[ColumnInfo(name=n, type_text=t) for n, t in MV_COLUMNS.items()])
    if ref == ORDERS:
        return SimpleNamespace(full_name=ref, table_type="MANAGED",
                               comment=None, view_definition=None, columns=[])
    raise PermissionError(SECRET)


class FakeExecutor:
    """The resolver's warehouse executor: every statement is refused, so tags and use are unread (the resolver's own
    fail-closed paths). The one exception is the route's own read probe, ``SELECT 1 FROM <asset> LIMIT 0`` (scope 1.44):
    it succeeds with no rows, so an asset is unread only when a test refuses its read, as before 1.44."""

    statements: ClassVar[list[str]] = []

    def __init__(self, client, warehouse_id):
        self.client = client

    def execute(self, sql, params=()):
        from genie_one_eval.store.sql import SqlError

        FakeExecutor.statements.append(sql)
        if sql.endswith(" LIMIT 0") and sql.startswith("SELECT 1 FROM "):
            return None  # the probe reads nothing: no error, so the route's read is granted
        raise SqlError("refused", access_denied=True)


class ScopesRig(Rig):
    def put(self, path, headers=ADMIN, **kwargs):
        return self.client.put(f"/api/genie-one-eval{path}", headers=headers, **kwargs)

    def create(self, scope_id=SCOPE, headers=ADMIN, **definition):
        return self.post("/scopes", headers=headers,
                         json={"scope_id": scope_id, "definition": definition_input(**definition)})

    def resolved(self, scope_id=SCOPE, **definition):
        assert self.create(scope_id, **definition).status_code == 201
        response = self.post(f"/scopes/{scope_id}/resolve")
        assert response.status_code == 200, response.text
        return response.json()

    def saved_plan(self, scope_id=SCOPE, **definition):
        self.resolved(scope_id, **definition)
        plan = self.get(f"/scopes/{scope_id}/plan").json()
        body = {"source": "edited", "brief": None, "cells": plan["cells"],
                "rubric_items": plan["rubric_items"]}
        response = self.put(f"/scopes/{scope_id}/plan", json=body)
        assert response.status_code == 200, response.text
        return response.json()

    def scope_rows(self) -> list[dict]:
        """Every scopes row by (scope_id, version); none before the first write creates it."""
        try:
            rows = self.warehouse.rows("scopes")
        except sqlite3.OperationalError:
            return []
        return sorted(rows, key=lambda r: (r["scope_id"], r["version"]))

    def generate_rows(self) -> list[dict]:
        try:
            return self.warehouse.rows("generate_runs")
        except sqlite3.OperationalError:
            return []

    def sp_asked_for_agents(self) -> list[str]:
        """The app SP's calls for Genie Agents: none, ever (scope 1.33: the caller's token reads them)."""
        return [c for c in self.ws.calls if "genie" in c or "space" in c.lower()]

    def sp_asked_for_dashboards(self) -> list[str]:
        """The app SP's dashboard reads (scope 1.54): every one is a lakeview get."""
        return [c for c in self.ws.calls if c.startswith("lakeview.get ")]


@pytest.fixture
def rig(g1e, monkeypatch) -> ScopesRig:  # noqa: F811 - g1e is the fixture
    import genie_one_eval.diagnostics as engine_diagnostics
    import genie_one_eval.store.sql as engine_sql

    # The asset and access reads are cached in process (genie_one_eval_cache): no case sees another's.
    read_cache.clear_all()

    ws = g1e.ws
    ws.job_parameters = list(scopes.GENERATE_JOB_KEYS)
    # jobs.list_runs answers ws.active_runs, each call's arguments in ws.list_runs_calls; "list_runs"
    # in ws.deny or ws.fail makes it raise.
    ws.active_runs = []
    ws.list_runs_calls = []

    def list_runs(**kwargs):
        ws.list_runs_calls.append(kwargs)
        ws._gate("list_runs")
        return iter(list(ws.active_runs))

    ws._jobs_list_runs = list_runs

    def tables_get(full_name):
        ws.calls.append(f"tables.get {full_name}")
        return table_info(full_name)

    ws.tables = SimpleNamespace(get=tables_get)

    def sp_get_dashboard(dashboard_id):  # scope 1.54: the app SP reads a dashboard's definition (ws.fail "lakeview" refuses it)
        ws.calls.append(f"lakeview.get {dashboard_id}")
        ws._gate("lakeview")
        return dashboard_definition()

    ws.lakeview = SimpleNamespace(get=sp_get_dashboard)
    user = UserClient()
    for name in ("G1E_GENERATE_JOB_ID", "G1E_LLM_ENDPOINT", "LLM_MODEL", "G1E_ROUND_TRIP_ENDPOINT",
                 "G1E_EXPERIMENT_FOLDER", "G1E_EVAL_SECRET_SCOPE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("G1E_GENERATE_JOB_ID", str(GENERATE_JOB_ID))
    # Two known, different model families, so a generate start is configured (api 1.17).
    monkeypatch.setenv("G1E_LLM_ENDPOINT", PHRASE_ENDPOINT)
    monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", ROUND_TRIP_ENDPOINT)
    monkeypatch.setattr(scopes, "get_service_principal_client", lambda: ws)
    monkeypatch.setattr(scopes, "require_obo_workspace_client", lambda: user)
    monkeypatch.setattr(scopes, "bounded_read_client", lambda client: client)
    monkeypatch.setattr(engine_diagnostics, "install", lambda: None)
    monkeypatch.setattr(engine_sql, "StatementExecutionExecutor", FakeExecutor)
    FakeExecutor.statements = []
    g1e.warehouse.create_contract_tables("benchmark_items")
    return ScopesRig(**vars(g1e), user=user)


# uc 1.33 / api 1.68: the observed evaluation identity and its snapshot. Dashboards are listed from the snapshot,
# so a test that lists them seeds one (the rig starts with none: no snapshot, no dashboards).
IDENTITY = APP_ID  # the app service principal's application ID, the listing's key (uc 1.79; synthetic, the fake's client_id)
SNAPSHOT_AT = "2026-11-22T07:00:00+00:00"


def seed_identity_snapshot(rig, *, assets=(("dashboard", DASHBOARD, "Revenue dashboard"),), complete=True,
                           recorded_at=SNAPSHOT_AT, snapshot_id="snapshot-1"):
    """Observe the evaluation identity, and write one snapshot of it (by default: the rig's dashboard, complete)."""
    names = {r["name"] for r in rig.warehouse.db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "eval_identity_snapshots" not in names:
        rig.warehouse.create_contract_tables("eval_identity_snapshots", "eval_identity_assets")
    rig.warehouse.insert("eval_identity_snapshots", snapshot_id=snapshot_id, principal=IDENTITY,
                         recorded_by="prepare", run_ref="run-1", recorded_at=recorded_at,
                         complete=1 if complete else 0, error_class=None if complete else "PermissionDenied")
    for kind, ref, title in assets:
        rig.warehouse.insert("eval_identity_assets", snapshot_id=snapshot_id, kind=kind, ref=ref, title=title)


def snapshot_read_fails(rig, monkeypatch) -> list[str]:
    """Every read of the snapshot raises; the returned list holds one entry per attempt."""
    attempts: list[str] = []

    def unreadable(settings, principal):
        attempts.append("snapshot")
        raise RuntimeError(SECRET)

    monkeypatch.setattr(scopes, "_identity_view", unreadable)
    return attempts
