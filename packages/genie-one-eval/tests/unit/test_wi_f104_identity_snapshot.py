"""F-104 row 3.5 (uc 1.33; the human's 2026-11-13 access decision 3, slice 3 charter C4): what the evaluation
identity can see of Genie Agents and dashboards, recorded by generate's resolve and a run's prepare, as that
identity, before any other work. Append-only; a failed or cut list is kept incomplete with its error class.

Every client is a fake built by an injected factory; the secrets are a fake scope. Synthetic IDs only.
"""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import PermissionDenied

from genie_one_eval import eval_identity_snapshot as snap
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import EVAL_IDENTITY_ASSETS, EVAL_IDENTITY_SNAPSHOTS
from genie_one_eval.store.fake import FakeSqlEngine

APP_ID = "0e7a1c2b-3d4e-4f50-8a6b-7c8d9e0f1a2b"  # the evaluation identity's application ID (synthetic)
SECRET = "pl4nted-0auth-S3CRET-f104"  # a planted secret value that must never be written anywhere
SCOPE = "eval-scope"
RUN = "run-f104-0001"
GENERATE_RUN = "gen-f104-0001"
NOW = datetime(2026, 11, 22, 9, 0, tzinfo=UTC)
AGENT_1, AGENT_2, AGENT_3 = "a" * 32, "b" * 32, "c" * 32
DASH_1, DASH_2 = "01ef" + "1" * 28, "01ef" + "2" * 28


class FakeClient:
    """The evaluation identity's client: Genie spaces read page by page, Lakeview dashboards as an iterator."""

    def __init__(self, *, pages=None, dashboards=None, fail=None):
        self.pages = pages if pages is not None else {
            None: ([(AGENT_1, "Agent one")], "page-2"),
            "page-2": ([(AGENT_2, "Agent two"), (AGENT_3, "Agent three")], None),
        }
        self.dashboards = dashboards if dashboards is not None else [(DASH_1, "Revenue"), (DASH_2, "Ops")]
        self.fail = dict(fail or {})
        self.calls: list[tuple] = []
        self.genie = SimpleNamespace(list_spaces=self._list_spaces)
        self.lakeview = SimpleNamespace(list=self._list_dashboards)
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name=APP_ID))
        self.config = SimpleNamespace(host="https://workspace.example.com", authenticate=lambda: {"Authorization": "Bearer t"})

    def _list_spaces(self, *, page_size=None, page_token=None):
        self.calls.append(("spaces", page_token))
        if "spaces" in self.fail:
            raise self.fail["spaces"]
        items, token = self.pages[page_token]
        return SimpleNamespace(spaces=[SimpleNamespace(space_id=i, title=t) for i, t in items],
                               next_page_token=token)

    def _list_dashboards(self, *, page_size=None):
        self.calls.append(("dashboards",))
        if "dashboards" in self.fail:
            raise self.fail["dashboards"]
        return iter([SimpleNamespace(dashboard_id=i, display_name=t) for i, t in self.dashboards])


def _store() -> Store:
    store = Store(FakeSqlEngine(), "main", "genie_one_eval")
    store.ensure_tables()
    return store


def _snapshots(store) -> list[dict]:
    """Every snapshot row of the evaluation identity (the fake engine reads a table by one of its columns)."""
    return store.select(EVAL_IDENTITY_SNAPSHOTS, principal=APP_ID)


def _assets(store, snapshot_id) -> list[dict]:
    return store.select(EVAL_IDENTITY_ASSETS, snapshot_id=snapshot_id)


# ── the writer ─────────────────────────────────────────────────────────────────────────────────────

def test_every_page_of_agents_and_every_dashboard_is_recorded_as_one_complete_snapshot():
    store, client = _store(), FakeClient()
    sid = snap.record(store, client=client, principal=APP_ID, recorded_by="prepare", run_ref=RUN, now=lambda: NOW)
    [row] = _snapshots(store)
    assert row["snapshot_id"] == sid
    assert (row["principal"], row["recorded_by"], row["run_ref"]) == (APP_ID, "prepare", RUN)
    assert row["complete"] is True and row["error_class"] is None
    assert [c for c in client.calls if c[0] == "spaces"] == [("spaces", None), ("spaces", "page-2")]
    assets = sorted((a["kind"], a["ref"], a["title"]) for a in _assets(store, sid))
    assert assets == sorted([("genie_agent", AGENT_1, "Agent one"), ("genie_agent", AGENT_2, "Agent two"),
                             ("genie_agent", AGENT_3, "Agent three"), ("dashboard", DASH_1, "Revenue"),
                             ("dashboard", DASH_2, "Ops")])


def test_a_failed_list_writes_an_incomplete_snapshot_with_its_class_only():
    store = _store()
    client = FakeClient(fail={"dashboards": PermissionDenied(f"denied {SECRET}")})
    sid = snap.record(store, client=client, principal=APP_ID, recorded_by="generate", run_ref=GENERATE_RUN, now=lambda: NOW)
    [row] = _snapshots(store)
    assert row["complete"] is False and row["error_class"] == "PermissionDenied"
    assert _assets(store, sid) == []  # an incomplete listing's rows are never the identity's view
    assert SECRET not in repr(_snapshots(store))


def test_a_cut_list_is_incomplete_not_read_as_whole():
    store = _store()
    client = FakeClient(fail={"spaces": TimeoutError("page two timed out")})
    snap.record(store, client=client, principal=APP_ID, recorded_by="prepare", run_ref=RUN, now=lambda: NOW)
    [row] = _snapshots(store)
    assert (row["complete"], row["error_class"]) == (False, "TimeoutError")
    assert _assets(store, row["snapshot_id"]) == []


def test_each_record_is_a_new_row_and_an_earlier_one_is_never_changed():
    store = _store()
    first = snap.record(store, client=FakeClient(), principal=APP_ID, recorded_by="prepare", run_ref=RUN, now=lambda: NOW)
    second = snap.record(store, client=FakeClient(fail={"dashboards": TimeoutError("t")}), principal=APP_ID,
                         recorded_by="prepare", run_ref=RUN, now=lambda: NOW)
    rows = {r["snapshot_id"]: r for r in _snapshots(store)}
    assert set(rows) == {first, second} and rows[first]["complete"] is True and rows[second]["complete"] is False


# ── generate's resolve and a run's prepare ─────────────────────────────────────────────────────────

WORKSPACE = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"))  # the app SP's client
GENERATE_ARGS = {"generate_run_id": GENERATE_RUN, "catalog": "main", "schema": "genie_one_eval",
                 "scope_id": "finance-revenue", "scope_version": "2", "plan_version": "1",
                 "warehouse_id": "wh-1", "llm_endpoint": "databricks-claude-sonnet-4-5",
                 "round_trip_endpoint": "databricks-gpt-oss-120b", "experiment_folder": "/Users/someone/genie-one-eval",
                 "holdout_seed": "0", "holdout_share": "0.2"}


class RecordingPhases(rg.GeneratePhases):
    """The production phases with resolve's scope read stubbed: the test is about what comes first."""

    def resolve(self, run):
        return SimpleNamespace(error=None)


def _events_run(monkeypatch, store, events):
    """Every SQL statement and every MLflow call, in order, into ``events``."""
    real = store.executor.execute

    def execute(sql, params=()):
        events.append("sql:" + sql.split()[0].upper() + (" eval_identity" if "eval_identity" in sql else ""))
        return real(sql, params)

    monkeypatch.setattr(store.executor, "execute", execute)
    monkeypatch.setattr(rg.experiment, "ensure_experiment", lambda *a, **k: events.append("mlflow:experiment") or "1")
    monkeypatch.setattr(rg.experiment, "activate", lambda *a, **k: events.append("mlflow:activate"))


def test_job_params_1_7_refuses_a_generate_secret_scope_as_an_unknown_key():
    """job_params 1.7: generate_job declares no secret scope; a router that still sends one is
    refused by name, before any read."""
    with pytest.raises(rg.GenerateParamsError, match="eval_secret_scope: unknown key"):
        rg.parse_params({**GENERATE_ARGS, "eval_secret_scope": "g1e"})


def test_generate_writes_no_identity_snapshot_in_resolve(monkeypatch):
    """ADR-118 (AU-4 decision 2): generate asks as its asking group; no evaluation identity is built, so none is
    recorded: resolve makes no identity write and no identity read."""
    store, events = _store(), []
    _events_run(monkeypatch, store, events)
    run = rg.Run(params=rg.parse_params(GENERATE_ARGS), store=store, completers=None, calls=None)
    rg._phase_resolve(run, RecordingPhases(WORKSPACE, now=lambda: NOW))  # resolve's scope read stubbed
    assert not [e for e in events if "eval_identity" in e], events
    assert _snapshots(store) == []


