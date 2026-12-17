"""Offline cutover: compatible readers stay open while publication and job starts are held."""

from dataclasses import replace

import pytest
from genie_one_eval.generate import store as generated
from genie_one_eval.store.ddl import TABLES, ensure_tables
from genie_one_eval.store.fake import FakeSqlEngine

from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_schema as schema
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401
from backend.tests.test_g1e_recurring_calculation import (  # noqa: F401
    CHOICE,
    KEY,
    OWNER,
    _name,
    _open,
    _rows,
    metrics,
    rig,
)
from backend.tests.test_wi_m3g_17_review import REVENUE, SCOPE, _decision_row

FIELDS = {"benchmark_decisions": "coverage_json", "fix_applications": "proposal_hash"}
STAMP = "2026-12-10T10:00:00+00:00"


@pytest.mark.parametrize("already_added", [None, *FIELDS, "both"])
def test_replay_upgrade_retains_legacy_records_and_survives_an_interruption(already_added):
    engine = FakeSqlEngine()
    prior = []
    for table in TABLES:
        if table.name in FIELDS:
            column = table.col(FIELDS[table.name])
            assert column.type == "STRING" and column.nullable
            if already_added not in (table.name, "both"):
                table = replace(table, columns=tuple(c for c in table.columns if c != column))
        prior.append(table)
    args = engine, "main", "genie_one_eval"
    ensure_tables(*args, tuple(prior))
    original = {}
    for table in prior:
        if table.name in FIELDS:
            original[table.name] = {c.name: STAMP if c.type == "TIMESTAMP" else "sample"
                                    for c in table.columns if c.name != FIELDS[table.name]}
            engine.table(table.name).rows.append(original[table.name].copy())
    added = ensure_tables(*args)
    assert set(added) == {f"{name}.{col}" for name, col in FIELDS.items() if already_added not in (name, "both")}
    snapshot = engine.snapshot()
    assert ensure_tables(*args) == ensure_tables(*args, tuple(prior)) == []
    assert engine.snapshot() == snapshot
    for name, column in FIELDS.items():
        old, = engine.table(name).rows
        assert all(old[k] == v for k, v in original[name].items()) and old.get(column) is None


@pytest.mark.parametrize("failure", ["pending", "ddl", "missing", "wrong_type", "required", "duplicate", "held", "ready"])
async def test_only_confirmed_storage_on_an_enabled_release_allows_publication(g1e, monkeypatch, failure):  # noqa: F811
    monkeypatch.setattr(schema, "_claimed", False)
    monkeypatch.setattr(schema, "_writers_ready", False)
    monkeypatch.setattr(schema, "WRITERS_ENABLED", failure != "held")
    rows = [{"table_name": name, "column_name": col, "data_type": "STRING", "is_nullable": "YES"}
            for name, col in FIELDS.items()]
    if failure == "missing":
        rows.pop()
    elif failure == "wrong_type":
        rows[0]["data_type"] = "BIGINT"
    elif failure == "required":
        rows[1]["is_nullable"] = "NO"
    elif failure == "duplicate":
        rows.append(rows[0])

    def ensure(*args):
        if failure == "ddl":
            raise RuntimeError("interrupted")
        return []

    def describe(settings, sql, params):
        assert "information_schema" in sql and params["schema"] == settings.schema
        return rows

    if failure != "pending":
        with monkeypatch.context() as patch:
            patch.setattr(schema, "ensure_tables", ensure)
            patch.setattr(store, "execute", describe)
            await schema.ensure_schema_at_startup()
    assert g1e.get("/runs").status_code == 200
    assert schema._writers_ready is (failure == "ready")
    if failure == "ready":
        return
    key = "c" * 64
    paths = [
        ("POST", "/runs"), ("POST", "/scopes/revenue/generate"),
        ("PUT", "/scopes/revenue/patterns/revenue.net_revenue:comparison/decision"),
        ("POST", "/question-sets/drafts/sample/save"), ("POST", f"/recommendations/{key}/applied"),
        ("POST", f"/recommendations/{key}/retest"), ("POST", "/recommendations/retest"),
    ]
    before = len(g1e.warehouse.statements)
    for method, path in paths:
        response = g1e.client.request(method, "/api/genie-one-eval" + path, headers=ADMIN, json={})
        assert response.status_code == 502, (path, response.text)
        assert "try again" in response.json()["detail"].lower()
    assert not g1e.ws.run_now_calls and len(g1e.warehouse.statements) == before


def test_reader_can_open_old_and_new_decisions_and_application_receipts(g1e):  # noqa: F811
    wh, settings = g1e.warehouse, load_settings()
    for table in TABLES:
        if table.name in FIELDS:
            columns = ", ".join(c.name + " TEXT" for c in table.columns if c.name != FIELDS[table.name])
            wh.db.execute(f"CREATE TABLE {table.name} ({columns})")
    old = _decision_row(REVENUE, "approve")
    del old["coverage_json"]
    wh.insert("benchmark_decisions", **old)
    key = "a" * 64
    app = {"recommendation_id": key, "applied_by": "reviewer", "applied_at": STAMP, "before_run_id": "first"}
    wh.insert("fix_applications", **app)
    assert review._decisions(settings, SCOPE)[REVENUE].coverage_json is None
    assert store.newest_fix_applications(settings, [key])[key].get("proposal_hash") is None
    for name, column in FIELDS.items():
        wh.db.execute(f"ALTER TABLE {name} ADD COLUMN {column} TEXT")
    store.insert_fix_application(settings, dict(app, proposal_hash="b" * 64, applied_at="2026-12-11T11:00:00+00:00"))
    review._write_decision(settings, _decision_row(REVENUE, "reject"))
    assert store.newest_fix_applications(settings, [key])[key]["proposal_hash"] == "b" * 64
    assert review._decisions(settings, SCOPE)[REVENUE].decision == "reject"
    assert len(wh.rows("fix_applications")) == 2


def test_rollback_holds_retries_and_preserves_both_versions(metrics, monkeypatch):  # noqa: F811
    draft = _open(metrics).json()
    path = f"/question-sets/drafts/{draft['draft_id']}"
    body = {"revision": draft["revision"], "calculation_replacements": CHOICE}
    saved = metrics.post(path + "/save", json=body, headers=OWNER)
    assert saved.status_code == 200
    with monkeypatch.context() as patch:
        patch.setattr(schema, "_writers_ready", False)
        assert metrics.post(path + "/save", json=body, headers=OWNER).status_code == 502
        assert metrics.get(path, headers=OWNER).status_code == 200
        for version, measure in ((1, "gross_revenue"), (2, "net_revenue")):
            assert metrics.get(f"/benchmarks/{KEY}/versions/{version}/items", headers=OWNER).status_code == 200
            item = generated.item_from_row(_rows(metrics, version)[0])
            assert item.golden_route.measure == measure
    assert metrics.post(path + "/save", json=body, headers=OWNER).json() == saved.json()
    assert metrics.datasets.writes == [_name(2)]
    assert len(_rows(metrics, 2)) == len(metrics.original) and not _rows(metrics, 3)
