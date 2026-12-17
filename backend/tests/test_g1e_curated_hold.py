"""(phase 2b's risk 6; benchmark.yaml curated_version.held, uc generate_runs.kind): a curated save and
a generate start are serialized through the generate start's own held state.

- A curated save writes a hold row (kind curate) before it checks and writes, and ends it after; a generate start while
  it holds is 409 generate_running, saying corrections are being saved.
- A live generate run still refuses the save, and the save's own hold is ended.
- A hold is never read as a generate run: not the scope's latest run, not the pace.

The rig is 's (the sqlite warehouse and the fake workspace)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_scopes as scopes
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_m3g_19_lock import _seed


def _hold(rig, status="running"):  # noqa: F811
    row = _seed(rig, status=status)
    rig.warehouse.db.execute("UPDATE generate_runs SET kind = 'curate', plan_version = 0 WHERE generate_run_id = ?",
                             (row["generate_run_id"],))
    rig.warehouse.db.commit()
    return row["generate_run_id"]


def test_a_generate_start_while_a_curated_save_holds_the_scope_is_refused_in_words(rig):  # noqa: F811
    rig.saved_plan()
    _hold(rig)
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "generate_running"
    assert "correction" in response.json()["detail"].lower()
    assert rig.ws.run_now_calls == []


def test_a_curated_save_holds_the_scope_while_it_writes_and_ends_its_hold(rig, monkeypatch):  # noqa: F811
    settings = load_settings()
    monkeypatch.setattr(scopes, "_sp", lambda: rig.ws)
    rig.warehouse.create_contract_tables("generate_runs")
    seen = []
    with benchmarks.curated_hold(settings, SCOPE, caller="owner@example.com"):
        seen.append(scopes._held(settings, rig.ws, SCOPE))
    assert seen == [True]  # a generate start in between is refused
    (row,) = rig.generate_rows()
    assert (row["kind"], row["status"]) == ("curate", "succeeded")
    assert scopes._held(settings, rig.ws, SCOPE) is False


def test_a_failed_write_ends_the_hold_as_failed(rig, monkeypatch):  # noqa: F811
    settings = load_settings()
    monkeypatch.setattr(scopes, "_sp", lambda: rig.ws)
    rig.warehouse.create_contract_tables("generate_runs")
    with pytest.raises(RuntimeError):
        with benchmarks.curated_hold(settings, SCOPE, caller="owner@example.com"):
            raise RuntimeError("the write failed")
    (row,) = rig.generate_rows()
    assert row["status"] == "failed"
    assert scopes._held(settings, rig.ws, SCOPE) is False


def test_a_live_generate_run_refuses_the_save_and_ends_its_hold(rig, monkeypatch):  # noqa: F811
    settings = load_settings()
    monkeypatch.setattr(scopes, "_sp", lambda: rig.ws)
    live = _seed(rig, status="running")  # a generate run's row, no job run yet: it holds
    with pytest.raises(benchmarks.BenchmarkError) as refused:
        with benchmarks.curated_hold(settings, SCOPE, caller="owner@example.com"):
            raise AssertionError("the save must not write while a generate run holds the scope")
    assert refused.value.status == 409 and refused.value.detail.startswith("generate_running")
    own = [r for r in rig.generate_rows() if r["generate_run_id"] != live["generate_run_id"]]
    assert [r["status"] for r in own] == ["cancelled"]


def test_a_hold_is_never_the_scopes_latest_generate_run(rig):  # noqa: F811
    generated = _seed(rig, status="succeeded")
    rig.warehouse.db.execute("UPDATE generate_runs SET started_at = ? WHERE generate_run_id = ?",
                             ("2026-12-01T00:00:00+00:00", generated["generate_run_id"]))
    rig.warehouse.db.commit()
    _hold(rig, status="succeeded")
    rig.saved_plan()
    latest = rig.get(f"/scopes/{SCOPE}/generate/latest")
    assert latest.status_code == 200, latest.text
    assert latest.json()["generate_run_id"] == generated["generate_run_id"]
    assert uuid.UUID(latest.json()["generate_run_id"]) and datetime.now(UTC)
