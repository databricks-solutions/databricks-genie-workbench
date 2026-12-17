"""The Benchmarks home's first read never waits on the runs, nor on a SQL warehouse that is starting.

On dev the first load once showed "Couldn't load the benchmarks. Request timed out.": GET /benchmarks read every
benchmark's runs, scorecards and trend (and, through the scopes list, every scope's runs, resolutions and generates) in
one request, statement after statement, on a warehouse that auto-stops, inside the client's 30 s. runs=false is the
first paint: the list alone, and 503 warehouse_starting at once while the warehouse starts. The rig is
test_g1e_benchmarks'.
"""

from __future__ import annotations

import dataclasses
import re
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _name, _scope, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_q27h_benchmarks_latest_run import GENERATED_RUN, _card, _run

# The run-side tables: a statement naming one reads runs, their questions, scores or generates.
RUN_TABLES = ("runs", "questions", "scores", "observations", "baselines", "recommendations", "generate_runs")
RESOLUTIONS = "WHERE resolved_assets_json IS NOT NULL"  # the scopes' newest resolutions (the Scopes list's counts)


def _statements(rig) -> list[str]:  # noqa: F811
    """Every statement the warehouse is sent from now on, by its SQL."""
    seen: list[str] = []
    real = store.execute

    def spy(settings, sql, params=None):
        seen.append(sql)
        return real(settings, sql, params)

    rig.monkeypatch.setattr(store, "execute", spy)
    return seen


def _generated_with_a_run(rig):  # noqa: F811
    _scope(rig, benchmark_version=1)
    _run(rig, GENERATED_RUN, _name("finance_revenue", 1), started_at="2026-12-05T09:00:00+00:00",
         scope_id="finance-revenue")
    rig.monkeypatch.setattr(scorecard, "level_strengths",
                            lambda settings, run_ids: {r: _card(0.9) for r in run_ids})


def _reads(sql: str) -> set[str]:
    return {t for t in RUN_TABLES if re.search(rf"\.{t}\b", sql)}


def test_perf2_runs_false_lists_the_same_benchmarks_without_reading_a_run(rig):  # noqa: F811
    _generated_with_a_run(rig)
    rig.monkeypatch.setattr(store, "warehouse_starting", lambda settings: False)
    full = rig.get("/benchmarks", headers=MEMBER)
    assert full.status_code == 200, full.text
    assert full.json()[0]["latest_run"] is not None  # the default still fills the run in

    seen = _statements(rig)
    first = rig.get("/benchmarks?runs=false", headers=MEMBER)
    assert first.status_code == 200, first.text
    lean = first.json()
    assert [b["benchmark_id"] for b in lean] == [b["benchmark_id"] for b in full.json()]
    assert [(b["latest_run"], b["earlier_run"], b["trend"]) for b in lean] == [(None, None, [])] * len(lean)
    assert {k: v for k, v in lean[0].items() if k not in ("latest_run", "earlier_run", "trend")} == \
        {k: v for k, v in full.json()[0].items() if k not in ("latest_run", "earlier_run", "trend")}
    assert seen, "the list reads its rows"
    assert not set().union(*(_reads(sql) for sql in seen)), seen


def test_perf2_the_generated_benchmarks_read_the_scopes_heads_only_on_every_path(rig):  # noqa: F811
    """The list names a generated benchmark from its scope's row and benchmark version; the scopes' runs, resolutions
    and generates were read for it and dropped. Now neither path reads them for the scopes."""
    _generated_with_a_run(rig)
    seen = _statements(rig)
    assert rig.get("/benchmarks", headers=MEMBER).status_code == 200
    assert not any("generate_runs" in _reads(sql) or RESOLUTIONS in sql for sql in seen), seen


def test_perf2_runs_false_answers_503_warehouse_starting_at_once_and_runs_no_statement(rig):  # noqa: F811
    _generated_with_a_run(rig)
    rig.monkeypatch.setattr(store, "warehouse_starting", lambda settings: True)
    seen = _statements(rig)
    response = rig.get("/benchmarks?runs=false", headers=MEMBER)
    assert response.status_code == 503
    assert response.json() == {"detail": "The SQL warehouse is starting. The benchmarks load once it runs.",
                               "code": "warehouse_starting"}
    assert response.headers["Retry-After"] == str(store.WAREHOUSE_RETRY_AFTER_S)
    assert seen == []


def test_perf2_the_default_read_never_asks_the_warehouses_state(rig):  # noqa: F811
    _generated_with_a_run(rig)

    def tripwire(settings):
        raise AssertionError("the default read asked the warehouse's state")

    rig.monkeypatch.setattr(store, "warehouse_starting", tripwire)
    assert rig.get("/benchmarks", headers=MEMBER).status_code == 200


# --- store.warehouse_starting -----------------------------------------------------------------------------------------


class _Client:
    def __init__(self, state: str | None = None, fail: str | None = None):
        self.state, self.fail, self.submitted = state, fail, []
        self.warehouses = SimpleNamespace(get=self._get)
        self.statement_execution = SimpleNamespace(execute_statement=self._submit)

    def _get(self, warehouse_id):
        if self.fail == "get":
            raise RuntimeError("no state")
        return SimpleNamespace(state=SimpleNamespace(value=self.state))

    def _submit(self, **kwargs):
        if self.fail == "submit":
            raise RuntimeError("no start")
        self.submitted.append(kwargs)


@pytest.fixture
def settings(g1e):  # noqa: F811 - the rig's configuration (a warehouse named)
    return load_settings()


@pytest.mark.parametrize(("state", "starting", "asked"), [
    ("RUNNING", False, False),
    ("STARTING", True, False),
    ("STOPPED", True, True),
    ("STOPPING", True, True),
    ("DELETED", False, False),
])
def test_perf2_warehouse_starting_reads_the_state_and_asks_a_stopped_one_to_start(settings, monkeypatch, state, starting, asked):
    client = _Client(state)
    monkeypatch.setattr(store, "get_service_principal_client", lambda: client)
    assert store.warehouse_starting(settings) is starting
    assert client.submitted == ([{"statement": "SELECT 1", "warehouse_id": settings.warehouse_id, "wait_timeout": "0s"}]
                                if asked else [])


@pytest.mark.parametrize("fail", ["get", "submit"])
def test_perf2_warehouse_starting_reads_through_when_it_cant_tell_or_cant_ask(settings, monkeypatch, fail):
    monkeypatch.setattr(store, "get_service_principal_client", lambda: _Client("STOPPED", fail))
    assert store.warehouse_starting(settings) is False


def test_perf2_warehouse_starting_is_false_with_no_warehouse(settings, monkeypatch):
    def tripwire():
        raise AssertionError("no client is needed")

    monkeypatch.setattr(store, "get_service_principal_client", tripwire)
    assert store.warehouse_starting(dataclasses.replace(settings, warehouse_id="")) is False
