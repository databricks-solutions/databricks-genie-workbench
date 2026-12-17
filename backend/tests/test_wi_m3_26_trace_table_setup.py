"""The Setup row for the unified trace table (api 1.159, app_sp.trace_table.select).

Empty, unpatched or malformed G1E_TRACE_TABLE is off: nothing is probed and the row reads not_configured. Set, the row
reads the table as the app service principal with one LIMIT 0 read: ok, or missing with the GRANT text for the table's
owner (the app never grants). Every SDK call is a fake (backend/tests/_g1e_fakes.py)."""

from __future__ import annotations

import dataclasses

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_settings as settings_mod
from backend.tests._g1e_fakes import (
    g1e,  # noqa: F401 - the fixture, requested by name below
)

ROW = "app_sp.trace_table.select"
TABLE = "synthetic_catalog.synthetic_schema.unified_trace"
STATEMENT = f"SELECT 1 FROM {TABLE} LIMIT 0"
REFUSED = "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT on table"


@pytest.fixture
def m2(g1e):  # noqa: F811 - the imported fixture, requested here
    """An install (the job declares the parameters); the trace table is set per test."""
    g1e.ws.declare_m2()
    g1e.monkeypatch.setenv("G1E_EVAL_SECRET_SCOPE", "eval-secret-scope")
    g1e.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", "/Users/app-sp/genie-one-eval")
    return g1e


def _row(rig) -> dict:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    [row] = [g for g in response.json()["grants"] if g["id"] == ROW]
    return row


def test_wi_m3_26_unset_is_not_configured_and_nothing_is_read(m2, monkeypatch):
    monkeypatch.delenv("G1E_TRACE_TABLE", raising=False)
    row = _row(m2)
    assert row["status"] == "not_configured"
    assert row["required"] is False
    assert not any(c.startswith("statement:") and TABLE in c for c in m2.ws.calls)  # nothing read
    assert "G1E" not in row["grant_sql"]  # (api 1.197): the words name the setting, not an environment variable


@pytest.mark.parametrize("value", ["__G1E_TRACE_TABLE__", "not_a_three_part_name", "a.b.c d", "a.b.c.d"])
def test_wi_m3_26_placeholder_or_malformed_is_off(m2, monkeypatch, value):
    monkeypatch.setenv("G1E_TRACE_TABLE", value)
    assert settings_mod.load_settings().trace_table is None
    assert _row(m2)["status"] == "not_configured"


def test_wi_m3_26_a_set_table_is_read_once_as_the_app_sp_and_is_ok(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    assert settings_mod.load_settings().trace_table == TABLE
    row = _row(m2)
    assert row["status"] == "ok"
    assert row["object"] == TABLE
    assert f"statement:{STATEMENT}" in m2.ws.calls


def test_wi_m3_26_a_refused_read_is_missing_and_shows_the_grant_for_the_owner(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    m2.ws.statement_results[STATEMENT] = ("FAILED", REFUSED)
    row = _row(m2)
    assert row["status"] == "missing"
    sql = row["grant_sql"]
    assert "GRANT USE CATALOG ON CATALOG `synthetic_catalog`" in sql
    assert "GRANT USE SCHEMA ON SCHEMA `synthetic_catalog`.`synthetic_schema`" in sql
    assert "GRANT SELECT ON VIEW `synthetic_catalog`.`synthetic_schema`.`unified_trace`" in sql  # the default: a view
    assert "reads only those" in sql and "every span on it" in sql  # the trade-off, in words: a view, not the whole table
    assert "owner's rights" in sql  # the view runs with its owner's rights; the app needs SELECT on the view only


def test_wi_m3_26_an_undecided_read_is_never_ok(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    m2.ws.statement_results[STATEMENT] = ("FAILED", "[TIMEOUT] something else entirely")
    assert _row(m2)["status"] != "ok"


def test_wi_m3_26_only_the_trace_row_may_report_not_configured():
    other = next(s for s in grants.GRANTS if s.id == "app_sp.system_access_audit.select")
    settings = settings_mod.EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="w")
    ctx = grants.ProbeContext(settings=settings, ws=None, app_id="")
    spoofed = dataclasses.replace(other, probe=lambda c: grants.NOT_CONFIGURED)
    assert grants._run_probe(spoofed, ctx).status == grants.UNKNOWN
    trace = next(s for s in grants.GRANTS if s.id == ROW)
    assert trace.object(settings) == grants.TRACE_TABLE_UNSET
    assert trace.grant_sql(dataclasses.replace(settings, trace_table=TABLE), "") .count("GRANT SELECT") == 1
