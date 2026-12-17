""", revised by L2c : Setup's trace row says what is true once
the table is readable (app_sp.trace_table.select). Readable is the LIMIT 0 read as the app service principal. What arrived
is the newest run's record (runs.config_json.preflight.trace_arrival, which the grade writes from the view it read), so
Setup reads no view: the row says "not checked yet" before any run has recorded one. Plain words; no environment variable
name in user text; the statements say the admin needs SELECT on the trace table itself. Every SDK call is a fake."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the fixture m2 requests
from backend.tests.test_wi_m3_26_trace_table_setup import REFUSED, STATEMENT, TABLE, _row, m2  # noqa: F401

ROW = "app_sp.trace_table.select"
OBSERVED = "2026-12-09T23:10:00+00:00"


def _run(run_id: str, arrival, started: str = "2026-12-10T09:00:00") -> dict:
    """One run row as the store's preflight reader gives it: its config_json names the record."""
    preflight = {} if arrival is None else {"trace_arrival": arrival}
    return {"run_id": run_id, "started_at": started, "config_json": json.dumps({"preflight": preflight})}


def _arrival(turn_seen: bool, observed_at: str | None = OBSERVED, table: str = TABLE) -> dict:
    return {"table": table, "observed_at": observed_at, "turn_seen": turn_seen}


def _records(monkeypatch, rows: list[dict]) -> None:
    monkeypatch.setattr(store, "recent_preflight_records",
                        lambda settings, key: iter(rows if key == "trace_arrival" else []))


def test_l2c_the_row_reads_the_newest_runs_record_and_scans_no_view(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-2", _arrival(True))])
    row = _row(m2)
    assert row["status"] == "ok"
    assert row["reason"] == "trace_turn_arrived"
    assert row["observed_at"].startswith(OBSERVED[:19])
    assert not any("max(time)" in call.lower() for call in m2.ws.calls), "Setup's row reads no view"


def test_l2c_spans_arrived_but_no_turn_says_so(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-2", _arrival(False))])
    row = _row(m2)
    assert row["status"] == "ok"
    assert row["reason"] == "trace_no_turn_arrived"
    assert row["observed_at"].startswith(OBSERVED[:19])


def test_l2c_no_span_of_the_engines_asks_in_the_newest_record(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-2", _arrival(False, observed_at=None))])
    row = _row(m2)
    assert row["status"] == "ok"  # readable is still true
    assert row["reason"] == "trace_no_span_arrived"
    assert row["observed_at"] is None


def test_l2c_before_any_run_the_row_says_not_checked_yet(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [])
    row = _row(m2)
    assert row["status"] == "ok"
    assert row["reason"] == "trace_arrival_not_checked"
    assert row["observed_at"] is None


def test_l2c_a_newer_run_with_no_record_is_passed_over_for_the_one_that_has_it(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-3", None, "2026-12-10T10:00:00"), _run("run-2", _arrival(True))])
    row = _row(m2)
    assert row["reason"] == "trace_turn_arrived" and row["observed_at"].startswith(OBSERVED[:19])


def test_l2c_a_record_for_another_table_is_not_this_tables_arrival(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-2", _arrival(True, table="other.schema.elsewhere"))])
    row = _row(m2)
    assert row["reason"] == "trace_arrival_not_checked"


def test_l2c_a_malformed_newest_record_says_unread_and_never_an_older_one(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    _records(monkeypatch, [_run("run-2", {"table": TABLE, "observed_at": OBSERVED, "turn_seen": "yes"}),
                           _run("run-1", _arrival(True))])
    row = _row(m2)
    assert row["status"] == "ok"
    assert row["reason"] == "trace_arrival_unread"
    assert row["observed_at"] is None


def test_l2c_an_unreadable_table_reads_no_record(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    m2.ws.statement_results[f"SELECT 1 FROM {TABLE} LIMIT 0"] = ("FAILED", REFUSED)
    _records(monkeypatch, [_run("run-2", _arrival(True))])
    row = _row(m2)
    assert row["status"] != "ok"
    assert row["observed_at"] is None


def test_l2c_an_unset_row_names_no_environment_variable(m2, monkeypatch):
    monkeypatch.delenv("G1E_TRACE_TABLE", raising=False)
    row = _row(m2)
    assert row["status"] == "not_configured"
    assert "G1E" not in row["object"] and "G1E" not in row["grant_sql"]


def test_l2c_the_statements_say_the_admin_needs_select_on_the_trace_table(m2, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", TABLE)
    m2.ws.statement_results[STATEMENT] = ("FAILED", REFUSED)
    sql = _row(m2)["grant_sql"]
    assert "the admin needs SELECT on the trace table itself" in sql
    assert "the app needs SELECT on the view only" in sql
