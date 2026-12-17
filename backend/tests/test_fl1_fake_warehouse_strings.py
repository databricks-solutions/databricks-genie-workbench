"""The rig's fake warehouse keeps a STRING column's text as text, as Databricks does.

The intermittent full-suite failure of tests/journeys/test_chat_journey.py (GET /runs/{run_id} answering 502
"Reading the run failed: ValidationError") was RunSummary refusing question_set_version=75761569, an int: the run's
pinned digest is random hex, and when every character came out a decimal digit, SQLite's NUMERIC affinity (a column
declared STRING is neither TEXT, CHAR nor CLOB, so it is NUMERIC) stored the text '75761569' as the integer. The real
warehouse returns a STRING column's value as text (store._convert converts only the INT, FLOAT and BOOLEAN types),
so only the fake changed the value. Each of the fake's DDL paths is pinned here, and the run read end to end.
Synthetic data only."""

from __future__ import annotations

from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import ADMIN, RUN_A, FakeWarehouse, g1e  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run, insert_score

DIGITS = "75761569"  # a hex digest whose eight characters are all decimal digits


def test_fl1_a_contract_tables_string_column_reads_an_all_digit_value_as_text(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables("runs")
    insert_run(wh, RUN_A, version=DIGITS)
    (row,) = wh(load_settings(), f"SELECT question_set_version FROM {load_settings().table('runs')}")
    assert row["question_set_version"] == DIGITS


def test_fl1_the_job_tables_and_the_v1_runs_table_keep_text_too():
    wh = FakeWarehouse()
    wh.create_job_tables()
    wh.create_runs_table()
    wh.insert("questions", run_id="r1", question_id="1001", kind="target", question="Q?")
    wh.insert("runs", run_id="r1", question_set_ref="ref", question_set_version=DIGITS, status="succeeded",
              triggered_by="admin@example.com", eval_identity="app", repeats=1,
              started_at="2026-10-29T10:00:00+00:00")
    assert wh.rows("questions")[0]["question_id"] == "1001"
    assert wh.rows("runs")[0]["question_set_version"] == DIGITS


def test_fl1_a_table_the_app_creates_through_the_warehouse_keeps_text(g1e):  # noqa: F811
    settings = load_settings()
    table = settings.table("fl1_probe")
    g1e.warehouse(settings, f"CREATE TABLE IF NOT EXISTS {table} (name STRING NOT NULL, n INT)")
    g1e.warehouse(settings, f"INSERT INTO {table} (name, n) VALUES (:name, :n)", {"name": DIGITS, "n": 3})
    (row,) = g1e.warehouse(settings, f"SELECT name, n FROM {table}")
    assert (row["name"], row["n"]) == (DIGITS, 3)


def test_fl1_a_validation_failure_is_logged_with_its_first_error_type_and_location_never_its_value(
        g1e, monkeypatch, caplog):  # noqa: F811
    """The router's 502 log names the first error's type and location for a ValidationError (the class alone hid
    this one), never the input value or an upstream message; the response still names the class only."""
    import logging

    from pydantic import BaseModel

    from backend.services import genie_one_eval_results as results

    class Summary(BaseModel):
        run_id: str
        question_set_version: str

    def bad_detail(*args, **kwargs):
        Summary.model_validate({"run_id": "secret-run-value", "question_set_version": 75761569})

    monkeypatch.setattr(results, "run_detail", bad_detail)
    with caplog.at_level(logging.WARNING, logger="backend.routers.genie_one_eval"):
        response = g1e.get(f"/runs/{RUN_A}", headers=ADMIN)
    assert (response.status_code, response.json()["detail"]) == (502, "Reading the run failed: ValidationError")
    (line,) = [r.getMessage() for r in caplog.records if "Reading the run failed" in r.getMessage()]
    assert "ValidationError" in line and "string_type at question_set_version" in line, line
    assert "75761569" not in line and "secret-run-value" not in line, line


def test_fl1_a_run_whose_pinned_version_is_all_digits_reads_back_200(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A, version=DIGITS)
    insert_questions(wh, RUN_A, ["q1"])
    insert_score(wh, RUN_A, "q1", "rows_match", "pass")
    detail = g1e.get(f"/runs/{RUN_A}", headers=ADMIN)
    assert detail.status_code == 200, detail.text
    assert detail.json()["run"]["question_set_version"] == DIGITS
