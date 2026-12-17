"""TS-1 (api 1.194, uc 1.74): the trace table setting from the app. GET and PUT
/settings/trace-table read and save the newest app_settings row (genie_one_eval.app_settings, the one rule the engine
and Setup read too); app.yaml's G1E_TRACE_TABLE is used once, then the row wins; a cleared setting is off; a table whose
filtered view isn't readable shows its statements in the setting and in Setup's row; an admin's run-as-me runs them as
the admin and logs the run in grant_runs. Synthetic names only."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_grant_runs as grant_runs
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_trace_setting as trace_setting
from backend.tests._g1e_fakes import ADMIN, MEMBER, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture

URL = "/settings/trace-table"
API = "api/openapi.yaml"
TABLE = "main.demo.trace_spans"
VIEW_SQL_NAME = "`main`.`genie_one_eval`.`g1e_genie_one_trace`"


@pytest.fixture
def rig(g1e, monkeypatch):  # noqa: F811
    g1e.warehouse.create_contract_tables("app_settings", "grant_runs")
    trace_setting.clear_cache()
    yield g1e
    trace_setting.clear_cache()


def _get(rig):
    response = rig.get(URL)
    assert response.status_code == 200, response.text
    validate_against(contract(API), "TraceTableSetting", response.json())
    return response.json()


def _put(rig, value, headers=ADMIN):
    return rig.client.put(f"/api/genie-one-eval{URL}", json={"trace_table": value}, headers=headers)


def _rows(rig):
    return rig.warehouse.rows("app_settings")


def test_ts1_app_yamls_value_is_used_once_then_the_row_wins(rig, monkeypatch):
    monkeypatch.setenv("G1E_TRACE_TABLE", "main.genie_one_eval.g1e_genie_one_trace")
    first = _get(rig)
    assert (first["reads"], first["source"]) == ("main.genie_one_eval.g1e_genie_one_trace", "app_yaml")
    assert [r["source"] for r in _rows(rig)] == ["app_yaml"]  # saved once

    monkeypatch.setenv("G1E_TRACE_TABLE", "main.other.trace_view")
    trace_setting.clear_cache()
    again = _get(rig)
    assert again["reads"] == "main.genie_one_eval.g1e_genie_one_trace"  # the row wins over app.yaml from now on
    assert len(_rows(rig)) == 1


def test_ts1_save_writes_a_row_and_the_next_run_reads_the_new_table(rig):
    response = _put(rig, TABLE)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract(API), "TraceTableSetting", body)
    assert (body["trace_table"], body["reads"], body["source"]) == (TABLE, "main.genie_one_eval.g1e_genie_one_trace",
                                                                    "app")
    assert body["check"] is not None and body["check"]["id"] == "app_sp.trace_table.select"  # re-probed on save
    # the next run's grade reads the same row through the engine's one rule
    from genie_one_eval import app_settings as app

    assert app.newest(_rows(rig))["reads"] == "main.genie_one_eval.g1e_genie_one_trace"
    assert _get(rig)["reads"] == "main.genie_one_eval.g1e_genie_one_trace"


def test_ts1_clearing_turns_the_trace_path_off_and_setup_reads_not_configured(rig):
    assert _put(rig, TABLE).status_code == 200
    cleared = _put(rig, None)
    assert cleared.status_code == 200, cleared.text
    assert (cleared.json()["trace_table"], cleared.json()["reads"]) == (None, None)
    assert cleared.json()["check"]["status"] == "not_configured"
    from genie_one_eval import app_settings as app

    assert app.newest(_rows(rig))["reads"] is None  # the next run's grade: off, the system-table fallback carries on


def _view_missing(rig):
    for name in (VIEW_SQL_NAME, "main.genie_one_eval.g1e_genie_one_trace"):
        rig.ws.statement_results[f"SELECT 1 FROM {name} LIMIT 0"] = (
            "FAILED", "[TABLE_OR_VIEW_NOT_FOUND] The view cannot be found.")


def test_ts1_a_table_whose_view_is_missing_shows_its_statements_in_the_setting_and_in_setup(rig):
    _view_missing(rig)
    body = _put(rig, TABLE).json()
    kinds = [s["kind"] for s in body["statements"]]
    assert kinds == ["observations_select", "create_view", "use_catalog", "use_schema", "select_view"]
    create = next(s["sql"] for s in body["statements"] if s["kind"] == "create_view")
    assert create.startswith(f"CREATE OR REPLACE VIEW {VIEW_SQL_NAME}") and "`main`.`demo`.`trace_spans`" in create
    config = rig.get("/config").json()
    [row] = [g for g in config["grants"] if g["id"] == "app_sp.trace_table.select"]
    assert row["object"] == "main.genie_one_eval.g1e_genie_one_trace"
    assert "CREATE OR REPLACE VIEW" in row["grant_sql"] and "GRANT SELECT ON VIEW" in row["grant_sql"]


class Person:
    """The admin's own Statement Execution API (run-as-me): every statement it ran."""

    def __init__(self):
        self.ran: list[str] = []

    def execute_statement(self, statement, warehouse_id, **kwargs):
        self.ran.append(statement)
        return SimpleNamespace(statement_id=f"st-{len(self.ran)}",
                               status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None))

    def get_statement(self, statement_id):
        raise AssertionError("every outcome is final at once")


def test_ts1_an_admins_run_as_me_creates_the_view_and_grant_and_logs_the_run(rig, monkeypatch):
    monkeypatch.setenv(grant_runs.ENV_SWITCH, "true")
    person = Person()
    monkeypatch.setattr(scopes, "_user_client", lambda: SimpleNamespace(statement_execution=person))
    _view_missing(rig)  # the view isn't there yet: its statements are offered
    statements = _put(rig, TABLE).json()["statements"]
    assert statements
    response = rig.post(f"{URL}/grants/run", json={"statement_ids": [s["id"] for s in statements]})
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract(API), "TraceTableGrantRun", body)
    assert [r["status"] for r in body["results"]] == ["done"] * len(statements)
    assert any(sql.startswith("CREATE OR REPLACE VIEW") for sql in person.ran)  # as the admin, never the app SP
    assert any(sql.startswith("GRANT SELECT ON VIEW") for sql in person.ran)
    [logged] = rig.warehouse.rows("grant_runs")
    assert (logged["scope_id"], logged["scope_version"], logged["run_by"]) == (
        "app_settings.trace_table", 0, "admin@example.com")
    assert len(json.loads(logged["statements_json"])) == len(statements) and body["logged"] is True


def test_ts1_run_as_me_runs_only_the_statements_the_app_generated(rig, monkeypatch):
    monkeypatch.setenv(grant_runs.ENV_SWITCH, "true")
    monkeypatch.setattr(scopes, "_user_client", lambda: SimpleNamespace(statement_execution=Person()))
    _put(rig, TABLE)
    response = rig.post(f"{URL}/grants/run", json={"statement_ids": ["0123456789abcdef"]})
    assert response.status_code == 422 and response.json()["code"] == "statement_not_generated"
    assert rig.warehouse.rows("grant_runs") == []


def test_ts1_only_an_admin_saves_and_a_bad_name_is_422(rig):
    assert _put(rig, TABLE, headers=MEMBER).status_code == 403
    bad = _put(rig, "main.demo")
    assert bad.status_code == 422 and bad.json()["code"] == "invalid_trace_table"
    assert _rows(rig) == []
