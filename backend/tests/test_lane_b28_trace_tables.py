"""(api 1.136): Unity Catalog trace storage by default, in the install's own
engine schema. Setup and access shows whether the app's service principal and the evaluation identity can write and
read MLflow's four trace tables there (explicit MODIFY and SELECT on each table; ALL PRIVILEGES isn't enough), with the
GRANT text; the app never grants. The trace-store probe writes and reads only (no single-trace delete in Unity
Catalog), and a refused connection while it runs is missing at once. The app binds the experiments it creates to the
engine schema. Every workspace call is a fake; synthetic data only."""

from __future__ import annotations

import logging
import time

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import APP_ID, CATALOG, SCHEMA, g1e  # noqa: F401 - a fixture
from backend.tests.test_wi_m2_35_grants import m2  # noqa: F401 - a fixture

APP_ROW = "app_sp.trace_tables.read_write"
EVAL_ROW = "eval_sp.trace_tables.read_write"
TABLES = ("g1e_trace_otel_spans", "g1e_trace_otel_logs", "g1e_trace_otel_metrics", "g1e_trace_otel_annotations")
FOLDER = "/Users/app-sp/genie-one-eval"
TRACE_STORE_CHECK = grants.trace_store_check  # the real one, before the rig puts its fake in its place


def _settings(**change):
    from backend.services.genie_one_eval_settings import EvalSettings

    return EvalSettings(**{"enabled": True, "group": "", "catalog": "cat_a", "schema": "schema_b", "job_id": 1,
                           "warehouse_id": "wh-1", **change})


@pytest.fixture(autouse=True)
def _unbound():
    from genie_one_eval.tracing import experiment

    experiment.reset_for_tests()
    yield
    experiment.reset_for_tests()


def _rows(rig) -> dict[str, dict]:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    return {g["id"]: g for g in response.json()["grants"]}


# --- the app service principal's row ----------------------------------------------------------------------------

def test_b28_the_app_row_follows_the_trace_store_row_and_is_ok_with_modify_and_select_on_each_table(m2):  # noqa: F811
    ids = [g["id"] for g in m2.get("/config?refresh=true").json()["grants"]]
    assert ids.index(APP_ROW) == ids.index("app_sp.trace_store.write") + 1
    row = _rows(m2)[APP_ROW]
    assert (row["status"], row["reason"], row["required"]) == ("ok", None, False)
    assert row["object"] == f"{CATALOG}.{SCHEMA}.g1e_trace_otel_*"
    assert row["privilege"] == "MODIFY, SELECT"
    effective = [c for c in m2.ws.calls if c == "grants.get_effective"]
    assert len(effective) >= len(TABLES)


def test_b28_the_grant_text_names_each_table_with_modify_and_select_for_the_app(m2):  # noqa: F811
    sql = _rows(m2)[APP_ROW]["grant_sql"]
    for table in TABLES:
        assert f"GRANT MODIFY, SELECT ON TABLE `{CATALOG}`.`{SCHEMA}`.`{table}` TO `{APP_ID}`;" in sql
    assert "ALL PRIVILEGES" not in sql


def test_b28_no_trace_table_yet_is_missing_trace_tables_not_created(m2):  # noqa: F811
    m2.ws.trace_tables = set()
    row = _rows(m2)[APP_ROW]
    assert (row["status"], row["reason"]) == ("missing", "trace_tables_not_created")
    assert m2.get("/config?refresh=true").json()["can_start"] is True  # optional: never blocks Start


@pytest.mark.parametrize("held", [
    [("SELECT", None)],                                   # MODIFY missing
    [("MODIFY", None)],                                   # SELECT missing
    [("ALL_PRIVILEGES", None)],                           # ALL PRIVILEGES isn't enough (the docs)
    [("MODIFY", "SCHEMA"), ("SELECT", "SCHEMA")],         # inherited from the schema, not on the table itself
], ids=["no_modify", "no_select", "all_privileges", "inherited"])
def test_b28_a_table_without_explicit_modify_and_select_is_missing_trace_tables_no_grant(m2, held):  # noqa: F811
    m2.ws.table_privileges = {"g1e_trace_otel_logs": {APP_ID: held}}
    row = _rows(m2)[APP_ROW]
    assert (row["status"], row["reason"]) == ("missing", "trace_tables_no_grant")


def test_b28_the_tables_owner_is_ok_without_a_listed_grant(m2):  # noqa: F811
    m2.ws.table_privileges = {t: {APP_ID: []} for t in TABLES}
    m2.ws.table_owner = {t: APP_ID for t in TABLES}
    assert _rows(m2)[APP_ROW]["status"] == "ok"


def test_b28_only_the_tables_that_exist_are_read(m2):  # noqa: F811
    m2.ws.trace_tables = {"g1e_trace_otel_spans"}
    m2.ws.table_privileges = {"g1e_trace_otel_logs": {APP_ID: []}}  # absent, so never read
    assert _rows(m2)[APP_ROW]["status"] == "ok"


@pytest.mark.parametrize("key", ["table_exists", "table_effective"])
def test_b28_a_failed_read_is_unknown(m2, key):  # noqa: F811
    m2.ws.fail.add(key)
    row = _rows(m2)[APP_ROW]
    assert (row["status"], row["reason"]) == ("unknown", None)


def test_b28_the_probes_never_grant(m2):  # noqa: F811
    _rows(m2)
    assert not [c for c in m2.ws.calls if c.startswith("grants.") and c != "grants.get_effective"]
    assert not [c for c in m2.ws.calls if c.startswith("statement:") and "GRANT" in c.upper()]


# --- the evaluation identity's row ------------------------------------------------------------------------------

def _config(rig) -> dict:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    return response.json()


def test_b28i_no_evaluation_principal_row_is_listed_or_named_not_used(m2):  # noqa: F811
    """the eval_sp mode and its trace-table row are removed. A run writes its traces as the app
    service principal, so Setup names only the app's row, the grant a run does need."""
    m2.ws.trace_tables = set()  # the case walk 3 saw read as Not set up
    body = _config(m2)
    assert EVAL_ROW not in {g["id"] for g in body["grants"]}
    assert EVAL_ROW not in {n["id"] for n in body["not_used"]}
    assert APP_ROW in {g["id"] for g in body["grants"]}


def test_b28i_the_app_rows_sentence_says_what_a_run_loses(m2):  # noqa: F811
    row = _rows(m2)["app_sp.trace_tables.read_write"]
    # Setup's sentence: "Until it's granted, these are not evaluable: <needed_for>": what is lost, never a check's name
    assert row["needed_for"] == ["a Right or Wrong on an answer", "the AI checks on evaluation runs"]


# --- the trace-store probe: writes and reads only; a refused connection is missing at once ----------------------

def test_b28_the_real_probe_writes_and_reads_back_and_never_deletes(tmp_path, monkeypatch):
    """MLflow's local store (a tmp dir), never a workspace's: the probe trace stays where it was written."""
    import mlflow

    from genie_one_eval.tracing.experiment import experiment_path

    deleted = []
    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", lambda self, *a, **k: deleted.append(k) or 1)
    previous = mlflow.get_tracking_uri()
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    try:
        experiment_id = mlflow.create_experiment(experiment_path(FOLDER, live.SCOPE),
                                                 artifact_location=(tmp_path / "artifacts").as_uri())
        assert live.trace_store_check(FOLDER) == ("ok", None)
        assert len(mlflow.search_traces(locations=[experiment_id], return_type="list")) == 1
        assert deleted == []
    finally:
        mlflow.set_tracking_uri(previous)


@pytest.fixture
def _plain_records():
    """Log records as logging makes them: an engine diagnostics install earlier in the process withholds every
    urllib3 record as it is made, which this file's watch can't read past."""
    previous = logging.getLogRecordFactory()
    logging.setLogRecordFactory(logging.LogRecord)
    yield
    logging.setLogRecordFactory(previous)


@pytest.mark.usefixtures("_plain_records")
def test_b28_a_refused_connection_while_the_probe_runs_is_missing_at_once():
    """urllib3's retry line for a refused connection, logged while MLflow keeps retrying: the row doesn't wait."""
    def retrying(folder):
        logging.getLogger("urllib3.connectionpool").warning(
            "Retrying (Retry(total=4)) after connection broken by 'NewConnectionError(\"Failed to establish a new "
            "connection: [Errno 111] Connection refused\")': /api/2.0/some/path?sig=SECRET")
        time.sleep(5)
        return True

    started = time.monotonic()
    assert live.trace_store_check(FOLDER, probe=retrying) == ("missing", live.TRACE_STORE_UNREACHABLE)
    assert time.monotonic() - started < 3


@pytest.mark.usefixtures("_plain_records")
def test_b28_the_refusal_watch_counts_and_withholds_the_query_string(caplog):
    live.watch_trace_export()
    seen = live.refused_connections()
    with caplog.at_level(logging.WARNING, logger="urllib3.connectionpool"):
        logging.getLogger("urllib3.connectionpool").warning(
            "Retrying after connection broken by 'NewConnectionError(Connection refused)': /path?sig=SECRET")
    assert live.refused_connections() == seen + 1  # counted before any filter that withholds the line
    assert caplog.text and "SECRET" not in caplog.text


def test_b28_the_probe_binds_the_chat_experiment_from_the_settings(monkeypatch, m2):  # noqa: F811
    seen = []
    monkeypatch.setattr(live, "trace_store_check",
                        lambda folder, *, settings=None, probe=None: seen.append((folder, settings)) or ("ok", None))
    monkeypatch.setattr(grants, "trace_store_check", TRACE_STORE_CHECK)
    _rows(m2)
    assert seen and seen[0][0] == FOLDER and seen[0][1].catalog == CATALOG and seen[0][1].schema == SCHEMA


# --- the app binds what it creates to the engine schema ---------------------------------------------------------

def test_b28_the_app_tells_the_engine_its_schema_and_warehouse(monkeypatch):
    from genie_one_eval.tracing import experiment

    told = []
    monkeypatch.setattr(experiment, "bind_traces_to", lambda *a: told.append(a))
    live.app_traces(_settings())
    assert told == [("cat_a", "schema_b", "wh-1")]


def test_b28_the_chat_experiment_is_made_the_apps_trace_destination(monkeypatch):
    from genie_one_eval.tracing import experiment

    calls = []
    monkeypatch.setattr(experiment, "ensure_experiment", lambda folder, scope: calls.append(("ensure", folder)) or "9")
    monkeypatch.setattr(experiment, "use_for_traces", lambda experiment_id: calls.append(("use", experiment_id)))
    assert live.chat_experiment(FOLDER) == "9"
    assert calls == [("ensure", FOLDER), ("use", "9")]


def test_b28_a_benchmarks_experiment_is_bound_too(monkeypatch):
    from backend.services import genie_one_eval_benchmarks as benchmarks
    from genie_one_eval.tracing import experiment

    calls = []
    monkeypatch.setattr(experiment, "bind_traces_to", lambda *a: calls.append(("bind", a)))
    monkeypatch.setattr(experiment, "ensure_experiment", lambda folder, key: calls.append(("ensure", folder, key)) or "7")
    assert benchmarks._experiment(_settings(experiment_folder=FOLDER), "scope-key") == "7"
    assert calls == [("bind", ("cat_a", "schema_b", "wh-1")), ("ensure", FOLDER, "scope-key")]
