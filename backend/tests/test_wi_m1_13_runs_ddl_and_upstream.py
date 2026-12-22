""", contracts 1.1: the router's one DDL statement, and 502 Upstream responses.

uc/genie_one_eval.yaml 1.1: the router may issue exactly one DDL statement, a bootstrap
CREATE TABLE IF NOT EXISTS for ``runs`` with exactly the contract's columns; it never
alters a table or creates another. api/openapi.yaml 1.1: a failed Databricks call is a
502 with ErrorResponse on five routes, never on GET /config.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.routers import genie_one_eval as genie_one_eval_router
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    QS_DIR,
    RUN_A,
    contract,
    g1e,
    seed_completed_run,
    validate_against,
)

START = {"question_set_ref": f"{QS_DIR}/finance.yaml"}
_DDL = re.compile(r"^\s*(CREATE|ALTER|DROP|REPLACE|TRUNCATE|COMMENT)\b", re.I)

# The routes that call Databricks for their answer, as (method, contract path, test path).
UPSTREAM_ROUTES = (
    ("get", "/api/genie-one-eval/question-sets", "/question-sets"),
    ("get", "/api/genie-one-eval/runs", "/runs"),
    ("post", "/api/genie-one-eval/runs", "/runs"),
    ("get", "/api/genie-one-eval/runs/{run_id}", f"/runs/{RUN_A}"),
    ("get", "/api/genie-one-eval/runs/{run_id}/progress", f"/runs/{RUN_A}/progress"),
)

# Unmarked routes that declare 502, each exercised in its own module's tests.
OTHER_UPSTREAM_ROUTES = {
    # (api 1.158): the picker's named-group check reads the group through the person's token and the app's
    # directory; its 502 is tested in backend/tests/test_h1c_a_asking_group.py
    ("get", "/api/genie-one-eval/groups/check"),
    # (api 1.231): the picker's list reads the caller's groups from the directory; its 502 is tested in
    # backend/tests/test_my_groups.py
    ("get", "/api/genie-one-eval/groups/mine"),
    # (ID-4 item 2): the start's asking group reads the group's rule set; its 502 is tested in
    # backend/tests/test_h1c_a_asking_group.py
    ("get", "/api/genie-one-eval/asking-group"),
    # The run as the person; a failure to read the scope's access is 502 (the error's class
    # only), tested in backend/tests/test_lane_h1d_grants_as_me.py
    ("post", "/api/genie-one-eval/scopes/{scope_id}/access/grants/run"),
    # api 1.194: the trace table setting reads and writes the engine schema's app_settings,
    # and its run goes through the warehouse; each failure is 502 naming its class (backend/tests/test_ts1_trace_setting.py)
    ("get", "/api/genie-one-eval/settings/trace-table"),
    ("put", "/api/genie-one-eval/settings/trace-table"),
    ("post", "/api/genie-one-eval/settings/trace-table/grants/run"),
    # SU-1 (b, api 1.206): the default asking group's setting (app_settings through the warehouse); a failed read is a 502
    ("get", "/api/genie-one-eval/settings/default-asking-group"),
    ("put", "/api/genie-one-eval/settings/default-asking-group"),
    # api 1.221: Eval Advisor cancel calls the Agent mode cancel endpoint on the caller's OBO token; 502 tested in backend/tests/test_review_durable_reservations.py
    ("post", "/api/genie-one-eval/chat/review/sessions/{session_id}/turns/{turn_id}/cancel"),
    # api 1.122: a live answer read back from the stored observation; a store read failure is 502 naming its class
    ("get", "/api/genie-one-eval/ask/{ref}"),
    # Save writes its benchmark's MLflow version (test_g1e_benchmarks, the failed MLflow write)
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/save"),
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/target"),  # Reads the target's version
    # Accept_answer reads the verdict from MLflow (drafts.accept_resolver maps its failure to 502)
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/edits"),
    # The registry reads the warehouse and MLflow; a failure is 502 naming the step and the class
    ("get", "/api/genie-one-eval/benchmarks"),
    ("post", "/api/genie-one-eval/benchmarks"),
    ("get", "/api/genie-one-eval/benchmarks/{benchmark_id}/versions"),
    ("get", "/api/genie-one-eval/benchmarks/{benchmark_id}/versions/{n}/items"),
    # api 1.116: tools-seen reads the warehouse; a failure is 502 naming the step and the class
    ("get", "/api/genie-one-eval/tools-seen"),
    # api 1.90: the verdict's MLflow write can fail; the 502 names the step and the class
    # (test_genie_one_eval_live_ask.py::test_l3_b24, the route; test_l3_b22, the service's mapping)
    ("post", "/api/genie-one-eval/ask/{ref}/verdict"),
    # api 1.92: the read-back's MLflow read can fail; the same 502 (test_genie_one_eval_run_verdicts.py,
    # test_v_s_the_read_back_route_names_a_read_failure_as_a_502_without_the_message)
    ("get", "/api/genie-one-eval/ask/{ref}/verdict"),
    # api 1.98: the run list's MLflow and run reads can fail; the same 502s (test_lane_q3_run_verdicts.py,
    # test_q3_k_the_route_names_an_mlflow_failure_as_a_502_without_the_message)
    ("get", "/api/genie-one-eval/runs/{run_id}/verdicts"),
}

# ── the runs bootstrap ────────────────────────────────────────────────────────
# uc 1.1 and 1.16: the bootstrap uses exactly the v1 runs columns. Until 1.16 those were
# the contract's whole list; 1.16 appends scope_id, scope_version and benchmark_version,
# which prepare fills, never the router. So the v1 columns are pinned here, and the
# contract must keep them as an unchanged prefix with every later column nullable.

V1_RUNS_COLUMNS = (
    ("run_id", "STRING", False), ("scope", "STRING", True), ("question_set_ref", "STRING", False),
    ("question_set_version", "STRING", True), ("status", "STRING", False),
    ("phase", "STRING", True), ("triggered_by", "STRING", False),
    ("eval_identity", "STRING", False), ("repeats", "INT", False),
    ("config_json", "STRING", True), ("job_run_id", "BIGINT", True),
    ("mlflow_experiment_id", "STRING", True), ("mlflow_run_id", "STRING", True),
    ("started_at", "TIMESTAMP", False), ("finished_at", "TIMESTAMP", True),
    ("cost_json", "STRING", True), ("error", "STRING", True),
)


def _contract_runs_columns() -> list[tuple[str, str, bool]]:
    runs = next(t for t in contract("uc/genie_one_eval.yaml")["tables"] if t["name"] == "runs")
    return [(c["name"], c["type"], c["nullable"]) for c in runs["columns"]]


def test_wi_m1_13_runs_ddl_columns_equal_the_uc_contract():
    columns = _contract_runs_columns()
    assert tuple(columns[:len(V1_RUNS_COLUMNS)]) == V1_RUNS_COLUMNS  # never changed
    assert all(nullable for _, _, nullable in columns[len(V1_RUNS_COLUMNS):])  # appended
    assert store.RUNS_COLUMNS == V1_RUNS_COLUMNS


def test_wi_m1_13_runs_ddl_statement_is_exactly_the_contract_columns(g1e):
    assert g1e.post("/runs", json=START).status_code == 200

    [ddl] = [s for s in g1e.warehouse.statements if _DDL.match(s)]
    match = re.fullmatch(r"CREATE TABLE IF NOT EXISTS runs \((.*)\)", ddl)
    assert match, ddl
    columns = [c.strip() for c in match.group(1).split(",")]
    assert columns == [
        f"{name} {kind}{'' if nullable else ' NOT NULL'}" for name, kind, nullable in V1_RUNS_COLUMNS]


def test_wi_m1_13_router_issues_no_other_ddl(g1e):
    seed_completed_run(g1e.warehouse)  # every table exists, as after a first run

    g1e.post("/runs", json=START)
    g1e.post("/runs", json=START)
    for path in ("/config", "/question-sets", "/runs", f"/runs/{RUN_A}", f"/runs/{RUN_A}/progress"):
        g1e.get(path)

    ddl = [s for s in g1e.warehouse.statements if _DDL.match(s)]
    assert ddl == [ddl[0]]
    assert ddl[0].startswith("CREATE TABLE IF NOT EXISTS runs (")
    writes = {s.split()[0].upper() for s in g1e.warehouse.statements if not _DDL.match(s)}
    assert writes <= {"SELECT", "INSERT", "UPDATE"}
    assert all(" runs " in f" {s} " for s in g1e.warehouse.statements
               if s.split()[0].upper() in {"INSERT", "UPDATE"})


# ── 502 Upstream ──────────────────────────────────────────────────────────────

def _break_the_warehouse(rig):
    def failing(*args, **kwargs):
        raise store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] warehouse refused")
    rig.monkeypatch.setattr(store, "execute", failing)


@pytest.mark.parametrize(("method", "contract_path", "path"), UPSTREAM_ROUTES,
                         ids=[f"{m.upper()} {p}" for m, p, _ in UPSTREAM_ROUTES])
def test_wi_m1_13_failed_databricks_call_is_502_error_response(g1e, method, contract_path, path):
    if path == "/question-sets":
        g1e.ws.deny.add("volume_list")
    else:
        _break_the_warehouse(g1e)

    response = getattr(g1e, method)(path, json=START) if method == "post" else g1e.get(path)

    assert response.status_code == 502, response.text
    body = response.json()
    assert set(body) == {"detail"} and isinstance(body["detail"], str) and body["detail"]
    validate_against(contract("api/openapi.yaml"), "ErrorResponse", body)


TOKEN = "da" + "pi" + "f0e1d2c3" * 4
UPSTREAM = ("PERMISSION_DENIED: User someone@example.test does not have SELECT on table "
            f"main.sales.orders. host=https://adb-0.example.test token={TOKEN}")
LEAKS = ("someone@example.test", "main.sales.orders", "example.test", TOKEN, "PERMISSION_DENIED")
STEP_AND_CLASS = re.compile(r"[A-Z][A-Za-z_ ]* failed: [A-Z][A-Za-z]{0,63}")


def _leaky(rig, path):
    """Every Databricks call the route makes raises with UPSTREAM as its message."""
    if path == "/question-sets":
        def listing(*args, **kwargs):
            raise RuntimeError(UPSTREAM)
        rig.monkeypatch.setattr(question_sets, "list_question_sets", listing)
    else:
        def failing(*args, **kwargs):
            raise store.StatementError(UPSTREAM)
        rig.monkeypatch.setattr(store, "execute", failing)


def _no_leak(text: str) -> None:
    assert not [leak for leak in LEAKS if leak in text], text


@pytest.mark.parametrize(("method", "contract_path", "path"), UPSTREAM_ROUTES,
                         ids=[f"{m.upper()} {p}" for m, p, _ in UPSTREAM_ROUTES])
def test_wi_m1_13_a_502_names_the_step_and_the_class_never_the_message(g1e, caplog, method, contract_path,
                                                                        path):
    """Upstream text never reaches a reply or a log: the detail and every log line carry the step and
    the failure's class only (`_persona_upstream`'s form)."""
    _leaky(g1e, path)
    caplog.set_level(logging.DEBUG)

    response = getattr(g1e, method)(path, json=START) if method == "post" else g1e.get(path)

    assert response.status_code == 502, response.text
    detail = response.json()["detail"]
    assert STEP_AND_CLASS.fullmatch(detail), detail
    _no_leak(detail)
    _no_leak(caplog.text)
    assert "Error" in caplog.text  # the failure is still logged, by its class


def test_wi_m1_13_a_failed_start_logs_and_answers_only_classes(g1e, caplog):
    """The start path: run_now fails, then marking the row fails too; then a started job whose
    job run ID can't be recorded. No message in the 502, the row or any log line."""
    def start(*args, **kwargs):
        raise RuntimeError(UPSTREAM)

    def unwritable(*args, **kwargs):
        raise store.StatementError(UPSTREAM)

    caplog.set_level(logging.DEBUG)
    g1e.monkeypatch.setattr(jobs, "start_run", start)
    g1e.monkeypatch.setattr(store, "mark_run_failed", unwritable)
    response = g1e.post("/runs", json=START)
    assert response.status_code == 502 and response.json()["detail"] == "Starting the job failed: RuntimeError"

    g1e.monkeypatch.setattr(jobs, "start_run", lambda *args, **kwargs: 77)
    g1e.monkeypatch.setattr(store, "set_job_run_id", unwritable)
    assert g1e.post("/runs", json=START).status_code == 200
    _no_leak(caplog.text)
    assert "StatementError" in caplog.text


@pytest.mark.parametrize("exc", [
    RuntimeError(UPSTREAM), store.StatementError(UPSTREAM), PermissionError(UPSTREAM),
    OSError(UPSTREAM), ValueError(UPSTREAM)], ids=lambda e: type(e).__name__)
def test_wi_m1_13_the_upstream_helper_keeps_only_the_class(caplog, exc):
    caplog.set_level(logging.DEBUG)
    try:  # called while handling the failure, as every route calls it
        raise exc
    except Exception as caught:  # noqa: BLE001
        error = genie_one_eval_router._upstream_error("Reading runs", caught)
    assert (error.status_code, error.detail) == (502, f"Reading runs failed: {type(exc).__name__}")
    _no_leak(caplog.text)


def test_wi_m1_13_the_router_and_its_services_log_no_traceback():
    """A traceback carries the upstream message into the log; the router and the Genie One Eval
    services never ask for one (the diagnostics module clears them, and is the one exception)."""
    router = Path(genie_one_eval_router.__file__)
    files = [router, *sorted((router.parents[1] / "services").glob("genie_one_eval_*.py"))]
    asks = [f.name for f in files if f.name != "genie_one_eval_diagnostics.py" and "exc_info" in f.read_text()]
    assert len(files) > 10 and asks == []
    assert "str(exc)[" not in router.read_text()


@pytest.mark.parametrize("call", ["declared_parameters", "workspace_host", "phase_statuses"])
def test_wi_m1_13_the_jobs_fallbacks_log_only_the_class(monkeypatch, caplog, call):
    def failing(*args, **kwargs):
        raise RuntimeError(UPSTREAM)

    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(jobs, "get_service_principal_client", failing)
    monkeypatch.setattr(jobs, "get_databricks_host", failing)
    if call == "declared_parameters":
        assert jobs.declared_parameters(SimpleNamespace(job_id=1)) is None
    elif call == "workspace_host":
        assert jobs.workspace_host() is None
    else:
        jobs.phase_statuses(77, status="running", phase="ask")
    _no_leak(caplog.text)
    assert "RuntimeError" in caplog.text


def test_wi_m1_13_an_unreadable_question_set_logs_only_the_class(g1e, caplog):
    def download(*args, **kwargs):
        raise RuntimeError(UPSTREAM)

    caplog.set_level(logging.DEBUG)
    g1e.ws.files_content[f"{QS_DIR}/finance.yaml"] = b"name: finance\n"
    g1e.monkeypatch.setattr(g1e.ws.files, "download", download)
    response = g1e.get("/question-sets")
    assert response.status_code == 200, response.text
    _no_leak(response.text)
    _no_leak(caplog.text)
    assert "file: could not be read (RuntimeError)" in response.text


def test_wi_m1_13_start_failure_marks_the_row_failed_with_start_prefix(g1e):
    g1e.ws.fail.add("run_now")

    response = g1e.post("/runs", json=START)

    assert response.status_code == 502
    [row] = g1e.warehouse.rows("runs")
    assert row["status"] == "failed"
    assert re.fullmatch(r"start: .+", row["error"])
    # A retry is safe: a new run, a new row, the failed one untouched.
    g1e.ws.fail.discard("run_now")
    assert g1e.post("/runs", json=START).status_code == 200
    assert sorted(r["status"] for r in g1e.warehouse.rows("runs")) == ["failed", "queued"]


def test_wi_m1_13_config_never_returns_502(g1e):
    _break_the_warehouse(g1e)
    g1e.ws.fail.update({"catalog", "system", "schema_effective", "volume_list", "warehouse",
                        "job_get"})
    assert g1e.get("/config").status_code == 200

    def no_client():
        raise RuntimeError("SP client unavailable")
    g1e.monkeypatch.setattr(
        "backend.services.genie_one_eval_grants.get_service_principal_client", no_client)
    response = g1e.get("/config", params={"refresh": "true"})

    assert response.status_code == 200
    statuses = {g["id"]: g["status"] for g in response.json()["grants"]}
    assert set(statuses.values()) == {"unknown"}


def test_wi_m1_13_upstream_routes_match_the_contract():
    openapi = contract("api/openapi.yaml")
    declared = {
        (method, path) for path, ops in openapi["paths"].items()
        for method, op in ops.items() if "502" in op.get("responses", {})
    }
    if not declared:
        pytest.skip("this checkout pins api/openapi.yaml 1 (no Upstream responses yet)")
    m2 = {(method, path) for path, ops in openapi["paths"].items()
          for method, op in ops.items() if op.get("x-milestone") == "M2"}
    m3 = {(method, path) for path, ops in openapi["paths"].items()
          for method, op in ops.items() if op.get("x-milestone") in ("M3-G", "M3-A", "M3b")}
    # The routes that call Databricks are exactly the ones exercised above; every M2
    # and route declares 502 too, and so do their stubs (api 1.15).
    assert declared - m2 - m3 - OTHER_UPSTREAM_ROUTES == {(m, p) for m, p, _ in UPSTREAM_ROUTES}
    assert m2 and m2 <= declared
    assert len(m3) == 29 and m3 <= declared  # api 1.212: the brief proposal's two; api 1.37: getLatestGenerateRun; 1.38: listImportedQuestions; 1.41: getScopeAccess; 1.70: the three owner-entry routes; 1.77: getRunMap (M3b); 1.156: the owner entries' add and end retired
    assert ("get", "/api/genie-one-eval/config") not in declared
    from backend.main import app

    served = app.openapi()["paths"]
    for method, path in m2 | m3:
        assert "502" in served[path][method]["responses"], (method, path)
    upstream = openapi["components"]["responses"]["Upstream"]
    assert upstream["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ErrorResponse"}
