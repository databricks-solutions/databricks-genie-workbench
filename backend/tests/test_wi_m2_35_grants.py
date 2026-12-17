"""The rows on GET /config (api 1.12).

, 35.5 and 35.6, and the failure-mode rows R-04 to R-06 in
` removed the evaluation identity
(the eval_sp mode, its secret scope and its rows): R-01 and R-02 and the genie_agents row are
gone with it. Every SDK call is a fake: no test reaches a workspace.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import (
    BadRequest,
    DeadlineExceeded,
    NotFound,
    PermissionDenied,
    ResourceDoesNotExist,
    Unauthenticated,
)

from backend.services import genie_one_eval_grants as grants
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    APP_ID,
    QS_DIR,
    contract,
    g1e,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)

FOLDER = "/Users/app-sp/genie-one-eval"
PERSONA = "eval_sp.persona_data.select"  # removed by must never be listed
AGENTS = "eval_sp.genie_agents.can_view"
SCOPE_ROW = "app_sp.eval_secret_scope.read"


@pytest.fixture
def m2(g1e):
    """An install: the job declares the parameters; the experiment folder set."""
    g1e.ws.declare_m2()
    g1e.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", FOLDER)
    return g1e


def _config(rig) -> dict:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    return response.json()


def _row(rig, grant_id: str) -> dict:
    [row] = [g for g in _config(rig)["grants"] if g["id"] == grant_id]
    return row


def _tables(rig) -> None:
    rig.warehouse.create_runs_table()
    rig.warehouse.create_job_tables()


_N = iter(range(10_000))


def _run(rig, *, started: str, status: str = "succeeded") -> str:
    """A runs row, as the job writes it (the asking group's run)."""
    n = next(_N)
    run_id = f"{n:08d}-0000-4000-8000-000000000000"
    rig.warehouse.insert(
        "runs", run_id=run_id, question_set_ref=f"{QS_DIR}/finance.yaml", status=status,
        triggered_by="admin@example.com", eval_identity="group", repeats=1,
        config_json=json.dumps({"schema_version": 1, "eval_identity": "group"}),
        started_at=started)
    return run_id


# ── / 35.5: which rows show ────────────────────────────────────

def test_wi_m2_35_m2_install_lists_every_row_in_contract_order(m2):
    ids = [g["id"] for g in _config(m2)["grants"]]
    # api 1.146: a row the contract marks x-not-used is never listed
    assert ids == [d["id"] for d in contract("api/openapi.yaml")["info"]["x-grant-ids"] if "x-not-used" not in d]
    assert {s.id: s.not_used_why for s in grants.GRANTS if s.not_used_why} == {
        d["id"]: d["x-not-used"] for d in contract("api/openapi.yaml")["info"]["x-grant-ids"] if "x-not-used" in d}
    # No evaluation identity rows and no secret scope row
    assert not {PERSONA, AGENTS, SCOPE_ROW} & set(ids)
    assert "eval_identity.genie_one_mcp.access" in ids
    assert "eval_identity.genie_one_api.preview" in ids


def _m1_ids() -> list[str]:
    return [s.id for s in grants.GRANTS if not s.m2_gate]


def test_wi_m2_35_unread_job_shows_no_m2_rows(m2):
    m2.ws.fail.add("job_get")
    body = _config(m2)
    assert [g["id"] for g in body["grants"]] == _m1_ids()
    assert "secrets.list_secrets" not in m2.ws.calls


def test_wi_m2_35_partial_m2_parameters_is_m1(g1e):
    g1e.ws.job_parameters += ["llm_endpoint"]  # experiment_folder is not declared
    assert [g["id"] for g in _config(g1e)["grants"]] == _m1_ids()


def test_wi_m2_35_no_parameters_is_m1(m2):
    m2.ws._jobs_get = lambda job_id: SimpleNamespace(job_id=job_id, settings=SimpleNamespace(
        parameters=None))
    assert [g["id"] for g in _config(m2)["grants"]] == _m1_ids()
    m2.ws._jobs_get = lambda job_id: SimpleNamespace(job_id=job_id, settings=None)
    assert [g["id"] for g in _config(m2)["grants"]] == _m1_ids()


def test_wi_m2_35_unconfigured_job_is_m1(m2):
    m2.monkeypatch.delenv("G1E_JOB_ID")
    body = _config(m2)
    assert [g["id"] for g in body["grants"]] == _m1_ids()
    assert "jobs.get" not in m2.ws.calls


@pytest.mark.parametrize("names", [
    ["llm_endpoint", "experiment_folder "],
    ["llm_endpoint", "EXPERIMENT_FOLDER"],
    ["llm_endpoint_x", "experiment_folder"],
])
def test_wi_m2_35_near_parameter_names_are_m1(g1e, names):
    g1e.ws.job_parameters += names
    assert [g["id"] for g in _config(g1e)["grants"]] == _m1_ids()


def test_wi_m2_35_no_genie_one_call_for_any_row(m2):
    """, as FX-17 slice 1 (audit gap 1) amends it: only the app SP's own reads, and of Genie One only the
    run-free preview read (the conversations list, no ask) and the MCP probe, which never sends an ask. Never a secret."""
    _tables(m2)
    _run(m2, started="2026-11-03T10:00:00+00:00")
    _config(m2)
    allowed = ("catalogs.", "schemas.", "grants.", "files.", "statement_execution.",
               "statement:", "jobs.", "current_user.", "workspace.",
               "api_client.do:GET /api/2.0/domains",
               "api_client.do:GET /api/2.0/genie/one/conversations",  # The preview probe, a read
               "tables.exists", "tables.get")  # The trace tables rows, Unity Catalog reads
    assert m2.ws.calls and all(c.startswith(allowed) for c in m2.ws.calls), m2.ws.calls
    assert not any(c.startswith("api_client.do:") and "genie" in c.lower() and "GET" not in c for c in m2.ws.calls)


# ── the evaluation identity's rows are gone ─────────────────────────

def test_wi_m2_35_evaluation_identity_rows_are_not_listed(m2):
    """The eval_sp rows and the scope row are removed; a run asks as its asking group,
    which holds no row on GET /config. The two app SP rows the recorded runs decide stay."""
    _tables(m2)
    _run(m2, started="2026-11-03T10:00:00+00:00")
    body = _config(m2)
    ids = [g["id"] for g in body["grants"]]
    assert PERSONA not in ids and AGENTS not in ids and SCOPE_ROW not in ids
    assert _row(m2, "eval_identity.genie_one_mcp.access").get("principal") is None


# ── R-04: SELECT 1 ... LIMIT 0 rows ──────────────────────────────────────────

AUDIT = "SELECT 1 FROM system.access.audit LIMIT 0"
SYSTEM_ROWS = ("app_sp.system_access_audit.select", "app_sp.system_ai_gateway_usage.select",
               "app_sp.system_query_history.select", "app_sp.system_billing.select",
               "app_sp.system_table_lineage.select", "app_sp.table_tags.select")


def test_wi_m2_35_system_table_succeeded_is_ok(m2):
    rows = {g["id"]: g for g in _config(m2)["grants"]}
    assert all(rows[r]["status"] == "ok" for r in SYSTEM_ROWS)
    assert AUDIT in [c.removeprefix("statement:") for c in m2.ws.calls]


@pytest.mark.parametrize("message", [
    "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE SCHEMA",
    "  [TABLE_OR_VIEW_NOT_FOUND] The table or view `system`.`access`.`audit` cannot be found.",
    "[PERMISSION_DENIED.SUBCLASS] refused"])
def test_wi_m2_35_system_table_refused_is_missing(m2, message):
    m2.ws.statement_results[AUDIT] = ("FAILED", message)
    assert _row(m2, "app_sp.system_access_audit.select")["status"] == "missing"


@pytest.mark.parametrize("message", [
    "Error: [INSUFFICIENT_PERMISSIONS] not at the start", "[INSUFFICIENT_PERMISSIONSX] near",
    "INSUFFICIENT_PERMISSIONS without brackets", None])
def test_wi_m2_35_system_table_other_failure_is_unknown(m2, message):
    m2.ws.statement_results[AUDIT] = ("FAILED", message)
    assert _row(m2, "app_sp.system_access_audit.select")["status"] == "unknown"


def test_wi_m2_35_billing_needs_both_tables(m2):
    prices = "SELECT 1 FROM system.billing.list_prices LIMIT 0"
    m2.ws.statement_results[prices] = ("FAILED", "[INSUFFICIENT_PERMISSIONS] no")
    assert _row(m2, "app_sp.system_billing.select")["status"] == "missing"
    m2.ws.statement_results[prices] = ("PENDING", None)
    assert _row(m2, "app_sp.system_billing.select")["status"] == "unknown"


def test_wi_m2_35_system_table_pending_is_unknown(m2):
    m2.ws.statement_results[AUDIT] = ("PENDING", None)
    assert _row(m2, "app_sp.system_access_audit.select")["status"] == "unknown"
    # A cold warehouse: the warehouse row can't decide, so no LIMIT 0 statement is sent.
    m2.ws.statement_results.clear()
    m2.ws.warehouse_state = "PENDING"
    calls = len(m2.ws.calls)
    rows = {g["id"]: g for g in _config(m2)["grants"]}
    assert all(rows[r]["status"] == "unknown" for r in SYSTEM_ROWS)
    assert not any("LIMIT 0" in c for c in m2.ws.calls[calls:])


def test_wi_m2_35_system_table_no_warehouse_is_unknown(m2):
    m2.monkeypatch.delenv("SQL_WAREHOUSE_ID")
    rows = {g["id"]: g for g in _config(m2)["grants"]}
    assert rows["app_sp.sql_warehouse.can_use"]["status"] == "missing"
    assert all(rows[r]["status"] == "unknown" for r in SYSTEM_ROWS)


# ── R-05: the experiment folder ──────────────────────────────────────────────

FOLDER_ROW = "app_sp.experiment_folder.can_manage"


def _acl(sp=None, group=None, level="CAN_MANAGE", permissions=True):
    return SimpleNamespace(
        service_principal_name=sp, group_name=group,
        all_permissions=[SimpleNamespace(permission_level=SimpleNamespace(value=level))]
        if permissions else None)


def test_wi_m2_35_experiment_folder_ok(m2):
    row = _row(m2, FOLDER_ROW)
    assert (row["status"], row["object"]) == ("ok", FOLDER)
    m2.ws.folder_acl = [_acl(sp=APP_ID.upper())]
    assert _row(m2, FOLDER_ROW)["status"] == "ok"
    m2.ws.folder_acl, m2.ws.app_groups = [_acl(group="eval-admins")], ["Eval-Admins"]
    assert _row(m2, FOLDER_ROW)["status"] == "ok"


def test_wi_m2_35_experiment_folder_refused_is_missing(m2):
    m2.ws.folder_exists = False
    assert _row(m2, FOLDER_ROW)["status"] == "missing"
    m2.ws.folder_exists, m2.ws.folder_type = True, "NOTEBOOK"
    assert _row(m2, FOLDER_ROW)["status"] == "missing"


def test_wi_m2_35_experiment_folder_without_app_sp_is_missing(m2):
    for acl, groups in (
        ([], []),
        ([_acl(sp="someone-else"), _acl(group="admins")], []),
        ([_acl(sp=APP_ID, level="CAN_EDIT")], []),
        ([_acl(sp=APP_ID, permissions=False)], []),
        ([_acl(group="eval-admins")], ["other-group"]),
    ):
        m2.ws.folder_acl, m2.ws.app_groups = acl, groups
        assert _row(m2, FOLDER_ROW)["status"] == "missing", acl


def test_wi_m2_35_experiment_folder_unset_is_unknown(m2):
    m2.monkeypatch.delenv("G1E_EXPERIMENT_FOLDER")
    row = _row(m2, FOLDER_ROW)
    assert (row["status"], row["object"]) == ("unknown", "<experiment-folder>")
    assert "workspace.get_status" not in m2.ws.calls


@pytest.mark.parametrize("deny,fail", [
    ({"folder_permissions"}, set()), (set(), {"folder_permissions"}),
    ({"folder_status"}, set()), (set(), {"folder_status"})])
def test_wi_m2_35_experiment_folder_error_is_unknown(m2, deny, fail):
    m2.ws.deny |= deny
    m2.ws.fail |= fail
    assert _row(m2, FOLDER_ROW)["status"] == "unknown"


# ── R-06: the Domains API ────────────────────────────────────────────────────

DOMAINS = "app_sp.domains_api.read"


def test_wi_m2_35_domains_ok(m2):
    assert _row(m2, DOMAINS)["status"] == "ok"
    assert "api_client.do:GET /api/2.0/domains" in m2.ws.calls


@pytest.mark.parametrize("exc", [PermissionDenied("not authorized to access domains"),
                                 Unauthenticated("401")])
def test_wi_m2_35_domains_refused_is_missing(m2, exc):
    def refused(*a, **k):
        raise exc
    m2.ws.api_client = SimpleNamespace(do=refused)
    assert _row(m2, DOMAINS)["status"] == "missing"


@pytest.mark.parametrize("exc", [NotFound("Beta off"), RuntimeError("timeout")])
def test_wi_m2_35_domains_error_is_unknown(m2, exc):
    def broken(*a, **k):
        raise exc
    m2.ws.api_client = SimpleNamespace(do=broken)
    assert _row(m2, DOMAINS)["status"] == "unknown"


# ── review round 1: F2 ────────────────────────────────────────────

def test_wi_m2_35_app_sp_id_is_validated_in_full():
    from backend.services.genie_one_eval_grants import (
        app_sp_application_id,
        is_application_id,
    )

    assert is_application_id(APP_ID) and is_application_id(APP_ID.upper())
    for bad in ("-" * 36, "a" * 36, APP_ID + "\n", " " + APP_ID, APP_ID[:-1], None, 7):
        assert not is_application_id(bad), bad
    ws = SimpleNamespace(config=SimpleNamespace(client_id=APP_ID + "\n"))
    ws.current_user = SimpleNamespace(me=lambda: SimpleNamespace(application_id=""))
    assert app_sp_application_id(ws) == ""


# ── F4: SDK errors on the LIMIT 0 statement ──────────────────────────────────

def _statement_raises(rig, exc, table="system.access.audit"):
    original = rig.ws._statement_execution_execute_statement

    def execute(statement, warehouse_id, **kwargs):
        if statement == f"SELECT 1 FROM {table} LIMIT 0":
            raise exc
        return original(statement, warehouse_id, **kwargs)
    rig.ws._statement_execution_execute_statement = execute


@pytest.mark.parametrize("exc", [PermissionDenied("refused"), NotFound("no table"),
                                 ResourceDoesNotExist("no table")])
def test_wi_m2_35_system_table_sdk_errors_are_missing(m2, exc):
    _statement_raises(m2, exc)
    assert _row(m2, "app_sp.system_access_audit.select")["status"] == "missing"
    _statement_raises(m2, exc, "system.billing.list_prices")  # the second billing table
    assert _row(m2, "app_sp.system_billing.select")["status"] == "missing"


@pytest.mark.parametrize("exc", [Unauthenticated("401"), RuntimeError("timeout"),
                                 BadRequest("bad"), DeadlineExceeded("slow")])
def test_wi_m2_35_system_table_other_sdk_errors_are_unknown(m2, exc):
    _statement_raises(m2, exc)
    assert _row(m2, "app_sp.system_access_audit.select")["status"] == "unknown"


# ── F5: group membership for the folder's CAN_MANAGE ─────────────────────────

def _me_fails(exc):
    def me():
        raise exc
    return me


MEMBERSHIP_UNREADABLE = {
    "refused": _me_fails(PermissionDenied("no")),
    "timeout": _me_fails(TimeoutError("timed out")),
    "unexpected": _me_fails(RuntimeError("boom")),
    "no group list": lambda: SimpleNamespace(application_id=APP_ID, groups=None),
    "an unnamed group": lambda: SimpleNamespace(
        application_id=APP_ID, groups=[SimpleNamespace(display="eval-admins"),
                                       SimpleNamespace(display=None)]),
    "a blank group": lambda: SimpleNamespace(
        application_id=APP_ID, groups=[SimpleNamespace(display="  ")]),
}


@pytest.mark.parametrize("case", sorted(MEMBERSHIP_UNREADABLE))
def test_wi_m2_35_folder_group_membership_unreadable_is_unknown(m2, case):
    m2.ws._current_user_me = MEMBERSHIP_UNREADABLE[case]
    m2.ws.folder_acl = [_acl(group="eval-admins")]
    assert _row(m2, FOLDER_ROW)["status"] == "unknown"
    # Direct evidence still decides, before or after the group entry.
    m2.ws.folder_acl = [_acl(group="eval-admins"), _acl(sp=APP_ID)]
    assert _row(m2, FOLDER_ROW)["status"] == "ok"
    m2.ws.folder_acl = [_acl(sp=APP_ID), _acl(group="eval-admins")]
    assert _row(m2, FOLDER_ROW)["status"] == "ok"
    # A group entry without CAN_MANAGE needs no membership read: still missing.
    m2.ws.folder_acl = [_acl(group="eval-admins", level="CAN_READ")]
    assert _row(m2, FOLDER_ROW)["status"] == "missing"


def test_wi_m2_35_folder_readable_membership_decides(m2):
    m2.ws.app_groups = []  # read, and in no group
    m2.ws.folder_acl = [_acl(group="eval-admins")]
    assert _row(m2, FOLDER_ROW)["status"] == "missing"
    m2.ws.app_groups = ["eval-admins"]
    assert _row(m2, FOLDER_ROW)["status"] == "ok"


def test_wi_m2_35_no_asset_rows_are_unknown(m2):
    rows = {g["id"]: g for g in _config(m2)["grants"]}
    for grant_id in ("app_sp.scope_catalog.browse", "app_sp.effective_permissions.read_metadata"):
        assert rows[grant_id]["status"] == "unknown", grant_id


# ── (api 1.20): the Prompt Registry row ──────────────────────

PROMPTS = "app_sp.engine_schema.prompt_registry"


PROMPT_PRIVILEGES = ("CREATE_FUNCTION", "EXECUTE", "MANAGE")


def test_wi_m3a_02_the_prompt_registry_row_needs_all_three_privileges_and_never_blocks_start(m2):
    row = _row(m2, PROMPTS)
    assert (row["status"], row["required"], row["object"]) == ("missing", False, "main.genie_one_eval")
    assert row["privilege"] == "CREATE FUNCTION, EXECUTE, MANAGE"
    assert row["grant_sql"] == (
        f"GRANT CREATE FUNCTION, EXECUTE, MANAGE ON SCHEMA `main`.`genie_one_eval` TO `{APP_ID}`;")
    assert _config(m2)["can_start"] is True  # optional: the AI checks become not evaluable instead
    m2.ws.schema_privileges |= set(PROMPT_PRIVILEGES)
    assert _row(m2, PROMPTS)["status"] == "ok"


@pytest.mark.parametrize("left_out", PROMPT_PRIVILEGES)
def test_wi_m3a_02_each_prompt_registry_privilege_is_needed(m2, left_out):
    m2.ws.schema_privileges |= set(PROMPT_PRIVILEGES) - {left_out}
    assert _row(m2, PROMPTS)["status"] == "missing"


def test_wi_m3a_02_all_privileges_isnt_manage(m2):
    """Unity Catalog's ALL PRIVILEGES leaves MANAGE out, so it covers the row's other two and not the row."""
    m2.ws.schema_privileges = {"ALL_PRIVILEGES"}
    assert _row(m2, PROMPTS)["status"] == "missing"
    assert _row(m2, "app_sp.engine_schema.read_write")["status"] == "ok"
    m2.ws.schema_privileges.add("MANAGE")
    assert _row(m2, PROMPTS)["status"] == "ok"


def test_wi_m3a_02_the_prompt_registry_row_shows_only_once_m2_is_installed(g1e):
    assert PROMPTS not in [g["id"] for g in _config(g1e)["grants"]]
