"""WI-M1-17 (backend side): the setup checklist behind GET /config.

AC-WI-M1-17.1..17.6 and the M1 Genie One row. The probe catalog is checked
against the public permissions table, so a row added there without a probe fails here.
"""

from __future__ import annotations

import re

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    APP_ID,
    CATALOG,
    QS_DIR,
    REPO_ROOT,
    SCHEMA,
    contract,
    g1e,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)

PERMISSIONS_MD = REPO_ROOT / "docs" / "docs" / "platform" / "genie-one-eval" / "permissions.md"
# The one statement GET /config sends the warehouse: the Genie One row's recorded probe
# Read-only.
GENIE_ONE_RECORD_READ = (
    "SELECT run_id, started_at, config_json FROM (SELECT * FROM runs "
    "WHERE COALESCE(get_json_object(config_json, '$.mode'), '') <> 'interactive') "
    "WHERE config_json LIKE '%genie_one_mcp%' ORDER BY started_at DESC, run_id DESC LIMIT 5")
# From WI-M2-13 also the reference-data record. Read-only.
REFERENCE_RECORD_READ = GENIE_ONE_RECORD_READ.replace("genie_one_mcp", "reference_access")
# The newest runs' config, read for the Setup rows (store.recent_run_configs).
ACT_AS_RUNS_READ = (
    "SELECT run_id, started_at, config_json FROM (SELECT * FROM runs "
    "WHERE COALESCE(get_json_object(config_json, '$.mode'), '') <> 'interactive') "
    "WHERE started_at IS NOT NULL ORDER BY started_at DESC LIMIT 50")
# SU-1 (b): the default asking group's setting, read for the same Setup rows (genie_one_eval_default_group.group): one row.
DEFAULT_GROUP_READ = (
    "SELECT setting_key, value, reads, source, set_by, set_at FROM app_settings "
    "WHERE setting_key = :setting_key ORDER BY set_at DESC LIMIT 1")  # the fake warehouse records it unquoted
# From WI-M2-32 also the history-clearing record. Read-only.
HISTORY_RECORD_READ = GENIE_ONE_RECORD_READ.replace("genie_one_mcp", "genie_one_history")
def _config_specs() -> list:
    """The rows: one per permissions.md §3 row that GET /config shows."""
    return [s for s in grants.GRANTS if s.milestone == "M1"]


def _m1_install_ids() -> list[str]:
    """What GET /config lists on an job (api 1.12): every row not gated on M2."""
    return [s.id for s in grants.GRANTS if not s.m2_gate]
START = {"question_set_ref": f"{QS_DIR}/finance.yaml"}


_OBJECT_FORMS = (
    (re.compile(r"(Catalog|Schema|Job) (\S+)"), lambda m: (m[1].lower(), m[2])),
    (re.compile(r"Volumes in (\S+)"), lambda m: ("volumes", m[1])),
    (re.compile(r"(\S+) catalog"), lambda m: ("catalog", m[1])),
    (re.compile(r"SQL warehouse"), lambda m: ("sql_warehouse", "")),
    (re.compile(r"Reference data: .+"), lambda m: ("reference_data", "")),
    (re.compile(r"(.+?) service\b.*"), lambda m: ("service", m[1])),
)


# How GET /config renders each securable type in a grant's `object`.
_REPORTED_OBJECT = {
    "catalog": "{}", "schema": "{}", "volumes": "volumes in {}",
    "sql_warehouse": "SQL warehouse", "job": "job {}", "service": "{} service",
}


def _securable(obj: str) -> tuple[str, str]:
    """A table Object cell as (securable type, name template); unknown forms fail."""
    plain = obj.replace("`", "")
    for pattern, build in _OBJECT_FORMS:
        if m := pattern.fullmatch(plain):
            return build(m)
    raise AssertionError(f"permissions.md §3: unrecognised Object {obj!r}")


def _m1_permission_rows() -> list[dict]:
    """rows of permissions.md §3, both identity tables, in document order."""
    text = PERMISSIONS_MD.read_text(encoding="utf-8")
    section = text.split("## 3. Grants per identity", 1)[1].split("\n## 4.", 1)[0]
    rows, table = [], None
    for line in section.splitlines():
        if line.startswith("### "):
            table = line[4:].split(" (", 1)[0].strip()
            continue
        if not line.startswith("|") or line.startswith("|---") or line.startswith("| Object"):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        obj, privilege, _why, required, milestone, _granted_by, probe = cells[:7]
        if not milestone.startswith("M1"):
            continue
        ticked = re.findall(r"`([^`]+)`", privilege)
        rows.append({
            "table": table,
            "object": obj,
            "securable": _securable(obj),
            "privilege_text": privilege,
            "privilege": ", ".join(ticked) if ticked else privilege,
            "required": required.startswith("Required"),
            "probe": probe,
        })
    return rows


# rows that GET /config doesn't probe. Reference data differs per question set, so
# `prepare` checks it with EXPLAIN on each run, and /config only shows it as
# `app_sp.reference_data.select`.
_PROBED_BY_PREPARE = {("reference_data", "")}


def _config_rows() -> list[dict]:
    """The rows GET /config probes, one GrantSpec each, in document order."""
    return [r for r in _m1_permission_rows() if r["securable"] not in _PROBED_BY_PREPARE]


def _grant_block() -> str:
    text = PERMISSIONS_MD.read_text(encoding="utf-8")
    return text.split("\n## 4.", 1)[1].split("```sql", 1)[1].split("```", 1)[0]


def _by_id(body: dict) -> dict[str, dict]:
    return {g["id"]: g for g in body["grants"]}


# ── AC-WI-M1-17.1 ────────────────────────────────────────────────────────────

def test_wi_m1_17_one_probe_per_permissions_table_row():
    rows = _config_rows()
    assert len(rows) == len(_config_specs()) == 8
    assert {s.milestone for s in grants.GRANTS[8:]} == {"M2", "M3-G"}  # after the rows
    unset = EvalSettings(enabled=True, group="", catalog=None, schema=None, job_id=None,
                         warehouse_id=None)
    for row, spec in zip(rows, _config_specs(), strict=True):
        assert row["table"] == spec.table, spec.id
        assert row["securable"] == spec.securable, spec.id
        # The object GET /config reports is exactly that securable, rendered.
        kind, name = spec.securable
        assert spec.object(unset) == _REPORTED_OBJECT[kind].format(name), spec.id
        if spec.id == "eval_identity.genie_one_mcp.access":
            assert "No grant beyond workspace access" in row["privilege_text"]
        else:
            assert row["privilege"] == spec.privilege, spec.id
        assert row["required"] == spec.required, spec.id


def test_wi_m1_17_permissions_table_object_forms():
    assert _securable("Catalog `<catalog>`") == ("catalog", "<catalog>")
    assert _securable("Volumes in `<catalog>.other`") == ("volumes", "<catalog>.other")
    assert _securable("`system` catalog") == ("catalog", "system")
    assert _securable("Job `genie-one-eval-runner`") == ("job", "genie-one-eval-runner")
    with pytest.raises(AssertionError, match="unrecognised Object"):
        _securable("Some new securable kind")


def test_wi_m1_17_probe_catalog_matches_contract_grant_ids():
    # AC-WI-M2-35.6 (api 1.12): every row of x-grant-ids, in order, with no exception list.
    everything = contract("api/openapi.yaml")["info"]["x-grant-ids"]
    assert {d["x-milestone"] for d in everything} == {"M1", "M2", "M3-G"}
    assert [d["id"] for d in everything] == [s.id for s in grants.GRANTS]
    for entry, spec in zip(everything, grants.GRANTS, strict=True):
        assert (entry["identity"], entry["privilege"], entry["required"], entry["x-milestone"]) == (
            spec.identity, spec.privilege, spec.required, spec.milestone), spec.id
        assert spec.object(EvalSettings(enabled=True, group="", catalog=None, schema=None,
                                        job_id=None, warehouse_id=None)) == entry["object"], spec.id


def test_wi_m1_17_config_returns_every_grant_with_status_sql_and_needs(g1e, monkeypatch):
    # The Genie One MCP row is probed live; the test workspace has no MCP service, so its probe answers ok here.
    from genie_one_eval.targets import genie_one_mcp

    class Ok:
        def probe(self, *, run_id="-"):
            return {"status": "ok", "http_status": 200, "tools": list(genie_one_mcp.GENIE_ONE_TOOLS)}

    monkeypatch.setattr(genie_one_mcp.GenieOneMcpTarget, "from_workspace_client", classmethod(lambda cls, ws: Ok()))
    # The Genie One API preview is the clearing step's listing; the rig's preview answers it (an empty page).
    from genie_one_eval.targets import genie_one_api

    class Listing:
        def list_page(self, *, run_id, page_token, time_left=None):
            return [], None

    monkeypatch.setattr(genie_one_api.GenieOneApiClient, "from_workspace_client", classmethod(lambda cls, ws, **kw: Listing()))
    body = g1e.get("/config").json()

    assert [g["id"] for g in body["grants"]] == _m1_install_ids()
    for entry in body["grants"]:
        assert entry["status"] in {"ok", "missing", "unknown"}
        assert entry["grant_sql"] and entry["needed_for"]
    by_id = _by_id(body)
    assert by_id["app_sp.catalog.use_catalog"]["object"] == CATALOG
    assert by_id["app_sp.engine_schema.read_write"]["object"] == f"{CATALOG}.{SCHEMA}"
    # Every row GET /config probes is ok on the rig; the rows read from a run are unknown
    # until one records them.
    assert all(g["status"] == "ok" for g in body["grants"] if g["source"] == "config")
    # The Genie One MCP and API preview rows are probed live (config), so only the reference-data row reads a run.
    assert {g["id"]: g["status"] for g in body["grants"] if g["source"] == "run"} == {
        "app_sp.reference_data.select": "unknown"}


def test_wi_m1_17_grant_sql_matches_table():
    rows = _config_rows()
    settings = grants.EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA,
                                   job_id=1, warehouse_id="w")
    for row, spec in zip(rows, _config_specs(), strict=True):
        sql = spec.grant_sql(settings, APP_ID)
        if spec.privilege.isupper() and "_" not in spec.privilege:  # Unity Catalog privileges
            assert sql.startswith(f"GRANT {row['privilege']} ON "), spec.id
            assert sql.endswith(f"TO `{APP_ID}`;"), spec.id
        else:
            assert not sql.startswith("GRANT"), spec.id
    unresolved = grants.GRANTS[0].grant_sql(settings, "")
    assert unresolved == f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `<app-sp-application-id>`;"


def test_wi_m1_17_reference_data_row_is_probed_by_prepare_not_config():
    """One optional app-SP row for the reference data, probed by `prepare`, with
    its copy-paste SQL on placeholders, since the objects differ per question set."""
    reference = [r for r in _m1_permission_rows() if r["securable"] in _PROBED_BY_PREPARE]
    assert len(reference) == 1
    row = reference[0]
    assert row["table"] == "App service principal"
    assert row["privilege"] == "USE CATALOG, USE SCHEMA, SELECT"
    assert row["required"] is False
    assert row["probe"].startswith("`prepare` runs `EXPLAIN`")
    # GET /config never probes it itself: from WI-M2-13 its checklist row is the grant
    # ID, read from the newest run's record (source run).
    [spec] = [s for s in grants.GRANTS if s.securable[0] == "reference_data"]
    assert (spec.id, spec.source, spec.identity, spec.required, spec.table) == (
        "app_sp.reference_data.select", "run", "app_sp", False, row["table"])
    assert spec.privilege == row["privilege"]
    declared = {d["id"]: d for d in contract("api/openapi.yaml")["info"]["x-grant-ids"]}
    entry = declared["app_sp.reference_data.select"]
    assert (entry["x-milestone"], entry["privilege"], entry["required"]) == (
        "M2", row["privilege"], False)
    # Held by the app service principal, on the objects the reference SQL reads.
    assert entry["identity"] == "app_sp"
    # The complete descriptions, so an unrelated object naming reference_sql still fails.
    assert entry["object"] == "objects read by each question set's reference_sql"
    assert row["object"] == "Reference data: every object a question set's `reference_sql` reads"
    block = _grant_block()
    assert ("GRANT USE CATALOG ON CATALOG `<reference-catalog>` "
            "TO `<app-sp-application-id>`;") in block
    assert ("GRANT USE SCHEMA, SELECT ON SCHEMA `<reference-catalog>`.`<reference-schema>`\n"
            "  TO `<app-sp-application-id>`;") in block


# ── AC-WI-M1-17.2 ────────────────────────────────────────────────────────────

def test_wi_m1_17_required_missing_blocks_start(g1e):
    g1e.ws.schema_privileges.discard("MODIFY")

    body = g1e.get("/config").json()

    assert body["can_start"] is False
    entry = _by_id(body)["app_sp.engine_schema.read_write"]
    assert (entry["status"], entry["required"]) == ("missing", True)
    assert entry["grant_sql"] == (
        f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA `{CATALOG}`.`{SCHEMA}` "
        f"TO `{APP_ID}`;")
    started = g1e.post("/runs", json=START)
    assert started.status_code == 409
    assert started.json()["missing_grants"] == ["app_sp.engine_schema.read_write"]


@pytest.mark.parametrize(("setup", "grant_id"), [
    (lambda ws: ws.deny.add("catalog"), "app_sp.catalog.use_catalog"),
    (lambda ws: ws.schema_privileges.discard("SELECT"), "app_sp.engine_schema.read_write"),
    (lambda ws: ws.schema_privileges.discard("CREATE_VOLUME"), "app_sp.engine_schema.create_volume"),
    (lambda ws: ws.deny.add("volume_list"), "app_sp.engine_volumes.read_write"),
    (lambda ws: setattr(ws, "volume_exists", False), "app_sp.engine_volumes.read_write"),
    (lambda ws: ws.volume_privileges.discard("WRITE_VOLUME"), "app_sp.engine_volumes.read_write"),
    (lambda ws: ws.deny.add("warehouse"), "app_sp.sql_warehouse.can_use"),
    (lambda ws: ws.deny.add("job_get"), "app_sp.job.can_manage"),
    (lambda ws: setattr(ws, "job_permission", "CAN_VIEW"), "app_sp.job.can_manage"),
])
def test_wi_m1_17_each_required_probe_detects_missing(g1e, setup, grant_id):
    setup(g1e.ws)

    body = g1e.get("/config").json()

    missing = [g["id"] for g in body["grants"] if g["status"] == "missing"]
    assert missing == [grant_id]
    assert body["can_start"] is False


def test_wi_m1_17_schema_read_refused_fails_both_schema_rows(g1e):
    g1e.ws.deny.add("schema_effective")
    body = g1e.get("/config").json()
    missing = [g["id"] for g in body["grants"] if g["status"] == "missing"]
    assert missing == ["app_sp.engine_schema.read_write", "app_sp.engine_schema.create_volume"]


def test_wi_m1_17_schema_owner_counts_as_ok(g1e):
    g1e.ws.schema_privileges = set()
    g1e.monkeypatch.setattr(g1e.ws, "_schemas_get",
                            lambda full_name: type("S", (), {"owner": APP_ID})())
    by_id = _by_id(g1e.get("/config").json())
    assert by_id["app_sp.engine_schema.read_write"]["status"] == "ok"


def test_wi_m1_17_all_privileges_counts_as_ok(g1e):
    g1e.ws.schema_privileges = {"ALL_PRIVILEGES"}
    g1e.ws.volume_privileges = {"ALL_PRIVILEGES"}
    assert g1e.get("/config").json()["can_start"] is True


def test_wi_m1_17_missing_warehouse_setting_is_missing(g1e):
    g1e.monkeypatch.delenv("SQL_WAREHOUSE_ID")
    body = g1e.get("/config").json()
    assert _by_id(body)["app_sp.sql_warehouse.can_use"]["status"] == "missing"
    assert body["can_start"] is False


# ── AC-WI-M1-17.3 ────────────────────────────────────────────────────────────

def test_wi_m1_17_optional_missing_not_evaluable(g1e):
    g1e.ws.deny.add("system")

    body = g1e.get("/config").json()

    entry = _by_id(body)["app_sp.system_catalog.use_catalog"]
    assert (entry["status"], entry["required"]) == ("missing", False)
    assert entry["needed_for"] == ["system table joins"]  # No milestone code in a label
    assert entry["grant_sql"] == f"GRANT USE CATALOG ON CATALOG system TO `{APP_ID}`;"
    assert body["can_start"] is True
    assert g1e.post("/runs", json=START).status_code == 200


# ── AC-WI-M1-17.4 ────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("setup", "grant_ids"), [
    (lambda ws: ws.fail.add("catalog"), ["app_sp.catalog.use_catalog"]),
    (lambda ws: ws.fail.add("system"), ["app_sp.system_catalog.use_catalog"]),
    (lambda ws: ws.fail.add("schema_effective"),
     ["app_sp.engine_schema.read_write", "app_sp.engine_schema.create_volume"]),
    (lambda ws: ws.fail.add("volume_list"), ["app_sp.engine_volumes.read_write"]),
    (lambda ws: ws.fail.add("volume_effective"), ["app_sp.engine_volumes.read_write"]),
    (lambda ws: ws.fail.add("warehouse"), ["app_sp.sql_warehouse.can_use"]),
    (lambda ws: setattr(ws, "warehouse_state", "PENDING"), ["app_sp.sql_warehouse.can_use"]),
    (lambda ws: ws.fail.add("job_permissions"), ["app_sp.job.can_manage"]),
])
def test_wi_m1_17_probe_unknown_not_ok(g1e, setup, grant_ids):
    setup(g1e.ws)

    by_id = _by_id(g1e.get("/config").json())

    for grant_id in grant_ids:
        assert by_id[grant_id]["status"] == "unknown", grant_id


def test_wi_m1_17_unresolved_app_id_makes_identity_probes_unknown(g1e):
    g1e.ws.config.client_id = None
    g1e.monkeypatch.setattr(g1e.ws, "_current_user_me", lambda: (_ for _ in ()).throw(
        RuntimeError("me failed")))

    body = g1e.get("/config").json()

    by_id = _by_id(body)
    for grant_id in ("app_sp.engine_schema.read_write", "app_sp.engine_schema.create_volume",
                     "app_sp.engine_volumes.read_write", "app_sp.job.can_manage"):
        assert by_id[grant_id]["status"] == "unknown", grant_id
    assert "<app-sp-application-id>" in by_id["app_sp.catalog.use_catalog"]["grant_sql"]


def test_wi_m1_17_probe_returning_garbage_is_unknown():
    spec = grants.GRANTS[0]
    odd = grants.GrantSpec(**{**spec.__dict__, "probe": lambda ctx: "granted"})
    assert grants._run_probe(odd, None).status == "unknown"


# ── AC-WI-M1-17.5 ────────────────────────────────────────────────────────────

def test_wi_m1_17_required_unknown_does_not_block_start(g1e):
    g1e.ws.fail.add("catalog")

    body = g1e.get("/config").json()

    assert _by_id(body)["app_sp.catalog.use_catalog"]["status"] == "unknown"
    assert body["can_start"] is True
    assert g1e.post("/runs", json=START).status_code == 200


def test_wi_m1_17_genie_one_row_is_unknown_in_m1(g1e):
    body = g1e.get("/config").json()

    entry = _by_id(body)["eval_identity.genie_one_mcp.access"]
    assert (entry["status"], entry["required"], entry["identity"]) == ("unknown", True, "app_sp")
    assert entry["grant_sql"] == "No grant needed beyond workspace access; the first ask tests it."
    assert body["can_start"] is True


# ── AC-WI-M1-17.6 ────────────────────────────────────────────────────────────

def test_wi_m1_17_m1_install_shows_no_m2_or_m3a_rows(g1e):
    body = g1e.get("/config").json()

    # The rows, plus only the two rows that landed before 1.12.
    assert [g["id"] for g in body["grants"]][8:] == [
        "eval_identity.genie_one_api.preview", "app_sp.reference_data.select"]
    assert [g["id"] for g in body["grants"]] == _m1_install_ids()
    later = ("system.access", "system.ai_gateway", "system.query", "system.billing",
             "information_schema", "domains", "experiment", "secret", "BROWSE", "Prompt Registry")
    for entry in body["grants"]:
        text = " ".join([entry["object"], entry["privilege"], entry["grant_sql"]])
        assert not any(word in text for word in later), entry["id"]
        assert not any("M3" in need for need in entry["needed_for"])


def test_wi_m1_17_probes_cached_and_refresh_skips_cache(g1e):
    g1e.get("/config")
    first = len(g1e.ws.calls)
    assert first > 0

    g1e.get("/config")
    assert len(g1e.ws.calls) == first  # served from the 60 s cache

    g1e.get("/config", params={"refresh": "true"})
    assert len(g1e.ws.calls) == 2 * first


def test_wi_m1_17_cache_expires_after_ttl(g1e):
    """Past the TTL, the read is served while one background probe replaces it;
    past STALE_MAX_S, the read probes first."""
    import threading

    clock = [1000.0]
    g1e.monkeypatch.setattr(grants.time, "monotonic", lambda: clock[0])
    g1e.get("/config")
    first = len(g1e.ws.calls)
    clock[0] += grants.CACHE_TTL_S - 1
    g1e.get("/config")
    assert len(g1e.ws.calls) == first
    clock[0] += 2
    g1e.get("/config")
    for thread in threading.enumerate():
        if thread.name == "g1e-grants":
            thread.join(10)
    assert len(g1e.ws.calls) == 2 * first
    clock[0] += grants.STALE_MAX_S + 1
    g1e.get("/config")
    assert len(g1e.ws.calls) == 3 * first


def test_wi_m1_17_probes_read_only(g1e):
    g1e.get("/config", params={"refresh": "true"})

    methods = {c for c in g1e.ws.calls if not c.startswith("statement:")}
    assert methods <= {
        "catalogs.get", "schemas.get", "grants.get_effective", "files.list_directory_contents",
        "statement_execution.execute_statement", "jobs.get", "jobs.get_permissions",
        "current_user.me",
        "api_client.do:GET /api/2.0/genie/one/conversations",  # The run-free preview probe, a read, no ask
    }
    statements = [c.removeprefix("statement:") for c in g1e.ws.calls if c.startswith("statement:")]
    assert statements == ["SELECT 1"]
    # No write through the store either: its statements are the three record reads. Lane Q26k: the retired
    # Owners setting is no longer read for /config.
    # ADR-118 (ID-2 item 6): GET /config's Setup rows read the newest runs' asking groups, once per 60 s memo, as the
    # last statement of a cold read. It's a SELECT on runs through the figure source, like the three above.
    # The Genie One MCP and API preview rows are probed live, so only the reference-data and act-as reads remain.
    # The set and the count, not the order: the probes run at once, so their order has no meaning.
    assert sorted(g1e.warehouse.statements) == sorted([REFERENCE_RECORD_READ, ACT_AS_RUNS_READ, DEFAULT_GROUP_READ])
    assert g1e.ws.run_now_calls == []


def test_wi_m1_17_owner_lookup_error_is_unknown_and_does_not_block(g1e):
    g1e.ws.schema_privileges.discard("MODIFY")  # effective list alone says not enough
    g1e.ws.fail.add("schema_get")

    body = g1e.get("/config").json()

    assert _by_id(body)["app_sp.engine_schema.read_write"]["status"] == "unknown"
    assert body["can_start"] is True
    assert g1e.post("/runs", json=START).status_code == 200


def test_wi_m1_17_owner_lookup_refused_is_missing(g1e):
    g1e.ws.schema_privileges.discard("MODIFY")
    g1e.ws.deny.add("schema_get")

    body = g1e.get("/config").json()

    assert _by_id(body)["app_sp.engine_schema.read_write"]["status"] == "missing"
    assert body["can_start"] is False
    assert g1e.post("/runs", json=START).status_code == 409
