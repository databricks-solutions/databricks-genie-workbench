"""Unity Catalog provisioning for notebook installs."""

from __future__ import annotations

import json
import shlex
import time
from pathlib import Path
from urllib.parse import quote
from typing import Any

from .config import InstallConfig


SP_CATALOG_PRIVILEGES = {"USE_CATALOG"}
SP_SCHEMA_PRIVILEGES = {
    "USE_SCHEMA",
    "SELECT",
    "MODIFY",
    "CREATE_TABLE",
    "CREATE_FUNCTION",
    "CREATE_MODEL",
    "CREATE_VOLUME",
    "EXECUTE",
    "MANAGE",
}

# GenieWatch (observability) system-table SELECTs the app SP needs to power
# cost / usage / feedback / lineage reads under /api/watch/*. This is the single
# source of truth for both install paths — `scripts/grant_permissions.py` (CLI)
# imports this list. Best-effort: only a workspace admin can issue these, so
# failures degrade to a warning rather than blocking install.
WATCH_SYSTEM_GRANTS: list[tuple[str, str, str]] = [
    # (securable_type, fully_qualified_name, privilege)
    ("CATALOG", "system",                         "USE_CATALOG"),
    ("SCHEMA",  "system.query",                   "USE_SCHEMA"),
    ("SCHEMA",  "system.billing",                 "USE_SCHEMA"),
    ("SCHEMA",  "system.access",                  "USE_SCHEMA"),
    ("TABLE",   "system.query.history",           "SELECT"),
    ("TABLE",   "system.billing.usage",           "SELECT"),
    ("TABLE",   "system.billing.list_prices",     "SELECT"),
    ("TABLE",   "system.access.audit",            "SELECT"),
    ("TABLE",   "system.access.table_lineage",    "SELECT"),
    # column_lineage powers the MV advisor's L signal at column grain (MV-D19).
    # Public Preview with one-year retention (POV Caveat 8); when the grant or
    # data is absent the L producer reports UNAVAILABLE with the reason named
    # (MV-D15), never a silent zero — so this row is the upgrade path, not a
    # hard dependency.
    ("TABLE",   "system.access.column_lineage",   "SELECT"),
    # workspaces_latest is optional / newer; absence is handled in code.
    ("TABLE",   "system.access.workspaces_latest", "SELECT"),
    # Genie One Eval joins gateway usage rows to its own calls (permissions.md
    # §3). Optional: without them those checks are not evaluable.
    ("SCHEMA",  "system.ai_gateway",              "USE_SCHEMA"),
    ("TABLE",   "system.ai_gateway.usage",        "SELECT"),
]

# Genie One Eval engine schema: the rows of permissions.md §3 granted by an
# installer. Deliberately smaller than SP_SCHEMA_PRIVILEGES (no CREATE_MODEL).
# READ_VOLUME and WRITE_VOLUME are given on the schema, so they cover every
# volume in it. CREATE_FUNCTION, EXECUTE and MANAGE register and load the
# engine's prompts in the Unity Catalog prompt registry, which requires all three.
# `scripts/grant_permissions.py` (CLI) imports this set, like
# WATCH_SYSTEM_GRANTS, so both install paths grant the same privileges.
GENIE_ONE_EVAL_SCHEMA_PRIVILEGES = {
    "USE_SCHEMA",
    "CREATE_TABLE",
    "SELECT",
    "MODIFY",
    "CREATE_VOLUME",
    "READ_VOLUME",
    "WRITE_VOLUME",
    "CREATE_FUNCTION",
    "EXECUTE",
    "MANAGE",
}

# Volumes in the engine schema (uc/genie_one_eval.yaml v1). The tables are
# created by the package's store, not here.
GENIE_ONE_EVAL_VOLUMES = {
    "question_sets": "Question-set YAML files placed by a person",
    "raw": "Raw final poll payload per observation",
}


# Version Control observe control plane (history, capture, restore, tags), colocated in
# the GSO schema so the app SP's schema-level grants above cover it with no per-object
# grants. Single source of truth for both install paths: scripts/grant_permissions.py
# (CLI) imports these. The DDL bytes are owner-authored in backend/version_control_ddl/
# and only rendered here. The approval/promotion Volumes (07, 08) belong to the governed
# write path, not the observe surface, so they are intentionally omitted.
VC_DDL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "version_control_ddl"
VC_OBSERVE_DDL_FILES = (
    "01-versions.sql",
    "02-registry.sql",
    "03-snapshots-volume.sql",
    "05-coordination.sql",
    "06-operations.sql",
    "09-version-tags.sql",
)


def vc_observe_statements(catalog: str, schema: str) -> list[tuple[str, str]]:
    """Render the VC observe DDL into ``(filename, statement)`` pairs, in file order.

    Every statement is idempotent (``CREATE ... IF NOT EXISTS`` or a DROP-then-ADD
    constraint pair), so re-running an install is safe.
    """
    statements: list[tuple[str, str]] = []
    for filename in VC_OBSERVE_DDL_FILES:
        text = (VC_DDL_ROOT / filename).read_text(encoding="utf-8")
        # Drop full-line comments so they don't bleed across the ';' split.
        body = "\n".join(
            line for line in text.splitlines() if not line.lstrip().startswith("--")
        )
        for part in body.split(";"):
            stmt = part.strip()
            if stmt:
                rendered = stmt.replace("${catalog}", catalog).replace("${control_schema}", schema)
                statements.append((filename, rendered))
    return statements


def api_do(w, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    return w.api_client.do(method=method, path=path, body=body)


def await_sql(w, result: dict[str, Any], *, timeout: int = 60) -> dict[str, Any]:
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    state = ((result.get("status") or {}).get("state") or "").upper()
    if state in terminal:
        return result

    statement_id = result.get("statement_id")
    if not statement_id:
        return result

    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(5)
        result = api_do(w, "GET", f"/api/2.0/sql/statements/{statement_id}")
        state = ((result.get("status") or {}).get("state") or "").upper()
        if state in terminal:
            return result
    return result


def sql_exec(w, warehouse_id: str, statement: str, *, timeout: int = 60) -> dict[str, Any]:
    result = api_do(
        w,
        "POST",
        "/api/2.0/sql/statements",
        {
            "warehouse_id": warehouse_id,
            "statement": statement,
            "wait_timeout": "50s",
        },
    )
    result = await_sql(w, result, timeout=timeout)
    state = ((result.get("status") or {}).get("state") or "").upper()
    if state != "SUCCEEDED":
        err = ((result.get("status") or {}).get("error") or {}).get("message") or "unknown"
        raise RuntimeError(f"SQL statement failed ({state}): {err}")
    return result


def ensure_schema(w, catalog: str, schema: str, warehouse_id: str) -> None:
    sql_exec(
        w,
        warehouse_id,
        (
            f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} "
            "COMMENT 'Genie Space Optimizer state tables, prompts, and benchmarks'"
        ),
    )


def ensure_volume(w, catalog: str, schema: str, warehouse_id: str) -> None:
    sql_exec(w, warehouse_id, f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.app_artifacts")


def ensure_tables(w, catalog: str, schema: str, warehouse_id: str) -> list[str]:
    """Create the GSO tables, then bring existing ones up to the current columns.

    CREATE TABLE IF NOT EXISTS leaves an existing table alone, so the shared
    additive-column applicator runs afterwards; mirrors the CLI path's
    ``scripts/grant_permissions.py::_apply_column_migrations``. Returns the
    ``table.column`` names it could not add (empty when every column exists).
    """
    from genie_space_optimizer.common.warehouse import wh_apply_additive_column_migrations
    from genie_space_optimizer.optimization.ddl import _ALL_DDL

    for table_name, ddl_template in _ALL_DDL.items():
        stmt = ddl_template.replace("{catalog}", catalog).replace("{schema}", schema)
        sql_exec(w, warehouse_id, stmt)
        enable_change_data_feed(w, catalog, schema, table_name, warehouse_id)
    return wh_apply_additive_column_migrations(w, warehouse_id, catalog, schema).missing


def ensure_vc_tables(w, catalog: str, schema: str, warehouse_id: str) -> None:
    """Create the Version Control observe tables + snapshots Volume (idempotent).

    The app mounts the VC surface whenever ``VC_OBSERVE_*`` is set, which this installer
    always does, so these objects must exist or every Version Control request fails.
    """
    for filename, stmt in vc_observe_statements(catalog, schema):
        try:
            sql_exec(w, warehouse_id, stmt)
        except RuntimeError as exc:
            raise RuntimeError(f"Version Control DDL from {filename} failed: {exc}") from exc


def enable_change_data_feed(
    w,
    catalog: str,
    schema: str,
    table: str,
    warehouse_id: str,
) -> None:
    try:
        sql_exec(
            w,
            warehouse_id,
            f"ALTER TABLE {catalog}.{schema}.{table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        )
    except Exception:
        # CDF helps downstream syncs but should not block first install.
        pass


def update_grants(
    w,
    *,
    securable_type: str,
    full_name: str,
    principal: str,
    add: list[str],
) -> dict[str, Any]:
    encoded = quote(full_name, safe="")
    return api_do(
        w,
        "PATCH",
        f"/api/2.1/unity-catalog/permissions/{securable_type}/{encoded}",
        {"changes": [{"principal": principal, "add": add}]},
    )


def get_grants(w, *, securable_type: str, full_name: str) -> dict[str, Any]:
    encoded = quote(full_name, safe="")
    return api_do(w, "GET", f"/api/2.1/unity-catalog/permissions/{securable_type}/{encoded}")


def extract_principal_privileges(grants: dict[str, Any], principal: str) -> set[str]:
    target = principal.strip().lower()
    for assignment in grants.get("privilege_assignments") or []:
        if str(assignment.get("principal") or "").strip().lower() != target:
            continue
        values: set[str] = set()
        for privilege in assignment.get("privileges") or []:
            if isinstance(privilege, str):
                values.add(privilege.strip().upper())
            elif isinstance(privilege, dict):
                raw = privilege.get("privilege") or privilege.get("name") or privilege.get("value")
                if raw:
                    values.add(str(raw).strip().upper())
        return values
    return set()


def grant_schema_privileges(w, catalog: str, schema: str, principal: str) -> None:
    try:
        update_grants(
            w,
            securable_type="catalog",
            full_name=catalog,
            principal=principal,
            add=sorted(SP_CATALOG_PRIVILEGES),
        )
    except Exception as exc:
        msg = str(exc).lower()
        if "manage" not in msg and "permission" not in msg:
            raise
    update_grants(
        w,
        securable_type="schema",
        full_name=f"{catalog}.{schema}",
        principal=principal,
        add=sorted(SP_SCHEMA_PRIVILEGES),
    )


def grant_volume_privileges(w, catalog: str, schema: str, principal: str) -> None:
    try:
        update_grants(
            w,
            securable_type="volume",
            full_name=f"{catalog}.{schema}.app_artifacts",
            principal=principal,
            add=["READ_VOLUME", "WRITE_VOLUME"],
        )
    except Exception:
        pass


def verify_required_privileges(w, catalog: str, schema: str, principal: str) -> dict[str, Any]:
    catalog_grants = get_grants(w, securable_type="catalog", full_name=catalog)
    schema_grants = get_grants(w, securable_type="schema", full_name=f"{catalog}.{schema}")
    have_catalog = extract_principal_privileges(catalog_grants, principal)
    have_schema = extract_principal_privileges(schema_grants, principal)
    return {
        "missing_catalog": sorted(SP_CATALOG_PRIVILEGES - have_catalog),
        "missing_schema": sorted(SP_SCHEMA_PRIVILEGES - have_schema),
    }


def grant_watch_system_tables(w, principal: str) -> list[str]:
    """Grant SELECTs on `system.*` to the app SP so /api/watch/* SQL can run.

    Mirrors the CLI path (`scripts/grant_permissions.py::_grant_watch_system_tables`)
    using the same WATCH_SYSTEM_GRANTS list. Idempotent and best-effort: each
    grant that fails (missing table, or the deployer lacks admin) is recorded and
    returned, but does not block install. Returns the list of failures.
    """
    failures: list[str] = []
    for securable_type, full_name, privilege in WATCH_SYSTEM_GRANTS:
        try:
            update_grants(
                w,
                securable_type=securable_type.lower(),
                full_name=full_name,
                principal=principal,
                add=[privilege],
            )
        except Exception as exc:
            failures.append(f"{securable_type} {full_name}: {str(exc).splitlines()[-1]}")
    return failures


def genie_one_eval_grant_sql(catalog: str, schema: str, principal: str) -> list[str]:
    """The permissions.md §4 SQL for the engine schema, for a person to run."""
    return [
        f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{principal}`;",
        f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY, CREATE VOLUME ON SCHEMA `{catalog}`.{schema} TO `{principal}`;",
        f"GRANT READ VOLUME, WRITE VOLUME ON SCHEMA `{catalog}`.{schema} TO `{principal}`;",
        f"GRANT CREATE FUNCTION, EXECUTE, MANAGE ON SCHEMA `{catalog}`.{schema} TO `{principal}`;",
    ]


def watch_grant_sql(securable_type: str, full_name: str, privilege: str, principal: str) -> str:
    """One WATCH_SYSTEM_GRANTS tuple as SQL, for a person to run."""
    return f"GRANT {privilege.replace('_', ' ')} ON {securable_type} {full_name} TO `{principal}`;"


# The optional per-scope-catalog grants (permissions.md §3, Setup's rows). Their SQL is the grant rows' own
# grant_sql in backend/services/genie_one_eval_grants.py, so this printed list and Setup read one definition.
OPTIONAL_SCOPE_CATALOG_GRANT_IDS = (
    "app_sp.scope_catalog.browse",
    "app_sp.effective_permissions.read_metadata",
)
OPTIONAL_DOMAINS_GRANT_ID = "app_sp.domains_api.read"


def _grant_row(grant_id: str):
    """The grant row with this id from GRANTS. Imported here, not at module load, so the installer's import
    of uc doesn't pull in the backend's store and auth modules until a grant is printed."""
    from backend.services.genie_one_eval_grants import GRANTS

    for row in GRANTS:
        if row.id == grant_id:
            return row
    raise LookupError(f"no grant row {grant_id!r} in backend/services/genie_one_eval_grants.py")


def genie_one_eval_m2_person_sql(app_sp: str) -> list[str]:
    """The optional BROWSE and READ METADATA grants of the app service principal, one per scope catalog, for a
    person to run. The SQL is the grant rows' grant_sql with the scope catalog left as <scope-catalog>. The
    grant_sql lambdas for these two rows ignore their settings argument, so None is passed.
    Without READ METADATA, Missing versus Hidden is not evaluable; decide per catalog.
    """
    lines = ["-- Optional. App service principal, one set per scope catalog:"]
    lines.append(_grant_row("app_sp.scope_catalog.browse").grant_sql(None, app_sp))
    lines.append(_grant_row("app_sp.effective_permissions.read_metadata").grant_sql(None, app_sp))
    lines.append("-- READ METADATA shows every object's grants, row filters, column masks and ABAC policies in the catalog, and no data.")
    lines.append("-- Domain membership needs no grant beyond seeing the tables, from")
    lines.append("--   system.information_schema.table_tags (SPK-07).")
    lines.append("-- Without READ METADATA, Missing versus Hidden is not evaluable (AC-WI-M2-18.4); decide per catalog.")
    return lines


def experiment_folder_acl(app_sp_client_id: str, access_group: str) -> list[dict[str, str]]:
    """permissions.md §3/§4 for the MLflow experiment folder, on both install
    paths: CAN_MANAGE for the app service principal (the job's run_as writes
    the traces), CAN_READ for workspace admins and, when set,
    GENIE_ONE_EVAL_GROUP."""
    acl = [
        {"service_principal_name": app_sp_client_id, "permission_level": "CAN_MANAGE"},
        {"group_name": "admins", "permission_level": "CAN_READ"},
    ]
    group = (access_group or "").strip()
    if group and group != "admins":
        acl.append({"group_name": group, "permission_level": "CAN_READ"})
    return acl


def genie_one_eval_m2_person_steps() -> list[str]:
    """The optional workspace steps a person may take, from the grant rows. The domains step's text is the
    Domains API row's grant_sql (backend/services/genie_one_eval_grants.py), not an SQL statement. Genie One MCP
    needs no grant; domain membership comes from system.information_schema.table_tags."""
    return [
        "Domains API (optional): " + _grant_row(OPTIONAL_DOMAINS_GRANT_ID).grant_sql(None, ""),
        "Domain membership: no grant beyond seeing the tables (SPK-07). Genie One MCP: no extra grant (SPK-01).",
    ]


def genie_one_eval_m2_fix_steps(app_sp: str, experiment_folder: str, access_group: str) -> list[str]:
    """Complete commands for what an installer couldn't provision: the folder
    and its permissions. Printed on either path when a step fails.
    Every argument is shell-quoted, so a folder with a space, or the
    JSON payload, stays one argument when pasted into a shell.
    `<object_id>` is left for the person to fill from get-status."""
    acl = json.dumps({"access_control_list": experiment_folder_acl(app_sp, access_group)})
    q = shlex.quote
    return [
        f"databricks workspace mkdirs {q(experiment_folder)}",
        f"databricks workspace get-status {q(experiment_folder)} -o json   # note its object_id",
        f"databricks api patch /api/2.0/permissions/directories/<object_id> --json {q(acl)}",
    ]


def ensure_genie_one_eval_objects_and_grants(w, cfg: InstallConfig, principal: str) -> dict[str, Any]:
    """Create the Genie One Eval schema and volumes and give the app SP its
    schema privileges.

    Best effort: a failure never blocks the install.
    Anything that needs a person is returned, and printed, as SQL.
    """
    catalog, schema = cfg.catalog, cfg.g1e_schema
    failures: list[str] = []
    create_sql = [
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} "
        "COMMENT 'Genie One Eval runs, questions, observations, and scores'",
        *(
            f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.{name} COMMENT '{comment}'"
            for name, comment in GENIE_ONE_EVAL_VOLUMES.items()
        ),
    ]
    created = True
    for statement in create_sql:
        try:
            sql_exec(w, cfg.warehouse_id, statement)
        except Exception as exc:
            failures.append(f"{statement.split(' COMMENT ')[0]}: {str(exc).splitlines()[-1]}")
            created = False
            break
    try:
        update_grants(
            w,
            securable_type="schema",
            full_name=f"{catalog}.{schema}",
            principal=principal,
            add=sorted(GENIE_ONE_EVAL_SCHEMA_PRIVILEGES),
        )
    except Exception as exc:
        failures.append(f"SCHEMA {catalog}.{schema}: {str(exc).splitlines()[-1]}")
    try:
        have = extract_principal_privileges(
            get_grants(w, securable_type="schema", full_name=f"{catalog}.{schema}"), principal
        )
    except Exception as exc:
        failures.append(f"verify {catalog}.{schema}: {str(exc).splitlines()[-1]}")
        have = set()
    # USE_CATALOG is granted by the GSO step on the same catalog; when that was
    # denied, the engine schema is unreachable too, so it counts here.
    try:
        have_catalog = extract_principal_privileges(
            get_grants(w, securable_type="catalog", full_name=catalog), principal
        )
    except Exception as exc:
        failures.append(f"verify {catalog}: {str(exc).splitlines()[-1]}")
        have_catalog = set()
    missing = sorted(GENIE_ONE_EVAL_SCHEMA_PRIVILEGES - have)
    missing_catalog = sorted(SP_CATALOG_PRIVILEGES - have_catalog)
    grant_sql: list[str] = []
    if failures or missing or missing_catalog:
        grant_sql = [*([f"{s};" for s in create_sql] if not created else []),
                     *genie_one_eval_grant_sql(catalog, schema, principal)]
        print(
            "[genie-workbench install] Genie One Eval schema grants are incomplete. "
            "A catalog owner or workspace admin must run:",
            flush=True,
        )
        for statement in grant_sql:
            print(f"  {statement}", flush=True)
    return {
        "schema": f"{catalog}.{schema}",
        "missing_catalog": missing_catalog,
        "missing_schema": missing,
        "failures": failures,
        "grant_sql": grant_sql,
    }


def ensure_uc_objects_and_grants(w, cfg: InstallConfig, app_sp_client_id: str) -> dict[str, Any]:
    ensure_schema(w, cfg.catalog, cfg.gso_schema, cfg.warehouse_id)
    ensure_volume(w, cfg.catalog, cfg.gso_schema, cfg.warehouse_id)
    columns_missing = ensure_tables(w, cfg.catalog, cfg.gso_schema, cfg.warehouse_id)
    ensure_vc_tables(w, cfg.catalog, cfg.gso_schema, cfg.warehouse_id)
    grant_schema_privileges(w, cfg.catalog, cfg.gso_schema, app_sp_client_id)
    grant_volume_privileges(w, cfg.catalog, cfg.gso_schema, app_sp_client_id)
    watch_grant_failures = grant_watch_system_tables(w, app_sp_client_id)
    verification = verify_required_privileges(w, cfg.catalog, cfg.gso_schema, app_sp_client_id)
    verification["watch_system_table_grant_failures"] = watch_grant_failures
    verification["watch_system_table_grant_sql"] = [
        watch_grant_sql(securable_type, full_name, privilege, app_sp_client_id)
        for securable_type, full_name, privilege in WATCH_SYSTEM_GRANTS
        if any(f.startswith(f"{securable_type} {full_name}:") for f in watch_grant_failures)
    ]
    verification["genie_one_eval"] = ensure_genie_one_eval_objects_and_grants(w, cfg, app_sp_client_id)
    verification["column_migrations_missing"] = columns_missing
    return verification

