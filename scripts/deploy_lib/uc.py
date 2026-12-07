"""Unity Catalog provisioning for notebook installs."""

from __future__ import annotations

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
]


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
    verification["column_migrations_missing"] = columns_missing
    return verification

