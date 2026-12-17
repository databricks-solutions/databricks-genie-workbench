"""Grant required Unity Catalog privileges to the Genie Workbench app service principal.

Adapted from packages/genie-space-optimizer/resources/grant_app_uc_permissions.py
for the unified Genie Workbench bundle.

Usage:
    python scripts/grant_permissions.py \
        --profile DEFAULT \
        --app-name genie-workbench \
        --catalog main \
        --schema genie_space_optimizer \
        --warehouse-id <warehouse-id>
"""

import argparse
import json
import os
import subprocess
import sys
import time

# Allow importing from the GSO package (packages/genie-space-optimizer/src)
_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
_GSO_SRC = os.path.join(_SCRIPT_DIR, os.pardir, "packages", "genie-space-optimizer", "src")
if os.path.isdir(_GSO_SRC) and _GSO_SRC not in sys.path:
    sys.path.insert(0, os.path.abspath(_GSO_SRC))

# Share the GenieWatch system-table grant list and the Version Control DDL with the
# notebook installer (scripts/deploy_lib/uc.py) so both install paths stay in step.
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)
from deploy_lib.uc import WATCH_SYSTEM_GRANTS, vc_observe_statements, watch_grant_sql

# The Genie One Eval schema app.yaml reads (G1E_SCHEMA); not a flag, because
# nothing patches app.yaml to match another value.
from deploy_lib.config import G1E_SCHEMA, G1E_SETUP_LABEL

# SP privileges on the Genie One Eval engine schema (permissions.md §3), shared
# with the notebook installer like WATCH_SYSTEM_GRANTS. Smaller than the GSO set
# below: no CREATE_MODEL.
from deploy_lib.uc import (
    GENIE_ONE_EVAL_SCHEMA_PRIVILEGES,
    GENIE_ONE_EVAL_VOLUMES,
    genie_one_eval_grant_sql,
    experiment_folder_acl,
    genie_one_eval_m2_fix_steps,
    genie_one_eval_m2_person_sql,
    genie_one_eval_m2_person_steps,
)
from deploy_lib.config import canonical_g1e_group, resolve_g1e_experiment_folder

# SP privileges on the GSO optimization schema — the SP runs optimization jobs
# and needs full write access to state tables, MLflow models, and prompts.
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

def _run(cmd: list[str]) -> str:
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        stderr = (result.stderr or "").strip()
        raise RuntimeError(
            f"Command failed ({result.returncode}): {' '.join(cmd)}\n{stderr}",
        )
    return (result.stdout or "").strip()


def _run_json(cmd: list[str]) -> dict:
    out = _run(cmd)
    if not out:
        return {}
    return json.loads(out)


def _await_sql(result: dict, *, profile: str, label: str, timeout: int = 30) -> dict:
    """Poll a SQL statement until it reaches a terminal state.

    If the initial result is already terminal (SUCCEEDED, FAILED, CANCELED, CLOSED),
    return immediately. Otherwise poll GET /api/2.0/sql/statements/{id} every 5s
    until the statement completes or *timeout* seconds elapse.
    """
    TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    state = (result.get("status") or {}).get("state", "")
    if state in TERMINAL:
        return result

    stmt_id = result.get("statement_id")
    if not stmt_id:
        return result  # can't poll without an id

    print(f"[grant-permissions] {label}: waiting for statement to complete (state={state})...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(5)
        result = _run_json([
            "databricks", "api", "get", f"/api/2.0/sql/statements/{stmt_id}",
            "--profile", profile,
        ])
        state = (result.get("status") or {}).get("state", "")
        if state in TERMINAL:
            return result
        print(f"[grant-permissions] {label}: still waiting (state={state})...")

    return result  # timed out — caller will see non-SUCCEEDED state and raise


def _ensure_schema(*, profile: str, catalog: str, schema: str, warehouse_id: str) -> None:
    """Create the optimization schema if it doesn't exist."""
    schema_fqn = f"{catalog}.{schema}"
    stmt = (
        f"CREATE SCHEMA IF NOT EXISTS {schema_fqn} "
        f"COMMENT 'Genie Space Optimizer state tables, prompts, and benchmarks'"
    )
    payload = json.dumps({
        "warehouse_id": warehouse_id,
        "statement": stmt,
        "wait_timeout": "30s",
    })
    result = _run_json([
        "databricks", "api", "post", "/api/2.0/sql/statements",
        "--profile", profile,
        "--json", payload,
    ])
    result = _await_sql(result, profile=profile, label=f"Schema {schema_fqn}")
    state = (result.get("status") or {}).get("state", "")
    if state != "SUCCEEDED":
        err_msg = (result.get("status") or {}).get("error", {}).get("message", "unknown")
        raise RuntimeError(f"Schema creation failed ({state}): {err_msg}")
    print(f"[grant-permissions] Schema ensured: {schema_fqn}")


def _ensure_volume(*, profile: str, catalog: str, schema: str, warehouse_id: str) -> None:
    """Create the managed artifact volume if it doesn't exist."""
    vol_fqn = f"{catalog}.{schema}.app_artifacts"
    stmt = f"CREATE VOLUME IF NOT EXISTS {vol_fqn}"
    payload = json.dumps({
        "warehouse_id": warehouse_id,
        "statement": stmt,
        "wait_timeout": "30s",
    })
    result = _run_json([
        "databricks", "api", "post", "/api/2.0/sql/statements",
        "--profile", profile,
        "--json", payload,
    ])
    result = _await_sql(result, profile=profile, label=f"Volume {vol_fqn}")
    state = (result.get("status") or {}).get("state", "")
    if state != "SUCCEEDED":
        err_msg = (result.get("status") or {}).get("error", {}).get("message", "unknown")
        raise RuntimeError(f"Volume creation failed ({state}): {err_msg}")
    print(f"[grant-permissions] Volume ensured: {vol_fqn}")


def _sql_exec(*, profile: str, warehouse_id: str, statement: str) -> dict:
    """Execute a SQL statement via the Statement Execution API.

    Writes the JSON payload to a temp file to avoid shell escaping issues
    with multiline DDL statements.
    """
    import tempfile

    payload = json.dumps({
        "warehouse_id": warehouse_id,
        "statement": statement,
        "wait_timeout": "50s",
    })
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        f.write(payload)
        tmp_path = f.name
    try:
        result = _run_json([
            "databricks", "api", "post", "/api/2.0/sql/statements",
            "--profile", profile,
            "--json", f"@{tmp_path}",
        ])
    finally:
        import os as _os
        _os.unlink(tmp_path)
    return _await_sql(result, profile=profile, label="SQL exec")


def _ensure_tables(*, profile: str, catalog: str, schema: str, warehouse_id: str) -> None:
    """Create all GSO Delta tables if they don't exist (idempotent)."""
    from genie_space_optimizer.optimization.ddl import _ALL_DDL

    failed: list[str] = []
    for table_name, ddl_template in _ALL_DDL.items():
        stmt = ddl_template.replace("{catalog}", catalog).replace("{schema}", schema)
        result = _sql_exec(
            profile=profile, warehouse_id=warehouse_id, statement=stmt,
        )
        state = (result.get("status") or {}).get("state", "")
        if state != "SUCCEEDED":
            err_msg = (result.get("status") or {}).get("error", {}).get("message", "unknown")
            failed.append(table_name)
            print(
                f"[grant-permissions] ERROR: Table {catalog}.{schema}.{table_name} "
                f"creation failed ({state}): {err_msg}",
                file=sys.stderr,
            )
        else:
            print(f"[grant-permissions] Table ensured: {catalog}.{schema}.{table_name}")
            cdf_stmt = (
                f"ALTER TABLE {catalog}.{schema}.{table_name} "
                f"SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
            )
            cdf_result = _sql_exec(
                profile=profile, warehouse_id=warehouse_id, statement=cdf_stmt,
            )
            cdf_state = (cdf_result.get("status") or {}).get("state", "")
            if cdf_state == "SUCCEEDED":
                print(f"[grant-permissions] CDF enabled: {catalog}.{schema}.{table_name}")
            else:
                print(f"[grant-permissions] WARNING: CDF enablement failed for {table_name} (non-fatal)")

    if failed:
        raise RuntimeError(
            f"Failed to create {len(failed)} table(s): {', '.join(failed)}. "
            f"Check warehouse accessibility and permissions on {catalog}.{schema}."
        )

    _apply_column_migrations(
        profile=profile, catalog=catalog, schema=schema, warehouse_id=warehouse_id,
    )


def _apply_column_migrations(*, profile: str, catalog: str, schema: str, warehouse_id: str) -> None:
    """Bring existing GSO tables up to the current column set (additive only).

    CREATE TABLE IF NOT EXISTS leaves an existing table alone, so a schema left
    by an older install, or an upgrade that adds columns, keeps its old columns
    until something migrates it; the app then reads it in legacy mode. Runs the
    shared GSO applicator as the deployer, who normally owns these tables.
    Non-fatal: the app still works on a legacy schema.
    """
    from databricks.sdk import WorkspaceClient
    from genie_space_optimizer.common.warehouse import wh_apply_additive_column_migrations

    ws = WorkspaceClient(profile=profile)
    result = wh_apply_additive_column_migrations(ws, warehouse_id, catalog, schema)
    if result.added:
        print(f"[grant-permissions] Columns added: {', '.join(result.added)}")
    if result.missing:
        print(
            f"[grant-permissions] WARNING: could not add column(s) to {catalog}.{schema}: "
            f"{', '.join(result.missing)}. Auto-Optimize reads these tables in legacy "
            "mode until they exist; adding a column needs MODIFY on the table.",
            file=sys.stderr,
        )
    elif not result.added:
        print(f"[grant-permissions] Columns current: {catalog}.{schema}")


# Version Control control-plane objects colocated in the GSO schema. The app SP
# already holds schema-level SELECT/MODIFY/CREATE_TABLE/CREATE_VOLUME/MANAGE (see
# SP_SCHEMA_PRIVILEGES), so these tables/Volume need only to EXIST — no per-object
# grants. The file list and rendering are shared with the notebook installer
# (deploy_lib.uc.vc_observe_statements) so both install paths create the same objects.


def _ensure_vc_tables(*, profile: str, catalog: str, schema: str, warehouse_id: str) -> None:
    """Create the Version Control observe control-plane tables + Volume (idempotent).

    Colocated in the GSO schema so the app SP's existing schema grants cover them.
    """
    failed: list[str] = []
    for filename, rendered in vc_observe_statements(catalog, schema):
        result = _sql_exec(profile=profile, warehouse_id=warehouse_id, statement=rendered)
        state = (result.get("status") or {}).get("state", "")
        if state != "SUCCEEDED":
            err_msg = (result.get("status") or {}).get("error", {}).get("message", "unknown")
            failed.append(f"{filename}: {err_msg}")
            print(
                f"[grant-permissions] ERROR: VC statement failed ({state}) "
                f"from {filename}: {err_msg}",
                file=sys.stderr,
            )
    if failed:
        raise RuntimeError(
            f"Failed to apply {len(failed)} Version Control DDL statement(s): "
            f"{'; '.join(failed)}. Check warehouse accessibility and privileges on "
            f"{catalog}.{schema}."
        )
    print(f"[grant-permissions] Version Control control plane ensured in {catalog}.{schema}")


def _update_grants(
    *,
    profile: str,
    securable_type: str,
    full_name: str,
    principal: str,
    add: list[str],
) -> dict:
    payload = {
        "changes": [
            {
                "principal": principal,
                "add": add,
            },
        ],
    }
    return _run_json(
        [
            "databricks", "grants", "update",
            securable_type, full_name,
            "--profile", profile,
            "--json", json.dumps(payload),
            "-o", "json",
        ],
    )


def _get_grants(*, profile: str, securable_type: str, full_name: str) -> dict:
    return _run_json(
        [
            "databricks", "grants", "get",
            securable_type, full_name,
            "--profile", profile,
            "-o", "json",
        ],
    )


def _extract_principal_privileges(grants: dict, principal: str) -> set[str]:
    assignments = grants.get("privilege_assignments") or []
    target = principal.strip().lower()
    for assignment in assignments:
        if not isinstance(assignment, dict):
            continue
        assignee = str(assignment.get("principal") or "").strip().lower()
        if assignee != target:
            continue
        values: set[str] = set()
        for priv in assignment.get("privileges") or []:
            if isinstance(priv, str):
                values.add(priv.strip().upper())
            elif isinstance(priv, dict):
                raw = priv.get("privilege") or priv.get("name") or priv.get("value")
                if raw:
                    values.add(str(raw).strip().upper())
        return values
    return set()


def _verify_required_privileges(
    *, profile: str, principal: str, catalog: str, schema: str,
) -> None:
    schema_fqn = f"{catalog}.{schema}"
    catalog_grants = _get_grants(profile=profile, securable_type="catalog", full_name=catalog)
    schema_grants = _get_grants(profile=profile, securable_type="schema", full_name=schema_fqn)
    have_catalog = _extract_principal_privileges(catalog_grants, principal)
    have_schema = _extract_principal_privileges(schema_grants, principal)
    missing_catalog = sorted(SP_CATALOG_PRIVILEGES - have_catalog)
    missing_schema = sorted(SP_SCHEMA_PRIVILEGES - have_schema)
    if missing_catalog or missing_schema:
        raise RuntimeError(
            f"Grant verification failed for SP {principal}. "
            f"Missing catalog privileges={missing_catalog or '[]'} on {catalog}; "
            f"missing schema privileges={missing_schema or '[]'} on {schema_fqn}."
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Grant Unity Catalog privileges to Genie Workbench app SP.",
    )
    parser.add_argument("--profile", required=True)
    parser.add_argument("--app-name", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--warehouse-id", default=None)
    # Genie One Eval: only to print the person's steps with the
    # deploy's real values; empty means the defaults.
    parser.add_argument("--g1e-experiment-folder", default="")
    # The Genie One Eval access group, given CAN_READ on the folder.
    parser.add_argument("--g1e-group", default="")
    args = parser.parse_args()

    # Create schema and volume if warehouse ID provided
    if args.warehouse_id:
        _ensure_schema(
            profile=args.profile, catalog=args.catalog,
            schema=args.schema, warehouse_id=args.warehouse_id,
        )
        _ensure_volume(
            profile=args.profile, catalog=args.catalog,
            schema=args.schema, warehouse_id=args.warehouse_id,
        )
        _ensure_tables(
            profile=args.profile, catalog=args.catalog,
            schema=args.schema, warehouse_id=args.warehouse_id,
        )
        _ensure_vc_tables(
            profile=args.profile, catalog=args.catalog,
            schema=args.schema, warehouse_id=args.warehouse_id,
        )
    else:
        print(
            "[grant-permissions] WARNING: --warehouse-id not provided, "
            "skipping schema and volume creation",
            file=sys.stderr,
        )

    # Resolve app SP
    try:
        app = _run_json([
            "databricks", "apps", "get", args.app_name,
            "--profile", args.profile, "-o", "json",
        ])
    except Exception as err:
        msg = str(err).lower()
        if "does not exist" in msg or "resource_does_not_exist" in msg:
            print(
                f"[grant-permissions] WARNING: App '{args.app_name}' not found — "
                "grants NOT applied. Run deploy again after app is created.",
                file=sys.stderr,
            )
            return 0
        raise

    principal = (
        app.get("service_principal_client_id")
        or app.get("service_principal_name")
        or ""
    ).strip()
    if not principal:
        raise RuntimeError(
            "Could not resolve app service principal from `databricks apps get` output.",
        )

    schema_fqn = f"{args.catalog}.{args.schema}"

    # Catalog grants
    try:
        _update_grants(
            profile=args.profile, securable_type="catalog",
            full_name=args.catalog, principal=principal,
            add=sorted(SP_CATALOG_PRIVILEGES),
        )
    except Exception as err:
        if "manage" in str(err).lower() or "permission" in str(err).lower():
            print(
                f"[grant-permissions] WARNING: Cannot grant USE_CATALOG on '{args.catalog}' — "
                "you don't have MANAGE permission on this catalog.\n"
                "  Ask a catalog owner/admin to run:\n"
                f"    GRANT USE_CATALOG ON CATALOG `{args.catalog}` TO `{principal}`",
                file=sys.stderr,
            )
        else:
            raise

    # Schema grants
    try:
        _update_grants(
            profile=args.profile, securable_type="schema",
            full_name=schema_fqn, principal=principal,
            add=sorted(SP_SCHEMA_PRIVILEGES),
        )
    except Exception as err:
        if "does not exist" in str(err).lower():
            print(
                f"[grant-permissions] WARNING: Schema '{schema_fqn}' does not exist — "
                "schema grants NOT applied. Run deploy again after the schema exists.",
                file=sys.stderr,
            )
            return 0
        raise

    # Verify grants
    try:
        _verify_required_privileges(
            profile=args.profile, principal=principal,
            catalog=args.catalog, schema=args.schema,
        )
    except Exception as err:
        err_str = str(err).lower()
        if "does not exist" in err_str:
            print(
                f"[grant-permissions] WARNING: Verification skipped — {err}",
                file=sys.stderr,
            )
            return 0
        # Don't hard-fail on verification — grants may have been partially applied
        # (e.g. schema grants succeeded but catalog grant needs admin)
        print(
            f"[grant-permissions] WARNING: Grant verification incomplete — {err}\n"
            "  The app may still work if the SP already has catalog access via group inheritance.",
            file=sys.stderr,
        )

    # Volume grants
    vol_fqn = f"{schema_fqn}.app_artifacts"
    try:
        _update_grants(
            profile=args.profile, securable_type="volume",
            full_name=vol_fqn, principal=principal,
            add=["READ_VOLUME", "WRITE_VOLUME"],
        )
    except Exception as err:
        if "does not exist" in str(err).lower():
            print(
                f"[grant-permissions] WARNING: Volume '{vol_fqn}' does not exist — "
                "volume grants NOT applied.",
                file=sys.stderr,
            )
        else:
            print(
                f"[grant-permissions] WARNING: Could not grant volume privileges: {err}",
                file=sys.stderr,
            )

    print(f"[grant-permissions] SP grants applied: principal={principal} on {schema_fqn}")

    _grant_genie_one_eval(
        profile=args.profile, catalog=args.catalog, schema=G1E_SCHEMA,
        principal=principal, warehouse_id=args.warehouse_id,
    )

    # GenieWatch system-table grants — best-effort. Only a workspace admin can
    # issue these, so failures are warnings, not hard errors.
    _grant_watch_system_tables(profile=args.profile, principal=principal)

    # Genie One Eval: the same folder and scope steps as the
    # notebook installer (deploy_lib/g1e_job.py), through the CLI.
    experiment_folder = resolve_g1e_experiment_folder(args.g1e_experiment_folder, principal)
    # The group the app checks: deploy.sh's GENIE_ONE_EVAL_GROUP, the value
    # app.yaml gets, not the template, which holds a placeholder.
    group = canonical_g1e_group(args.g1e_group)
    problems = _provision_genie_one_eval_m2(
        profile=args.profile, principal=principal, experiment_folder=experiment_folder, group=group,
    )
    _print_genie_one_eval_m2_steps(
        principal=principal, experiment_folder=experiment_folder, group=group, problems=problems,
    )

    return 0


def _provision_genie_one_eval_m2(
    *, profile: str, principal: str, experiment_folder: str, group: str,
) -> list[str]:
    """Create the experiment folder with its permissions.

    Best effort, like the notebook installer: each failed step is returned for
    the person, and the deploy goes on (tracing is optional until a person
    finishes it).
    """
    problems: list[str] = []
    try:
        _run(["databricks", "workspace", "mkdirs", experiment_folder, "--profile", profile])
        status = _run_json([
            "databricks", "workspace", "get-status", experiment_folder, "--profile", profile, "-o", "json",
        ])
        object_id = status.get("object_id")
        if not object_id:
            raise RuntimeError("no object_id after mkdirs")
        _run([
            "databricks", "api", "patch", f"/api/2.0/permissions/directories/{object_id}",
            "--profile", profile,
            "--json", json.dumps({"access_control_list": experiment_folder_acl(principal, group)}),
        ])
        print(f"[grant-permissions] Genie One Eval experiment folder ready: {experiment_folder}")
    except Exception as err:
        problems.append(f"experiment folder {experiment_folder}: {str(err).splitlines()[-1]}")
    return problems


# Step 4's Genie One Eval headers name ADR-118's model, from the installers' one label (deploy_lib.config).


def _print_genie_one_eval_m2_steps(
    *, principal: str, experiment_folder: str, group: str, problems: list[str],
) -> None:
    """Print the grants and workspace steps a person makes (permissions.md §3
    and §4), and complete fix-up commands for any step that failed.
    None of the printed grants is applied here, and the system-table grants
    are already in WATCH_SYSTEM_GRANTS above."""
    print(f"[grant-permissions] {G1E_SETUP_LABEL}: a person runs this SQL (permissions.md §4):")
    for line in genie_one_eval_m2_person_sql(principal):
        print(f"    {line}")
    print(f"[grant-permissions] {G1E_SETUP_LABEL}: and these workspace steps:")
    for step in genie_one_eval_m2_person_steps():
        print(f"    - {step}")
    if problems:
        print(
            f"[grant-permissions] WARNING: {G1E_SETUP_LABEL} setup incomplete:\n"
            + "".join(f"  - {p}\n" for p in problems)
            + "  A person runs:",
            file=sys.stderr,
        )
        for step in genie_one_eval_m2_fix_steps(principal, experiment_folder, group):
            print(f"    {step}", file=sys.stderr)


def _grant_genie_one_eval(
    *, profile: str, catalog: str, schema: str, principal: str, warehouse_id: str | None,
) -> None:
    """Create the Genie One Eval schema and volumes and give the app SP its
    schema privileges, like the notebook installer (deploy_lib/uc.py).

    Best effort: a failure never stops the install; it's a warning that prints
    the SQL a catalog owner or workspace admin must run.
    """
    schema_fqn = f"{catalog}.{schema}"
    problems: list[str] = []
    statements = [
        f"CREATE SCHEMA IF NOT EXISTS {schema_fqn} "
        "COMMENT 'Genie One Eval runs, questions, observations, and scores'",
        *(
            f"CREATE VOLUME IF NOT EXISTS {schema_fqn}.{name} COMMENT '{comment}'"
            for name, comment in GENIE_ONE_EVAL_VOLUMES.items()
        ),
    ]
    created = False
    if warehouse_id:
        for stmt in statements:
            try:
                result = _sql_exec(profile=profile, warehouse_id=warehouse_id, statement=stmt)
            except Exception as err:
                result = {"status": {"state": "ERROR", "error": {"message": str(err).splitlines()[-1]}}}
            state = (result.get("status") or {}).get("state", "")
            if state != "SUCCEEDED":
                err_msg = (result.get("status") or {}).get("error", {}).get("message", "unknown")
                problems.append(f"{stmt.split(' COMMENT ')[0]} ({state}): {err_msg}")
                break
        else:
            created = True
            print(f"[grant-permissions] Genie One Eval schema and volumes ensured: {schema_fqn}")
    else:
        problems.append("--warehouse-id not provided; schema and volumes not created")

    try:
        _update_grants(
            profile=profile, securable_type="schema",
            full_name=schema_fqn, principal=principal,
            add=sorted(GENIE_ONE_EVAL_SCHEMA_PRIVILEGES),
        )
    except Exception as err:
        problems.append(f"schema privileges on {schema_fqn}: {str(err).splitlines()[-1]}")

    try:
        have = _extract_principal_privileges(
            _get_grants(profile=profile, securable_type="schema", full_name=schema_fqn), principal,
        )
    except Exception as err:
        problems.append(f"verify {schema_fqn}: {str(err).splitlines()[-1]}")
        have = set()
    missing = sorted(GENIE_ONE_EVAL_SCHEMA_PRIVILEGES - have)
    if missing:
        problems.append(f"missing on {schema_fqn}: {missing}")
    # USE_CATALOG comes from the GSO grant on the same catalog above; when that
    # was denied, the engine schema is unreachable too.
    try:
        have_catalog = _extract_principal_privileges(
            _get_grants(profile=profile, securable_type="catalog", full_name=catalog), principal,
        )
    except Exception as err:
        problems.append(f"verify {catalog}: {str(err).splitlines()[-1]}")
        have_catalog = set()
    missing_catalog = sorted(SP_CATALOG_PRIVILEGES - have_catalog)
    if missing_catalog:
        problems.append(f"missing on catalog {catalog}: {missing_catalog}")

    if not problems:
        print(f"[grant-permissions] Genie One Eval grants applied: principal={principal} on {schema_fqn}")
        return
    print(
        "[grant-permissions] WARNING: Genie One Eval schema grants are incomplete:\n"
        + "".join(f"  - {p}\n" for p in problems)
        + "  A catalog owner or workspace admin must run:",
        file=sys.stderr,
    )
    for stmt in [*([f"{s};" for s in statements] if not created else []),
                 *genie_one_eval_grant_sql(catalog, schema, principal)]:
        print(f"    {stmt}", file=sys.stderr)


def _grant_watch_system_tables(*, profile: str, principal: str) -> None:
    """Grant SELECTs on `system.*` to the app SP so /api/watch/* SQL can run.

    Idempotent (re-running is a no-op). Each grant is best-effort — a missing
    table or a permission denial logs a warning and continues.
    """
    failures: list[str] = []
    failed_sql: list[str] = []
    for securable_type, full_name, privilege in WATCH_SYSTEM_GRANTS:
        try:
            _update_grants(
                profile=profile,
                securable_type=securable_type.lower(),
                full_name=full_name,
                principal=principal,
                add=[privilege],
            )
            print(
                f"[grant-permissions] GenieWatch grant: "
                f"{privilege} on {securable_type} {full_name} -> {principal}"
            )
        except Exception as err:
            msg = str(err)
            failures.append(f"{securable_type} {full_name}: {msg.splitlines()[-1]}")
            failed_sql.append(watch_grant_sql(securable_type, full_name, privilege, principal))
    if failures:
        print(
            "[grant-permissions] WARNING: some GenieWatch system-table grants "
            "could not be applied (a workspace admin must run these). The merged "
            "app will work but cost / usage / lineage panels may be empty:",
            file=sys.stderr,
        )
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        print("  SQL to run as a workspace admin:", file=sys.stderr)
        for stmt in failed_sql:
            print(f"    {stmt}", file=sys.stderr)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"[grant-permissions] ERROR: {exc}", file=sys.stderr)
        raise
