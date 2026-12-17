"""Genie One Eval's install-time access steps.

Both installers run these on a full install, never on --update (ID-5 item 7): the notebook path from install.py, and
the terminal path from deploy.sh through this module's CLI (`python -m scripts.deploy_lib.g1e_access`). Each step is
idempotent, says what it did in words, and never revokes a grant. A step the installing admin can't make is printed
as SQL or a request, "left for" the owner that must run it.

The steps, in order:
1. The default asking group: created after a confirmation (yes by default), or an existing group is named instead.
2. Act-as: the app's service principal and the installing admin are added to the group's rule set.
3. Code folder: `users` CAN READ on the folder the asking run reads.
4. The engine-schema check: `users` and `account users` hold no USE SCHEMA, SELECT, MODIFY or ALL PRIVILEGES.
5. The trace table: a filtered view over it in the engine schema, then SELECT for the app on that view.
"""

from __future__ import annotations

import copy
import sys
from dataclasses import dataclass
from typing import Callable
from urllib.parse import quote

from .config import (
    G1E_SCHEMA,
    InstallConfig,
    canonical_default_ask_group,
    canonical_g1e_account_id,
    canonical_g1e_trace_table,
    engine_app_settings,
    resolve_trace_app_value,
)
from .uc import extract_principal_privileges, get_grants, sql_exec
from .workspace_source import workspace_api_path

StatusFn = Callable[[str], None]
ConfirmFn = Callable[[str], bool]
ExistingFn = Callable[[str], str]

ACCOUNT_GROUPS_PATH = "/api/2.0/account/scim/v2/Groups"
PERMISSION_ASSIGNMENT_PATH = "/api/2.0/preview/permissionassignments/principals/{group_id}"
WORKSPACE_GROUP_PATH = "/api/2.0/preview/scim/v2/Groups/{group_id}"
RULE_SETS_PATH = "/api/2.0/preview/accounts/access-control/rule-sets"
ASSUMER_ROLE = "roles/group.assumer"
GROUP_ENTITLEMENTS = ("workspace-access", "databricks-sql-access")
ENGINE_REFUSED_PRIVILEGES = ("USE_SCHEMA", "SELECT", "MODIFY", "ALL_PRIVILEGES")
ENGINE_REFUSED_PRINCIPALS = ("users", "account users")

# The filtered view over the trace table in the engine schema. Placeholders: {view} the view's name,
# {trace} the trace table, {observations} the engine's observations table. Every identifier is backtick-quoted.
def genie_one_eval_access_steps() -> list[str]:
    """What the access steps do for the default asking group, printed after an install. Built from the
    constants the steps write with, so the printed text can't drift from what runs."""
    return [
        f"The default asking group gets the entitlements {', '.join(GROUP_ENTITLEMENTS)} (the access steps).",
        f"Act-as: the app's service principal and the installing admin are added to the group's {ASSUMER_ROLE} "
        "rule (the rule set, ADR-118).",
        "Each scope's own grants come from its Setup page, or from Run these grants as me (ADR-119).",
    ]


# TS-1 (uc 1.74): the filtered view's template, its plan and the quoting have one home, genie_one_eval.app_settings,
# shared with the app (Setup's statements and its run-as-me). Imported, never copied.
_APP = engine_app_settings()
TRACE_VIEW_TEMPLATE = _APP.TRACE_VIEW_TEMPLATE
TraceViewPlan = _APP.TraceViewPlan
qi = _APP.qi
qfqn = _APP.qfqn
grants_for_view = _APP.grants_for_view
trace_view_plan = _APP.trace_view_plan


def _api(w, method: str, path: str, body=None):
    return w.api_client.do(method=method, path=path, body=body)


def _last_line(exc: Exception) -> str:
    lines = str(exc).strip().splitlines()
    return lines[-1] if lines else repr(exc)


def rule_set_name(account_id: str, group_id: str) -> str:
    return f"accounts/{account_id}/groups/{group_id}/ruleSets/default"


@dataclass(frozen=True)
class AskGroup:
    name: str = ""
    group_id: str = ""


@dataclass(frozen=True)
class G1eAccessResult:
    trace_app_value: str
    ask_group: AskGroup


# ── 1. The default asking group ─────────────────────────────────────

def find_account_group(w, name: str) -> dict | None:
    """The account group with this display name (case-insensitive), or None."""
    expression = 'displayName eq "' + name + '"'
    data = _api(w, "GET", f"{ACCOUNT_GROUPS_PATH}?filter={quote(expression, safe='')}") or {}
    for group in data.get("Resources") or []:
        if str(group.get("displayName", "")).strip().lower() == name.strip().lower() and group.get("id"):
            return {"id": str(group["id"]), "displayName": str(group["displayName"])}
    return None


def create_account_group(w, name: str) -> str:
    created = _api(w, "POST", ACCOUNT_GROUPS_PATH, {"displayName": name})
    return str(created["id"])


def assign_group_to_workspace(w, group_id: str) -> None:
    _api(w, "PUT", PERMISSION_ASSIGNMENT_PATH.format(group_id=group_id), {"permissions": ["USER"]})


def grant_group_entitlements(w, group_id: str) -> None:
    _api(
        w,
        "PATCH",
        WORKSPACE_GROUP_PATH.format(group_id=group_id),
        {
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": "entitlements",
                "value": [{"value": value} for value in GROUP_ENTITLEMENTS],
            }],
        },
    )


def ensure_default_ask_group(
    w, name: str, *, confirm: ConfirmFn, ask_existing: ExistingFn, status: StatusFn,
) -> AskGroup:
    """The default asking group: used as it is when it exists; created, with the admin's confirmation, when not;
    or an existing group is named when this user can't create one. Nothing is changed on an existing group."""
    if not name:
        status("No default asking group: G1E_DEFAULT_ASK_GROUP is empty, so a run must name the group it asks as.")
        return AskGroup()
    try:
        found = find_account_group(w, name)
    except Exception as exc:  # noqa: BLE001 - a failed lookup is reported, then the create path decides
        status(f"Could not look up the account group '{name}' ({_last_line(exc)}).")
        found = None
    if found:
        status(f"The default asking group '{name}' exists. It's used as it is: its access isn't changed.")
        return AskGroup(name, found["id"])

    status(
        f"The default asking group '{name}' doesn't exist. Creating it creates the account group `{name}`, with no "
        "members and no data access; the scope's grants give it access. It then gets workspace access and "
        "Databricks SQL access here, so a run with no group of its own can ask Genie One as it."
    )
    if not confirm(f"Create the account group '{name}'?"):
        status(f"Not created. Runs need a group they name until '{name}' exists; run the installer again to create it.")
        return AskGroup()
    try:
        group_id = create_account_group(w, name)
    except Exception as exc:  # noqa: BLE001 - no privilege to create an account group is the expected case
        status(f"Could not create '{name}' ({_last_line(exc)}). This user can't create account groups.")
        existing = (ask_existing(name) or "").strip()
        if not existing:
            status("No existing group was named. Set GENIE_G1E_DEFAULT_ASK_GROUP to an existing group and run again.")
            return AskGroup()
        try:
            found = find_account_group(w, existing)
        except Exception as lookup_exc:  # noqa: BLE001
            status(f"Could not look up '{existing}' ({_last_line(lookup_exc)}). Nothing is set.")
            return AskGroup()
        if not found:
            status(f"No account group is named '{existing}'. Nothing is set.")
            return AskGroup()
        status(f"Using the existing account group '{existing}' as the default asking group.")
        return AskGroup(existing, found["id"])

    status(f"Created the account group '{name}', with no members.")
    for label, action in (
        ("assigned to this workspace", lambda: assign_group_to_workspace(w, group_id)),
        ("given workspace access and Databricks SQL access", lambda: grant_group_entitlements(w, group_id)),
    ):
        try:
            action()
            status(f"'{name}' {label}.")
        except Exception as exc:  # noqa: BLE001
            status(f"WARNING: '{name}' not {label} ({_last_line(exc)}). A workspace admin must do this.")
    return AskGroup(name, group_id)


# ── 1b. The installing admin as a member of the default group ───────

def is_account_group_member(w, group_id: str, user_id: str) -> bool:
    data = _api(w, "GET", f"{ACCOUNT_GROUPS_PATH}/{group_id}?attributes=members") or {}
    return any(str(m.get("value")) == str(user_id) for m in data.get("members") or [])


def add_account_group_member(w, group_id: str, user_id: str) -> None:
    _api(w, "PATCH", f"{ACCOUNT_GROUPS_PATH}/{group_id}", {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "add", "path": "members", "value": [{"value": str(user_id)}]}],
    })


def admin_member_of_default_group(
    w, ask: AskGroup, admin: str, admin_id: str, *, confirm: ConfirmFn, status: StatusFn,
) -> str:
    """A person may start a run only as a group they're a member of, the one thing the
    app can verify. The installing admin becomes a member of the default group after their own confirmation, so
    they can start the first run. Returns already | added | declined | refused."""
    try:
        if is_account_group_member(w, ask.group_id, admin_id):
            status(f"You're already a member of '{ask.name}'. Nothing was changed.")
            return "already"
    except Exception as exc:  # noqa: BLE001 - an unreadable membership is asked about, never assumed
        status(f"Could not read the members of '{ask.name}' ({_last_line(exc)}).")
    status(
        f"Runs ask Genie One as '{ask.name}', and a person may start one only as a group they're a member of. Adding "
        f"you ({admin}) lets you start the first run. Other testers are added by the group's manager."
    )
    if not confirm(f"Add you as a member of '{ask.name}'?"):
        status(f"Not added. Ask the manager of '{ask.name}' to add you before you start a run as it.")
        return "declined"
    try:
        add_account_group_member(w, ask.group_id, admin_id)
    except Exception as exc:  # noqa: BLE001
        status(f"Could not add you to '{ask.name}' ({_last_line(exc)}). Ask its manager or an account admin.")
        return "refused"
    status(f"You're now a member of '{ask.name}'.")
    return "added"


# ── 2. Act-as on the default group (ADR-118's read-modify-write) ───────────

def _read_rule_set(w, name: str) -> dict:
    return _api(w, "GET", f"{RULE_SETS_PATH}?name={quote(name, safe='')}&etag=") or {}


def _is_stale(exc: Exception) -> bool:
    text = str(exc).lower()
    return "etag" in text or "conflict" in text or "aborted" in text


def act_as_default_group(
    w, account_id: str, group_id: str, group_name: str, principals: list[str], *, status: StatusFn,
) -> str:
    """Add `principals` to the group's roles/group.assumer rule, as the installing admin. Every other rule is kept,
    roles/group.manager among them. Returns already | granted | not_visible_yet | refused | conflict."""
    name = rule_set_name(account_id, group_id)
    admin_label = ", ".join(principals)
    rule_set: dict = {}
    for attempt in (1, 2):
        rule_set = _read_rule_set(w, name)
        rules = copy.deepcopy(rule_set.get("grant_rules") or [])
        assumer = next((rule for rule in rules if rule.get("role") == ASSUMER_ROLE), None)
        have = set((assumer or {}).get("principals") or [])
        missing = [principal for principal in principals if principal not in have]
        if not missing:
            status(f"The app already can act as '{group_name}' ({admin_label}). Nothing was written.")
            return "already"
        if assumer is None:
            rules.append({"role": ASSUMER_ROLE, "principals": list(missing)})
        else:
            assumer["principals"] = [*(assumer.get("principals") or []), *missing]
        try:
            _api(w, "PUT", RULE_SETS_PATH, {
                "name": name,
                "rule_set": {"name": name, "etag": rule_set.get("etag", ""), "grant_rules": rules},
            })
            break
        except Exception as exc:  # noqa: BLE001
            if attempt == 1 and _is_stale(exc):
                continue  # the rules changed between the read and the write: read again, redo the change once
            if _is_stale(exc):
                status(f"The rules of '{group_name}' changed while this was saved. Run the installer again.")
                return "conflict"
            status(
                f"Could not let the app act as '{group_name}' ({_last_line(exc)}). Ask the group's manager, "
                f"or an account admin, to add {admin_label} with the Assume permission (Permissions on the group)."
            )
            return "refused"

    back = _read_rule_set(w, name)
    assumer_back = next((rule for rule in back.get("grant_rules") or [] if rule.get("role") == ASSUMER_ROLE), {})
    if all(principal in (assumer_back.get("principals") or []) for principal in principals):
        status(f"Done. The app can act as '{group_name}' ({admin_label}), which the one-time run needs.")
        return "granted"
    status(f"Saved, but the permissions of '{group_name}' don't show it yet. Check again in a few minutes.")
    return "not_visible_yet"


# ── 3. users CAN VIEW on the code folder ───────────────────────────────────

def grant_users_can_view(w, folder: str, *, status: StatusFn) -> bool:
    """`users` gets CAN READ on the folder the asking run's code is in (ADR-118 install item 2's "CAN VIEW": a
    workspace folder's lowest level is CAN_READ; CAN_VIEW is refused as an unhandled level, found on the sandbox
    install 2026-12-07). The PATCH adds the entry; the others stay."""
    try:
        info = _api(w, "GET", f"/api/2.0/workspace/get-status?path={quote(workspace_api_path(folder), safe='')}") or {}
        object_id = info.get("object_id")
        if not object_id:
            raise RuntimeError("no object_id for the folder")
        _api(
            w,
            "PATCH",
            f"/api/2.0/permissions/directories/{object_id}",
            {"access_control_list": [{"group_name": "users", "permission_level": "CAN_READ"}]},
        )
    except Exception as exc:  # noqa: BLE001
        status(
            f"WARNING: users can't be given CAN READ on {folder} ({_last_line(exc)}). A workspace admin must do this: "
            "add the group `users` with CAN_READ on that folder."
        )
        return False
    status(f"Users can view the code folder {folder} (CAN READ, added; nothing else changed).")
    return True


# ── 4. The engine-schema check ─────────────────────────────────────────────

def engine_schema_findings(w, catalog: str, schema: str) -> list[tuple[str, list[str]]]:
    grants = get_grants(w, securable_type="schema", full_name=f"{catalog}.{schema}")
    findings = []
    for principal in ENGINE_REFUSED_PRINCIPALS:
        have = extract_principal_privileges(grants, principal) & set(ENGINE_REFUSED_PRIVILEGES)
        if have:
            findings.append((principal, sorted(have)))
    return findings


def engine_schema_check(w, catalog: str, schema: str, *, status: StatusFn) -> list[str]:
    """Names the grants that let every asking group read the engine's answer keys. Never revokes: each one is
    printed as "left for the catalog owner", with the REVOKE text."""
    full = f"{catalog}.{schema}"
    try:
        findings = engine_schema_findings(w, catalog, schema)
    except Exception as exc:  # noqa: BLE001
        status(
            f"Could not read the grants on {full} ({_last_line(exc)}). Check by hand that `users` and `account users` "
            "hold none of USE SCHEMA, SELECT, MODIFY or ALL PRIVILEGES there."
        )
        return []
    if not findings:
        status(f"The engine schema {full}: `users` and `account users` hold none of those privileges. Nothing to do.")
        return []
    lines = []
    for principal, privileges in findings:
        text = (
            f"REVOKE {', '.join(p.replace('_', ' ') for p in privileges)} ON SCHEMA {qfqn(catalog, schema)} "
            f"FROM {qi(principal)};"
        )
        lines.append(text)
        status(
            f"Left for the catalog owner: `{principal}` holds {', '.join(privileges)} on {full}, so every asking group "
            f"could read the answer keys. The installer never revokes. The owner runs: {text}"
        )
    return lines


# ── 5. The trace table ────────────────────────────────────────

def _run_statements(w, warehouse_id: str, statements: list[tuple[str, str]], *, status: StatusFn) -> None:
    """Run each (statement, owner) in turn. A step that fails is printed as left for its owner, and the rest still run."""
    for statement, owner in statements:
        try:
            sql_exec(w, warehouse_id, statement)
            status(f"Done: {statement.splitlines()[0]} ...")
        except Exception as exc:  # noqa: BLE001
            status(f"Could not run it ({_last_line(exc)}). Left for {owner}:")
            status(f"  {statement};")


def ensure_trace_view(w, cfg: InstallConfig, *, app_sp: str, admin: str, warehouse_id: str, status: StatusFn) -> str:
    """Returns the value app.yaml's G1E_TRACE_TABLE takes: "" when off, the view's name when a view is in use."""
    setting = cfg.g1e_trace_table
    if not setting:
        status("Trace table: off (GENIE_G1E_TRACE_TABLE is empty). The app reads Genie One's turns without it.")
        return ""
    engine_catalog = cfg.catalog
    try:
        info = w.tables.get(full_name=setting)
        table_type = str(getattr(info.table_type, "value", info.table_type) or "").upper()
    except Exception as exc:  # noqa: BLE001
        status(
            f"Could not read the trace table '{setting}' ({_last_line(exc)}). Nothing is created. Left for the table's "
            f"owner: the view is {resolve_trace_app_value(setting, engine_catalog)}."
        )
        return resolve_trace_app_value(setting, engine_catalog)

    if "VIEW" in table_type:
        trace_catalog, trace_schema, trace_name = setting.split(".")
        status(f"'{setting}' is a view, so the app reads it as given. No view is created.")
        grants = [
            (statement, "the table's owner")
            for statement in grants_for_view(trace_catalog, trace_schema, trace_name, app_sp)
        ]
        _run_statements(w, warehouse_id, grants, status=status)
        return setting

    plan = trace_view_plan(setting, engine_catalog, G1E_SCHEMA, app_sp, admin)
    status(
        f"'{setting}' is a table. The app reads a filtered view of it instead, {plan.view}: the engine's own turns "
        "(by conversation ID), nothing else. The admin first gets SELECT on the engine's observations, which the view "
        "runs with."
    )
    _run_statements(
        w,
        warehouse_id,
        [
            (plan.owner_grant, "the catalog owner"),
            (plan.create_view, "the table's owner"),
            *((statement, "the table's owner") for statement in plan.app_grants),
        ],
        status=status,
    )
    return resolve_trace_app_value(setting, engine_catalog)


def save_trace_setting(w, cfg: InstallConfig, *, reads: str, admin: str, status: StatusFn) -> None:
    """TS-1 (uc 1.74): the trace table the install was given, written to the app's settings row (source installer) as
    well as app.yaml, so a re-install changes it and the app reads the same value the job does. ``reads`` is what
    app.yaml's G1E_TRACE_TABLE takes ("" when off). A failed write is left for the admin and never stops the install:
    the app's Settings sets it instead."""
    setting = (cfg.g1e_trace_table or "").strip() or None
    statements = [
        _APP.ddl_sql(cfg.catalog, G1E_SCHEMA),
        _APP.insert_literal_sql(cfg.catalog, G1E_SCHEMA, value=setting, reads=(reads or None), source="installer",
                                set_by=admin),
    ]
    try:
        for statement in statements:
            sql_exec(w, cfg.warehouse_id, statement)
    except Exception as exc:  # noqa: BLE001
        status(f"Could not save the trace table to the app's settings ({_last_line(exc)}). Set it in the app's "
               "Settings instead (Setup, Trace table).")
        return
    status(f"Trace table saved to the app's settings: {setting or 'off'}.")


# ── Orchestration ──────────────────────────────────────────────────────────

def _admin_user(w) -> str:
    me = w.current_user.me()
    user_name = getattr(me, "user_name", None)
    if user_name:
        return str(user_name)
    raise RuntimeError("Could not resolve the installing admin's user name")


def _admin_id(w) -> str:
    me = w.current_user.me()
    return str(getattr(me, "id", "") or "")


def run_g1e_access_steps(
    w,
    cfg: InstallConfig,
    *,
    app_sp: str,
    code_folder: str | list[str] | tuple[str, ...],
    status: StatusFn,
    confirm: ConfirmFn,
    ask_existing: ExistingFn,
    confirm_member: ConfirmFn | None = None,
) -> G1eAccessResult:
    """The five install steps, in order. Full installs only: the callers skip this on --update."""
    admin = _admin_user(w)
    ask = ensure_default_ask_group(
        w, cfg.g1e_default_ask_group, confirm=confirm, ask_existing=ask_existing, status=status,
    )
    if ask.group_id:
        # The admin's membership is its own question (the notebook's second widget; the terminal's second Y/n).
        admin_member_of_default_group(w, ask, admin, _admin_id(w), confirm=confirm_member or confirm, status=status)
        if not cfg.g1e_account_id:
            status(
                f"Act-as on '{ask.name}' is not set: GENIE_G1E_ACCOUNT_ID is empty, so the app can't read the group's "
                "rules to add the app's Act-as. Set it and run the installer again."
            )
        elif not app_sp:
            status(f"Act-as on '{ask.name}' is not set: the app's service principal is unknown.")
        else:
            act_as_default_group(
                w,
                cfg.g1e_account_id,
                ask.group_id,
                ask.name,
                [f"servicePrincipals/{app_sp}"],  # Act-as is the app's, which the one-time run's submit needs
                status=status,
            )
    # FD-14 (the dev walk): the asking run reads its notebooks and installs the engine wheel, which the bundle keeps
    # in two folders (files, artifacts); each gets CAN_READ, and the bundle's state folder never does.
    folders = [code_folder] if isinstance(code_folder, str) else list(code_folder)
    folders = [f for f in folders if f]
    for folder in folders:
        grant_users_can_view(w, folder, status=status)
    if not folders:
        status("No code folder was given, so users' CAN READ was not set on the code the asking run reads.")
    engine_schema_check(w, cfg.catalog, G1E_SCHEMA, status=status)
    trace_value = ensure_trace_view(
        w, cfg, app_sp=app_sp, admin=admin, warehouse_id=cfg.warehouse_id, status=status,
    )
    # TS-1 (uc 1.74): both installers take this step, so the settings row and app.yaml agree
    save_trace_setting(w, cfg, reads=trace_value, admin=admin, status=status)
    return G1eAccessResult(trace_app_value=trace_value, ask_group=ask)


# ── The terminal path's CLI (deploy.sh, full installs only) ────────────────

def _terminal_confirm(question: str) -> bool:
    """Yes is the default: Enter (or no terminal to answer) says yes, and the question and the answer are printed."""
    if not sys.stdin.isatty():
        sys.stderr.write(f"{question} [Y/n]: no terminal to answer, so yes (the default)\n")
        return True
    sys.stderr.write(f"{question} [Y/n]: ")
    sys.stderr.flush()
    return sys.stdin.readline().strip().lower() not in ("n", "no")


def _terminal_existing(name: str) -> str:
    if not sys.stdin.isatty():
        return ""
    sys.stderr.write("Name an existing account group for the default asking group (empty for none): ")
    sys.stderr.flush()
    return sys.stdin.readline().strip()


def _stderr(message: str) -> None:
    sys.stderr.write(f"  {message}\n")
    sys.stderr.flush()


def main(argv: list[str] | None = None) -> int:
    """Prints the trace value app.yaml takes on stdout (the last line); everything else goes to stderr."""
    import argparse

    parser = argparse.ArgumentParser(description="Genie One Eval's install-time access steps (ADR-118).")
    parser.add_argument("--profile", required=True)
    parser.add_argument("--app-sp", default="")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--default-ask-group", default="")
    parser.add_argument("--account-id", default="")
    parser.add_argument("--trace-table", default="")
    parser.add_argument("--code-folder", action="append", default=[])  # Repeat for each folder
    args = parser.parse_args(argv)

    cfg = InstallConfig(
        app_name="",
        catalog=args.catalog,
        warehouse_id=args.warehouse_id,
        g1e_default_ask_group=canonical_default_ask_group(args.default_ask_group),
        g1e_account_id=canonical_g1e_account_id(args.account_id),
        g1e_trace_table=canonical_g1e_trace_table(args.trace_table),
    ).normalized()
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=args.profile)
    result = run_g1e_access_steps(
        w,
        cfg,
        app_sp=args.app_sp,
        code_folder=args.code_folder,
        status=_stderr,
        confirm=_terminal_confirm,
        ask_existing=_terminal_existing,
    )
    print(result.trace_app_value)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
