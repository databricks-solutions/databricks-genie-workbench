"""The Eval Advisor, set up by a full install.

Both installers run this on a full install, after the app has started with the new code (never on --update): the
notebook path from install.py, and the terminal path from deploy.sh through this module's CLI
(`python -m scripts.deploy_lib.g1e_advisor`). It runs as the installing admin and needs no setting:

1. It waits for the engine tables the Advisor's serving views read. The app creates them at its first start and owns
   them, so it then gives the installing admin SELECT on each: a view reads with its owner's rights.
2. It creates the serving schema `genie_one_eval_advisor` with its four views, uploads the guide (built from this
   checkout's docs) to the managed volume `advisor_guide`, creates the dedicated Genie Agent (or updates the one the
   last install bound), grants the app's service principal read access, and saves the `advisor_binding` app setting.
3. When the Eval access group is set, it gives that group what each viewer's access check needs: CAN RUN on the
   Agent, USE CATALOG, USE SCHEMA and SELECT on the serving views, and READ VOLUME on the guide.

The app reads the binding at its next start, so the installer restarts it once after a new or changed binding. Every
step is idempotent and prints what it did. A step that can't run is printed as "left for" its owner and never stops
the install: the Advisor then stays off, and the rest of the app works without it.

The serving views show every published result to everyone in the Eval access group (admins when no group is set).
"""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .config import G1E_SCHEMA, engine_app_settings
from .uc import sql_exec

StatusFn = Callable[[str], None]

SERVING_SCHEMA = "genie_one_eval_advisor"
GUIDE_VOLUME = "advisor_guide"
REPO = Path(__file__).resolve().parents[2]
GUIDE = REPO / "docs" / "docs" / "platform" / "genie-one-eval" / "guide"
# The engine tables the serving views read (a test holds this to the views' own DDL). The app creates them at its
# first start (publishing is on by default) and owns them, and a view reads with its owner's rights, so the
# installing admin, who owns the views, gets SELECT on each first.
VIEW_SOURCES = ("fix_applications", "question_evaluation_results", "recommendations", "run_evaluation_results", "runs",
                "verifications")
TABLES_WAIT_S = 600
TABLES_POLL_S = 15
_REVISION_RE = re.compile(r"[A-Za-z0-9._-]{1,64}")


def _engine():
    """The engine's advisor modules: pydantic and PyYAML only, so the notebook installer can import them without
    installing the engine. The engine's source directory is put on the path when it isn't importable yet."""
    engine_app_settings()
    from genie_one_eval.advisor import definition, knowledge, managed
    from genie_one_eval.store import advisor_views

    return definition, knowledge, managed, advisor_views


def source_revision(repo: Path = REPO) -> str:
    """The checkout's short commit, or the VERSION file's version where git isn't available (a notebook)."""
    try:
        out = subprocess.run(["git", "-C", str(repo), "rev-parse", "--short=12", "HEAD"], check=True,
                             capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception:  # noqa: BLE001 - no git, or not a checkout
        out = ""
    if _REVISION_RE.fullmatch(out):
        return out
    try:
        version = (repo / "VERSION").read_text(encoding="utf-8").strip()
        if _REVISION_RE.fullmatch(version):
            return version
    except OSError:
        pass
    return "unknown"


def guide_files(revision: str) -> dict[str, bytes]:
    """The Advisor's guide, built from this checkout's docs."""
    _, knowledge, _, _ = _engine()
    files, _ = knowledge.build_knowledge_bundle(GUIDE, source_revision=revision)
    return files


def provision_advisor(
    *, ws, execute: Callable[[str], Any], catalog: str, warehouse_id: str, app_sp: str,
    access_group: str | None, guide_files: dict[str, bytes], agent_id: str | None = None,
    parent_path: str | None = None,
) -> dict[str, str]:
    """Run as the admin: serving views, guide volume, dedicated agent, the app's read grants and the binding row.
    Returns the binding it saved. Idempotent: a rerun replaces the views, the files and the agent's definition in
    place. ``access_group`` is the Eval access group as the app reads it (lower-cased), or None for admins only."""
    from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

    definition_mod, knowledge, managed, advisor_views = _engine()
    app_settings = engine_app_settings()
    if not knowledge.validate_knowledge_volume(guide_files)[0]:
        raise ValueError("invalid guide")
    schema, volume = SERVING_SCHEMA, f"/Volumes/{catalog}/{SERVING_SCHEMA}/{GUIDE_VOLUME}"
    execute(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    for ddl in advisor_views.build_advisor_view_ddls(engine_catalog=catalog, engine_schema=G1E_SCHEMA,
                                                     serving_catalog=catalog, serving_schema=schema,
                                                     access_group=access_group).values():
        execute(ddl)
    execute(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{GUIDE_VOLUME}`")
    present = {item.name for item in ws.files.list_directory_contents(volume)}
    for name in sorted(present - set(guide_files)):  # the volume holds exactly the approved guide
        ws.files.delete(f"{volume}/{name}")
    for name, data in sorted(guide_files.items()):
        ws.files.upload(f"{volume}/{name}", io.BytesIO(data), overwrite=True)
    definition = definition_mod.build_advisor_definition(serving_catalog=catalog, serving_schema=schema,
                                                         knowledge_volume_path=volume)
    space = managed.serialized_advisor_space(definition)
    if agent_id:
        ws.genie.update_space(agent_id, serialized_space=space, title=definition["title"],
                              description=definition["description"], warehouse_id=warehouse_id)
    else:
        agent_id = ws.genie.create_space(warehouse_id, space, title=definition["title"],
                                         description=definition["description"], parent_path=parent_path).space_id
    execute(f"GRANT USE SCHEMA, SELECT ON SCHEMA `{catalog}`.`{schema}` TO `{app_sp}`")
    execute(f"GRANT READ VOLUME ON VOLUME `{catalog}`.`{schema}`.`{GUIDE_VOLUME}` TO `{app_sp}`")
    ws.permissions.update("genie", agent_id, access_control_list=[
        AccessControlRequest(service_principal_name=app_sp, permission_level=PermissionLevel.CAN_MANAGE)])
    binding = {
        "agent_id": agent_id, "warehouse_id": warehouse_id, "serving_schema": schema, "volume_path": volume,
        "definition_hash": definition_mod.definition_hash(definition),
        "manifest_hash": json.loads(guide_files[knowledge.MANIFEST_FILENAME])["manifest_sha256"],
    }
    if app_settings.parse_advisor_binding(json.dumps(binding)) != binding:
        raise ValueError("unexpected binding")
    value = json.dumps(binding, sort_keys=True).replace("'", "\\'")
    execute(f"INSERT INTO `{catalog}`.`{G1E_SCHEMA}`.`{app_settings.TABLE}` ({', '.join(app_settings.COLUMNS)}) "
            f"VALUES ('{app_settings.ADVISOR_BINDING}', '{value}', NULL, 'installer', current_user(), current_timestamp())")
    return binding


def owner_grants(catalog: str, admin: str) -> list[str]:
    """SELECT for the views' owner (the installing admin) on each engine table they read."""
    return [f"GRANT SELECT ON TABLE `{catalog}`.`{G1E_SCHEMA}`.`{name}` TO `{admin}`" for name in VIEW_SOURCES]


def viewer_grants(catalog: str, group: str) -> list[str]:
    """What each viewer's live access check needs from UC, for the Eval access group."""
    return [
        f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{group}`",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA `{catalog}`.`{SERVING_SCHEMA}` TO `{group}`",
        f"GRANT READ VOLUME ON VOLUME `{catalog}`.`{SERVING_SCHEMA}`.`{GUIDE_VOLUME}` TO `{group}`",
    ]


def grant_viewers(ws, execute: Callable[[str], Any], *, catalog: str, agent_id: str, warehouse_id: str,
                  group: str, status: StatusFn) -> None:
    """The Eval access group's rights to the Agent, the warehouse it answers on, the views and the guide. Each one
    that fails is printed as left for its owner."""
    from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

    for statement in viewer_grants(catalog, group):
        try:
            execute(statement)
            status(f"Done: {statement}")
        except Exception as exc:  # noqa: BLE001
            status(f"Could not run it ({_last_line(exc)}). Left for the catalog owner: {statement};")
    for kind, object_id, level, owner in (
        ("genie", agent_id, PermissionLevel.CAN_RUN, "the Agent's owner"),
        ("warehouses", warehouse_id, PermissionLevel.CAN_USE, "the warehouse's owner"),
    ):
        try:
            ws.permissions.update(kind, object_id, access_control_list=[
                AccessControlRequest(group_name=group, permission_level=level)])
            status(f"Done: {level.value} on the Advisor's {'Agent' if kind == 'genie' else 'warehouse'} for '{group}'.")
        except Exception as exc:  # noqa: BLE001
            status(f"Could not give '{group}' {level.value} ({_last_line(exc)}). Left for {owner}.")


def _last_line(exc: Exception) -> str:
    text = str(exc).strip().splitlines()
    return text[-1] if text else type(exc).__name__


def _rows(result: dict) -> list[list]:
    return ((result or {}).get("result") or {}).get("data_array") or []


def wait_for_engine_tables(execute: Callable[[str], dict], catalog: str, *, status: StatusFn,
                           timeout: float = TABLES_WAIT_S, poll: float = TABLES_POLL_S,
                           sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic,
                           ) -> bool:
    """True once every table the serving views read exists in the engine schema; False after ``timeout``."""
    names = ", ".join(f"'{name}'" for name in VIEW_SOURCES)
    query = (f"SELECT table_name FROM `{catalog}`.information_schema.tables "
             f"WHERE table_schema = '{G1E_SCHEMA}' AND table_name IN ({names})")
    deadline = clock() + timeout
    said = False
    while True:
        try:
            found = {row[0] for row in _rows(execute(query))}
        except Exception:  # noqa: BLE001 - not readable yet counts as not there yet
            found = set()
        if found >= set(VIEW_SOURCES):
            return True
        if clock() >= deadline:
            return False
        if not said:
            status("Waiting for the app to create the engine tables the Advisor reads (its first start)...")
            said = True
        sleep(poll)


def current_binding(execute: Callable[[str], dict], catalog: str) -> dict | None:
    """The newest advisor_binding the app would read, or None."""
    app_settings = engine_app_settings()
    query = (f"SELECT value FROM `{catalog}`.`{G1E_SCHEMA}`.`{app_settings.TABLE}` "
             f"WHERE setting_key = '{app_settings.ADVISOR_BINDING}' ORDER BY set_at DESC LIMIT 1")
    try:
        rows = _rows(execute(query))
    except Exception:  # noqa: BLE001 - no table or no row yet
        return None
    return app_settings.parse_advisor_binding(rows[0][0]) if rows else None


def _agent_exists(ws, agent_id: str) -> bool:
    try:
        return ws.genie.get_space(agent_id).space_id == agent_id
    except Exception:  # noqa: BLE001 - deleted, or not readable: a new one is created
        return False


def setup_advisor(ws, *, catalog: str, warehouse_id: str, app_sp: str, access_group: str, status: StatusFn,
                  execute: Callable[[str], dict] | None = None, revision: str | None = None,
                  wait: Callable[..., bool] = wait_for_engine_tables) -> bool:
    """The full install's Advisor step. True when the binding is new or changed, so the app must restart to read it.
    Never raises: a failure is printed and leaves the Advisor off."""
    run = execute or (lambda statement: sql_exec(ws, warehouse_id, statement))
    rerun = ("python -m scripts.deploy_lib.g1e_advisor --profile <profile> "
             f"--catalog {catalog} --warehouse-id {warehouse_id} --app-sp {app_sp or '<app-sp>'}")
    if not app_sp:
        status("The Advisor is not set up: the app's service principal is unknown. Left for the admin: " + rerun)
        return False
    try:
        if not wait(run, catalog, status=status):
            status("The Advisor is not set up: the app didn't create the engine tables in time. Left for the admin, "
                   "once the app is running: " + rerun)
            return False
        admin = (ws.current_user.me().user_name or "").strip()
        for statement in owner_grants(catalog, admin):
            try:
                run(statement)
            except Exception as exc:  # noqa: BLE001 - the views then can't be created, which is reported below
                status(f"Could not run it ({_last_line(exc)}). Left for the catalog owner: {statement};")
        status(f"The views' owner ({admin}) can read the engine tables they read.")
        before = current_binding(run, catalog)
        agent_id = before["agent_id"] if before and _agent_exists(ws, before["agent_id"]) else None
        group = (access_group or "").strip()
        binding = provision_advisor(
            ws=ws, execute=run, catalog=catalog, warehouse_id=warehouse_id, app_sp=app_sp,
            access_group=group.lower() or None, guide_files=guide_files(revision or source_revision()),
            agent_id=agent_id,
        )
        status(f"Advisor {'updated' if agent_id else 'created'}: Agent {binding['agent_id']}, serving views in "
               f"{catalog}.{SERVING_SCHEMA}, guide in {binding['volume_path']}.")
        if group:
            grant_viewers(ws, run, catalog=catalog, agent_id=binding["agent_id"], warehouse_id=warehouse_id,
                          group=group, status=status)
        else:
            status("No Eval access group is set, so only workspace admins can use the Advisor.")
        return binding != before
    except Exception as exc:  # noqa: BLE001 - the Advisor stays off; the install goes on
        status(f"The Advisor is not set up ({type(exc).__name__}: {_last_line(exc)}). Left for the admin: {rerun}")
        return False


# ── The terminal path's CLI (deploy.sh, full installs only) ────────────────

def _stderr(message: str) -> None:
    sys.stderr.write(f"  {message}\n")
    sys.stderr.flush()


def main(argv: list[str] | None = None) -> int:
    """Prints "restart" on stdout when the app must restart to read a new binding; everything else goes to stderr.
    Exits 0 unless the arguments are wrong, so a failed step never stops the deploy."""
    import argparse

    parser = argparse.ArgumentParser(description="Set up the Eval Advisor for one installation.")
    parser.add_argument("--profile", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--app-sp", default="")
    parser.add_argument("--access-group", default="", help="the app's GENIE_ONE_EVAL_GROUP; empty: admins only")
    args = parser.parse_args(argv)
    from databricks.sdk import WorkspaceClient

    ws = WorkspaceClient(profile=args.profile)
    if setup_advisor(ws, catalog=args.catalog, warehouse_id=args.warehouse_id, app_sp=args.app_sp,
                     access_group=args.access_group, status=_stderr):
        print("restart")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
