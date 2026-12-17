"""The Eval Advisor on one installation.

The guarded runtime installs only from an ``AdvisorDeployment`` that trusted deployment code supplies, and none
ships with Workbench. On a single installation the ``advisor_binding`` app setting (written by the full install,
``scripts/deploy_lib/g1e_advisor.py``) stands in for the independent approvals:

- At startup the app downloads the guide from the binding's volume, rebuilds the definition, requires both hashes
  to match the binding, and reads back every installed object exactly (``inspect_advisor_binding`` in its explicit
  single-install mode: views without a caller-entitlement table, rows gated by the Eval access group).
- The binding is read back again every ``REFRESH_S``; any drift or denial turns the Advisor off.
- Each viewer's rights are checked live with the viewer's own client (the agent, every serving view, the guide
  volume) and cached for ``VIEWER_TTL_S`` per delegated token.

Everything fails closed: no binding, a malformed one, a mismatch or an error leaves the Advisor off.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections.abc import Callable
from contextlib import closing
from typing import Any

from databricks.sdk import WorkspaceClient
from genie_one_eval import app_settings
from genie_one_eval.advisor.definition import build_advisor_definition, definition_hash
from genie_one_eval.advisor.knowledge import (
    MANIFEST_FILENAME,
    validate_knowledge_volume,
)
from genie_one_eval.store.advisor_views import ADVISOR_VIEW_NAMES
from genie_one_eval.targets.eval_advisor import EvalAdvisorConfig

from backend.services.genie_one_eval_access import contained
from backend.services.genie_one_eval_chat.review_binding import inspect_advisor_binding
from backend.services.genie_one_eval_chat.review_qualification import (
    AdvisorApproval,
    AdvisorDeployment,
    BindingEvidence,
    ViewerEvidence,
)
from backend.services.genie_one_eval_chat.review_runtime import AdvisorAccess

REFRESH_S = 300
VIEWER_TTL_S = 60
APPROVAL_S = 30 * 24 * 3600
GUIDE_FILE_LIMIT = 1024 * 1024

SelectViews = Callable[[WorkspaceClient, str, str], None]


def _digest(kind: str, binding: dict[str, str]) -> str:
    return hashlib.sha256(f"single_install:{kind}:{json.dumps(binding, sort_keys=True)}".encode()).hexdigest()


def _host(ws: WorkspaceClient) -> str:
    return (ws.config.host or "").rstrip("/")


def download_guide(ws: WorkspaceClient, volume_path: str) -> dict[str, bytes]:
    """Every file in the dedicated volume, bounded; a directory or an oversized file refuses the whole guide."""
    files: dict[str, bytes] = {}
    for item in ws.files.list_directory_contents(volume_path):
        name = item.name or ""
        if item.is_directory is not False or item.path != f"{volume_path}/{name}" or name in files:
            raise ValueError("Unexpected guide entry")
        if not isinstance(item.file_size, int) or item.file_size > GUIDE_FILE_LIMIT:
            raise ValueError("Guide entry too large")
        response = ws.files.download(f"{volume_path}/{name}")
        with closing(response.contents) as body:
            data = body.read(GUIDE_FILE_LIMIT + 1)
        if len(data) != item.file_size:
            raise ValueError("Guide entry changed")
        files[name] = data
    return files


def _views_sql(catalog: str, schema: str) -> str:
    return " UNION ALL ".join(f"SELECT 1 FROM `{catalog}`.`{schema}`.`{view}` WHERE 1 = 0" for view in ADVISOR_VIEW_NAMES)


def _select_views(obo: WorkspaceClient, warehouse_id: str, sql: str) -> None:
    from genie_one_eval.store.sql import StatementExecutionExecutor

    StatementExecutionExecutor(obo, warehouse_id).execute(sql)


def build_single_install_deployment(
    *, sp: WorkspaceClient, settings: Any, binding: dict[str, str], clock: Callable[[], float] = time.time,
    select_views: SelectViews = _select_views,
) -> AdvisorDeployment | None:
    """The deployment for this installation's binding, or None. Reads only; never creates or grants anything."""
    try:
        with contained():
            if app_settings.parse_advisor_binding(json.dumps(binding)) != binding or not settings.catalog:
                return None
            catalog, group = settings.catalog, (settings.group or None)
            volume = binding["volume_path"]
            definition = build_advisor_definition(
                serving_catalog=catalog, serving_schema=binding["serving_schema"], knowledge_volume_path=volume,
            )
            guide = download_guide(sp, volume)
            if (definition_hash(definition) != binding["definition_hash"] or not validate_knowledge_volume(guide)[0]
                    or json.loads(guide[MANIFEST_FILENAME])["manifest_sha256"] != binding["manifest_hash"]):
                return None
            config = EvalAdvisorConfig(_host(sp), binding["agent_id"], binding["warehouse_id"],
                                       binding["definition_hash"], binding["manifest_hash"])

            def inspect():
                return inspect_advisor_binding(
                    workspace=sp, config=config, definition=definition, guide_files=guide, engine_catalog=catalog,
                    entitlement_table=None, access_group=group, single_install=True,
                )

            readback = inspect()
            if readback is None:
                return None
            now = int(clock())
            approval = AdvisorApproval(
                expected=readback, engine_catalog=catalog, access_group=group,
                retention_sha256=_digest("retention", binding), caller_policy_sha256=_digest("caller", binding),
                data_owner_sha256=_digest("owner", binding), valid_from=now, expires_at=now + APPROVAL_S,
                max_age_seconds=2 * REFRESH_S,
            )
            state = {"readback": readback, "at": now}
            lock = threading.Lock()

            def current_binding() -> BindingEvidence | None:
                with lock:
                    at = int(clock())
                    if at - state["at"] >= REFRESH_S:
                        state["readback"], state["at"] = inspect(), at  # a failed read stays off until the next
                    if state["readback"] is None:
                        return None
                    return BindingEvidence(approval, state["readback"], state["at"], state["at"] + 2 * REFRESH_S)

            viewers: dict[str, tuple[int, AdvisorAccess]] = {}
            views_sql = _views_sql(catalog, binding["serving_schema"])

            def current_viewer(obo: WorkspaceClient) -> ViewerEvidence | None:
                try:
                    with contained():
                        at = int(clock())
                        token = obo.config.token or ""
                        key = hashlib.sha256(token.encode()).hexdigest() if token else ""
                        cached = viewers.get(key) if key else None
                        if cached is None or at >= cached[0]:
                            access = _viewer_access(obo, config, readback.revision, volume, views_sql, select_views)
                            if access is None:
                                viewers.pop(key, None)
                                return None
                            if key:
                                viewers[key] = (at + VIEWER_TTL_S, access)
                        else:
                            access = cached[1]
                        return ViewerEvidence(approval, obo, access, at, at + VIEWER_TTL_S)
                except Exception:  # noqa: BLE001 - an unconfirmed viewer is no viewer
                    return None

            return AdvisorDeployment(
                approval=approval, serving_catalog=catalog, serving_schema=binding["serving_schema"],
                knowledge_volume_path=volume, guide_files=tuple(sorted(guide.items())),
                current_binding=current_binding, current_viewer=current_viewer,
            )
    except Exception:  # noqa: BLE001 - an unconfirmed binding leaves the Advisor off, without diagnostics
        return None


def _viewer_access(obo: WorkspaceClient, config: EvalAdvisorConfig, revision: str, volume: str, views_sql: str,
                   select_views: SelectViews) -> AdvisorAccess | None:
    from databricks.sdk.errors import NotFound, PermissionDenied

    viewer = (obo.current_user.me().user_name or "").strip().lower()
    if not viewer:
        return None
    space = obo.genie.get_space(config.agent_id)  # needs the genie scope and the viewer's right to the agent
    if space.space_id != config.agent_id:
        return None
    select_views(obo, config.warehouse_id, views_sql)  # SELECT on every serving view, or an error
    try:
        obo.files.get_directory_metadata(volume)
        readable = True
    except (PermissionDenied, NotFound):
        readable = False
    return AdvisorAccess(viewer=viewer, binding=config, genie_scope=True, agent_allowed=True, views_allowed=True,
                         managed_revision=revision, volume_readable=readable)


async def ensure_reservation_tables(pool: Any) -> bool:
    """The Advisor's durable turn reservations, in the app's own Lakebase schema (the app's principal owns it).
    The single installation's binding is this DDL's approval; additive only. False when it couldn't run."""
    from backend.services.genie_one_eval_chat.review_session import (
        POSTGRES_RESERVATION_DDL,
    )

    if pool is None or not callable(getattr(pool, "acquire", None)):
        return False
    try:
        async with pool.acquire() as conn:
            for statement in POSTGRES_RESERVATION_DDL:
                await conn.execute(statement)
        return True
    except Exception:  # noqa: BLE001 - without reservations every turn is refused, never sent
        return False


def install_single_install_deployment(app: Any, *, stop: threading.Event | None = None) -> None:
    """Startup: supply ``app.state.advisor_deployment`` from the admin's binding, unless trusted code already did."""
    try:
        with contained():
            if isinstance(getattr(app.state, "advisor_deployment", None), AdvisorDeployment):
                return
            from backend.services.auth import get_service_principal_client
            from backend.services.genie_one_eval_schema import AppExecutor
            from backend.services.genie_one_eval_settings import load_settings

            settings = load_settings()
            if not (settings.enabled and settings.configured and settings.catalog and settings.schema):
                return
            binding = app_settings.read_advisor_binding(AppExecutor(settings), settings.catalog, settings.schema)
            if binding is None:
                return
            deployment = build_single_install_deployment(
                sp=get_service_principal_client(), settings=settings, binding=binding,
            )
            if deployment is not None and not (stop and stop.is_set()):
                app.state.advisor_deployment = deployment
                app.state.advisor_single_install = True
    except Exception:  # noqa: BLE001 - the Advisor stays off; the rest of the app starts as usual
        return
