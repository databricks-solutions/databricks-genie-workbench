"""The asking run's notebook task (ID-5 step A): what ``jobs/run_ask_as_group.py`` runs, as the group.

The workspace ID comes from the notebook's context, never from ``get_workspace_id()``, and nothing here calls
``current_user.me()``: a group identity can't call scim/Me. The task's result is its JSON exit value, read by the ask
task through ``runs/get-output``.
"""

from __future__ import annotations

import json


def child_main() -> None:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.runtime import dbutils

    from genie_one_eval.group_ask import CHILD_KEYS, checked_child_mode, run_child

    def widget(key: str) -> str:
        try:
            return dbutils.widgets.get(key)
        except Exception:  # noqa: BLE001 - treat an unreadable widget as absent
            return ""

    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    workspace_id = str(ctx.workspaceId().get())
    mode = widget("mode")
    checked_child_mode(workspace_id, mode)
    params = {key: mode if key == "mode" else widget(key) for key in CHILD_KEYS}
    out = run_child(params, workspace_client=WorkspaceClient(), workspace_id=workspace_id)
    dbutils.notebook.exit(json.dumps(out, sort_keys=True, default=str))
