"""Read-only Advisor inventory for the administrator, never a request or startup probe.

Inspect with an explicit client during a change freeze. The returned digest identifies
the observed objects; it is not approval, a live entitlement or proof of retrieval.
"""

from __future__ import annotations

import json
import re
from contextlib import closing
from dataclasses import asdict, dataclass
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import TableType, VolumeType
from genie_one_eval.advisor.definition import definition_hash
from genie_one_eval.advisor.knowledge import (
    APPROVED_GUIDE_SECTIONS,
    MANIFEST_FILENAME,
    validate_knowledge_volume,
)
from genie_one_eval.advisor.managed import (
    advisor_space_matches,
    serialized_advisor_space,
)
from genie_one_eval.store.advisor_views import build_advisor_view_ddls
from genie_one_eval.targets.eval_advisor import EvalAdvisorConfig

from backend.services.genie_one_eval_chat.review_context import fingerprint
from backend.services.genie_one_eval_diagnostics import contained


@dataclass(frozen=True, slots=True, repr=False)
class AdvisorReadback:
    config: EvalAdvisorConfig
    revision: str


def _valid_identity(value: object) -> bool:
    # UC object IDs and ETags are opaque. Do not coerce or normalize a malformed response.
    return isinstance(value, str) and value.isprintable() and bool(value) and value == value.strip()


def _listing(ws: WorkspaceClient, path: str, files: dict[str, bytes]) -> dict[str, int]:
    stamps = {}
    for item in ws.files.list_directory_contents(path):
        name = item.name
        if (name not in files or name in stamps or item.is_directory is not False
                or item.path != f"{path}/{name}" or item.file_size != len(files[name])
                or type(item.last_modified) is not int):
            raise ValueError("Unexpected guide entry")
        stamps[name] = item.last_modified
    if stamps.keys() != files.keys():
        raise ValueError("Missing guide entry")
    return stamps


def _volume_pin(ws: WorkspaceClient, path: str, files: dict[str, bytes]) -> str:
    name = ".".join(path.split("/")[2:])
    volume = ws.volumes.read(name)
    if (volume.full_name != name or volume.volume_type != VolumeType.MANAGED
            or volume.browse_only or not _valid_identity(volume.volume_id)):
        raise ValueError("Unconfirmed guide volume")
    before = _listing(ws, path, files)
    # Never open a path supplied by a listing or download unidentified files.
    for filename, expected in files.items():
        response = ws.files.download(f"{path}/{filename}")
        with closing(response.contents) as body:
            if response.content_length != len(expected) or body.read(len(expected) + 1) != expected:
                raise ValueError("Guide bytes differ")
    if _listing(ws, path, files) != before or ws.volumes.read(name).volume_id != volume.volume_id:
        raise ValueError("Guide changed during inspection")
    return volume.volume_id


def _check_inputs(
    workspace: WorkspaceClient, workspace_host: str, definition: dict[str, Any], expected_definition_hash: str,
    guide_files: dict[str, bytes], manifest_hash: str,
) -> str:
    """Reject unpinned coordinates and files before issuing even a metadata GET."""
    if (workspace.config.host != workspace_host or not re.fullmatch(r"https://[a-zA-Z0-9.-]+", workspace_host)
            or definition_hash(definition) != expected_definition_hash
            or set(guide_files) != {MANIFEST_FILENAME, *(s.filename for s in APPROVED_GUIDE_SECTIONS)}
            or not validate_knowledge_volume(guide_files)[0]
            or json.loads(guide_files[MANIFEST_FILENAME])["manifest_sha256"] != manifest_hash):
        raise ValueError("Unconfirmed Advisor inputs")
    return serialized_advisor_space(definition)


def check_guide_before_attachment(
    *, workspace: WorkspaceClient, workspace_host: str, definition: dict[str, Any], expected_definition_hash: str,
    guide_files: dict[str, bytes], manifest_hash: str,
) -> bool:
    """Check the complete dedicated volume before attachment can initiate indexing."""
    try:
        with contained():
            _check_inputs(workspace, workspace_host, definition, expected_definition_hash, guide_files, manifest_hash)
            _volume_pin(workspace, definition["data_sources"]["volumes"][0], guide_files)
            return True
    except Exception:  # noqa: BLE001 - never disclose SDK diagnostics or treat a partial read as success
        return False


def inspect_advisor_binding(
    *,
    workspace: WorkspaceClient,
    config: EvalAdvisorConfig,
    definition: dict[str, Any],
    guide_files: dict[str, bytes],
    engine_catalog: str,
    entitlement_table: str | None,
    access_group: str | None,
    single_install: bool = False,
) -> AdvisorReadback | None:
    """Compare the installed objects with the independent release inputs. Never install them.

    ``single_install`` : one installation's views carry no caller-entitlement table, so
    their rows are gated by the Eval access group alone. Only that explicit mode accepts a missing table."""
    try:
        with contained():
            if single_install is not True:
                single_install = False
            if ((entitlement_table is None) != single_install or (entitlement_table is not None and not entitlement_table)
                    or not config.definition_hash or not config.manifest_hash
                    or not re.fullmatch("[a-f0-9]{32}", config.agent_id)
                    or not re.fullmatch("[a-f0-9]{16}", config.warehouse_id)):
                return None
            space = _check_inputs(workspace, config.workspace_host, definition, config.definition_hash,
                                  guide_files, config.manifest_hash)
            sources = definition["data_sources"]
            catalog, schema, _ = sources["tables"][0]["identifier"].split(".")
            views = build_advisor_view_ddls(
                engine_catalog=engine_catalog, engine_schema="genie_one_eval",
                serving_catalog=catalog, serving_schema=schema, access_group=access_group,
                entitlement_table=entitlement_table,
            )
            view_pins = {}
            for table in sources["tables"]:
                identifier = table["identifier"]
                actual = workspace.tables.get(identifier)
                # Compare complete bodies. Don't fold whitespace inside SQL literals.
                expected = views[identifier.split(".")[-1]].split(" AS\n", 1)[1].strip()
                if (actual.full_name != identifier or actual.browse_only or not _valid_identity(actual.table_id)
                        or actual.table_type != TableType.VIEW or (actual.view_definition or "").strip() != expected
                        or [c.name for c in actual.columns or ()] != table["columns"]):
                    return None
                view_pins[identifier] = (actual.table_id, fingerprint(expected))
            if len({identity for identity, _ in view_pins.values()}) != len(views):
                return None
            volume_id = _volume_pin(workspace, sources["volumes"][0], guide_files)
            agent = workspace.genie.get_space(config.agent_id, include_serialized_space=True)
            if (agent.space_id != config.agent_id or agent.warehouse_id != config.warehouse_id
                    or agent.title != definition["title"] or agent.description != definition["description"]
                    or not _valid_identity(agent.etag) or not advisor_space_matches(definition, agent.serialized_space)):
                return None
            # Single install: the agent's content is compared exactly above; its etag also moves on platform-side
            # updates (found on dev after the guide volume was indexed), so it isn't part of that revision.
            version = None if single_install else agent.etag
            return AdvisorReadback(config, fingerprint([asdict(config), version, space, view_pins, volume_id]))
    except Exception:  # noqa: BLE001 - SDK errors can contain the entire definition; no partial receipt
        return None
