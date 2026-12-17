"""FD-16 slice 4: each Setup row's feature stage comes from the contract's x-stage table (info.x-grant-ids), and the server gives
the label. A row the audit names no stage for carries none. Fakes only."""

from __future__ import annotations

from backend.models import GrantStatus
from backend.services import genie_one_eval_grants as grants
from backend.tests._g1e_fakes import contract

UNNAMED = (
    "app_sp.experiment_folder.can_manage",
    "app_sp.effective_permissions.read_metadata",
    "app_sp.reference_data.select",
    "asking_group.code_read",
    "app_sp.lakebase.pool",
    "app_sp.ai_gateway.route",
)


def _contract_stages() -> dict[str, str]:
    return {row["id"]: row["x-stage"] for row in contract("api/openapi.yaml")["info"]["x-grant-ids"] if "x-stage" in row}


def test_the_code_table_is_the_contracts_x_stage_table():
    assert grants.STAGES == _contract_stages()


def test_every_row_of_the_table_is_a_grant_row():
    assert set(grants.STAGES) <= {spec.id for spec in grants.GRANTS}


def test_the_audit_named_stages_are_the_lead_s():
    stages = grants.STAGES
    assert {stages[k] for k in ("eval_identity.genie_one_api.preview", "app_sp.domains_api.read",
                                "app_sp.trace_tables.read_write")} == {"beta"}
    assert stages["eval_identity.app_sp.act_as_default"] == "public_preview"
    assert stages["user_authorization.scopes"] == "public_preview"
    assert stages["app_sp.system_access_audit.select"] == "public_preview"
    assert stages["app_sp.engine_schema.prompt_registry"] == "public_preview"
    assert stages["eval_identity.genie_one_mcp.access"] == "ga"
    assert stages["app_sp.job.can_manage"] == "ga"
    assert stages["app_sp.system_billing.select"] == "ga"


def test_an_unnamed_row_has_no_stage_and_no_label():
    for gid in UNNAMED:
        assert gid not in grants.STAGES, gid


def test_the_labels_are_the_server_words_and_ga_has_none():
    assert grants.STAGE_LABELS == {"beta": "Beta", "public_preview": "Public Preview"}
    assert grants.STAGE_LABELS.get("ga") is None


def test_an_unset_stage_is_absent_from_the_serialised_row_not_null():
    row = GrantStatus(id="app_sp.lakebase.pool", identity="app_sp", object="Lakebase", privilege="connected",
                      status="ok", required=False, grant_sql="x", needed_for=["Chat drafts"])
    body = row.model_dump(mode="json")
    assert "stage" not in body and "stage_label" not in body


def test_a_staged_row_carries_its_stage_and_label():
    row = GrantStatus(id="user_authorization.scopes", identity="app_sp", object="scopes", privilege="sql", status="ok",
                      required=True, grant_sql="x", needed_for=["Chat"], stage="public_preview", stage_label="Public Preview")
    body = row.model_dump(mode="json")
    assert body["stage"] == "public_preview" and body["stage_label"] == "Public Preview"
