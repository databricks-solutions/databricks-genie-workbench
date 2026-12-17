"""SH-1 (api 1.201): a Genie Agent share line names the agent and the app's service principal, so the words and the CLI
command can be written: "Share <agent name> with <app service principal display name>: Can Manage". The app never runs it.
"""

from __future__ import annotations

from backend.models import AssetAccess
from backend.services import genie_one_eval_scopes as scopes

AGENT = "a" * 32  # synthetic Genie space ID
APP_ID = "00000000-0000-4000-8000-00000000app1"  # synthetic application ID
APP_NAME = "genie-workbench-sp"  # synthetic display name


def _agent_asset():
    return AssetAccess(kind="genie_agent", ref=AGENT, owner=None, owner_kind=None, status="readable", missing=[],
                       grant_sql=[], app_read=None)


def test_sh1_a_share_line_without_identity_keeps_the_placeholders():
    [line] = scopes.run_grants_of([_agent_asset()], "scope", 1)
    assert line.kind == "genie_agent_share" and line.grantee == scopes.APP_GRANTEE
    assert line.agent_name is None and line.grantee_name is None


def test_sh1_a_share_line_names_the_agent_and_the_app_service_principal():
    [line] = scopes.run_grants_of([_agent_asset()], "scope", 1, app_id=APP_ID, app_name=APP_NAME,
                                  agent_names={AGENT: "Walk agent"})
    assert line.grantee == APP_ID and line.grantee_name == APP_NAME
    assert line.agent_id == AGENT and line.agent_name == "Walk agent" and line.permission == "CAN_MANAGE"
    assert line.id == scopes.share_id("scope", 1, AGENT)


def test_sh1_the_share_line_id_is_unchanged_by_the_names():
    [plain] = scopes.run_grants_of([_agent_asset()], "scope", 1)
    [named] = scopes.run_grants_of([_agent_asset()], "scope", 1, app_id=APP_ID, app_name=APP_NAME,
                                   agent_names={AGENT: "Walk agent"})
    assert plain.id == named.id


_SETTINGS = object()  # the identity read is faked below; nothing reads settings here


def test_sh1_the_agent_name_is_the_title_in_the_groups_newest_snapshot(monkeypatch):
    """Lead decision: the share's agent name is read from the asking group's newest complete identity snapshot,
    the same source as the dashboards list (as the app SP), so the access read makes no caller-token call."""
    monkeypatch.setattr(scopes, "_app_snapshot_principal", lambda: "group-id-1")
    monkeypatch.setattr(scopes, "_identity_view", lambda settings, principal: scopes.IdentityView(
        recorded_at=None, assets={("genie_agent", AGENT): "Walk agent", ("dashboard", "d" * 32): "Other"}))
    names = scopes.share_identity([_agent_asset()], _SETTINGS)[2]
    assert names == {AGENT: "Walk agent"}


def test_sh1_no_snapshot_or_no_title_keeps_the_agent_by_id(monkeypatch):
    monkeypatch.setattr(scopes, "_app_snapshot_principal", lambda: "group-id-1")
    monkeypatch.setattr(scopes, "_identity_view", lambda settings, principal: None)
    assert scopes.share_identity([_agent_asset()], _SETTINGS)[2] == {}
    monkeypatch.setattr(scopes, "_identity_view", lambda settings, principal: scopes.IdentityView(
        recorded_at=None, assets={("genie_agent", AGENT): None}))
    assert scopes.share_identity([_agent_asset()], _SETTINGS)[2] == {}


def test_sh1_an_unreadable_snapshot_names_nothing_and_never_raises(monkeypatch):
    monkeypatch.setattr(scopes, "_app_snapshot_principal", lambda: "group-id-1")

    def boom(settings, principal):
        raise RuntimeError("snapshot read failed")

    monkeypatch.setattr(scopes, "_identity_view", boom)
    assert scopes.share_identity([_agent_asset()], _SETTINGS)[2] == {}
