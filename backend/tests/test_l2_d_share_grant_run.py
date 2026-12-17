"""SH-1 (api 1.201): the Genie Agent share is a manual step, never run by the app.

Databricks Apps offers no permissions scope for an app's user token, so a share can't be run as the person through
the app. The run route refuses a share line's ID as not runnable (422 not_runnable) before any call is made, and the run
has no share action: no Workspace Permissions call, no share result, no share words in the run's outcome. The SQL lines of
a run are unchanged.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import RunGrant, ScopeAccess
from backend.services import genie_one_eval_grant_runs as runs
from backend.services import genie_one_eval_scopes as scopes

AGENT = "a" * 32  # synthetic: a Genie space ID in the scope's resolution
APP_ID = "00000000-0000-4000-8000-00000000app1"  # synthetic: the app's service principal application ID
SCOPE = "persona-walk"
SETTINGS = SimpleNamespace(warehouse_id="wh-1")


class _Permissions:
    def __init__(self):
        self.calls = []

    def update(self, request_object_type, request_object_id, *, access_control_list=None):
        self.calls.append((request_object_type, request_object_id, access_control_list))


def _user():
    permissions = _Permissions()
    # statement_execution is None: any warehouse call would raise, so a refused run proves nothing ran.
    return SimpleNamespace(permissions=permissions, statement_execution=None), permissions


def _share_line(agent_id=AGENT, share_id="c" * 16):
    return RunGrant(kind="genie_agent_share", asset=agent_id, grantee=scopes.APP_GRANTEE, id=share_id,
                    agent_id=agent_id, permission="CAN_MANAGE")


def _answer(*lines):
    return ScopeAccess(scope_id=SCOPE, scope_version=1, identity="unknown", checked_at="2026-12-10T00:00:00+00:00",
                       assets=[], run_grants=list(lines))


def _wire(monkeypatch, answer, user):
    monkeypatch.setattr(scopes, "_user_client", lambda: user)
    monkeypatch.setattr(scopes, "generated_grants", lambda settings, scope_id: (answer, {}))
    monkeypatch.setattr(scopes, "access_after_run", lambda settings, scope_id: answer)
    logged = []
    monkeypatch.setattr(runs, "_log", lambda settings, *args: logged.append(args) or True)
    return logged


def test_sh1_a_share_id_is_refused_as_not_runnable_before_any_call(monkeypatch):
    user, permissions = _user()
    logged = _wire(monkeypatch, _answer(_share_line()), user)
    with pytest.raises(scopes.ScopeRefused) as refused:
        runs.run(SETTINGS, SCOPE, ["c" * 16], "person@corp.example")
    assert refused.value.status == 422 and refused.value.code == "not_runnable"
    assert permissions.calls == [] and logged == []


def test_sh1_a_share_id_in_a_mixed_request_runs_nothing(monkeypatch):
    user, permissions = _user()
    logged = _wire(monkeypatch, _answer(_share_line()), user)
    with pytest.raises(scopes.ScopeRefused) as refused:
        runs.run(SETTINGS, SCOPE, ["c" * 16, "d" * 16], "person@corp.example")
    assert refused.value.code == "not_runnable"
    assert permissions.calls == [] and logged == []


def test_sh1_the_detail_says_a_share_is_a_manual_step_and_names_no_upstream_text(monkeypatch):
    user, _ = _user()
    _wire(monkeypatch, _answer(_share_line()), user)
    with pytest.raises(scopes.ScopeRefused) as refused:
        runs.run(SETTINGS, SCOPE, ["c" * 16], "person@corp.example")
    detail = str(refused.value.detail)
    assert "manual step" in detail and AGENT not in detail and APP_ID not in detail


def test_sh1_the_run_module_has_no_share_action():
    assert not hasattr(runs, "_run_share")
    assert not hasattr(runs, "SHARE_REFUSED_TEXT")
    assert not hasattr(runs, "SHARE_FAILED_TEXT")
    assert not hasattr(runs, "_app_application_id")


def test_sh1_an_unknown_id_is_still_statement_not_generated(monkeypatch):
    user, permissions = _user()
    _wire(monkeypatch, _answer(_share_line()), user)
    with pytest.raises(scopes.ScopeRefused) as refused:
        runs.run(SETTINGS, SCOPE, ["d" * 16], "person@corp.example")
    assert refused.value.status == 422 and refused.value.code == "statement_not_generated"
    assert permissions.calls == []
