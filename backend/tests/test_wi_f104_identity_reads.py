"""row 3.5 (uc 1.33, api 1.68's 2026-11-13 access decision 3, slice 3 charter C4): a Genie
Agent's access and the picker's dashboards come from the newest COMPLETE evaluation-identity snapshot of the
observed principal, with its age. Never the caller's token for dashboards; unlisted with no complete snapshot.
"""

from __future__ import annotations

from datetime import datetime

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import APP_ID, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import AGENT, DASHBOARD, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_ux2_11_access_api import _access, _setup, observe_group

API = "api/openapi.yaml"
OTHER_AGENT = "d" * 32
OTHER_DASHBOARD = "01ef" + "9" * 28
OLD = "2026-11-22T07:00:00+00:00"
NEWER = "2026-11-22T08:30:00+00:00"
UNLISTED = "X-G1E-Unlisted-Kinds"


def _snapshot(rig, snapshot_id, *, recorded_at=OLD, complete=True, assets=(), error_class=None):  # noqa: F811
    """One snapshot row and its asset rows, as a job writes them (an incomplete one has none). Keyed by the app service
    principal's application ID, the principal prepare's listing writes (uc 1.79)."""
    rig.warehouse.insert("eval_identity_snapshots", snapshot_id=snapshot_id, principal=APP_ID,
                         recorded_by="prepare", run_ref="run-1", recorded_at=recorded_at,
                         complete=1 if complete else 0, error_class=error_class)
    for kind, ref, title in assets:
        rig.warehouse.insert("eval_identity_assets", snapshot_id=snapshot_id, kind=kind, ref=ref, title=title)


def _tables(rig):  # noqa: F811
    """The snapshot tables, and the asking group observed (a finished group run recorded its ID)."""
    rig.warehouse.create_contract_tables("eval_identity_snapshots", "eval_identity_assets")
    observe_group(rig, "observed")


def _when(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


# ── a Genie Agent's access ──────────────────────────────────────────────────────────────────────

def test_wi_f104_an_agent_the_snapshot_saw_is_readable_with_its_age(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    _snapshot(rig, "s-1", assets=[("genie_agent", AGENT, "Finance agent")])
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "readable"
    assert _when(by_ref[AGENT]["recorded_at"]) == _when(OLD)
    assert by_ref[AGENT]["app_read"] == "ok"


def test_wi_f104_a_missing_agent_is_read_as_missing_never_as_readable(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    _snapshot(rig, "s-1", assets=[("genie_agent", OTHER_AGENT, "Someone else's")])
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "missing"
    assert _when(by_ref[AGENT]["recorded_at"]) == _when(OLD)


def test_wi_f104_an_incomplete_newer_snapshot_is_never_the_identitys_view(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    _snapshot(rig, "s-old", recorded_at=OLD, assets=[("genie_agent", OTHER_AGENT, "Someone else's")])
    _snapshot(rig, "s-new", recorded_at=NEWER, complete=False, error_class="PermissionDenied",
              assets=[("genie_agent", AGENT, "Finance agent")])
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "missing"  # the newest COMPLETE snapshot decides, not the incomplete one
    assert _when(by_ref[AGENT]["recorded_at"]) == _when(OLD)


def test_wi_f104_only_an_incomplete_snapshot_leaves_the_agent_not_confirmed_with_no_age(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    _snapshot(rig, "s-new", recorded_at=NEWER, complete=False, error_class="TimeoutError",
              assets=[("genie_agent", AGENT, "Finance agent")])
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "not_confirmed" and by_ref[AGENT]["recorded_at"] is None


def test_wi_f104_a_snapshot_of_another_principal_is_not_read(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    rig.warehouse.insert("eval_identity_snapshots", snapshot_id="s-x", principal="someone-else",
                         recorded_by="prepare", run_ref="run-x", recorded_at=OLD, complete=1, error_class=None)
    rig.warehouse.insert("eval_identity_assets", snapshot_id="s-x", kind="genie_agent", ref=AGENT, title="x")
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "not_confirmed" and by_ref[AGENT]["recorded_at"] is None


def test_wi_f104_a_failing_snapshot_read_still_answers_and_is_not_kept(rig, monkeypatch):  # noqa: F811
    _setup(rig)
    _tables(rig)

    def unreadable(settings, principal):
        raise RuntimeError("warehouse down")

    monkeypatch.setattr(scopes, "_identity_view", unreadable)
    body, by_ref = _access(rig)  # 200, never an error
    assert by_ref[AGENT]["status"] == "not_confirmed" and by_ref[AGENT]["recorded_at"] is None
    assert body["identity"] == "observed"


def test_wi_f104_no_snapshot_at_all_is_not_confirmed_with_no_age(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "not_confirmed" and by_ref[AGENT]["recorded_at"] is None


# ── the picker's dashboards ─────────────────────────────────────────────────────────────────────

def test_wi_f104_dashboards_are_listed_from_the_snapshot_with_its_age_and_never_with_the_callers_token(rig):  # noqa: F811
    _tables(rig)
    _snapshot(rig, "s-1", assets=[("dashboard", DASHBOARD, "Revenue dashboard"),
                                  ("genie_agent", AGENT, "Finance agent")])
    response = rig.get("/scopes/assets", params={"kind": "dashboard"})
    assert response.status_code == 200, response.text
    body = response.json()
    assert [(o["kind"], o["ref"], o["name"]) for o in body] == [("dashboard", DASHBOARD, "Revenue dashboard")]
    assert body[0].get("recorded_at") and _when(body[0]["recorded_at"]) == _when(OLD)
    for option in body:
        validate_against(contract(API), "ScopeAssetOption", option)
    assert all("lakeview" not in c and "dashboards" not in c for c in rig.user.calls)  # the caller's token: none
    assert rig.sp_asked_for_agents() == []


def test_wi_f104_the_callers_token_is_never_used_for_dashboards_even_when_it_would_list_one(rig, monkeypatch):  # noqa: F811
    _tables(rig)
    _snapshot(rig, "s-1", assets=[])

    def caller_token(*args, **kwargs):
        raise AssertionError("the dashboard group read the caller's token")

    monkeypatch.setattr(scopes, "_user_client", caller_token)
    response = rig.get("/scopes/assets", params={"kind": "dashboard"})
    assert response.status_code == 200, response.text
    assert response.json() == []


def test_wi_f104_without_a_complete_snapshot_no_dashboard_is_listed_and_the_kind_is_unlisted(rig):  # noqa: F811
    _tables(rig)
    _snapshot(rig, "s-x", complete=False, error_class="PermissionDenied",
              assets=[("dashboard", DASHBOARD, "Revenue dashboard")])
    response = rig.get("/scopes/assets", params={"kind": "dashboard"})
    assert response.status_code == 200, response.text
    assert response.json() == []
    assert response.headers.get(UNLISTED) == "dashboard"
    assert rig.user.calls == []


def test_wi_f104_unfiltered_picker_names_dashboards_unlisted_and_lists_the_agents(rig):  # noqa: F811
    _tables(rig)
    response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert all(o["kind"] != "dashboard" for o in response.json())
    assert "dashboard" in response.headers.get(UNLISTED, "").split(",")
    assert any(o["kind"] == "genie_agent" for o in response.json())  # agents still come from the caller's token


def test_wi_f104_a_snapshot_dashboard_without_a_title_is_named_by_its_ref(rig):  # noqa: F811
    _tables(rig)
    _snapshot(rig, "s-1", assets=[("dashboard", DASHBOARD, None)])
    body = rig.get("/scopes/assets", params={"kind": "dashboard"}).json()
    assert [(o["ref"], o["name"]) for o in body] == [(DASHBOARD, DASHBOARD)]

