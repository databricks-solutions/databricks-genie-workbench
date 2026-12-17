"""The picker's dashboards and a Genie Agent's status read the snapshot the app's service principal wrote.

The listing is written by prepare as the job's identity (the app service principal, ``eval_principal`` in the engine's
Services, the ``eval_identity_snapshots.principal`` column). The asking group never writes one: its one-time run's child
writes no table and can't call ``scim/Me``. So the reader must key on the app service principal's application ID, the
same key the writer uses, never on the asking group's ID (which the reader used before DB1: no snapshot was ever stored
under it, so the picker listed nothing even after a fresh run).
"""

from __future__ import annotations

from backend.tests._g1e_fakes import APP_ID, g1e  # noqa: F401 - g1e is a fixture; APP_ID is the app SP's application ID
from backend.tests._g1e_scopes_rig import AGENT, DASHBOARD, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_f104_identity_reads import OLD, _tables, _when
from backend.tests.test_wi_ux2_11_access_api import EVAL_ID, _access, _setup, observe_group


def _write_snapshot(rig, principal, *, assets, snapshot_id="s-app"):  # noqa: F811
    """One complete snapshot as prepare's listing writes it: keyed by the principal that listed."""
    rig.warehouse.insert("eval_identity_snapshots", snapshot_id=snapshot_id, principal=principal,
                         recorded_by="prepare", run_ref="run-1", recorded_at=OLD, complete=1, error_class=None)
    for kind, ref, title in assets:
        rig.warehouse.insert("eval_identity_assets", snapshot_id=snapshot_id, kind=kind, ref=ref, title=title)


def test_db1_a_dashboard_listed_by_the_app_principal_reaches_the_picker_after_a_group_run(rig):  # noqa: F811
    _tables(rig)  # the asking group ran and recorded its group ID (EVAL_ID), which is not the listing's key
    assert APP_ID != EVAL_ID
    _write_snapshot(rig, APP_ID, assets=[("dashboard", DASHBOARD, "Revenue dashboard")])
    response = rig.get("/scopes/assets", params={"kind": "dashboard"})
    assert response.status_code == 200, response.text
    assert [o["ref"] for o in response.json()] == [DASHBOARD]
    assert response.json()[0]["name"] == "Revenue dashboard"


def test_db1_a_snapshot_keyed_by_the_group_id_is_never_the_pickers_view(rig):  # noqa: F811
    _tables(rig)
    _write_snapshot(rig, EVAL_ID, assets=[("dashboard", DASHBOARD, "Revenue dashboard")], snapshot_id="s-group")
    response = rig.get("/scopes/assets", params={"kind": "dashboard"})
    assert response.status_code == 200, response.text
    assert response.json() == []


def test_db1_a_genie_agent_status_reads_the_app_principals_snapshot(rig):  # noqa: F811
    _setup(rig)
    _tables(rig)
    observe_group(rig, "observed")
    _write_snapshot(rig, APP_ID, assets=[("genie_agent", AGENT, "Finance agent")])
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "readable"
    assert _when(by_ref[AGENT]["recorded_at"]) == _when(OLD)
