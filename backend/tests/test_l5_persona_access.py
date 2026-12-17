"""The app reads each persona's asking group's access to the
scope's data assets at run start (scopes.persona_access, the one rule _data_access), and records it in the run's config
(config_json.persona_access). The job grades each persona against that record. A group whose read fails has no assets
read, so its personas are not evaluable. Synthetic data only."""

from __future__ import annotations

from types import SimpleNamespace

from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_scopes as scopes

SETTINGS = SimpleNamespace(configured=True)
SCOPE = "finance-revenue"
TABLE = "main.demo.carrier_maintenance_cost"
VIEW = "main.demo.carrier_financials"
AGENT = "0123456789abcdef0123456789abcdef"


def _assets():
    return [{"ref": TABLE, "kind": "table", "status": "ok"}, {"ref": VIEW, "kind": "view", "status": "ok"},
            {"ref": AGENT, "kind": "genie_agent", "status": "ok"}]


def _effective(full: dict):
    """Each chain key's read: a granted set, or an empty set (no privilege), as _effective_reads returns them."""
    return {("CATALOG", "main"): frozenset(full.get("catalog", ())), ("SCHEMA", "main.demo"): frozenset(full.get("schema", ())),
            ("TABLE", TABLE): frozenset(full.get("table", ())), ("TABLE", VIEW): frozenset(full.get("view", ()))}


GRANTS = {
    "g-readable": {"catalog": {"USE_CATALOG"}, "schema": {"USE_SCHEMA"}, "table": {"SELECT"}, "view": {"SELECT"}},
    "g-partial": {"catalog": {"USE_CATALOG"}, "schema": {"USE_SCHEMA"}, "view": {"SELECT"}},  # no SELECT on the table
    "g-none": {},  # no privilege at all, and the app can't see the grants there: can't tell
}


def _fake_effective(sp, principal, refs, **kw):
    return _effective(GRANTS[principal])


def _fake_visible(sp, refs, effective, **kw):
    return {}  # the app can't see the grants on any securable here: an empty chain is can't tell, never missing


def _patch(monkeypatch, groups_rows):
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(
        version=3, resolution={"scope_version": 3, "assets": _assets()}))
    monkeypatch.setattr(scopes, "_sp", lambda: object())
    monkeypatch.setattr(scopes, "_effective_reads", _fake_effective)
    monkeypatch.setattr(scopes, "_visible_grants", _fake_visible)
    from backend.services import genie_one_eval_personas as personas

    monkeypatch.setattr(personas, "_rows", lambda settings, scope_id: groups_rows)


def test_l5_the_persona_access_reads_each_group_with_the_one_access_rule(monkeypatch):
    _patch(monkeypatch, [{"persona_id": "analyst", "role_group": "g-readable"},
                         {"persona_id": "partial", "role_group": "g-partial"}])
    got, reason = scopes.persona_access(SETTINGS, SCOPE, None)
    assert reason is None
    assert got["analyst"]["role_group"] == "g-readable"
    assert got["analyst"]["assets"] == {TABLE: "readable", VIEW: "readable"}  # the agent is never a data read
    # SELECT on the table is missing (a confirmed missing grant: the catalog and schema are visible)
    assert got["partial"]["assets"] == {TABLE: "missing", VIEW: "readable"}
    assert (got["partial"]["reason"], got["partial"]["cant_tell"]) == (None, {})


def test_l5_a_group_with_no_privilege_is_cant_tell_not_missing(monkeypatch):
    _patch(monkeypatch, [{"persona_id": "outsider", "role_group": "g-none"}])
    got, _ = scopes.persona_access(SETTINGS, SCOPE, None)
    assert got["outsider"]["assets"] == {TABLE: "cant_tell", VIEW: "cant_tell"}
    # PX2 (uc 1.81): and says why: every read empty, and the app can't see the grants there
    assert got["outsider"]["cant_tell"] == {TABLE: "grants_unreadable", VIEW: "grants_unreadable"}


def test_l5_a_group_whose_read_fails_has_no_assets_read(monkeypatch):
    def broken(sp, principal, refs, **kw):
        raise OSError("grants read failed")

    _patch(monkeypatch, [{"persona_id": "exec", "role_group": "g-readable"}])
    monkeypatch.setattr(scopes, "_effective_reads", broken)
    got, _ = scopes.persona_access(SETTINGS, SCOPE, None)
    # nothing read: the job reads unknown access, and the entry says why
    assert got == {"exec": {"role_group": "g-readable", "assets": {}, "reason": "read_failed:OSError", "cant_tell": {}}}


def test_l5_a_scope_with_no_resolution_has_no_persona_access(monkeypatch):
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(version=3, resolution=None))
    assert scopes.persona_access(SETTINGS, SCOPE, None) == ({}, "scope_unresolved")


def test_l5_the_run_start_records_each_persona_access_in_the_config(monkeypatch):
    seen = []
    entry = {"role_group": "g-readable", "assets": {TABLE: "readable"}, "reason": None, "cant_tell": {}}
    monkeypatch.setattr(router.asking, "scope_of", lambda settings, ref: SCOPE)
    monkeypatch.setattr(scopes, "persona_access", lambda settings, scope_id, scope_version: seen.append(scope_id) or (
        {"analyst": entry}, None))
    assert router._persona_access_of_set(SETTINGS, "some-set") == ({"analyst": entry}, None)
    assert seen == [SCOPE]


def test_l5_a_set_with_no_scope_or_an_unread_scope_records_no_persona_access(monkeypatch):
    monkeypatch.setattr(router.asking, "scope_of", lambda settings, ref: None)
    assert router._persona_access_of_set(SETTINGS, "some-set") == ({}, "no_scope")
    monkeypatch.setattr(router.asking, "scope_of", lambda settings, ref: SCOPE)

    def failing(settings, scope_id, scope_version):
        raise OSError("the scope's grants can't be read")

    monkeypatch.setattr(scopes, "persona_access", failing)
    # every persona is then unknown access, and the run says why (uc 1.81)
    assert router._persona_access_of_set(SETTINGS, "some-set") == ({}, "read_failed:OSError")
