"""PX1 (L5 persona access, the whole chain): a hyphenated scope, two personas, one whose group lacks SELECT on a table.

The start records each persona's group's access (routers.genie_one_eval._persona_access_of_set, config_json.persona_access).
Only the scope's storage and the grants read are stubbed here; the scope lookup (asking.scope_of through
keys.scope_holder), the personas' rows and the record's shape are the real code. The job reads the record back with
contracts.persona.persona_access_of. Synthetic names only."""

from __future__ import annotations

from types import SimpleNamespace

from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes

SETTINGS = SimpleNamespace(configured=True, table=lambda name: f"cat.sch.{name}")
SCOPE = "persona-walk"  # a hyphenated scope ID: its key is persona_walk
REF = "main.genie_one_eval.benchmark_persona_walk__b3"  # the set's ref names the key, not the scope ID
OK_TABLE = "main.demo.carrier_maintenance_cost"
NO_GRANT_TABLE = "main.demo.carrier_financials"
ANALYST = "G1E persona commercial analyst"  # no SELECT on NO_GRANT_TABLE
EXEC = "G1E persona finance exec"  # SELECT on both
ROWS = [{"persona_id": "analyst", "role_group": ANALYST}, {"persona_id": "exec", "role_group": EXEC}]
GRANTS = {
    ANALYST: {"catalog": {"USE_CATALOG"}, "schema": {"USE_SCHEMA"}, OK_TABLE: {"SELECT"}},
    EXEC: {"catalog": {"USE_CATALOG"}, "schema": {"USE_SCHEMA"}, OK_TABLE: {"SELECT"}, NO_GRANT_TABLE: {"SELECT"}},
}


def _fake_effective(sp, principal, refs, **kw):
    """_effective_reads as the grants API would answer for ``principal``: each chain key's privileges (empty when none)."""
    granted = GRANTS[principal]
    out = {}
    for ref in refs:
        parts = ref.split(".")
        out[("CATALOG", parts[0])] = frozenset(granted["catalog"])
        out[("SCHEMA", ".".join(parts[:2]))] = frozenset(granted["schema"])
        out[("TABLE", ref)] = frozenset(granted.get(ref, ()))
    return out


ASSETS = [{"ref": OK_TABLE, "kind": "table", "status": "ok"}, {"ref": NO_GRANT_TABLE, "kind": "table", "status": "ok"}]
RESOLVED_V2 = {"scope_version": 2, "assets": ASSETS}


def _patch(monkeypatch, *, newest_resolution=RESOLVED_V2):
    """The scope's rows: the newest is version 3 with ``newest_resolution`` (None: saved, not resolved yet); version 2 is
    resolved, and the benchmark run (benchmark_version 3) was generated from scope version 2 (benchmark_items)."""
    # the scopes table answers the key the ref names with the real scope ID (L2 Bug A)
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: SCOPE if key == "persona_walk" else None)
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(
        version=3, resolution=newest_resolution))
    monkeypatch.setattr(scopes, "version_row", lambda settings, scope_id, version: SimpleNamespace(
        version=version, resolution=RESOLVED_V2 if version == 2 else None))
    monkeypatch.setattr(scopes.store, "_rows_or_empty", lambda settings, sql, params: (
        [{"scope_version": 2}] if "benchmark_items" in sql else []))
    monkeypatch.setattr(scopes, "_sp", lambda: object())
    monkeypatch.setattr(scopes, "_effective_reads", _fake_effective)
    monkeypatch.setattr(scopes, "_visible_grants", lambda sp, refs, effective, **kw: {})
    # the personas table answers for the real scope ID only
    monkeypatch.setattr(personas, "_rows", lambda settings, scope_id: ROWS if scope_id == SCOPE else [])


def test_px1_the_start_records_each_persona_access_for_a_hyphenated_scope(monkeypatch):
    _patch(monkeypatch)
    recorded = router._persona_access_of_set(SETTINGS, REF)
    assert recorded == (EXPECTED, None)


# uc 1.81: each entry also says why its access is unknown (reason) and which assets it couldn't tell (cant_tell)
EXPECTED = {
    "analyst": {"role_group": ANALYST, "assets": {OK_TABLE: "readable", NO_GRANT_TABLE: "missing"},
                "reason": None, "cant_tell": {}},
    "exec": {"role_group": EXEC, "assets": {OK_TABLE: "readable", NO_GRANT_TABLE: "readable"},
             "reason": None, "cant_tell": {}},
}


def test_px1_the_record_reads_the_version_the_run_is_pinned_to_not_the_newest_row(monkeypatch):
    # version 3 was saved and not resolved: the newest row has no resolution, the run is pinned to version 2
    _patch(monkeypatch, newest_resolution=None)
    assert router._persona_access_of_set(SETTINGS, REF) == (EXPECTED, None)


def test_px1_the_job_reads_the_recorded_access_back_per_persona(monkeypatch):
    from genie_one_eval.contracts.persona import ACCESS_MISSING, ACCESS_READABLE, persona_access_of

    _patch(monkeypatch)
    config_json = {"persona_access": router._persona_access_of_set(SETTINGS, REF)[0]}
    got = persona_access_of(config_json)
    assert set(got) == {"analyst", "exec"}
    assert got["analyst"].role_group == ANALYST
    assert got["analyst"].assets == {OK_TABLE: ACCESS_READABLE, NO_GRANT_TABLE: ACCESS_MISSING}
    assert got["exec"].assets == {OK_TABLE: ACCESS_READABLE, NO_GRANT_TABLE: ACCESS_READABLE}
