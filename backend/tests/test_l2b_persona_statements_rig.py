"""L2b step 6: _persona_statements through get_access, on the access API rig (GET /scopes/{scope_id}/access).

A registered persona's role group is read as the app by its name (the same read as the asking group's). Its missing
SQL GRANTs join the scope's run_grants, each to its own group; a persona group that reads the asset joins nothing; the
asking group's own GRANTs are not changed by the persona's.
"""

from __future__ import annotations

from types import SimpleNamespace

from backend.models import AskingGroupRef
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import MV, SCOPE, rig  # noqa: F401

API = "api/openapi.yaml"
ASKING = "finance-askers"  # synthetic: the asking group's display name
PERSONA_GROUP = "ops-team"  # synthetic: a registered persona's role group, missing SELECT only
READER_GROUP = "finance-readers"  # synthetic: a registered persona's role group that reads everything
SOURCES = [{"kind": "metric_view", "ref": MV}]
CHAIN = [("CATALOG", "main"), ("SCHEMA", "main.demo"), ("TABLE", MV)]


def _privileges(*names):
    return SimpleNamespace(privilege_assignments=[SimpleNamespace(
        principal="evaluators", privileges=[SimpleNamespace(privilege=SimpleNamespace(value=n)) for n in names])])


def test_l2b_persona_statements_join_run_grants_through_get_access(rig, monkeypatch):  # noqa: F811
    rig.resolved(assets=SOURCES)
    everything = {"USE_CATALOG", "USE_SCHEMA", "SELECT"}
    held = {
        ASKING: {c: everything for c in CHAIN},  # the asking group reads the view
        PERSONA_GROUP: {CHAIN[0]: {"USE_CATALOG"}, CHAIN[1]: {"USE_SCHEMA"}, CHAIN[2]: set()},  # no SELECT
        READER_GROUP: {c: everything for c in CHAIN},
    }

    def get_effective(securable_type, full_name, principal=None):
        assert principal is not None, "a persona or asking group is read by its own name"
        names = held[principal].get((securable_type, full_name), set())
        return _privileges(*sorted(names))

    rig.ws._grants_get_effective = get_effective
    monkeypatch.setattr(scopes, "_asking_identity", lambda settings, scope_id: (
        "unknown", AskingGroupRef(name=ASKING), None))
    monkeypatch.setattr(scopes, "_system_rows", lambda settings, sql, params: [])
    monkeypatch.setattr(personas, "role_groups", lambda settings, scope_id: [PERSONA_GROUP, READER_GROUP])

    response = rig.get(f"/scopes/{SCOPE}/access")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract(API), "ScopeAccess", body)
    sql_lines = [g for g in body["run_grants"] if g["kind"] == "sql"]
    to_persona = [g for g in sql_lines if g["grantee"] == PERSONA_GROUP]
    assert [g["sql"] for g in to_persona] == [f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{PERSONA_GROUP}`;"]
    assert all(g["grantee"] != READER_GROUP for g in sql_lines), "a group that reads everything gets no GRANT"
    assert not [g for g in sql_lines if g["grantee"] == ASKING], "the asking group reads it, so no GRANT for it"
