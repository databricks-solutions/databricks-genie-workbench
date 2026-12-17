"""L2b step 2 (backend): a start refused for its asking group (asking_group_cannot_read) names the whole run_grants list,
the same lines GET .../access gives as run_grants (the SQL GRANTs of the asking group and the persona groups, then the
app's Genie Agent shares), each with the ID POST .../access/grants/run takes. The refusal's unreadable blocks are unchanged.
"""

from __future__ import annotations

from types import SimpleNamespace

from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture

ASKING = "finance-askers"  # synthetic: the asking group a start picks
PERSONA_GROUP = "ops-team"  # synthetic: a registered persona's role group
SCOPE = "persona-walk"
MV = "main.demo.mv_revenue"
AGENT = "a" * 32  # synthetic: a Genie space in the scope's resolution


def _held(catalog, schema, table):
    return {("CATALOG", "main"): frozenset(catalog), ("SCHEMA", "main.demo"): frozenset(schema),
            ("TABLE", MV): frozenset(table)}


def _wire(monkeypatch):
    assets = [{"kind": "metric_view", "ref": MV, "status": "ok"},
              {"kind": "genie_agent", "ref": AGENT, "status": "ok"}]
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(
        version=1, resolution={"scope_version": 1, "assets": assets}))
    monkeypatch.setattr(scopes, "_sp", lambda: None)
    monkeypatch.setattr(scopes, "_visible_grants", lambda sp, data, effective: {})
    reads = {
        ASKING: _held(["USE_CATALOG"], ["USE_SCHEMA"], []),  # no SELECT
        PERSONA_GROUP: _held(["USE_CATALOG"], ["USE_SCHEMA"], []),  # no SELECT
    }
    monkeypatch.setattr(scopes, "_effective_reads", lambda sp, principal, refs, **kw: reads[principal])
    monkeypatch.setattr(personas, "role_groups", lambda settings, scope_id: [PERSONA_GROUP])


def test_l2b_the_refusal_names_the_whole_run_grants_list_with_ids(monkeypatch):
    _wire(monkeypatch)
    grants = scopes.refusal_run_grants(None, SCOPE, ASKING, None)
    assert [(g.kind, g.asset, g.grantee) for g in grants] == [
        ("sql", MV, ASKING), ("sql", MV, PERSONA_GROUP), ("genie_agent_share", AGENT, scopes.APP_GRANTEE)]
    assert grants[0].sql == f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{ASKING}`;"
    assert grants[-1].id == scopes.share_id(SCOPE, 1, AGENT)
    assert all(len(g.id) == 16 for g in grants)


def test_l2b_a_refusal_the_read_cannot_make_names_no_grants(monkeypatch):
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(version=1, resolution=None))
    assert scopes.refusal_run_grants(None, SCOPE, ASKING, None) == []


def test_l2b_the_start_refusal_names_its_scope_and_the_run_grants_on_the_wire(g1e, monkeypatch):  # noqa: F811
    """api 1.199: POST /runs refused for asking_group_cannot_read carries scope_id and run_grants (with IDs)."""
    from backend.models import AccessBlock, RunGrant
    from backend.services import genie_one_eval_asking as asking
    from backend.tests._g1e_fakes import QS_DIR

    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")
    monkeypatch.setattr(scopes, "group_unreadable", lambda settings, scope_id, group, scope_version: [
        AccessBlock(asset=MV, missing=["SELECT"], grant_sql=[f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{ASKING}`;"])])
    line = RunGrant(kind="sql", id="e" * 16, asset=MV, grantee=ASKING,
                    sql=f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{ASKING}`;")
    monkeypatch.setattr(scopes, "refusal_run_grants", lambda settings, scope_id, group, scope_version: [line])
    response = g1e.post("/runs", json={"question_set_ref": f"{QS_DIR}/finance.yaml", "repeats": 2,
                                       "asking_group": ASKING})
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["code"] == "asking_group_cannot_read" and body["scope_id"] == "finance"
    assert body["run_grants"] == [line.model_dump(mode="json")]
