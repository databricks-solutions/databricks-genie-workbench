"""L2 contract 1.198: ScopeAccess.run_grants is one combined list (SQL GRANTs the asking group lacks, deduplicated, ordered
catalog, schema, tables; then one Genie Agent share per genie_agent the app needs), and an AccessBlock can be a share."""

from __future__ import annotations

from backend.models import AccessBlock, AssetAccess, RunGrant
from backend.services import genie_one_eval_scopes as scopes

GROUP = "finance-askers"  # synthetic: the asking group's display name
MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
AGENT = "a" * 32  # synthetic: a Genie space ID
EVERY = ["USE_CATALOG", "USE_SCHEMA", "SELECT"]


def _asset(ref: str, kind: str, missing: list[str]) -> AssetAccess:
    parts = scopes._parts(ref) or []
    statements = scopes._grant_statements(ref, parts, missing, GROUP, "scope", 1) if parts else []
    return AssetAccess(kind=kind, ref=ref, owner=None, owner_kind=None,
                       status="missing" if missing else "readable", missing=missing,
                       grant_sql=[s.sql for s in statements], app_read=None, grant_statements=statements)


def test_l2_b_run_grants_are_sql_deduplicated_in_chain_order_then_the_shares():
    assets = [_asset(MV, "metric_view", EVERY), _asset(ORDERS, "table", EVERY),
              AssetAccess(kind="genie_agent", ref=AGENT, owner=None, owner_kind=None, status="readable",
                          missing=[], grant_sql=[], app_read="ok")]
    grants = scopes.run_grants_of(assets, "scope", 1)
    assert [(g.kind, g.asset) for g in grants] == [
        ("sql", "main"), ("sql", "main.demo"), ("sql", "main.demo.mv_revenue"), ("sql", "main.demo.orders"),
        ("genie_agent_share", AGENT)]
    assert grants[0].sql == f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;"
    assert grants[0].grantee == GROUP
    share = grants[-1]
    assert share.agent_id == AGENT and share.permission == "CAN_MANAGE" and share.sql is None
    assert len({g.sql for g in grants if g.kind == "sql"}) == 4


def test_l2_b_a_readable_scope_with_no_agent_needs_no_run_grants():
    assets = [_asset(MV, "metric_view", [])]
    assert scopes.run_grants_of(assets, "scope", 1) == []


def test_l2_b_an_agent_share_is_a_run_grant_even_when_the_group_reads_everything():
    assets = [AssetAccess(kind="genie_agent", ref=AGENT, owner=None, owner_kind=None, status="readable",
                          missing=[], grant_sql=[], app_read="share_needed")]
    assert scopes.run_grants_of(assets, "scope", 1) == [RunGrant(
        kind="genie_agent_share", id=scopes.share_id("scope", 1, AGENT), asset=AGENT,
        grantee=scopes.APP_GRANTEE, agent_id=AGENT, permission="CAN_MANAGE")]


def test_l2_b_share_blocks_say_the_share_with_no_sql():
    block = scopes._share_block(AGENT)
    assert block == AccessBlock(asset=AGENT, missing=[], grant_sql=[], kind="genie_agent_share", agent_id=AGENT,
                                agent_name=None, permission="CAN_MANAGE")
    assert AccessBlock(asset=MV, missing=["SELECT"], grant_sql=["x"]).kind == "sql"


PERSONA_GROUP = "ops-team"  # synthetic: a registered persona's role group


def test_l2_c_persona_groups_missing_sql_joins_the_list_each_to_its_group_deduplicated():
    """Step 1: a scope's persona groups' missing GRANTs are in run_grants too, each to its own group, in the same
    catalog, schema, table order; a GRANT listed twice (the same group's, from two reads) is listed once."""
    asking = _asset(MV, "metric_view", ["SELECT"])
    persona_stmts = list(scopes._grant_statements(MV, ["main", "demo", "mv_revenue"], ["USE_CATALOG", "SELECT"],
                                                  PERSONA_GROUP, "scope", 1))
    asking_again = list(scopes._grant_statements(MV, ["main", "demo", "mv_revenue"], ["SELECT"], GROUP, "scope", 1))
    grants = scopes.run_grants_of([asking], "scope", 1, persona_stmts + asking_again + persona_stmts)
    assert [(g.kind, g.asset, g.grantee) for g in grants] == [
        ("sql", "main", PERSONA_GROUP),
        ("sql", "main.demo.mv_revenue", GROUP),  # within a securable type: the asking group's, then the personas'
        ("sql", "main.demo.mv_revenue", PERSONA_GROUP)]
