"""'s By domain lens over GET /scopes/assets (api 1.69): ``under=domain:<tag_key>`` lists the domain's sub-domains
and members.

- Sub-domains: the Domains list's entries whose parent_domain_id is the domain's, each kind domain with parent_ref the
  parent's tag key and source domains_api. The top level carries parent_ref and source too, so the tree nests them.
- Data members: tables, views and metric views tagged with the key, or under a catalog or schema tagged with it, once.
- Genie Agents the caller's token lists whose entity tags (read as the app service principal) carry the key, each
  route_only. Dashboards from the evaluation identity's snapshot, tagged, and only those the caller can open.
- Pages: cited in an observation of a run of a scope that holds the domain, kind page, seen_in_runs. No Pages list.

Fail closed: a group whose read fails is named in X-G1E-Unlisted-Kinds, never listed as empty or untagged.
Fakes: the Domains list and entity tag reads (the SP), the system tables, the caller's token, the app's tables.
Synthetic IDs only."""

from __future__ import annotations

import json
from types import SimpleNamespace

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import AGENT, DASHBOARD, rig, seed_identity_snapshot  # noqa: F401 - fixtures

OTHER_AGENT = "f" * 32
PAGE = "00000000-0000-4000-8000-000000000101"
OTHER_PAGE = "00000000-0000-4000-8000-000000000202"
RUN = "11111111-2222-4333-8444-555555555555"
OTHER_RUN = "11111111-2222-4333-8444-666666666666"


def _domain(domain_id: str, tag_key: str, parent: str | None = None) -> dict:
    """The recorded shape: ``name`` is the resource path, never a display name."""
    return {"domain_id": domain_id, "name": f"domains/{domain_id}", "tag_key": tag_key, "description": "synthetic",
            "parent_domain_id": parent, "effective_draft": False}


DOMAINS = [_domain("d1", "finance"), _domain("d2", "finance/revenue", parent="d1"), _domain("d3", "sales")]


def _workspace(rig, *, entity=None, fail=()) -> list:
    """The SP's Domains list (one page) and entity tag reads (entity id -> tag keys; one in ``fail`` raises)."""
    calls = []
    entity = entity or {}

    def do(method, path, query=None, **kwargs):
        calls.append((method, path))
        if path == "/api/2.0/domains":
            return {"domains": DOMAINS}
        raise AssertionError(path)

    def list_tag_assignments(entity_type, entity_id):
        calls.append(("tags", entity_type, entity_id))
        if entity_id in fail:
            raise RuntimeError("tag read refused")
        for key in entity.get(entity_id, ()):
            yield SimpleNamespace(tag_key=key, tag_value=None)

    rig.ws.api_client = SimpleNamespace(do=do)
    rig.ws.workspace_entity_tag_assignments = SimpleNamespace(list_tag_assignments=list_tag_assignments)
    return calls


MEMBERS = [{"table_catalog": "fin_cat", "table_schema": "ledger", "table_name": "journal", "table_type": "MANAGED"},
           {"table_catalog": "fin_cat", "table_schema": "ledger", "table_name": "mv_close", "table_type": "METRIC_VIEW"}]


def _system(rig, *, members=MEMBERS, fail=()) -> list:
    """The system tables as the SP reads them: tag names, and the domain's members; a read naming one in ``fail``
    raises. Every statement is returned."""
    statements = []

    def rows(settings, sql, params):
        statements.append((sql, dict(params)))
        if any(f in sql for f in fail):
            raise RuntimeError("system table refused")
        if "information_schema.tables" in sql:
            return [dict(m) for m in members]
        if "tag_name" in sql:
            return [{"tag_name": "finance"}, {"tag_name": "finance/revenue"}, {"tag_name": "sales"}]
        return []

    rig.monkeypatch.setattr(scopes, "_system_rows", rows)
    return statements


def _runs_with_pages(rig) -> None:
    """A scope holding finance with one run citing PAGE, and another scope's run citing OTHER_PAGE."""
    rig.warehouse.create_contract_tables("scopes", "observations")
    for scope_id, key, run_id, page in (("finance-revenue", "finance", RUN, PAGE),
                                        ("sales-pipeline", "sales", OTHER_RUN, OTHER_PAGE)):
        definition = {"domains": [{"domain_id": None, "tag_key": key, "name": key}], "assets": []}
        rig.warehouse.insert("scopes", scope_id=scope_id, version=1, definition_json=json.dumps(definition),
                             created_by="someone@example.com", created_at="2026-11-23T00:00:00Z")
        rig.warehouse.insert("runs", run_id=run_id, question_set_ref="ref", status="succeeded",
                             triggered_by="someone@example.com", eval_identity="eval_sp", repeats=1,
                             started_at="2026-11-23T00:00:00Z", scope_id=scope_id)
        citations = [{"kind": "page", "ref": page, "label": "Revenue page", "url": "https://h.example.com/p"},
                     {"kind": "agent", "ref": AGENT, "label": "Agent", "url": "https://h.example.com/a"}]
        rig.warehouse.insert("observations", run_id=run_id, question_id="q1", repeat=1, status="completed",
                             observation=json.dumps({"citations": citations}), created_at="2026-11-23T00:00:00Z")


def _listing(rig, **params):
    response = rig.get("/scopes/assets", params=params)
    assert response.status_code == 200, response.text
    unlisted = [k for k in response.headers.get("X-G1E-Unlisted-Kinds", "").split(",") if k]
    return response.json(), unlisted


def _ensure_runs(rig) -> None:
    names = {r["name"] for r in rig.warehouse.db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "runs" not in names:
        rig.warehouse.create_contract_tables("runs")


def test_wi_m3g_22_7_the_top_level_names_each_domains_source_and_parent(rig):  # noqa: F811
    _workspace(rig)
    _system(rig)
    rows, _ = _listing(rig, kind="domain")
    got = {(o["ref"], o.get("parent_ref"), o.get("source")) for o in rows}
    assert got == {("finance", None, "domains_api"), ("finance/revenue", "finance", "domains_api"),
                   ("sales", None, "domains_api")}


def test_wi_m3g_22_7_under_a_domain_lists_its_sub_domains_members_routes_and_pages(rig):  # noqa: F811
    _workspace(rig, entity={AGENT: ["finance"], OTHER_AGENT: ["sales"]})
    rig.user.spaces.append({"space_id": OTHER_AGENT, "title": "Sales agent"})
    seed_identity_snapshot(rig)  # its one dashboard carries no tag: not a member
    _system(rig)
    _ensure_runs(rig)
    _runs_with_pages(rig)
    rows, unlisted = _listing(rig, under="domain:finance")
    assert unlisted == []
    by = {(o["kind"], o["ref"]): o for o in rows}
    assert set(by) == {("domain", "finance/revenue"), ("table", "fin_cat.ledger.journal"),
                       ("metric_view", "fin_cat.ledger.mv_close"), ("genie_agent", AGENT), ("page", PAGE)}
    assert by[("domain", "finance/revenue")]["parent_ref"] == "finance"
    assert by[("domain", "finance/revenue")]["name"] == "revenue"  # Its tag path's last segment
    assert by[("genie_agent", AGENT)]["route_only"] is True  # 22.10: a route only
    assert by[("page", PAGE)]["seen_in_runs"] is True and by[("page", PAGE)]["name"] == "Revenue page"
    assert by[("table", "fin_cat.ledger.journal")]["route_only"] is False


def test_wi_m3g_22_2_the_member_read_inherits_catalog_and_schema_tags_by_the_key(rig):  # noqa: F811
    _workspace(rig)
    statements = _system(rig)
    _ensure_runs(rig)
    _listing(rig, under="domain:finance")
    [(sql, params)] = [(s, p) for s, p in statements if "information_schema.tables" in s]
    for table in ("table_tags", "schema_tags", "catalog_tags"):
        assert f"system.information_schema.{table}" in sql
    assert params["tag"] == "finance"  # bound, never in the text
    assert "'finance'" not in sql


def test_wi_m3g_22_4_pages_come_from_observations_of_the_domains_scopes_only(rig):  # noqa: F811
    _workspace(rig)
    _system(rig)
    _ensure_runs(rig)
    _runs_with_pages(rig)
    rows, _ = _listing(rig, under="domain:sales")  # kind has no page value (api 1.69): a page is never asked alone
    assert [(o["kind"], o["ref"], o["seen_in_runs"]) for o in rows if o["kind"] == "page"] == [
        ("page", OTHER_PAGE, True)]


def test_wi_m3g_22_3_a_failed_agent_tag_read_names_agents_unlisted_never_untagged(rig):  # noqa: F811
    _workspace(rig, entity={OTHER_AGENT: ["finance"]}, fail={AGENT})
    rig.user.spaces.append({"space_id": OTHER_AGENT, "title": "Sales agent"})
    _system(rig)
    _ensure_runs(rig)
    rows, unlisted = _listing(rig, under="domain:finance")
    assert "genie_agent" in unlisted
    assert [o for o in rows if o["kind"] == "genie_agent"] == []  # never a partial list read as the whole


def test_wi_m3g_22_3_a_dashboard_is_listed_only_tagged_and_opened_with_the_callers_token(rig):  # noqa: F811
    _workspace(rig, entity={DASHBOARD: ["finance"]})
    seed_identity_snapshot(rig)
    _system(rig)
    _ensure_runs(rig)
    rows, _ = _listing(rig, under="domain:finance", kind="dashboard")
    assert [(o["kind"], o["ref"]) for o in rows] == [("dashboard", DASHBOARD)]
    rig.user.fail = {"dashboard"}  # the caller's token can't open it: not listed
    scopes.read_cache.clear_all()
    rows, _ = _listing(rig, under="domain:finance", kind="dashboard")
    assert rows == []


def test_wi_m3g_22_2_a_failed_member_read_names_the_data_kinds_unlisted(rig):  # noqa: F811
    _workspace(rig)
    _system(rig, fail=("information_schema.tables",))
    _ensure_runs(rig)
    rows, unlisted = _listing(rig, under="domain:finance")
    assert {"table", "view", "metric_view"} <= set(unlisted)
    assert [o for o in rows if o["kind"] in ("table", "view", "metric_view")] == []


def test_wi_m3g_22_4_a_failed_page_read_names_pages_unlisted(rig):  # noqa: F811
    _workspace(rig)
    _system(rig)
    _ensure_runs(rig)
    _runs_with_pages(rig)
    rig.monkeypatch.setattr(scopes, "_domain_scope_ids", lambda settings, key: (_ for _ in ()).throw(RuntimeError("x")))
    rows, unlisted = _listing(rig, under="domain:finance")
    assert "page" in unlisted and [o for o in rows if o["kind"] == "page"] == []


def test_wi_m3g_22_7_a_catalog_ref_under_still_lists_schemas_not_a_domain(rig):  # noqa: F811
    _workspace(rig)
    statements = _system(rig)
    _listing(rig, under="fin_cat")
    assert not any("tag_name" in s for s, _ in statements)
