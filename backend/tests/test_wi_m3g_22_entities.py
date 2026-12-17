""" (amended 2026-11-12): a Genie Agent or dashboard is in a listed domain when one of its tag assignments
carries the domain's tag_key. The assignments are read as the app service principal, per entity, paged to the end
(workspace-entity-tag-assignments: items {entity_id, entity_type, tag_key, tag_value}). Agents are listed as routes
only; a dashboard contributes its datasets' tables. An agent the signed-in user can't open (checked with the user's
token) isn't listed, and a dashboard the app service principal can't read isn't either (scope 1.54). A failed tag read
leaves the entity out with its reason, never as untagged.

Which dashboards are candidates: the evaluation identity's snapshot, the same list the picker shows (uc 1.33). Which
agents: the signed-in user's own list. Both are then read as the app service principal's tags; an agent is opened with
the user's token, a dashboard with the app SP's.

Fakes: ``rig.ws.api_client`` answers the SP's entity tag reads; ``rig.user`` is the caller's token."""

from __future__ import annotations

from types import SimpleNamespace

from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import (  # noqa: F401 - rig is a fixture
    AGENT,
    DASHBOARD,
    ORDERS,
    rig,
    seed_identity_snapshot,
)

FINANCE = {"domain_id": None, "tag_key": "finance", "name": "Finance"}
OTHER_DASHBOARD = "02ef0123456789abcdef0123456789ab"  # the caller's token lists it; the snapshot doesn't


def _tags_page(entity_type: str, entity_id: str, *keys: str, token: str | None = None) -> dict:
    page = {"tag_assignments": [{"entity_id": entity_id, "entity_type": entity_type, "tag_key": k,
                                 "tag_value": "synthetic"} for k in keys]}
    if token is not None:
        page["next_page_token"] = token
    return page


def _entity_tags_api(rig, pages: dict, *, fail=()) -> list:
    """The SP's entity tag reads: entity id -> its pages (page i for token ``t<i>``, page 0 for no token).
    An entity in ``fail`` raises. Every call is returned, as (method, path, query)."""
    calls = []

    def do(method, path, query=None, **kwargs):
        calls.append((method, path, dict(query or {})))
        parts = path.split("/")  # '', 'api', '2.0', 'entity-tag-assignments', type, id, 'tags'
        if len(parts) != 7 or parts[3] != "entity-tag-assignments" or parts[6] != "tags":
            raise AssertionError(path)
        entity_id = parts[5]
        if entity_id in fail:
            raise RuntimeError("tag read refused")
        entity_pages = pages.get(entity_id, [_tags_page(parts[4], entity_id)])
        token = (query or {}).get("page_token")
        return entity_pages[0 if token is None else int(token[1:])]

    def list_tag_assignments(entity_type, entity_id):
        # The SDK's workspace_entity_tag_assignments: it pages through the same GET to the last page.
        path = f"/api/2.0/entity-tag-assignments/{entity_type}/{entity_id}/tags"
        query: dict = {}
        while True:
            page = do("GET", path, query=query)
            for item in page.get("tag_assignments", []):
                yield SimpleNamespace(tag_key=item["tag_key"], tag_value=item["tag_value"])
            token = page.get("next_page_token")
            if not token:
                return
            query = {"page_token": token}

    rig.ws.api_client = SimpleNamespace(do=do)
    rig.ws.workspace_entity_tag_assignments = SimpleNamespace(list_tag_assignments=list_tag_assignments)
    return calls


def _readable_table_tags(rig, monkeypatch) -> None:
    """table_tags, catalog_tags and schema_tags are readable and empty: the domain's members come from the entities
    alone (an unreadable container tag read would name the domain tags_unreadable)."""
    from genie_one_eval.generate.scope import SqlContainerTagReader
    from genie_one_eval.recommend.levers.readers import SqlDomainReader

    monkeypatch.setattr(SqlDomainReader, "table_tags", lambda self: [])
    monkeypatch.setattr(SqlContainerTagReader, "container_tags", lambda self: [])


def _assets(body: dict) -> dict:
    return {a["ref"]: a for a in body["resolution"]["assets"]}


def _excluded(body: dict) -> list:
    return [(e["kind"], e["ref"], e["reason"]) for e in body["resolution"]["excluded"]]


def test_wi_m3g_22_3_a_tagged_agent_is_a_route_and_a_tagged_dashboards_tables_are_members(rig, monkeypatch):  # noqa: F811
    _readable_table_tags(rig, monkeypatch)
    seed_identity_snapshot(rig)
    _entity_tags_api(rig, {AGENT: [_tags_page("geniespaces", AGENT, "finance")],
                           DASHBOARD: [_tags_page("dashboards", DASHBOARD, "finance")]})
    rows = _assets(rig.resolved(domains=[FINANCE], assets=[]))
    assert rows[AGENT]["kind"] == "genie_agent"  # a route: listed, never scored on its own
    # scope 1.28: the tag was found on the entity ('s level)
    # D1 (restated 2026-12-02): the tagged agent also reads a scope table, so it is found from it as well
    assert rows[AGENT]["included_because"] == [{"via": "domain", "ref": "finance", "level": "entity"},
                                              {"via": "found_from_table", "ref": ORDERS}]
    # D1 (restated 2026-12-02): a found dashboard is a route row (kind dashboard), never a data asset
    assert rows[DASHBOARD]["kind"] == "dashboard"
    assert rows[DASHBOARD]["included_because"] == [{"via": "found_from_table", "ref": ORDERS}]
    assert rows[ORDERS]["kind"] == "table"
    assert rows[ORDERS]["included_because"] == [{"via": "domain", "ref": "finance", "level": "entity"}]


def test_wi_m3g_22_3_an_agent_the_user_cannot_open_or_a_dashboard_the_app_cannot_read_is_not_listed(rig, monkeypatch):  # noqa: F811
    _readable_table_tags(rig, monkeypatch)
    seed_identity_snapshot(rig)
    _entity_tags_api(rig, {AGENT: [_tags_page("geniespaces", AGENT, "finance")],
                           DASHBOARD: [_tags_page("dashboards", DASHBOARD, "finance")]})
    rig.user.fail = {"get_space"}  # the caller's token can't open the agent (scope 1.33)
    rig.ws.fail.add("lakeview")  # the app SP can't read the dashboard (scope 1.54)
    body = rig.resolved(domains=[FINANCE], assets=[])
    assert AGENT not in _assets(body) and ORDERS not in _assets(body)
    # Not listed, and not reported either: a refusal to open is never a reason shown to the viewer. The domain
    # itself has no asset this viewer can see, so it reads as no visible tagged assets (the only exclusion).
    # An unreadable candidate is listed with its reason, never refused or dropped
    assert [e for e in _excluded(body) if e[0] != "domain"] == [
        ("genie_agent", AGENT, "no_metadata_access"), ("dashboard", DASHBOARD, "no_metadata_access")]


def test_wi_m3g_22_3_a_failed_tag_read_leaves_the_entity_out_with_its_reason_never_untagged(rig, monkeypatch):  # noqa: F811
    _readable_table_tags(rig, monkeypatch)
    seed_identity_snapshot(rig)
    _entity_tags_api(rig, {DASHBOARD: [_tags_page("dashboards", DASHBOARD, "finance")]}, fail={AGENT})
    body = rig.resolved(domains=[FINANCE], assets=[])
    # D1 (restated 2026-12-02): the agent's domain reason is lost with its tag read, but it still reads ORDERS, a scope
    # table the reverse reach reads, so it is found from ORDERS as a route; its domain membership is never guessed
    assert AGENT in _assets(body)
    assert [r["via"] for r in _assets(body)[AGENT]["included_because"]] == ["found_from_table"]
    assert (("genie_agent", AGENT, "tags_unreadable") in _excluded(body))
    assert ORDERS in _assets(body)  # the readable dashboard still contributes


def test_wi_m3g_22_3_every_tag_page_is_read_to_the_end(rig, monkeypatch):  # noqa: F811
    _readable_table_tags(rig, monkeypatch)
    seed_identity_snapshot(rig)
    calls = _entity_tags_api(rig, {
        AGENT: [_tags_page("geniespaces", AGENT, "other", token="t1"),
                _tags_page("geniespaces", AGENT, "finance")],
        DASHBOARD: [_tags_page("dashboards", DASHBOARD)]})
    rows = _assets(rig.resolved(domains=[FINANCE], assets=[]))
    # the scope here has no table the agent reads (ORDERS is not tagged in this case), so it is a domain reason only
    assert rows[AGENT]["included_because"] == [{"via": "domain", "ref": "finance", "level": "entity"}]
    agent_reads = [q for _, p, q in calls if f"/{AGENT}/" in p]
    assert agent_reads == [{}, {"page_token": "t1"}]


def test_wi_m3g_22_3_the_caller_token_list_is_not_a_dashboard_candidate(rig, monkeypatch):  # noqa: F811
    _readable_table_tags(rig, monkeypatch)
    seed_identity_snapshot(rig)  # the snapshot holds DASHBOARD only
    rig.user.dashboards.append({"dashboard_id": OTHER_DASHBOARD, "display_name": "Caller-only"})
    calls = _entity_tags_api(rig, {OTHER_DASHBOARD: [_tags_page("dashboards", OTHER_DASHBOARD, "finance")]})
    rig.resolved(domains=[FINANCE], assets=[])
    assert not any(OTHER_DASHBOARD in path for _, path, _ in calls)  # its tags are never read
