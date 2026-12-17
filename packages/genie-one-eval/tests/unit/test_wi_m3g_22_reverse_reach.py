"""AC-WI-M3G-22.11 (D1 shaped by the human; scope 1.33): the reverse reach. By catalog, schema or any resolved
data asset, resolution finds each Genie Agent the caller can see whose serialized space reads a resolved table, view or
metric view, and adds it as a route and a definition source with included_because via found_from_table and that
table's ref. A found agent is never a boundary and never counts toward asset_cap. Fakes only; synthetic names.
"""

from datetime import datetime, timezone

from genie_one_eval.generate import scope as sc
from genie_one_eval.generate.scope import AgentRead, AssetMeta, DashboardRead

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
SALES = "main.fin.sales"
OTHER = "main.hr.roster"


class Sp:
    """The app SP's reader: one catalog listing, no tags, every asset a table; the dashboards it can read (scope 1.54)."""

    def __init__(self, listing, dashboards=None):
        self.listing = listing
        self.dashboards = dashboards or {}
        self.dash_reads = []

    def table_tags(self):
        return []

    def container_tags(self):
        return []

    def entity_tags(self, entity_type, entity_id):
        return []

    def asset(self, ref):
        return AssetMeta(ref, "table", "a comment")

    def list_assets(self, catalog, schema):
        return [AssetMeta(r, "table", "a comment") for r in self.listing]

    def use_30d(self, refs):
        return {}

    def dashboard(self, dashboard_id):
        self.dash_reads.append(dashboard_id)
        if dashboard_id not in self.dashboards:
            raise PermissionError(dashboard_id)
        return DashboardRead(tables=tuple(self.dashboards[dashboard_id]))


class User:
    """The caller's reader: agents keyed by ID, each with the data assets its serialized space reads. It refuses every
    dashboard, as the app's user API scopes do (scope 1.54: no AI/BI dashboard scope); dash_reads records the attempts."""

    def __init__(self, agents, unreadable=()):
        self.agents = agents
        self.unreadable = set(unreadable)
        self.reads = []
        self.dash_reads = []

    def agent(self, agent_id, *, statements=True):
        self.reads.append(agent_id)
        if agent_id in self.unreadable or agent_id not in self.agents:
            raise PermissionError(agent_id)
        return AgentRead(assets=tuple(("table", r) for r in self.agents[agent_id]))

    def dashboard(self, dashboard_id):
        self.dash_reads.append(dashboard_id)
        raise PermissionError(dashboard_id)


def definition(assets, cap=10):
    return {"schema_version": 1, "scope_id": "scope-s8", "version": 1, "name": "S8", "domains": [],
            "assets": assets, "excludes": [], "asset_cap": cap}


def resolve(d, sp, user, agents):
    return sc.resolve(d, sp, user, now=NOW, candidates={"genie_agent": agents})


def by_ref(resolved):
    return {a["ref"]: a for a in resolved.resolution["assets"]}


def test_wi_m3g_22_11_a_catalog_finds_the_agent_that_reads_one_of_its_tables():
    user = User({"agent-sales": [SALES], "agent-hr": [OTHER]})
    r = resolve(definition([{"kind": "catalog", "ref": "main"}]),
                Sp([SALES]), user, ["agent-sales", "agent-hr"])
    got = by_ref(r)
    assert "agent-sales" in got, "the agent that reads a scope table is found"
    assert {"via": "found_from_table", "ref": SALES} in got["agent-sales"]["included_because"]
    assert got["agent-sales"]["kind"] == "genie_agent"
    assert "agent-hr" not in got, "an agent that reads no scope table is not found"


def test_wi_m3g_22_11_an_explicit_table_finds_its_agents_too():
    user = User({"agent-sales": [SALES]})
    r = resolve(definition([{"kind": "table", "ref": SALES}]), Sp([]), user, ["agent-sales"])
    assert {"via": "found_from_table", "ref": SALES} in by_ref(r)["agent-sales"]["included_because"]


def test_wi_m3g_22_11_a_found_agent_never_counts_toward_asset_cap():
    # one table in scope and the cap is one: the agent found from it is a route, not an asset, so the cap holds
    user = User({"agent-sales": [SALES]})
    r = resolve(definition([{"kind": "table", "ref": SALES}], cap=1), Sp([]), user, ["agent-sales"])
    assert r.resolution["error"] is None
    assert set(by_ref(r)) == {SALES, "agent-sales"}


def test_wi_m3g_22_11_an_agent_the_caller_cannot_read_is_not_found_and_never_fails_the_resolve():
    user = User({"agent-sales": [SALES]}, unreadable={"agent-sales"})
    r = resolve(definition([{"kind": "table", "ref": SALES}]), Sp([]), user, ["agent-sales"])
    assert r.resolution["error"] is None
    assert "agent-sales" not in by_ref(r)


def test_wi_m3g_22_11_a_found_agent_is_read_once_per_resolve():
    user = User({"agent-sales": [SALES]})
    resolve(definition([{"kind": "catalog", "ref": "main"}]), Sp([SALES, OTHER]), user, ["agent-sales"])
    assert user.reads.count("agent-sales") == 1


def test_wi_m3g_22_11_a_scope_with_no_candidates_finds_nothing_new():
    r = resolve(definition([{"kind": "table", "ref": SALES}]), Sp([]), User({}), [])
    assert "found_from_table" not in str(r.resolution["assets"])


DASH = "dash-sales"


def _resolve_with_dashboards(assets, dashboards, cap=10):
    """The app SP reads the dashboards; the caller's token (which refuses every dashboard) is passed and never asked."""
    user = User({})
    sp = Sp([], dashboards)
    r = sc.resolve(definition(assets, cap), sp, user, now=NOW,
                   candidates={"genie_agent": [], "dashboard": list(dashboards)})
    return r, sp, user


def test_wi_m3g_22_12_a_dashboard_that_reads_a_scope_table_is_found_as_a_route_and_definition_source():
    # scope 1.33: a found dashboard is a resolved row of kind dashboard, found from the table it
    # reads, a route and a definition source, never a boundary. Scope 1.54: read as the app SP, not the caller's token.
    r, sp, user = _resolve_with_dashboards([{"kind": "table", "ref": SALES}], {DASH: [SALES]})
    assert DASH in by_ref(r), "the dashboard that reads a scope table is found"
    row = by_ref(r)[DASH]
    assert row["kind"] == "dashboard" and row["status"] == "ok"
    assert row["read_as"] == "app_sp"
    assert {"via": "found_from_table", "ref": SALES} in row["included_because"]
    assert r.resolution["error"] is None and r.resolution["excluded"] == []
    assert sp.dash_reads == [DASH] and user.dash_reads == [], "the caller's token is never asked for a dashboard"


def test_wi_m3g_22_12_a_found_dashboard_never_counts_toward_asset_cap():
    r, _, _ = _resolve_with_dashboards([{"kind": "table", "ref": SALES}], {DASH: [SALES]}, cap=1)
    assert r.resolution["error"] is None
    assert set(by_ref(r)) == {SALES, DASH}


def test_wi_m3g_22_12_a_dashboard_that_reads_no_scope_table_is_not_found():
    r, _, _ = _resolve_with_dashboards([{"kind": "table", "ref": SALES}], {DASH: [OTHER]})
    assert DASH not in by_ref(r)


def test_wi_m3g_22_12_a_dashboard_the_app_sp_cannot_read_is_not_found_and_never_fails_the_resolve():
    sp, user = Sp([]), User({})
    r = sc.resolve(definition([{"kind": "table", "ref": SALES}]), sp, user, now=NOW,
                   candidates={"genie_agent": [], "dashboard": [DASH]})
    assert r.resolution["error"] is None and DASH not in by_ref(r)
    assert {"kind": "dashboard", "ref": DASH, "reason": "no_metadata_access"} in r.resolution["excluded"]


def test_wi_m3g_22_54_an_explicit_dashboard_is_read_as_the_app_sp_and_its_tables_reached():
    sp, user = Sp([], {DASH: [SALES]}), User({})
    r = sc.resolve(definition([{"kind": "dashboard", "ref": DASH}]), sp, user, now=NOW)
    assert {"via": "dashboard", "ref": DASH} in by_ref(r)[SALES]["included_because"]
    assert r.resolution["excluded"] == []
    assert sp.dash_reads == [DASH] and user.dash_reads == []


def test_wi_m3g_22_54_a_tagged_dashboard_is_read_as_the_app_sp_and_its_tables_reached():
    class SpTagged(Sp):
        def entity_tags(self, entity_type, entity_id):
            if entity_type == "dashboards" and entity_id == DASH:
                return [{"tag_key": "finance", "tag_value": None}]
            return []

    sp, user = SpTagged([], {DASH: [SALES]}), User({})
    d = definition([])
    d["domains"] = [{"tag_key": "finance"}]
    r = sc.resolve(d, sp, user, now=NOW, candidates={"genie_agent": [], "dashboard": [DASH]})
    assert {"via": "domain", "ref": "finance", "level": "entity"} in by_ref(r)[SALES]["included_because"]
    assert set(sp.dash_reads) == {DASH} and user.dash_reads == []  # read by the tagged path and the reverse reach alike


def test_wi_m3g_22_54_a_failed_dashboard_read_logs_its_error_class_never_its_message(caplog):
    import logging

    class SpFails(Sp):
        def dashboard(self, dashboard_id):
            raise PermissionError(f"secret detail for {dashboard_id}")

    caplog.set_level(logging.INFO)
    r = sc.resolve(definition([{"kind": "table", "ref": SALES}]), SpFails([]), User({}), now=NOW,
                   candidates={"genie_agent": [], "dashboard": [DASH]})
    assert {"kind": "dashboard", "ref": DASH, "reason": "no_metadata_access"} in r.resolution["excluded"]
    text = " ".join(rec.getMessage() for rec in caplog.records)
    assert "PermissionError" in text and "secret detail" not in text and DASH not in text
