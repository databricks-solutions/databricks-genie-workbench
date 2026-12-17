"""The scope resolver and readiness summary, on fakes (lane resolve AC-08 to AC-13).

Each failure-mode row of R-01 to R-06 in lanes/resolve/requirements.md has its test here or in
test_wi_m3g_02_readers.py; the fixture is synthetic.
"""

import copy
import json
import os
import random
from datetime import datetime, timezone
from pathlib import Path

import pytest

from genie_one_eval.generate import scope as sc
from genie_one_eval.generate.curated_sql import CuratedRead, CuratedSource
from genie_one_eval.generate.scope import AgentRead, AssetMeta, DashboardRead

from . import test_wi_m3g_02_shapes as shapes

FIX = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_02" / "scope_one_of_each.json").read_text())
NOW = datetime(2026, 11, 5, 9, 0, tzinfo=timezone.utc)


class FakeSp:
    """The app SP's reader: fixture rows; ``fail`` names methods that raise; every call recorded."""

    def __init__(self, fix=FIX, *, fail=(), listings=None, deny=()):
        self.tags = copy.deepcopy(fix["table_tags"])
        self.meta = copy.deepcopy(fix["metadata"])
        self.use = dict(fix["use_30d"])
        self.dash = json.dumps(fix.get("serialized_dashboard", {}))  # scope 1.54: the app SP reads the dashboard
        self.dashboards = None  # a dict of DashboardRead by ID replaces the fixture's dashboard, when set
        self.fail, self.deny, self.listings = set(fail), set(deny), listings or {}
        self.calls = []

    def _maybe(self, name):
        self.calls.append(name)
        if name in self.fail:
            raise OSError(f"{name}: failed")

    def table_tags(self):
        self._maybe("table_tags")
        return copy.deepcopy(self.tags)

    def container_tags(self):  # No catalog or schema is tagged in this fixture
        self._maybe("container_tags")
        return []

    def asset(self, ref):
        self._maybe("asset")
        if ref in self.deny or ref not in self.meta:
            raise PermissionError(ref)
        m = self.meta[ref]
        return AssetMeta(ref, m["kind"], m["comment"])

    def list_assets(self, catalog, schema):
        self._maybe("list_assets")
        key = catalog if schema is None else f"{catalog}.{schema}"
        if key not in self.listings:
            raise PermissionError(key)
        return list(self.listings[key])

    def use_30d(self, refs):
        self._maybe("use_30d")
        return {r: n for r, n in self.use.items() if r in refs}

    def dashboard(self, dashboard_id):  # scope 1.54: a dashboard is read as the app SP
        self._maybe("dashboard")
        if self.dashboards is not None:
            if dashboard_id not in self.dashboards:
                raise PermissionError(dashboard_id)
            return self.dashboards[dashboard_id]
        return sc.dashboard_read(self.dash, dashboard_id)


class FakeUser:
    """The caller's token: Genie Agents only. It refuses every dashboard (scope 1.54: the user API scopes carry no
    AI/BI dashboard scope), and ``calls`` records each attempt."""

    def __init__(self, fix=FIX, *, fail=()):
        self.space = json.dumps(fix["serialized_space"])
        self.fail = set(fail)
        self.calls = []

    def agent(self, agent_id, *, statements=True):
        self.calls.append(("agent", agent_id))
        if "agent" in self.fail:
            raise PermissionError(agent_id)
        return sc.agent_read(self.space, agent_id if statements else None)

    def dashboard(self, dashboard_id):
        self.calls.append(("dashboard", dashboard_id))
        raise PermissionError(dashboard_id)


def definition(**changes):
    d = copy.deepcopy(FIX["definition"])
    d.update(changes)
    return d


def run(d=None, sp=None, user=None):
    return sc.resolve(d or definition(), sp or FakeSp(), user or FakeUser(), now=NOW)


def by_ref(resolved):
    return {a["ref"]: a for a in resolved.resolution["assets"]}


def test_wi_m3g_02_union_lists_each_asset_once_with_reasons():
    r = run()
    assert shapes.problems(r.resolution, shapes.SCOPE["resolution"]) == []
    assets = by_ref(r)
    assert sorted(assets) == ["agent-finance-01", "main.demo.customers", "main.demo.mv_revenue", "main.demo.orders",
                              "main.demo.v_daily"]
    assert [a["ref"] for a in r.resolution["assets"]].count("main.demo.mv_revenue") == 1
    assert assets["main.demo.mv_revenue"]["included_because"] == [
        {"via": "domain", "ref": "finance", "level": "table"}, {"via": "explicit", "ref": "main.demo.mv_revenue"},
        {"via": "genie_agent", "ref": "agent-finance-01"}]  # scope 1.28: level, via domain only
    assert assets["main.demo.orders"]["included_because"] == [
        {"via": "dashboard", "ref": "dash-revenue-01"}, {"via": "domain", "ref": "finance", "level": "table"},
        {"via": "genie_agent", "ref": "agent-finance-01"}]
    assert assets["main.demo.v_daily"]["included_because"] == [{"via": "dashboard", "ref": "dash-revenue-01"}]
    assert assets["agent-finance-01"]["kind"] == "genie_agent" and assets["agent-finance-01"]["read_as"] == "user"
    assert {a["read_as"] for ref, a in assets.items() if ref != "agent-finance-01"} == {"app_sp"}
    assert assets["main.demo.mv_revenue"]["kind"] == "metric_view" and assets["main.demo.v_daily"]["kind"] == "view"
    assert assets["main.demo.orders"]["use_30d"] == 40 and assets["main.demo.customers"]["use_30d"] == 0
    assert r.resolution["excluded"] == [] and r.resolution["error"] is None
    assert "main.ops.tickets" not in assets  # another domain's tag


def test_wi_m3g_02_resolved_assets_carry_certification():
    assets = by_ref(run())
    assert assets["main.demo.mv_revenue"]["certification"] == {"status": "certified", "source": "certified_tag"}
    # deprecated on system.certification_status wins over certified=true
    assert assets["main.demo.orders"]["certification"] == {"status": "deprecated", "source": "system.certification_status"}
    assert assets["main.demo.customers"]["certification"] == {"status": "none", "source": None}


def test_wi_m3g_02_tags_unreadable_certification_unknown():
    r = run(sp=FakeSp(fail={"table_tags"}))
    assets = by_ref(r)
    assert {a["certification"]["status"] for ref, a in assets.items() if ref != "agent-finance-01"} == {"unknown"}
    assert {a["certification"]["source"] for a in assets.values()} == {None}
    assert r.resolution["excluded"] == [{"kind": "domain", "ref": "finance", "reason": "tags_unreadable"}]
    assert assets["main.demo.orders"]["status"] == "ok"  # still reached through the agent and dashboard


def test_wi_m3g_02_domain_tags_unreadable_excludes_domain():
    r = run(d=definition(assets=[]), sp=FakeSp(fail={"table_tags"}))
    assert r.resolution["assets"] == []
    assert r.resolution["excluded"] == [{"kind": "domain", "ref": "finance", "reason": "tags_unreadable"}]


def test_wi_m3g_02_domain_with_no_rows_is_no_visible_tagged_assets():
    """scope 1.20: a complete read can't show tags on assets hidden from the reader (A-04), so the domain is
    excluded as none visible, never as an empty success, and apart from a read that failed."""
    d = definition(domains=[{"domain_id": "dom-x", "tag_key": "nobody_tags_this", "name": None}], assets=[])
    r = run(d=d)
    assert r.resolution["excluded"] == [
        {"kind": "domain", "ref": "nobody_tags_this", "reason": "no_visible_tagged_assets"}]
    assert r.resolution["assets"] == []


def test_wi_m3g_02_an_empty_tag_read_leaves_every_domain_no_visible_tagged_assets():
    sp = FakeSp()
    sp.tags = []
    r = run(d=definition(assets=[]), sp=sp)
    assert r.resolution["excluded"] == [{"kind": "domain", "ref": "finance", "reason": "no_visible_tagged_assets"}]


@pytest.mark.parametrize("bad", [
    {"catalog_name": "main", "schema_name": None, "table_name": "orders", "tag_name": "finance", "tag_value": None},
    {"catalog_name": "main", "schema_name": "demo", "table_name": "orders", "tag_name": 7, "tag_value": None},
    {"catalog_name": "main", "schema_name": "demo", "table_name": "orders", "tag_name": "certified", "tag_value": 1},
    "not a row",
])
def test_wi_m3g_02_malformed_tag_row_fails_closed(bad):
    sp = FakeSp()
    sp.tags.append(bad)
    r = run(sp=sp)
    assert {"kind": "domain", "ref": "finance", "reason": "tags_unreadable"} in r.resolution["excluded"]
    assert by_ref(r)["main.demo.mv_revenue"]["certification"]["status"] == "unknown"


def test_wi_m3g_02_over_cap_stops_before_metadata():
    """G-SCP-01: a refusal with the count, never a truncation (nothing planned: test_wi_m3g_04's over-cap case;
    the route: test_wi_m3g_19's 422)."""
    r = run(d=definition(asset_cap=4))
    assert r.resolution["error"] == {"code": "scope_too_large", "count": 5, "cap": 4}
    assert r.resolution["assets"] == [] and r.resolution["excluded"] == []
    assert shapes.problems(r.resolution, shapes.SCOPE["resolution"]) == []
    sp = FakeSp()
    big = [AssetMeta(f"main.big.t{i:04d}", "table", None) for i in range(905)]
    sp.listings = {"main": big}
    r = run(d=definition(domains=[], assets=[{"kind": "catalog", "ref": "main"}]), sp=sp)
    assert r.resolution["error"] == {"code": "scope_too_large", "count": 905, "cap": 500}
    assert "asset" not in sp.calls and "use_30d" not in sp.calls
    assert run(d=definition(asset_cap=5)).resolution["error"] is None


def test_wi_m3g_02_an_unreadable_asset_is_listed_counted_and_never_planned():
    """G-SCP-02, the resolver to the planner: listed ``no_metadata_access``, counted by readiness,
    and in no cell of the default plan, though the planner is given its semantics as for every other asset."""
    from genie_one_eval.generate.plan import default_plan
    from genie_one_eval.generate.semantics import AssetSemantics, Field

    r = run(sp=FakeSp(deny={"main.demo.customers"}))
    assert by_ref(r)["main.demo.customers"]["status"] == "no_metadata_access"
    assert sc.readiness(r)["no_metadata_access"] == 1
    day = Field("day", "DATE")
    sem = [AssetSemantics(ref, (Field("amount", "DOUBLE"),), (Field("region", "STRING"), day), (day,))
           for ref in FIX["metadata"]]
    planned = {c["asset_ref"] for c in default_plan(FIX["definition"], r.resolution, sem, created_by="demo-user",
                                                    created_at="2026-11-05T09:30:00Z").plan["cells"]}
    assert planned == {a["ref"] for a in r.resolution["assets"] if a["status"] == "ok"}
    assert "main.demo.customers" not in planned


def test_wi_m3g_02_unreadable_asset_listed_no_metadata_access():
    """G-SCP-02: listed, never dropped."""
    r = run(sp=FakeSp(deny={"main.demo.customers"}))
    assert "main.demo.customers" in by_ref(r)  # listed, never dropped
    a = by_ref(r)["main.demo.customers"]
    assert a == {"ref": "main.demo.customers", "kind": "table",
                 "included_because": [{"via": "dashboard", "ref": "dash-revenue-01"},
                                      {"via": "genie_agent", "ref": "agent-finance-01"}],
                 "certification": {"status": "unknown", "source": None}, "has_comment": None, "use_30d": None,
                 "status": "no_metadata_access", "read_as": "app_sp"}
    assert shapes.problems(r.resolution, shapes.SCOPE["resolution"]) == []
    # metadata answered outside the shape is unreadable too
    for bad in (AssetMeta("main.demo.other", "table", None), AssetMeta("main.demo.customers", "volume", None),
                "not meta", AssetMeta("main.demo.customers", "table", 5)):
        sp = FakeSp()
        sp.asset = lambda ref, bad=bad: bad if ref == "main.demo.customers" else FakeSp.asset(sp, ref)
        assert by_ref(run(sp=sp))["main.demo.customers"]["status"] == "no_metadata_access"


def test_wi_m3g_02_unknown_table_type_fails_closed():
    sp = FakeSp()
    sp.meta["main.demo.mv_revenue"]["kind"] = "table"  # the definition says metric_view
    assert by_ref(run(sp=sp))["main.demo.mv_revenue"]["status"] == "no_metadata_access"


def test_wi_m3g_02_agent_read_fails_closed():
    r = run(user=FakeUser(fail={"agent"}))
    assert {"kind": "genie_agent", "ref": "agent-finance-01", "reason": "no_metadata_access"} in r.resolution["excluded"]
    assert "agent-finance-01" not in by_ref(r)
    bad_spaces = ["not json", json.dumps([1]), json.dumps({"data_sources": None}),
                  json.dumps({"data_sources": {"tables": [{"identifier": "orders"}]}}),
                  json.dumps({"data_sources": {"tables": [], "metric_views": []}}),
                  json.dumps({"data_sources": {"tables": "main.demo.orders"}})]
    for space in bad_spaces:
        u = FakeUser()
        u.space = space
        assert {"kind": "genie_agent", "ref": "agent-finance-01", "reason": "no_metadata_access"} in \
            run(user=u).resolution["excluded"], space


def test_wi_m3g_02_dashboard_read_fails_closed():
    r = run(sp=FakeSp(fail={"dashboard"}))
    assert {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in r.resolution["excluded"]
    assert "main.demo.v_daily" not in by_ref(r)
    bad = ["{", json.dumps({"datasets": []}), json.dumps({"datasets": [{"name": "d"}]}),
           json.dumps({"datasets": [{"queryLines": ["SELECT * FROM orders"]}]}),
           json.dumps({"datasets": [{"queryLines": ["SELECT * FROM main.demo.orders o JOIN customers c ON 1=1"]}]}),
           json.dumps({"datasets": [{"queryLines": ["SELECT 1"]}]}),
           json.dumps({"datasets": [{"queryLines": ["SELECT 'open"]}]})]
    for dash in bad:
        s = FakeSp()
        s.dash = dash
        assert {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in \
            run(sp=s).resolution["excluded"], dash


def test_wi_m3g_02_54_the_caller_token_refusing_every_dashboard_changes_nothing():
    """Scope 1.54: the app SP reads the dashboard, so the caller's refusal of every dashboard doesn't exclude it."""
    user = FakeUser()
    r = run(user=user)
    assert "main.demo.v_daily" in by_ref(r)
    assert {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} not in r.resolution["excluded"]
    assert [c for c in user.calls if c[0] == "dashboard"] == [], "the caller's token is never asked for a dashboard"


def test_wi_m3g_02_listing_error_midway_excludes_entry():
    sp = FakeSp()
    sp.listings = {"main.demo": [AssetMeta("main.demo.orders", "table", None)]}

    def broken(catalog, schema):
        raise OSError("page 2 failed")

    sp.list_assets = broken
    r = run(d=definition(domains=[], assets=[{"kind": "schema", "ref": "main.demo"}]), sp=sp)
    assert r.resolution["excluded"] == [{"kind": "schema", "ref": "main.demo", "reason": "no_metadata_access"}]
    assert r.resolution["assets"] == []


def test_wi_m3g_02_empty_schema_adds_nothing():
    sp = FakeSp(listings={"main.empty": []})
    r = run(d=definition(domains=[], assets=[{"kind": "schema", "ref": "main.empty"},
                                             {"kind": "table", "ref": "main.demo.orders"}]), sp=sp)
    assert sorted(by_ref(r)) == ["main.demo.orders"] and r.resolution["excluded"] == []


def test_wi_m3g_02_usage_unreadable_is_null():
    assets = by_ref(run(sp=FakeSp(fail={"use_30d"})))
    assert {a["use_30d"] for a in assets.values()} == {None}
    assert assets["main.demo.orders"]["status"] == "ok"


@pytest.mark.parametrize("answer", [{"main.demo.elsewhere": 3}, {"main.demo.orders": -1},
                                    {"main.demo.orders": True}, [("main.demo.orders", 1)]])
def test_wi_m3g_02_usage_rows_outside_shape_fail_closed(answer):
    sp = FakeSp()
    sp.use_30d = lambda refs: answer
    assert {a["use_30d"] for a in by_ref(run(sp=sp)).values()} == {None}


def _cell(target: int, strength: str, route_type: str = "metric_view") -> dict:
    return {"target_count": target, "forecast_strength": strength, "route_type": route_type,
            "asset_ref": "main.demo.mv_revenue"}


def test_wi_m3g_02_readiness_counts_and_share():
    r = run()
    cells = [_cell(6, "governed"), _cell(2, "trusted"), _cell(8, "corroborated")]
    got = sc.readiness(r, cells=cells)
    assert shapes.problems(got, shapes.SCOPE["readiness"]) == []
    assert got == {"schema_version": 1, "scope_id": "demo-finance", "scope_version": 2, "assets": 5,
                   "no_metadata_access": 0, "certified_metric_views": 1, "tables_with_comments": 1, "pages": None,
                   "agents": 1, "curated_sql": 4, "forecast_governed_or_trusted_share": {"value": 0.5, "label": "Proposed"},
                   "forecast_certified_or_defined_share": {"value": 0.5, "label": "Proposed"}}
    assert sc.readiness(r)["forecast_governed_or_trusted_share"]["value"] is None
    assert sc.readiness(r)["forecast_certified_or_defined_share"]["value"] is None
    # benchmark 1.20: a new plan's forecast is its level; certified is governed or trusted (section 1b), and
    # defined and inferred are neither
    levels = [_cell(6, "certified"), _cell(2, "defined"), _cell(8, "inferred")]
    assert sc.readiness(r, cells=levels)["forecast_governed_or_trusted_share"]["value"] == 6 / 16
    # scope 1.14: the headline's share counts Defined beside Certified, as the headline and the scope check do
    assert sc.readiness(r, cells=levels)["forecast_certified_or_defined_share"]["value"] == 8 / 16
    assert shapes.problems(sc.readiness(r, cells=levels), shapes.SCOPE["readiness"]) == []
    denied = sc.readiness(run(sp=FakeSp(deny={"main.demo.mv_revenue", "main.demo.orders"})))
    assert denied["no_metadata_access"] == 2 and denied["certified_metric_views"] == 0
    assert denied["tables_with_comments"] == 0 and denied["assets"] == 5


def test_wi_m3g_02_the_headlines_share_counts_the_scope_checks_strong_levels():
    """scope 1.14: the forecast beside the headline describes what the headline and the scope check count."""
    from genie_one_eval.generate import scope_check
    assert sc.HEADLINE_LEVELS == scope_check.STRONG_LEVELS
    r = run()
    for word, strong in (("certified", 1), ("defined", 1), ("inferred", 0), ("routing", 0), ("draft", 0),
                         ("governed", 1), ("trusted", 1), ("corroborated", 0)):
        got = sc.readiness(r, cells=[_cell(3, word)])
        assert got["forecast_certified_or_defined_share"]["value"] == strong, word


def test_wi_m3g_02_scope_1_16_the_asked_route_types_are_the_built_ones_and_the_hand_off():
    from genie_one_eval.generate import route
    assert sc.ASKED_ROUTE_TYPES == (*route.ROUTE_TYPES, route.AGENT_ROUTE_TYPE)


def _default_cells(r):
    from genie_one_eval.generate.plan import default_plan
    from genie_one_eval.generate.semantics import AssetSemantics, Field
    day = Field("day", "DATE")
    sem = [AssetSemantics(ref, (Field("amount", "DOUBLE"),), (Field("region", "STRING"), day), (day,))
           for ref in FIX["metadata"]]
    return default_plan(FIX["definition"], r.resolution, sem, created_by="demo-user",
                        created_at="2026-11-05T09:30:00Z").plan["cells"]


STRONG_WORDS = ("certified", "defined", "governed", "trusted")


def _asked_share(cells) -> float | None:
    """scope 1.16's rule, written out: target_count over the cells a run can ask."""
    asked = [c for c in cells if c["route_type"] in ("metric_view", "table_sql", "agent_handoff")
             and c["target_count"] >= 1]
    total = sum(c["target_count"] for c in asked)
    strong = sum(c["target_count"] for c in asked if c["forecast_strength"] in STRONG_WORDS)
    return strong / total if total else None


def test_wi_m3g_02_scope_1_16_the_share_counts_only_the_cells_a_run_can_ask_on_a_default_plan():
    """scope 1.16: a real default plan holds cells generate never builds
    (follow-up, persona, out-of-scope, ambiguous). The share is target_count over the cells a run
    can ask, the hand-off's in the base and never among the strong; the cells generate never builds count nowhere."""
    r = run()
    cells = _default_cells(r)
    # scope 1.48: a follow_up is planned only on an asset with a non-count measure and two varied dimensions,
    # which this fixture's assets don't have; the other scope-wide cells hold
    assert {"agent_handoff", "out_of_scope", "ambiguous"} <= {c["route_type"] for c in cells}
    assert "persona" not in {c["route_type"] for c in cells}  # scope 1.52: no persona cell
    assert all(c["target_count"] <= 1 for c in cells)  # 1.27: a default cell targets at most one question
    got = sc.readiness(r, cells=cells)
    assert got["forecast_certified_or_defined_share"] == {"value": _asked_share(cells), "label": "Proposed"}
    every = [{**c, "route_type": "metric_view"} for c in cells]  # what 1.14's code counted
    assert _asked_share(cells) != _asked_share(every)  # the plan tells the two bases apart
    assert shapes.problems(got, shapes.SCOPE["readiness"]) == []


def test_wi_m3g_02_scope_1_16_a_hand_off_cell_is_in_the_base_and_never_strong():
    r = run()
    cells = [_cell(3, "certified"), _cell(1, "routing", "agent_handoff"), _cell(4, "certified", "follow_up"),
             _cell(2, "certified", "persona"), _cell(5, "draft", "out_of_scope"), _cell(0, "inferred", "table_sql")]
    assert sc.readiness(r, cells=cells)["forecast_certified_or_defined_share"]["value"] == 3 / 4


def test_wi_m3g_02_scope_1_16_no_cell_a_run_can_ask_is_a_null_share_never_zero():
    r = run()
    for cells in (None, [], [_cell(3, "certified", "follow_up")], [_cell(0, "certified")]):
        assert sc.readiness(r, cells=cells)["forecast_certified_or_defined_share"] == \
            {"value": None, "label": "Proposed"}, cells


def test_wi_m3g_02_scope_1_16_a_stored_row_keeps_its_stored_share():
    """The human's item 33: stored readiness rows keep their stored values; reading one never recomputes it."""
    from genie_one_eval.contracts.scope import Readiness
    r = run()
    cells = _default_cells(r)
    stored = {**sc.readiness(r, cells=cells), "forecast_certified_or_defined_share": {"value": 0.2, "label": "Proposed"}}
    assert Readiness.model_validate(stored).forecast_certified_or_defined_share.value == 0.2
    before_1_14 = {k: v for k, v in stored.items() if k != "forecast_certified_or_defined_share"}
    assert Readiness.model_validate(before_1_14).forecast_certified_or_defined_share is None


def test_wi_m3g_02_pr_scp_1_16_the_share_is_the_asked_cells_target_share_for_any_plan():
    """Seeded: for any cells (every route type, targets 0 to 9, every stored word), the share is the rule's, inside
    [0, 1] or null, and moving a cell to a kind a run never asks never changes it."""
    from genie_one_eval.contracts import scope as scope_contract
    r = run()
    words = ["certified", "defined", "inferred", "routing", "draft", "governed", "trusted", "corroborated"]
    unasked = [t for t in scope_contract.ROUTE_TYPES if t not in sc.ASKED_ROUTE_TYPES]
    for n in range(RUNS // 10):
        rng = random.Random(f"{SEED}:share_1_16:{n}")
        cells = [_cell(rng.randint(0, 9), rng.choice(words), rng.choice(scope_contract.ROUTE_TYPES))
                 for _ in range(rng.randint(0, 12))]
        where = f"seed {SEED}, run {n}"
        value = sc.readiness(r, cells=cells)["forecast_certified_or_defined_share"]["value"]
        assert value == _asked_share(cells), where
        assert value is None or 0 <= value <= 1, where
        extra = cells + [_cell(rng.randint(1, 9), rng.choice(words), rng.choice(unasked))]
        assert sc.readiness(r, cells=extra)["forecast_certified_or_defined_share"]["value"] == value, where


SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261111"))
RUNS = int(os.environ.get("G1E_PROPERTY_RUNS", "3000"))
KINDS = {"main.demo.orders": "table", "main.demo.mv_revenue": "metric_view", "main.demo.customers": "table",
         "main.demo.v_daily": "view", "main.sales.deals": "table", "main.sales.mv_pipeline": "metric_view"}


class _GenUser:
    """The defining user's reader over generated agents; a missing one raises. It refuses every dashboard (scope 1.54)."""

    def __init__(self, agents):
        self.agents = agents

    def agent(self, agent_id, *, statements=True):
        if agent_id not in self.agents:
            raise PermissionError(agent_id)
        return self.agents[agent_id]

    def dashboard(self, dashboard_id):
        raise PermissionError(dashboard_id)


def _statements(owner, rng) -> CuratedRead:
    """Up to three accepted curated statements of ``owner`` (scope 1.23), as curated_sql.py would read them."""
    source = "agent_benchmark" if owner.startswith("agent") else "dashboard_dataset"
    return CuratedRead(tuple(CuratedSource(source, f"{owner}/q{i}", "SELECT 1", f"{source}:{owner}/q{i}")
                             for i in range(rng.randint(0, 3))), ())


def _scope(rng):
    """A generated scope: its definition and both readers. Explicit entries may state a kind their metadata
    or an agent contradicts; reads may be denied or fail; the cap is sometimes below the count."""
    refs = sorted(KINDS)
    tags = [{"catalog_name": "main", "schema_name": r.split(".")[1], "table_name": r.split(".")[2], "tag_name": t,
             "tag_value": "true" if t == "certified" else None}
            for r in refs for t in ("finance", "ops", "certified") if rng.random() < 0.3]
    fix = {"table_tags": tags, "use_30d": {r: rng.randint(0, 50) for r in refs if rng.random() < 0.5},
           "metadata": {r: {"kind": k, "comment": rng.choice((None, "  ", "Described."))} for r, k in KINDS.items()}}
    listings = {key: [AssetMeta(r, KINDS[r], fix["metadata"][r]["comment"]) for r in refs if r.startswith(f"{key}.")]
                for key in ("main", "main.demo", "main.sales") if rng.random() < 0.8}
    sp = FakeSp(fix, fail={f for f in ("table_tags", "use_30d") if rng.random() < 0.15},
                listings=listings, deny={r for r in refs if rng.random() < 0.2})
    sp.dashboards = {d: DashboardRead(tuple(rng.sample(refs, rng.randint(1, 3))), _statements(d, rng))
                     for d in ("dash-a", "dash-b") if rng.random() < 0.8}
    named = [rng.choice(refs)] if rng.random() < 0.3 else []  # a data ref named as an agent too (G-SCP-06)
    agents = {a: AgentRead(tuple((("metric_view" if KINDS[r] == "metric_view" else "table"), r)
                                 for r in rng.sample(refs, rng.randint(1, 3))), _statements(a, rng))
              for a in ("agent-a", "agent-b", *named) if a in named or rng.random() < 0.8}
    pool =[*({"kind": rng.choice((KINDS[r], KINDS[r], "table", "view")), "ref": r} for r in rng.sample(refs, 3)),
            {"kind": "genie_agent", "ref": "agent-a"}, {"kind": "genie_agent", "ref": "agent-b"},
            *({"kind": "genie_agent", "ref": r} for r in named), {"kind": "dashboard", "ref": "dash-a"}, {"kind": "dashboard", "ref": "dash-b"},
            {"kind": "schema", "ref": "main.demo"}, {"kind": "schema", "ref": "main.sales"}, {"kind": "catalog", "ref": "main"}]
    domains = [{"domain_id": f"dom-{t}", "tag_key": t, "name": None} for t in ("finance", "ops", "nobody") if rng.random() < 0.5]
    d = definition(assets=rng.sample(pool, rng.randint(0, len(pool))), domains=domains,
                   asset_cap=rng.choice((500, 500, 500, 3)))
    return d, sp, _GenUser(agents)


def _resolved(r):
    res = r.resolution
    return (res["assets"], sorted(json.dumps(x, sort_keys=True) for x in res["excluded"]), res["error"],
            sc.readiness(r), r.curated_sql)


def test_wi_m3g_02_permuting_a_scopes_assets_changes_no_resolution_or_readiness():
    """MR-SCP-01: the definition's assets and domains in any order resolve to the same assets,
    listed kinds included, the same exclusions (in the definition's order, so compared as a set), the same error
    and the same readiness counts. A data ref is sometimes named as an agent too (G-SCP-06). The verdict leg
    waits for the scope check, which isn't built. Seeded random (manual M18):
    ``G1E_PROPERTY_SEED`` and ``G1E_PROPERTY_RUNS`` set the seed and the count, a failure names both, and
    ``G1E_PROPERTY_RUNS=<run + 1>`` replays it as the last run."""
    seen = {"ok": 0, "no_metadata_access": 0, "excluded": 0, "scope_too_large": 0, "named_as_agent": 0}
    for n in range(RUNS):
        rng = random.Random(f"{SEED}:mr-scp-01:{n}")
        d, sp, user = _scope(rng)
        want = _resolved(sc.resolve(d, sp, user, now=NOW))
        seen["named_as_agent"] += any(a["kind"] == "genie_agent" and "." in a["ref"] for a in d["assets"])
        statuses = {a["status"] for a in want[0]}
        seen["ok"] += "ok" in statuses
        seen["no_metadata_access"] += "no_metadata_access" in statuses
        seen["excluded"] += bool(want[1])
        seen["scope_too_large"] += want[2] is not None
        for _ in range(3):
            shuffled = {**d, "assets": rng.sample(d["assets"], len(d["assets"])),
                        "domains": rng.sample(d["domains"], len(d["domains"]))}
            got = _resolved(sc.resolve(shuffled, sp, user, now=NOW))
            assert got == want, f"seed {SEED}, run {n} (G1E_PROPERTY_SEED={SEED})"
    assert min(seen.values()) > 0, seen


def test_wi_m3g_02_a_ref_named_as_an_agent_and_a_table_resolves_the_same_in_either_order():
    """G-SCP-06: FakeUser answers any ID as an agent, which a real reader never does for a
    dotted one. In either order the ref is listed untyped and unreadable, never as an agent."""
    ref = "main.demo.orders"
    agent, table = {"kind": "genie_agent", "ref": ref}, {"kind": "table", "ref": ref}
    first, second = (run(d=definition(assets=assets, domains=[])) for assets in ([agent, table], [table, agent]))
    assert by_ref(first)[ref] == by_ref(second)[ref]
    assert sc.readiness(first) == sc.readiness(second)
    assert by_ref(first)[ref]["kind"] == sc.UNTYPED_KIND
    assert by_ref(first)[ref]["status"] == "no_metadata_access" and by_ref(first)[ref]["read_as"] == "app_sp"
    assert sc.readiness(first)["agents"] == 0


def test_wi_m3g_02_invalid_definition_entry_refused_naming_it():
    with pytest.raises(ValueError, match="orders"):
        run(d=definition(assets=[{"kind": "table", "ref": "orders"}]))
