"""The scope check over a resolution and its default plan (AC-WI-M3G-25.1 to 25.4, 25.6), and
AC-WI-M3G-26.7's count: an asset listed ``no_metadata_access`` is ``assets_unread``. Fakes only."""

from __future__ import annotations

from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from genie_one_eval.generate import route, scope, store
from genie_one_eval.generate import scope_check as sc
from genie_one_eval.generate.semantics import AssetSemantics, Field

from . import test_wi_m3g_02_resolve as R

MV, ORDERS, AGENT = "main.demo.mv_revenue", "main.demo.orders", "01f0abcdef"
CONTRACTS = Path(__file__).resolve().parents[4] / "contracts" / "package"


def asset(ref, kind="metric_view", status="ok", cert="certified"):
    return {"ref": ref, "kind": kind, "status": status, "certification": {"status": cert, "source": None}}


def resolution(*assets):
    return {"assets": list(assets) or [asset(MV)]}


def cells(n, strength="governed", ref=MV, route_type="metric_view", target=1):
    return [{"asset_ref": ref, "route_type": route_type, "forecast_strength": strength, "target_count": target}
            for _ in range(n)]


def curation(check, code):
    """1.24: each action's (questions, raises_to) under ``code``, in order."""
    return [(a["questions"], a["raises_to"]) for r in check["reasons"] if r["code"] == code for a in r["actions"]]


def reasons(check):
    return {r["code"]: r["number"] for r in check["reasons"]}


def actions(check, code):
    return [(a["action"], a["owner_role"], a["asset_ref"]) for r in check["reasons"] if r["code"] == code
            for a in r["actions"]]


# --- 25.1: the verdict and the forecast ---------------------------------------------------------------------
def test_wi_m3g_25_a_scope_over_every_threshold_is_adequate_with_its_forecast():
    got = sc.scope_check(resolution(), cells(25))
    assert got["verdict"] == "adequate" and got["refusal"] is None and got["reasons"] == []
    assert got["forecast"] == {"questions": 25, "held_out": 5, "certified": 1.0, "defined": 0.0, "inferred": 0.0,
                               "strong": 1.0, "inferred_questions": 0, "not_built": 0}  # scope 1.32
    assert got["thresholds"] == {"questions": 25, "held_out": 5, "strong_share": 0.6, "label": "Proposed"}


def test_wi_m3g_25_the_forecast_counts_one_question_per_built_cell_with_a_target():
    plan = cells(25, target=5) + cells(3, target=0) + cells(2, route_type="persona", strength="draft")
    got = sc.scope_check(resolution(), plan)
    assert got["forecast"]["questions"] == 25  # targets beyond one, cells with none and unbuilt kinds aren't
    assert reasons(got) == {"kinds_not_built": 2}


def test_wi_m3g_25_a_handoff_cell_is_a_built_question_with_no_level_and_never_a_kind_not_built():
    """Generate builds a hand-off item per hand-off cell (1.6b): it's a question and in the base, the headline's,
    and in no level's share. Its agent is asked for nothing."""
    res = resolution(asset(MV), asset(AGENT, "genie_agent", cert="none"))
    got = sc.scope_check(res, cells(25) + cells(1, ref=AGENT, route_type="agent_handoff", strength="routing"))
    assert got["verdict"] == "adequate" and got["reasons"] == []
    f = got["forecast"]
    assert (f["questions"], f["held_out"]) == (26, 5)
    assert (f["certified"], f["defined"], f["inferred"], f["strong"]) == (25 / 26, 0.0, 0.0, 25 / 26)
    low = sc.scope_check(res, cells(10) + cells(5, "corroborated") + cells(10, ref=AGENT, route_type="agent_handoff",
                                                                          strength="routing"))
    assert reasons(low) == {"low_strong_share": 10 / 25}
    assert actions(low, "low_strong_share") == [("certify_metric_view", "curator", MV),
                                                ("add_curated_sql", "agent_author", MV)]  # 1.34 (CS-1 A)


def test_wi_m3g_25_each_level_is_its_share_of_the_forecast_questions():
    plan = cells(20) + cells(5, "trusted") + cells(15, "corroborated", ORDERS, "table_sql")
    f = sc.scope_check(resolution(asset(MV), asset(ORDERS, "table", cert="none")), plan)["forecast"]
    assert (f["questions"], f["held_out"]) == (40, 8)
    assert (f["certified"], f["defined"], f["inferred"], f["strong"]) == (25 / 40, 0.0, 15 / 40, 25 / 40)


def test_wi_m3g_25_the_strong_share_is_readiness_s_one_forecast_share_by_target():
    """scope 1.16 and 1.18 (the human's item 33): strong is readiness's forecast_certified_or_defined_share, the
    Benchmark headline's figure, weighted by target_count; the levels share its base, so they add up to it."""
    res = resolution(asset(MV), asset(ORDERS, "table", cert="none"), asset(AGENT, "genie_agent", cert="none"))
    plan = (cells(2, target=6) + cells(4, "defined", ORDERS, "table_sql", target=2)
            + cells(8, "inferred", ORDERS, "table_sql") + cells(2, ref=AGENT, route_type="agent_handoff",
                                                           strength="routing", target=3)
            + cells(3, route_type="persona", strength="draft", target=9) + cells(2, target=0))
    got = sc.scope_check(res, plan)
    f = got["forecast"]
    assert f["strong"] == scope.forecast_share(plan)["value"] == 20 / 34
    assert (f["certified"], f["defined"], f["inferred"]) == (12 / 34, 8 / 34, 8 / 34)
    assert f["certified"] + f["defined"] == pytest.approx(f["strong"])
    assert f["questions"] == 16  # one per built cell with a target, whatever its target
    assert reasons(got)["low_strong_share"] == 20 / 34  # one per cell would read 6 of 16, a number no screen shows


def test_wi_m3g_25_f141_a_plan_in_the_levels_forecasts_as_one_in_the_old_words_and_defined_counts_strong():
    """F-141 step c: each cell's strength read through benchmark.yaml §1b, so a saved plan keeps its forecast."""
    old = cells(20) + cells(5, "trusted") + cells(15, "corroborated", ORDERS, "table_sql")
    new = cells(25, "certified") + cells(15, "inferred", ORDERS, "table_sql")
    res = resolution(asset(MV), asset(ORDERS, "table", cert="none"))
    assert sc.scope_check(res, old) == sc.scope_check(res, new)
    f = sc.scope_check(res, cells(10, "certified") + cells(15, "defined", ORDERS, "table_sql"))["forecast"]
    assert (f["certified"], f["defined"], f["inferred"], f["strong"]) == (10 / 25, 15 / 25, 0.0, 1.0)
    # Defined is strong, so its asset asks for nothing; an inferred one still does.
    mixed = sc.scope_check(res, cells(5, "certified") + cells(20, "defined", ORDERS, "table_sql"))
    assert "low_strong_share" not in reasons(mixed) and "no_strong_keys" not in reasons(mixed)
    lines = "main.demo.order_lines"
    res3 = resolution(asset(MV), asset(ORDERS, "table", cert="none"), asset(lines, "table", cert="none"))
    weak = sc.scope_check(res3, cells(5, "certified") + cells(5, "defined", lines, "table_sql")
                          + cells(15, "inferred", ORDERS, "table_sql"))
    assert reasons(weak)["low_strong_share"] == 10 / 25
    named = {a[2] for a in actions(weak, "low_strong_share")}
    assert ORDERS in named and lines not in named


# --- 25.2: each thin reason with its number ------------------------------------------------------------------
@pytest.mark.parametrize("n, want", [(24, {"few_questions": 24, "small_holdout": 4}), (25, {}), (26, {}),
                                     (5, {"few_questions": 5, "small_holdout": 1}),
                                     (4, {"few_questions": 4, "small_holdout": 0})])
def test_wi_m3g_25_few_questions_and_a_small_holdout_at_their_thresholds(n, want):
    got = sc.scope_check(resolution(), cells(n))
    assert reasons(got) == want and got["verdict"] == ("thin" if want else "adequate")


@pytest.mark.parametrize("governed, want", [(16, {}), (15, {}), (14, {"low_strong_share": 14 / 25}), (1, {"low_strong_share": 0.04}),
                                            (0, {"no_strong_keys": 0})])
def test_wi_m3g_25_the_strong_share_at_its_threshold(governed, want):
    t = asset(ORDERS, "table", cert="none")
    plan = cells(governed) + cells(25 - governed, "corroborated", ORDERS, "table_sql")
    got = sc.scope_check(resolution(asset(MV), t), plan)
    assert reasons(got) == want and got["verdict"] == ("thin" if want else "adequate")


def test_wi_m3g_25_kinds_not_built_names_no_curation_action():
    """A kind the engine doesn't build yet is engine work, so no owner's action clears it."""
    # A follow-up or a cross cell is built (generate routes it); scope 1.48: so are out_of_scope and
    # ambiguous, and the one kind not built is persona's
    got = sc.scope_check(resolution(), cells(25) + cells(2, route_type="persona", strength="draft"))
    assert got["verdict"] == "thin" and reasons(got) == {"kinds_not_built": 2}
    assert actions(got, "kinds_not_built") == []


def test_wi_m3g_26_an_unread_asset_counts_under_assets_unread():
    unread = asset("main.sales.orders", "table", "no_metadata_access")
    got = sc.scope_check(resolution(asset(MV), unread), cells(25))
    assert got["verdict"] == "thin" and reasons(got) == {"assets_unread": 1}
    (reason,) = got["reasons"]
    assert reason["actions"] == [
        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "main.sales.orders",
         "grant": f"{sc.REPLACE_APP_SP_COMMENT}\nGRANT USE CATALOG ON CATALOG `main` TO `<app-sp-application-id>`;\nGRANT USE SCHEMA ON SCHEMA `main`.`sales` TO `<app-sp-application-id>`;\nGRANT SELECT ON TABLE `main`.`sales`.`orders` TO `<app-sp-application-id>`;", "questions": None, "raises_to": None, "strong_share_after": None}]


def test_wi_m3g_26_a_pick_the_resolver_couldnt_expand_counts_under_assets_unread_never_ready():
    """Review C P1-2: the resolver lists an agent, dashboard, catalog or schema it can't read, and a domain whose tag
    rows it can't read, in resolution.excluded, never in assets. Each is unread, so six certified views beside them
    aren't Ready. One the user left out isn't."""
    d = R.definition(
        domains=[{"domain_id": "dom-finance", "tag_key": "finance", "name": None},
                 {"domain_id": None, "tag_key": "untagged", "name": None}],
        assets=[{"kind": "genie_agent", "ref": "agent-finance-01"}, {"kind": "dashboard", "ref": "dash-revenue-01"},
                {"kind": "metric_view", "ref": MV}, {"kind": "catalog", "ref": "locked"},
                {"kind": "schema", "ref": "main.locked"}],
        excludes=[{"kind": "table", "ref": "main.demo.orders"}])
    res = R.run(d, sp=R.FakeSp(fail={"dashboard"}), user=R.FakeUser(fail={"agent"})).resolution  # scope 1.54: the SP's dashboard
    assert {(e["kind"], e["reason"]) for e in res["excluded"]} == {
        ("domain", "no_visible_tagged_assets"), ("genie_agent", "no_metadata_access"), ("dashboard", "no_metadata_access"),
        ("catalog", "no_metadata_access"), ("schema", "no_metadata_access"), ("table", "excluded_by_user")}
    assert all(a["status"] == "ok" for a in res["assets"])
    got = sc.scope_check(res, cells(25))
    assert got["verdict"] == "thin" and reasons(got) == {"assets_unread": 5}
    (reason,) = got["reasons"]
    grant = (sc.REPLACE_APP_SP_COMMENT + "\nGRANT BROWSE ON CATALOG `{}` TO `<app-sp-application-id>`;").format  # No app ID
    assert reason["actions"] == [
        {"action": "request_access", "owner_role": "platform_admin", "asset_ref": "untagged", "grant": None,
         "questions": None, "raises_to": None, "strong_share_after": None},
        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "agent-finance-01", "grant": None,
         "questions": None, "raises_to": None, "strong_share_after": None},
        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "dash-revenue-01", "grant": None,
         "questions": None, "raises_to": None, "strong_share_after": None},
        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "locked", "grant": grant("locked"),
         "questions": None, "raises_to": None, "strong_share_after": None},
        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "main.locked", "grant": grant("main"),
         "questions": None, "raises_to": None, "strong_share_after": None}]


@pytest.mark.parametrize("reason", ["tags_unreadable", "no_visible_tagged_assets"])
def test_wi_m3g_25_a_domain_with_no_visible_tagged_asset_still_asks_for_access(reason):
    """scope 1.20: a complete tag read with no row may still hide tagged assets (A-04), so it counts as unread,
    as a failed read does, and its action asks the platform admin."""
    res = {**resolution(), "excluded": [{"kind": "domain", "ref": "churn", "reason": reason}]}
    got = sc.scope_check(res, cells(25))
    assert got["verdict"] == "thin" and reasons(got) == {"assets_unread": 1}
    assert actions(got, "assets_unread") == [("request_access", "platform_admin", "churn")]


def test_wi_m3g_25_reasons_come_in_the_closed_lists_order():
    unread = asset("main.sales.x", "table", "no_metadata_access")
    plan = cells(3, "corroborated", ORDERS, "table_sql") + cells(1, route_type="persona", strength="draft")
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none"), unread), plan)
    assert [r["code"] for r in got["reasons"]] == ["few_questions", "small_holdout", "no_strong_keys",
                                                   "kinds_not_built", "assets_unread"]
    assert set(reasons(got)) <= set(sc.REASONS)


# --- 25.3: what the planner refuses ---------------------------------------------------------------------------
@pytest.mark.parametrize("code", sc.NOT_PLANNABLE)
def test_wi_m3g_25_a_refused_scope_is_not_plannable_with_its_code(code):
    got = sc.scope_check(resolution(), None, refusal=code)
    assert (got["verdict"], got["refusal"], got["reasons"]) == ("not_plannable", code, [])
    assert set(got["forecast"].values()) == {None}


# --- 25.4: the curation actions -------------------------------------------------------------------------------
def test_wi_m3g_25_a_table_with_no_measure_definition_gets_add_measure_definition_naming_it():
    sem = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (Field("region", "STRING"),), (),
                                  kind="table")}
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none")), cells(25, "corroborated", ORDERS,
                                                                                 "table_sql"), semantics=sem)
    # 1.24, amended by 1.34 (CS-1 option A): every action that raises it, one row per code: the table's
    # definition and, with no curated statement reading it, an owner's curated SQL; each raises its 25 questions
    assert actions(got, "no_strong_keys") == [("add_measure_definition", "metric_view_author", ORDERS),
                                              ("add_curated_sql", "agent_author", ORDERS)]
    assert curation(got, "no_strong_keys") == [(25, "defined"), (25, "defined")]


def test_wi_m3g_25_a_defined_table_and_an_uncertified_view_get_what_raises_their_level():
    sem = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"), Field("net", "DECIMAL(18,2)")), (), (),
                                  kind="table")}
    plan = cells(10, "corroborated", ORDERS, "table_sql") + cells(15, "corroborated")
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none"), asset(MV, cert="none")), plan,
                         semantics=sem)
    assert actions(got, "no_strong_keys") == [("create_metric_view", "metric_view_author", ORDERS),
                                              ("add_curated_sql", "agent_author", ORDERS),
                                              ("certify_metric_view", "curator", MV),
                                              ("add_curated_sql", "agent_author", MV)]
    # 1.24: each action's questions are the default plan's target_count on its asset at a level it raises
    assert curation(got, "no_strong_keys") == [(10, "defined"), (10, "defined"), (15, "certified"), (15, "defined")]


def test_wi_m3g_25_too_few_questions_asks_to_widen_the_scope_and_every_action_is_closed():
    unread = asset("main.sales.x", "table", "no_metadata_access")
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none"), unread),
                         cells(3, "corroborated", ORDERS, "table_sql"))
    assert actions(got, "few_questions") == [("widen_scope", "question_set_author", None)]
    for r in got["reasons"]:
        for a in r["actions"]:
            assert set(a) == {"action", "owner_role", "asset_ref", "grant", "questions", "raises_to", "strong_share_after"}  # no asset text
            assert a["action"] in sc.ACTIONS and a["owner_role"] in sc.OWNER_ROLES
            assert (a["grant"] is not None) == (a["action"] == "request_access" and a["asset_ref"].count(".") == 2)
            if a["action"] in ("widen_scope", "request_access"):  # 1.24: neither raises a level
                assert (a["questions"], a["raises_to"]) == (None, None)


def test_wi_m3g_25_no_reason_asks_for_a_comment_and_every_other_action_is_produced():
    """AC-WI-M3G-25.4b as amended (the human's CS-2 option (a)): add_comment is in the closed list and
    never produced, since a comment describes and never defines. add_curated_sql is produced now
    that generate routes with curated SQL. Every other action is produced by some reason."""
    table, view = asset(ORDERS, "table", cert="none"), asset(MV, cert="none")
    undefined = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (), (), kind="table")}
    defined = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"), Field("net", "DECIMAL(18,2)")), (), (),
                                      kind="table")}
    checks = [
        sc.scope_check(resolution(table, view), cells(3, "corroborated", ORDERS, "table_sql")
                       + cells(3, "corroborated"), semantics=undefined),
        sc.scope_check(resolution(table, asset("main.sales.x", "table", "no_metadata_access")),
                       cells(25, "corroborated", ORDERS, "table_sql") + cells(2, route_type="persona", strength="draft")),
        # 1.24: a table that has its definition gets the metric view, its one way left (create_metric_view)
        sc.scope_check(resolution(table), cells(3, "corroborated", ORDERS, "table_sql"), semantics=defined),
    ]
    produced = {a["action"] for check in checks for r in check["reasons"] for a in r["actions"]}
    assert "add_comment" in sc.ACTIONS
    assert produced == set(sc.ACTIONS) - {"add_comment"}


# --- 25.4b (the human's CS-1 option A and CS-2 option (a)): curated SQL as a curation action ----
def curated(*sqls):
    """resolution.curated (scope 1.23) with one agent benchmark statement per SQL, as curated_sql.py accepts them."""
    return {"statements": [{"source": "agent_benchmark", "ref": f"01f0agent/q{i}", "sql": s} for i, s in enumerate(sqls)],
            "refused": [], "unread": []}


UNDEFINED = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (), (), kind="table")}


def test_wi_m3g_25_an_asset_a_curated_statement_already_reads_gets_no_add_curated_sql():
    res = {**resolution(asset(ORDERS, "table", cert="none")),
           "curated": curated(f"SELECT region, SUM(net) FROM {ORDERS} GROUP BY region")}
    got = sc.scope_check(res, cells(25, "corroborated", ORDERS, "table_sql"), semantics=UNDEFINED)
    assert actions(got, "no_strong_keys") == [("add_measure_definition", "metric_view_author", ORDERS)]


def test_wi_m3g_25_a_statement_over_another_asset_still_asks_for_curated_sql_on_this_one():
    res = {**resolution(asset(ORDERS, "table", cert="none")), "curated": curated("SELECT COUNT(*) FROM main.demo.other")}
    got = sc.scope_check(res, cells(25, "corroborated", ORDERS, "table_sql"), semantics=UNDEFINED)
    assert ("add_curated_sql", "agent_author", ORDERS) in actions(got, "no_strong_keys")


def test_wi_m3g_25_add_curated_sql_names_its_owner_role_and_the_asset_ref_and_no_asset_text():
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none")), cells(10, "corroborated", ORDERS, "table_sql"),
                         semantics=UNDEFINED)
    rows = [a for r in got["reasons"] for a in r["actions"] if a["action"] == "add_curated_sql"]
    assert len(rows) == 1
    row = rows[0]
    assert row == {"action": "add_curated_sql", "owner_role": "agent_author", "asset_ref": ORDERS, "grant": None,
                   "questions": 10, "raises_to": "defined", "strong_share_after": 1.0}
    assert row["owner_role"] in sc.OWNER_ROLES


def test_wi_m3g_25_add_curated_sql_appears_under_a_low_strong_share_too_and_a_strong_asset_gets_none():
    plan = cells(20) + cells(15, "corroborated", ORDERS, "table_sql")
    got = sc.scope_check(resolution(asset(MV), asset(ORDERS, "table", cert="none")), plan, semantics=UNDEFINED)
    assert [a for a in actions(got, "low_strong_share") if a[0] == "add_curated_sql"] == [
        ("add_curated_sql", "agent_author", ORDERS)]  # the certified view is strong: nothing for it


def test_wi_m3g_25_a_curated_statement_the_parser_cant_place_is_never_read_as_covering_the_asset():
    res = {**resolution(asset(ORDERS, "table", cert="none")), "curated": curated("SELECT FROM WHERE (((")}
    got = sc.scope_check(res, cells(25, "corroborated", ORDERS, "table_sql"), semantics=UNDEFINED)
    assert ("add_curated_sql", "agent_author", ORDERS) in actions(got, "no_strong_keys")


def test_wi_m3g_25_add_comment_is_never_produced_whatever_the_reason():
    for res, plan, sem in [
        (resolution(asset(ORDERS, "table", cert="none")), cells(25, "corroborated", ORDERS, "table_sql"), UNDEFINED),
        (resolution(asset(MV, cert="none")), cells(3, "corroborated"), {}),
    ]:
        got = sc.scope_check(res, plan, semantics=sem)
        assert all(a["action"] != "add_comment" for r in got["reasons"] for a in r["actions"])


# --- 25.6: a forecast that can't be computed -----------------------------------------------------------------
@pytest.mark.parametrize("refusal", [None, "brief_invalid"])
def test_wi_m3g_25_no_plan_is_thin_with_forecast_unknown_never_adequate(refusal):
    got = sc.scope_check(resolution(), None, refusal=refusal)
    assert got["verdict"] == "thin" and reasons(got) == {"forecast_unknown": None}
    assert set(got["forecast"].values()) == {None}


def test_wi_m3g_25_a_plan_with_no_built_question_has_unknown_shares_not_zero():
    got = sc.scope_check(resolution(), cells(2, route_type="persona", strength="draft"))  # a kind not built
    f = got["forecast"]
    assert (f["questions"], f["held_out"]) == (0, 0)
    assert (f["certified"], f["defined"], f["inferred"], f["strong"]) == (None, None, None, None)
    assert reasons(got) == {"few_questions": 0, "small_holdout": 0, "forecast_unknown": None, "kinds_not_built": 2}


# --- scope 1.58: the planner the check's default plan came from ------------------------------------
@pytest.mark.parametrize("plan_cells, refusal", [(cells(30), None), (None, None), (None, "scope_empty")])
def test_wi_m3g_25_every_check_names_the_planner_its_default_plan_came_from(plan_cells, refusal):
    from genie_one_eval.contracts import scope as contract
    from genie_one_eval.generate.plan import PLANNER_VERSION

    got = sc.scope_check(resolution(), plan_cells, refusal=refusal)
    assert got["planner_version"] == PLANNER_VERSION
    assert contract.ScopeCheck.model_validate(got).planner_version == PLANNER_VERSION


def test_wi_m3g_25_a_check_stored_before_1_58_still_reads_with_no_planner_version():
    from genie_one_eval.contracts import scope as contract

    old = {k: v for k, v in sc.scope_check(resolution(), cells(30)).items() if k != "planner_version"}
    read = contract.ScopeCheck.model_validate(old)
    assert read.planner_version is None and "planner_version" not in read.model_dump(mode="json")


# --- the constants it keeps beside the engine's -------------------------------------------------------------
def test_wi_m3g_25_the_built_kinds_holdout_share_and_owner_roles_are_the_engines():
    assert sc.BUILT_ROUTE_TYPES == route.ROUTE_TYPES
    assert sc.HANDOFF_ROUTE_TYPE == route.AGENT_ROUTE_TYPE
    assert sc.HOLDOUT_SHARE == store.HOLDOUT_SHARE
    assert set(sc.UNREAD_EXCLUSIONS) == {scope.NO_METADATA_ACCESS, scope.TAGS_UNREADABLE,
                                         scope.NO_VISIBLE_TAGGED_ASSETS}
    assert sc.OWNER_ROLES == tuple(load_yaml(CONTRACTS / "diagnosis.yaml")["owner_roles"])


# --- 1.24: an action's questions and the level it raises ----------------------------------------------
def test_wi_m3g_24_an_action_counts_only_the_questions_on_its_asset_below_the_level_it_raises():
    sem = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (Field("region", "STRING"),), (),
                                  kind="table")}
    plan = cells(4, "corroborated", ORDERS, "table_sql") + cells(3, "governed", MV) + cells(2, "corroborated", MV)
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none"), asset(MV, cert="unknown")), plan,
                         semantics=sem)
    assert actions(got, "low_strong_share") == [("add_measure_definition", "metric_view_author", ORDERS),
                                                ("add_curated_sql", "agent_author", ORDERS),
                                                ("certify_metric_view", "curator", MV),
                                                ("add_curated_sql", "agent_author", MV)]
    # the table's 4 inferred questions; the view's 2 inferred ones (its 3 governed ones already read Certified)
    assert curation(got, "low_strong_share") == [(4, "defined"), (4, "defined"), (2, "certified"), (2, "defined")]


def test_wi_m3g_24_a_zero_target_cell_is_never_counted_as_an_action_question():
    sem = {ORDERS: AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (Field("region", "STRING"),), (),
                                  kind="table")}
    plan = cells(3, "corroborated", ORDERS, "table_sql") + [
        {**c, "target_count": 0} for c in cells(5, "corroborated", ORDERS, "table_sql")]
    got = sc.scope_check(resolution(asset(ORDERS, "table", cert="none")), plan, semantics=sem)
    assert curation(got, "no_strong_keys") == [(3, "defined"), (3, "defined")]  # 1.34: and add_curated_sql
