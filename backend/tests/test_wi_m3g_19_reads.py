"""the generate run, the benchmarks, their items and the
asset picker, and the access checks on every filled scope route.

The generate run, summary and items are read from Delta as the app service principal, and
``?holdout=false`` leaves the held-out items out. The picker lists only what the caller can
see: Genie Agents and dashboards with the caller's token, never the app service principal's.
The flag off is 404 and a caller outside the group 403 on every route, before the body is read.
"""

from __future__ import annotations

import copy
import json
import logging
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CATALOG,
    MEMBER,
    OTHER,
    RUN_B,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    AGENT,
    CALLER,
    DASHBOARD,
    SCOPE,
    SECRET,
    rig,
    seed_identity_snapshot,
    snapshot_read_fails,
)
from backend.tests.test_wi_m3g_01_route_stubs import (
    FILLED,
    GROUP,
    M3G,
    M3G_OPS,
    PREFIX,
    call,
    example_body,
    url,
)

API = "api/openapi.yaml"
STARTED = "2026-11-04T09:00:00+00:00"
SUMMARY = contract("package/benchmark.yaml")["examples"]["GenerateSummary"]
ITEM = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]


def _seed_run(rig, *, generate_run_id=RUN_B, scope_id=SCOPE, benchmark_version=1,  # noqa: F811
              status="succeeded", summary=SUMMARY):
    if not _has(rig, "generate_runs"):
        rig.warehouse.create_contract_tables("generate_runs")
    rig.warehouse.insert(
        "generate_runs", generate_run_id=generate_run_id, scope_id=scope_id, scope_version=2,
        plan_version=1, benchmark_version=benchmark_version, status=status, phase="store",
        triggered_by=CALLER, job_run_id=987654321,
        summary_json=json.dumps(summary) if summary else None, started_at=STARTED,
        finished_at="2026-11-04T09:20:00+00:00", error=None)


def _has(rig, table) -> bool:  # noqa: F811
    return bool(rig.warehouse.db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchall())


def _item_row(item_id, *, holdout=False, state="qualified", retired=None, version=1):
    item = copy.deepcopy(ITEM)
    item["qualification"]["state"] = state
    if state == "excluded":
        item["qualification"]["reasons"] = ["round_trip:key_not_reproduced"]
    return {
        "scope_id": SCOPE, "benchmark_version": version, "item_id": item_id, "scope_version": 2,
        "question": item["question"], "restatement": item["restatement"],
        "item_kind": item["item_kind"], "expect": item["expect"],
        "golden_route_json": json.dumps(item["golden_route"]), "key_strength": item["key_strength"],
        "provenance": json.dumps(item["provenance"]), "pattern_id": item["pattern_id"],
        "qualification_json": json.dumps(item["qualification"]), "holdout": holdout,
        "review": item["review"], "retired_reason": retired, "created_at": STARTED,
        "turns_json": None}


def _seed_items(rig):  # noqa: F811
    rig.resolved()
    for row in (_item_row("g-0000000000000001"),
                _item_row("g-0000000000000002", holdout=True),
                _item_row("g-0000000000000003", state="excluded"),
                _item_row("g-0000000000000004", retired="stale"),
                _item_row("g-0000000000000005", version=2, state="excluded")):
        rig.warehouse.insert("benchmark_items", **row)


# ── the generate run ─────────────────────────────────────────────────────────────

def test_wi_m3g_19_the_generate_run_and_its_summary_are_read_from_delta_as_the_sp(rig):  # noqa: F811
    rig.resolved()
    rig.user.calls.clear()  # the setup's resolve reads the agent as the caller; the run is read after it
    _seed_run(rig)
    response = rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}")
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["status"], body["phase"], body["benchmark_version"], body["job_run_id"]) == (
        "succeeded", "store", 1, 987654321)
    assert body["summary"] == SUMMARY and body["triggered_by"] == CALLER
    validate_against(contract(API), "GenerateRun", body)
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}


def test_wi_m3g_19_a_summary_written_before_traces_unwritten_reads_it_as_0(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, summary={k: v for k, v in SUMMARY.items() if k != "traces_unwritten"})
    response = rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}")
    assert response.status_code == 200, response.text
    assert response.json()["summary"] == {**SUMMARY, "traces_unwritten": 0}  # api 1.33, benchmark 1.14


def test_wi_m3g_19_a_started_run_reads_back_queued_with_no_summary(rig):  # noqa: F811
    rig.saved_plan()
    started = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).json()
    body = rig.get(f"/scopes/{SCOPE}/generate/{started['generate_run_id']}").json()
    assert (body["status"], body["phase"], body["summary"], body["job_run_id"], body["error"]) == (
        "queued", None, None, started["job_run_id"], None)


def test_wi_m3g_19_an_unknown_run_or_another_scopes_run_is_404(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, scope_id="other-scope")
    assert rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}").status_code == 404
    assert rig.get(f"/scopes/{SCOPE}/generate/00000000-0000-4000-8000-000000000000").status_code == 404


def test_wi_m3g_19_a_stored_summary_that_isnt_the_contracts_is_502(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig, summary={**SUMMARY, "surprise": SECRET})
    response = rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}")
    assert response.json() == {"detail": "Reading the generate run failed: ValueError"}
    assert SECRET not in response.text


# ── the benchmarks ───────────────────────────────────────────────────────────────

def test_wi_m3g_19_benchmarks_list_versions_with_a_dataset_and_their_run(rig):  # noqa: F811
    from genie_one_eval.datasets.mlflow_uc import benchmark_ref

    _seed_items(rig)
    _seed_run(rig)
    response = rig.get(f"/scopes/{SCOPE}/benchmarks")
    assert response.status_code == 200, response.text
    (only,) = response.json()  # version 2 holds no runnable item: no dataset
    assert only == {
        "scope_id": SCOPE, "benchmark_version": 1, "scope_version": 2, "plan_version": 1,
        "generate_run_id": RUN_B, "dataset_ref": benchmark_ref(CATALOG, SCHEMA, SCOPE, 1),
        "item_count": 2, "created_at": "2026-11-04T09:00:00Z", "summary": SUMMARY}
    for entry in response.json():
        validate_against(contract(API), "BenchmarkVersionInfo", entry)


def test_wi_m3g_19_a_version_with_no_single_run_has_null_run_fields(rig):  # noqa: F811
    _seed_items(rig)
    (only,) = rig.get(f"/scopes/{SCOPE}/benchmarks").json()
    assert (only["plan_version"], only["generate_run_id"], only["summary"]) == (None, None, None)


def test_wi_m3g_19_benchmarks_of_an_unknown_scope_are_404(rig):  # noqa: F811
    assert rig.get("/scopes/nope/benchmarks").status_code == 404


# ── the items ────────────────────────────────────────────────────────────────────

def _ids(response):
    assert response.status_code == 200, response.text
    return [item["item_id"] for item in response.json()]


def test_wi_m3g_19_holdout_false_leaves_the_held_out_items_out(rig):  # noqa: F811
    _seed_items(rig)
    base = f"/scopes/{SCOPE}/benchmarks/1/items"
    every = ["g-0000000000000001", "g-0000000000000002", "g-0000000000000003",
             "g-0000000000000004"]
    assert _ids(rig.get(base)) == every
    assert _ids(rig.get(base, params={"holdout": "false"})) == [i for i in every if i != every[1]]
    assert _ids(rig.get(base, params={"holdout": "true"})) == [every[1]]
    filtered = [s for s in rig.warehouse.statements if "FROM benchmark_items" in s
                and "ORDER BY item_id" in s]
    assert filtered[-2].count("AND holdout = :holdout") == 1
    assert "holdout" not in filtered[0].split("WHERE", 1)[1]


def test_wi_m3g_19_items_are_the_engines_reading_of_the_rows(rig):  # noqa: F811
    from genie_one_eval.generate.store import item_from_row

    _seed_items(rig)
    rig.user.calls.clear()  # the seeding's resolve reads the agent as the caller; the items are read after it
    body = rig.get(f"/scopes/{SCOPE}/benchmarks/1/items").json()
    rows = {r["item_id"]: r for r in rig.warehouse.rows("benchmark_items")}
    for item in body:
        engine = item_from_row({**rows[item["item_id"]],
                                "holdout": bool(rows[item["item_id"]]["holdout"])})
        # T4b: the API also computes pending status. No governed or excluded member here waits.
        assert {k: v for k, v in item.items() if k != "created_at"} == {
            **engine.model_dump(mode="json"), "awaiting_approval": False}
        assert item["created_at"] == "2026-11-04T09:00:00Z"
        validate_against(contract(API), "BenchmarkItem", item)
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}


def test_wi_m3g_19_a_stored_item_whose_reasons_dont_fit_its_state_is_502(rig):  # noqa: F811
    rig.resolved()
    row = _item_row("g-0000000000000001", state="excluded")
    qualification = json.loads(row["qualification_json"])
    qualification["reasons"] = []
    rig.warehouse.insert("benchmark_items", **{**row, "qualification_json": json.dumps(qualification)})
    response = rig.get(f"/scopes/{SCOPE}/benchmarks/1/items")
    assert (response.status_code, response.json()) == (
        502, {"detail": "Listing the benchmark items failed: ValueError"})


def test_wi_m3g_19_items_of_an_unknown_version_or_scope_are_404(rig):  # noqa: F811
    _seed_items(rig)
    assert rig.get(f"/scopes/{SCOPE}/benchmarks/9/items").status_code == 404
    assert rig.get("/scopes/nope/benchmarks/1/items").status_code == 404


# ── the asset picker ─────────────────────────────────────────────────────────────

SYSTEM = {
    "table_tags": [{"tag_name": "finance"}],
    "tables": [{"table_catalog": "main", "table_schema": "demo", "table_name": "mv_revenue",
                "table_type": "METRIC_VIEW"},
               {"table_catalog": "main", "table_schema": "demo", "table_name": "orders",
                "table_type": "MANAGED"},
               {"table_catalog": "main", "table_schema": "demo", "table_name": "orders_v",
                "table_type": "VIEW"}],
    "catalogs": [{"catalog_name": "main"}],
    "schemata": [{"catalog_name": "main", "schema_name": "demo"}],
}


@pytest.fixture
def system(rig):  # noqa: F811
    seen: list[tuple[str, dict]] = []

    def rows(settings, sql, params):
        seen.append((sql, dict(params)))
        name = sql.split("FROM system.information_schema.", 1)[1].split()[0]
        if name in getattr(rows, "fail", ()):
            raise RuntimeError(SECRET)
        return [r for r in SYSTEM[name]
                if name != "tables" or r["table_type"] in params.values()]

    rig.monkeypatch.setattr(scopes, "_system_rows", rows)
    rows.seen = seen
    # A domain is listed from the Domains list (the SP's), with its tag key assigned to an asset.
    rig.ws.api_client = SimpleNamespace(do=lambda method, path, query=None, **kw: {"domains": [
        {"domain_id": "d-finance", "name": "Finance", "tag_key": "finance", "parent_domain_id": None}]})
    return rows


def test_wi_m3g_19_the_picker_lists_every_kind_in_order(rig, system):  # noqa: F811
    seed_identity_snapshot(rig)
    response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert [(o["kind"], o["ref"]) for o in response.json()] == [
        ("domain", "finance"), ("genie_agent", AGENT), ("metric_view", "main.demo.mv_revenue"),
        ("table", "main.demo.orders"), ("view", "main.demo.orders_v"),
        ("dashboard", DASHBOARD), ("catalog", "main"), ("schema", "main.demo")]
    for option in response.json():
        validate_against(contract(API), "ScopeAssetOption", option)


def test_w79_the_picker_never_offers_the_engines_own_schema_or_its_tables(rig, system):  # noqa: F811
    """The search listed the engine schema's benchmark tables as pickable
    assets. The engine schema (GSO_CATALOG.G1E_SCHEMA) holds the app's own tables, never a scope's: one rule
    (scopes.is_engine_ref) keeps it and everything in it out of the listing."""
    from backend.tests._g1e_fakes import CATALOG, SCHEMA

    seed_identity_snapshot(rig)
    SYSTEM["tables"].append({"table_catalog": CATALOG, "table_schema": SCHEMA, "table_name": "benchmark_x__b1",
                             "table_type": "MANAGED"})
    SYSTEM["schemata"].append({"catalog_name": CATALOG, "schema_name": SCHEMA})
    try:
        refs = [o["ref"] for o in rig.get("/scopes/assets").json()]
    finally:
        SYSTEM["tables"].pop()
        SYSTEM["schemata"].pop()
    assert f"{CATALOG}.{SCHEMA}" not in refs
    assert not [r for r in refs if r.startswith(f"{CATALOG}.{SCHEMA}.")]
    assert "main.demo.orders" in refs  # everything else still lists


def test_wi_m3g_19_agents_are_listed_with_the_callers_token_and_dashboards_from_the_snapshot(rig, system):  # noqa: F811
    seed_identity_snapshot(rig)
    rig.user.spaces.append({"space_id": "f" * 32, "title": "Seen by the caller"})
    response = rig.get("/scopes/assets", params={"kind": "genie_agent"})
    assert response.status_code == 200, response.text
    assert [o["ref"] for o in response.json()] == [AGENT, "f" * 32]
    dashboards = rig.get("/scopes/assets", params={"kind": "dashboard"}).json()
    assert [{k: v for k, v in d.items() if k != "recorded_at"} for d in dashboards] == [
        {"kind": "dashboard", "ref": DASHBOARD, "name": "Revenue dashboard",
         "route_only": False, "seen_in_runs": False}]  # uc 1.33: from the snapshot; api 1.69's two defaults
    assert dashboards[0]["recorded_at"]  # api 1.68: with its age
    assert rig.user.calls == ["GET /api/2.0/genie/spaces"]  # the caller's token lists agents only
    assert rig.sp_asked_for_agents() == []
    assert system.seen == []


def test_wi_m3g_19_data_kinds_never_use_the_callers_token(rig, system):  # noqa: F811
    for kind in ("domain", "metric_view", "table", "view", "catalog", "schema"):
        assert rig.get("/scopes/assets", params={"kind": kind}).status_code == 200
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}


def test_wi_m3g_19_the_picker_filters_and_limits(rig, system):  # noqa: F811
    response = rig.get("/scopes/assets", params={"q": " Finance ", "limit": 1})
    assert [o["ref"] for o in response.json()] == ["finance"]
    # the domain list's tag-name read takes no needle; every filtered read carries it
    assert all(params.get("q") == "finance" for _, params in system.seen if params)
    tables = next(sql for sql, _ in system.seen if "information_schema.tables" in sql)
    assert "instr(lower(concat(table_catalog, '.', table_schema, '.', table_name)), :q) > 0" in tables
    assert "LIMIT 1" in tables


def test_wi_m3g_19_under_a_catalog_lists_its_schemas_only(rig, system):  # noqa: F811
    # api 1.36: under a catalog, the tree shows that catalog's schemas, nothing else.
    response = rig.get("/scopes/assets", params={"under": "main"})
    assert response.status_code == 200, response.text
    assert [(o["kind"], o["ref"]) for o in response.json()] == [("schema", "main.demo")]
    schemata = next((sql, p) for sql, p in system.seen if "information_schema.schemata" in sql)
    assert "AND catalog_name = :ucat" in schemata[0] and schemata[1]["ucat"] == "main"
    # No top-level kinds under a node: no catalog or domain read, and no user token.
    assert not any("information_schema.catalogs" in sql or "table_tags" in sql for sql, _ in system.seen)
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}


def test_wi_m3g_19_under_a_schema_lists_its_data_assets_only(rig, system):  # noqa: F811
    response = rig.get("/scopes/assets", params={"under": "main.demo"})
    assert response.status_code == 200, response.text
    assert {o["kind"] for o in response.json()} == {"metric_view", "table", "view"}
    tables = next((sql, p) for sql, p in system.seen if "information_schema.tables" in sql)
    assert "AND table_catalog = :ucat AND table_schema = :usch" in tables[0]
    assert tables[1]["ucat"] == "main" and tables[1]["usch"] == "demo"
    assert not any("information_schema.schemata" in sql or "information_schema.catalogs" in sql for sql, _ in system.seen)
    # D1/W3 (restated 2026-12-02): the setup's resolve lists the candidates once; nothing else is read as the caller
    assert set(rig.user.calls) <= {"GET /api/2.0/genie/spaces"}


def test_wi_m3g_19_under_a_schema_still_narrows_by_kind(rig, system):  # noqa: F811
    response = rig.get("/scopes/assets", params={"under": "main.demo", "kind": "metric_view"})
    assert [o["ref"] for o in response.json()] == ["main.demo.mv_revenue"]


def test_wi_m3g_19_under_a_table_has_no_children_and_reads_nothing(rig, system):  # noqa: F811
    response = rig.get("/scopes/assets", params={"under": "main.demo.orders"})
    assert response.status_code == 200, response.text
    assert response.json() == []
    assert system.seen == [] and rig.user.calls == []


def test_wi_m3g_19_the_picker_with_no_user_token_lists_the_data_kinds_and_names_the_rest(rig, system, caplog):  # noqa: F811
# The human, 13:05: one kind's failure never fails the list.
    def missing():
        raise RuntimeError(SECRET)

    rig.monkeypatch.setattr(scopes, "require_obo_workspace_client", missing)
    with caplog.at_level(logging.DEBUG):
        response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert [o["kind"] for o in response.json()] == ["domain", "metric_view", "table", "view", "catalog", "schema"]
    assert response.headers["X-G1E-Unlisted-Kinds"] == "genie_agent,dashboard"
    assert SECRET not in response.text and SECRET not in caplog.text
    asked = rig.get("/scopes/assets", params={"kind": "genie_agent"})
    assert asked.json() == {"detail": "Listing the assets failed: RuntimeError"}
    assert "X-G1E-Unlisted-Kinds" not in asked.headers
    assert rig.get("/scopes/assets", params={"kind": "table"}).status_code == 200


def test_wi_m3g_19_each_kind_lists_or_fails_on_its_own(rig, system, caplog, monkeypatch):  # noqa: F811
    seed_identity_snapshot(rig)
    snapshot_read_fails(rig, monkeypatch)  # the dashboards' group fails; the agents' and the data kinds still list
    system.fail = {"schemata"}
    with caplog.at_level(logging.DEBUG):
        response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert [o["kind"] for o in response.json()] == [
        "domain", "genie_agent", "metric_view", "table", "view", "catalog"]
    assert response.headers["X-G1E-Unlisted-Kinds"] == "dashboard,schema"
    assert SECRET not in caplog.text and SECRET not in response.text
    assert rig.get("/scopes/assets", params={"kind": "dashboard"}).status_code == 502
    assert rig.get("/scopes/assets", params={"kind": "schema"}).status_code == 502


def test_wi_m3g_19_a_full_listing_names_no_kind(rig, system):  # noqa: F811
    seed_identity_snapshot(rig)
    assert "X-G1E-Unlisted-Kinds" not in rig.get("/scopes/assets").headers


def test_wi_m3g_19_unreadable_tags_give_no_domains_and_the_rest_still_lists(rig, system, caplog):  # noqa: F811
    seed_identity_snapshot(rig)
    system.fail = {"table_tags"}
    with caplog.at_level(logging.DEBUG):
        response = rig.get("/scopes/assets")
        alone = rig.get("/scopes/assets", params={"kind": "domain"})  # its own catch logs: checked below too
    assert response.status_code == 200
    assert "domain" not in {o["kind"] for o in response.json()}
    assert response.headers["X-G1E-Unlisted-Kinds"] == "domain"
    assert (alone.status_code, alone.json()) == (200, [])
    assert "table tags unreadable" in caplog.text and SECRET not in caplog.text


def test_wi_m3g_19_a_failed_user_listing_is_502_without_its_message(rig, system, caplog):  # noqa: F811
    rig.user.fail.add("spaces")
    with caplog.at_level(logging.DEBUG):
        response = rig.get("/scopes/assets", params={"kind": "genie_agent"})
    assert response.json() == {"detail": "Listing the assets failed: RuntimeError"}
    assert SECRET not in caplog.text and SECRET not in response.text


# ── access, on every filled route ────────────────────────────────────────────────

FILLED_ROUTES = [(m, p) for m, p, op in M3G if op["operationId"] in FILLED]
FILLED_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p in FILLED_ROUTES]


def _reach(rig):  # noqa: F811
    """Records any read or write a route could make, and raises."""
    hits: list[str] = []

    def trip(name):
        def touched(*args, **kwargs):
            hits.append(name)
            raise AssertionError(name)
        return touched

    for name in ("get_service_principal_client", "require_obo_workspace_client", "_system_rows"):
        rig.monkeypatch.setattr(scopes, name, trip(name))
    rig.monkeypatch.setattr(scopes.store, "execute", trip("execute"))
    return hits


def test_wi_m3g_19_every_filled_route_and_entry_point_is_contained():
    from backend.routers import genie_one_eval as eval_router

    paths = {p for _, p in FILLED_ROUTES}
    assert paths == eval_router.SCOPE_PATHS and paths <= eval_router.CONTAINED_PATHS
    for name in ("create_scope", "save_scope", "get_scope", "list_scopes", "resolve_scope",
                 "get_plan", "plan_from_brief", "save_plan", "get_estimate", "start_generate",
                 "get_generate_run", "list_benchmarks", "list_items", "list_assets", "get_access",
                 "list_imported_questions"):
        wrapped = getattr(getattr(scopes, name), "__wrapped__", None)
        assert wrapped is not None and wrapped.__name__ == name, name


@pytest.mark.parametrize("flag", [None, "false"])
@pytest.mark.parametrize(("method", "path"), FILLED_ROUTES, ids=FILLED_IDS)
def test_wi_m3g_19_flag_off_is_404_on_every_route(rig, method, path, flag):  # noqa: F811
    hits = _reach(rig)
    if flag is None:
        rig.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        rig.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)
    response = call(rig, method, path, M3G_OPS[(method, path)], ADMIN)
    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})
    assert hits == []


@pytest.mark.parametrize(("method", "path"), FILLED_ROUTES, ids=FILLED_IDS)
def test_wi_m3g_19_outside_the_group_is_403_on_every_route(rig, method, path):  # noqa: F811
    hits = _reach(rig)
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    response = call(rig, method, path, M3G_OPS[(method, path)], OTHER)
    assert response.status_code == 403
    assert hits == []
    malformed = rig.client.request(method.upper(), f"{PREFIX}{url(path)}", content=b"{not json",
                                   headers={**OTHER, "Content-Type": "application/json"})
    assert malformed.status_code == 403


@pytest.mark.parametrize(("method", "path"), FILLED_ROUTES, ids=FILLED_IDS)
def test_wi_m3g_19_a_group_member_passes_the_access_check(rig, method, path):  # noqa: F811
    hits = _reach(rig)
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    op = M3G_OPS[(method, path)]
    body = example_body(op)
    if body and "definition" in body:  # the examples' cost cap is an admin's to set
        body = {**body, "definition": {k: v for k, v in body["definition"].items()
                                       if k != "cost_cap"}}
    response = call(rig, method, path, op, MEMBER, json=body)
    assert response.status_code not in (403, 404), response.text
    assert hits, "the route reached nothing past the access check"


@pytest.mark.parametrize("item_kind", ["keyed", "out_of_scope", "ambiguous", "follow_up", "persona"])
@pytest.mark.parametrize("run_as", ["app_sp", "eval_sp", "persona:fin_analyst", None, 7])
def test_wi_m3g_19_item_personas_match_the_engine_rule(item_kind, run_as):
    from genie_one_eval.generate.store import personas

    assert scopes.item_personas(item_kind, run_as, "answer") == personas(item_kind, run_as, "answer")


# api 1.35: use_30d and child_count enrich the shown options.
def _options():
    from backend.models import ScopeAssetOption

    return [
        ScopeAssetOption(kind="metric_view", ref="main.demo.mv_revenue", name="mv_revenue"),
        ScopeAssetOption(kind="table", ref="Main.Demo.Orders", name="orders"),  # matched case-insensitively
        ScopeAssetOption(kind="view", ref="main.demo.orders_v", name="orders_v"),
        ScopeAssetOption(kind="catalog", ref="main", name="main"),
        ScopeAssetOption(kind="schema", ref="main.demo", name="demo"),
        ScopeAssetOption(kind="genie_agent", ref=AGENT, name="Finance agent"),
    ]


def test_wi_m3g_19_use_30d_and_child_count_fill_from_the_reads(rig, monkeypatch):  # noqa: F811
    def rows(settings, sql, params):
        if "system.access.table_lineage" in sql:
            return [{"ref": "main.demo.orders", "queries": 140}, {"ref": "main.demo.mv_revenue", "queries": "12"}]
        if "GROUP BY table_catalog" in sql:
            return [{"k": "main", "n": 9}]
        if "GROUP BY concat(table_catalog" in sql:
            return [{"k": "main.demo", "n": 4}]
        raise AssertionError(sql)

    monkeypatch.setattr(scopes, "_system_rows", rows)
    options = _options()
    scopes._enrich(None, options)
    by_ref = {o.ref: o for o in options}
    assert by_ref["main.demo.mv_revenue"].use_30d == 12  # "12" read as a count
    assert by_ref["Main.Demo.Orders"].use_30d == 140  # matched by lower(ref)
    assert by_ref["main.demo.orders_v"].use_30d is None  # no lineage row: left null, never 0
    assert by_ref["main"].child_count == 9
    assert by_ref["main.demo"].child_count == 4
    assert (by_ref[AGENT].use_30d, by_ref[AGENT].child_count) == (None, None)  # a leaf kind carries neither


def test_wi_m3g_19_enrichment_is_best_effort_so_a_failed_read_leaves_the_field_null(rig, monkeypatch, caplog):  # noqa: F811
    def rows(settings, sql, params):
        raise RuntimeError(SECRET)

    monkeypatch.setattr(scopes, "_system_rows", rows)
    options = _options()
    with caplog.at_level(logging.DEBUG):
        scopes._enrich(None, options)  # must not raise
    assert all(o.use_30d is None and o.child_count is None for o in options)
    assert SECRET not in caplog.text  # a failure is logged by error class only
