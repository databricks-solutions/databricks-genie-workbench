"""A run's map, built by grade from the run's observations (their stored path and missing sources, map/path.py)
and its questions' expected sources, with the domains the Domains API lists.

- Every expected or cited asset is included with its domain and sub-domain parents; size is the number of
  questions that touched the node; each path and missing node IDs in time order.
- An asset in no domain has no domain_id and sits in the ungrouped tray.
- When the Domains API is unread, no domain is guessed from tags: every asset is in the tray with reason
  domains_unreadable.
- The output validates against api 1.77 RunMap / OntologyGraph structures; the frontend reads the same
  fixture through the ported types (wi_m3b_05.test.ts).

Synthetic data only: every catalog, table, page, agent and domain name below is made up.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from jsonschema import Draft202012Validator

from genie_one_eval.contracts.observation import Citation, MissingSource, Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.graph import (
    DOMAINS_UNREADABLE,
    DomainView,
    build_run_map,
    node_of,
    scope_domains,
    snapshot_row,
)
from genie_one_eval.store.ddl import MAP_SNAPSHOTS, SCOPES

RUN = "00000000-0000-4000-8000-0000000005a1"
T0 = datetime(2026, 11, 1, 9, 0, tzinfo=timezone.utc)
NOW = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)
ORDERS = "cat_syn.sch_sales.tbl_orders"
REFUNDS = "cat_syn.sch_sales.tbl_refunds"
LEDGER = "cat_syn.sch_fin.mv_ledger"
LOOSE = "cat_syn.sch_misc.tbl_loose"
PAGE = "00000000-0000-4000-8000-00000000a001"
AGENT = "abcdefabcdefabcdefabcdefabcdef01"
REPO = Path(__file__).resolve().parents[4]
OPENAPI = REPO / "contracts" / "api" / "openapi.yaml"
FIXTURE = REPO / "frontend" / "src" / "components" / "estate-map" / "__tests__" / "fixtures" / "runMap.wi_m3b_05.json"

# The Domains API's entries: a top domain, its sub-domain, and a second top domain. The ``name`` field is the
# API's resource path, never a label; a domain's
# label is its tag key's last segment.
LISTING = (
    {"domain_id": "d-sales", "tag_key": "syn_sales", "name": "domains/d-sales", "parent_domain_id": None},
    {"domain_id": "d-returns", "tag_key": "syn_returns", "name": "domains/d-returns", "parent_domain_id": "d-sales"},
    {"domain_id": "d-fin", "tag_key": "syn_finance", "name": "domains/d-fin", "parent_domain_id": None},
)
MEMBERS = {node_of(f"table:{ORDERS}")[0]: "syn_sales", node_of(f"table:{REFUNDS}")[0]: "syn_returns",
           node_of(f"metric_view:{LEDGER}")[0]: "syn_finance", node_of(f"page:{PAGE}")[0]: "syn_sales"}
VIEW = DomainView(domains=LISTING, members=MEMBERS, kinds={node_of(f"table:{LEDGER}")[0]: "metric_view"})


def q(qid: str, *sources: tuple[str, str]) -> Question:
    return Question(id=qid, question=f"Synthetic question {qid}?",
                    expected_sources=[{"kind": k, "ref": r} for k, r in sources])


def ev(seq: int, kind: str, ref: str | None, label: str = "x", at: datetime | None = None) -> PathEvent:
    return PathEvent(seq=seq, kind=kind, ref=ref, label=label, at=at)


def obs(qid: str, repeat: int, path: list[PathEvent] | None, missing: list[MissingSource] | None = None,
        citations: list[Citation] = ()) -> Observation:
    return Observation(run_id=RUN, question_id=qid, repeat=repeat, identity="app", status="completed",
                       asked_at=T0, completed_at=T0 + timedelta(seconds=30), polls=2, final_answer="Synthetic.",
                       citations=list(citations), path=path, missing=missing)


def _run():
    """Two questions, two repeats each. q-1 reads refunds then orders (lineage order, refunds first in time) and cites
    the page; q-2 cites the agent and the ledger and misses orders (uncited)."""
    questions = [q("q-1", ("table_or_metric_view", ORDERS), ("page", PAGE)),
                 q("q-2", ("table_or_metric_view", ORDERS), ("table_or_metric_view", LEDGER))]
    p1 = [ev(1, "step", None, "Understanding"), ev(2, "handoff", f"agent:{AGENT}", "Genie Agent"),
          ev(3, "sql_table", f"table:{REFUNDS}", REFUNDS, T0 + timedelta(seconds=10)),
          ev(4, "sql_table", f"table:{ORDERS}", ORDERS, T0 + timedelta(seconds=12)),
          ev(5, "tool_call", "uc:get_table", "observed", T0 + timedelta(seconds=13)),
          ev(6, "citation", f"page:{PAGE}", "Synthetic revenue page", T0 + timedelta(seconds=30)),
          ev(7, "answer", None, "Synthetic.", T0 + timedelta(seconds=30))]
    p2 = [ev(1, "citation", f"agent:{AGENT}", "Synthetic agent", T0 + timedelta(seconds=30)),
          ev(2, "citation", f"table_or_metric_view:{LEDGER}", "mv_ledger", T0 + timedelta(seconds=30))]
    m2 = [MissingSource(ref=f"table_or_metric_view:{ORDERS}", label="tbl_orders", reason="uncited")]
    observations = [obs("q-1", 1, p1, []), obs("q-1", 2, p1, []), obs("q-2", 1, p2, m2), obs("q-2", 2, p2, m2)]
    return questions, observations


def _nodes(graph: dict, level: str) -> dict[str, dict]:
    return {n["id"]: n for n in graph[level]["nodes"]}


# Graph holds every expected or cited asset with domain and sub-domain parents


def test_wi_m3b_05_the_graph_holds_every_expected_or_cited_asset_with_its_domain_and_sub_domain_parents():
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW)
    assets, domains = _nodes(built["graph"], "assets"), _nodes(built["graph"], "domains")
    orders, refunds, ledger = (node_of(f"table:{t}")[0] for t in (ORDERS, REFUNDS, LEDGER))
    page, agent = node_of(f"page:{PAGE}")[0], node_of(f"agent:{AGENT}")[0]
    assert set(assets) == {orders, refunds, ledger, page, agent}  # a tool call, a step or the answer is no asset
    assert (assets[refunds]["domain_id"], assets[refunds]["parent_id"]) == ("domain:syn_returns", "domain:syn_returns")
    assert assets[orders]["domain_id"] == assets[page]["domain_id"] == "domain:syn_sales"
    assert (assets[ledger]["kind"], assets[ledger]["domain_id"]) == ("metric_view", "domain:syn_finance")
    assert (assets[agent]["kind"], assets[agent]["domain_id"]) == ("genie_agent", None)
    assert assets[page]["label"] == "Synthetic revenue page" and assets[page]["kind"] == "page"
    assert set(domains) == {"domain:syn_sales", "domain:syn_returns", "domain:syn_finance"}
    assert (domains["domain:syn_returns"]["kind"], domains["domain:syn_returns"]["parent_id"],
            domains["domain:syn_returns"]["parent_name"]) == ("sub_domain", "domain:syn_sales", "syn_sales")
    assert (domains["domain:syn_sales"]["kind"], domains["domain:syn_sales"]["parent_id"]) == ("domain", None)
    assert built["graph"]["node_count"] == 8 and built["graph"]["edge_count"] == 0
    assert (built["run_id"], built["scope"], built["status"], built["reason"]) == (RUN, "run", "ready", None)


def test_wi_m3b_05_a_sub_domains_parent_is_listed_even_when_only_the_sub_domain_was_touched():
    questions = [q("q-9", ("table_or_metric_view", REFUNDS))]
    built = build_run_map(RUN, questions, [obs("q-9", 1, [])], VIEW, now=NOW)
    assert set(_nodes(built["graph"], "domains")) == {"domain:syn_sales", "domain:syn_returns"}


def test_wi_m3b_05_size_is_the_number_of_questions_that_touched_the_node():
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW)
    assets, domains = _nodes(built["graph"], "assets"), _nodes(built["graph"], "domains")
    orders, refunds, ledger = (node_of(f"table:{t}")[0] for t in (ORDERS, REFUNDS, LEDGER))
    # orders: q-1 read it, q-2 expected it and missed it; two repeats each count once per question
    assert {k: assets[k]["size"] for k in (orders, refunds, ledger)} == {orders: 2, refunds: 1, ledger: 1}
    assert assets[node_of(f"agent:{AGENT}")[0]]["size"] == 2
    # a domain counts the questions that touched it or its sub-domains, each once
    assert {d: n["size"] for d, n in domains.items()} == {"domain:syn_sales": 2, "domain:syn_returns": 1,
                                                          "domain:syn_finance": 1}


def test_wi_m3b_05_x_and_y_are_zero_the_renderer_lays_the_map_out():
    questions, observations = _run()
    graph = build_run_map(RUN, questions, observations, VIEW, now=NOW)["graph"]
    assert {(n["x"], n["y"]) for level in ("domains", "assets") for n in graph[level]["nodes"]} == {(0, 0)}


def test_wi_m3b_05_each_questions_path_and_missing_ids_are_in_time_order():
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW)
    by_q = {m["question_id"]: m for m in built["questions"]}
    # q-1: the hand-off agent, refunds (read first), orders, then the page it cited: the stored path's order
    # Each expected source's node is included, reached or not, in the order the question lists them
    assert by_q["q-1"] == {"question_id": "q-1", "missing_ids": [], "path_ids": [
        node_of(f"agent:{AGENT}")[0], node_of(f"table:{REFUNDS}")[0], node_of(f"table:{ORDERS}")[0],
        node_of(f"page:{PAGE}")[0]],
        "expected_ids": [node_of(f"table:{ORDERS}")[0], node_of(f"page:{PAGE}")[0]]}
    assert by_q["q-2"] == {"question_id": "q-2", "path_ids": [node_of(f"agent:{AGENT}")[0],
                                                              node_of(f"table:{LEDGER}")[0]],
                           "missing_ids": [node_of(f"table:{ORDERS}")[0]],
                           "expected_ids": [node_of(f"table:{ORDERS}")[0], node_of(f"table:{LEDGER}")[0]]}
    assert [m["question_id"] for m in built["questions"]] == ["q-1", "q-2"]


def test_wi_m3b_05_a_later_repeat_follows_the_first_in_the_path_and_the_seq_not_the_list_order_decides():
    questions = [q("q-1", ("table_or_metric_view", ORDERS))]
    first = [ev(2, "sql_table", f"table:{ORDERS}", ORDERS), ev(1, "sql_table", f"table:{REFUNDS}", REFUNDS)]
    second = [ev(1, "citation", f"page:{PAGE}", "p")]
    built = build_run_map(RUN, questions, [obs("q-1", 2, second), obs("q-1", 1, first)], VIEW, now=NOW)
    assert built["questions"][0]["path_ids"] == [node_of(f"table:{REFUNDS}")[0], node_of(f"table:{ORDERS}")[0],
                                                 node_of(f"page:{PAGE}")[0]]


def test_wi_m3b_05_one_asset_named_two_ways_is_one_node():
    a, b, c = node_of(f"table:{ORDERS}"), node_of(f"table_or_metric_view:`{ORDERS.upper()}`"), node_of(f"column:{ORDERS}.amount")
    assert a[0] == b[0] == c[0]
    assert node_of("uc:get_table") is None and node_of(f"question:q-1") is None and node_of("web:https://x") is None


# Ungrouped assets and unreadable domains


def test_wi_m3b_05_an_asset_in_no_domain_has_no_domain_id_and_sits_in_the_ungrouped_tray():
    questions = [q("q-3", ("table_or_metric_view", LOOSE))]
    built = build_run_map(RUN, questions, [obs("q-3", 1, [])], VIEW, now=NOW)
    (loose,) = built["graph"]["assets"]["nodes"]
    assert (loose["domain_id"], loose["parent_id"], loose["parent_name"]) == (None, None, None)
    assert built["graph"]["domains"]["nodes"] == [] and built["reason"] is None


def test_wi_m3b_05_a_tag_key_the_domains_api_doesnt_list_is_never_a_domain():
    """An asset under a tag key the Domains API does not list stays ungrouped. It is never treated as a domain."""
    view = DomainView(domains=LISTING, members={node_of(f"table:{LOOSE}")[0]: "syn_tag_only"})
    built = build_run_map(RUN, [q("q-3", ("table_or_metric_view", LOOSE))], [obs("q-3", 1, [])], view, now=NOW)
    (loose,) = built["graph"]["assets"]["nodes"]
    assert loose["domain_id"] is None and built["graph"]["domains"]["nodes"] == []


def test_wi_m3b_05_unreadable_domains_put_every_asset_in_the_tray_with_domains_unreadable():
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, None, now=NOW)
    assert built["reason"] == DOMAINS_UNREADABLE == "domains_unreadable"
    assert built["graph"]["domains"]["nodes"] == []
    assert {n["domain_id"] for n in built["graph"]["assets"]["nodes"]} == {None}
    assert len(built["graph"]["assets"]["nodes"]) == 5  # every asset still on the map


@pytest.mark.parametrize("listing", [
    ({"domain_id": "d-x", "tag_key": "", "name": "X", "parent_domain_id": None},),
    ({"domain_id": "d-x", "name": "X", "parent_domain_id": None},),
    ("not an entry",),
    ({"domain_id": "d-x", "tag_key": "x", "name": "X", "parent_domain_id": 7},),
])
def test_wi_m3b_05_a_listing_off_its_shape_is_unreadable_never_partly_grouped(listing):
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, DomainView(domains=listing, members=MEMBERS), now=NOW)
    assert built["reason"] == DOMAINS_UNREADABLE and built["graph"]["domains"]["nodes"] == []


# The run's domains from its scope


class _Store:
    def __init__(self, run: dict | None, scope_rows: list[dict] | Exception):
        self.run, self.scope_rows = run, scope_rows

    def get_run(self, run_id):
        return self.run

    def select(self, table, **where):
        assert table is SCOPES
        if isinstance(self.scope_rows, Exception):
            raise self.scope_rows
        return self.scope_rows


def _scope_row(domains: list[dict], resolution: dict | None) -> dict:
    return {"scope_id": "syn-scope", "version": 3, "definition_json": json.dumps({"domains": domains}),
            "resolved_assets_json": json.dumps(resolution) if resolution is not None else None}


RESOLUTION = {"assets": [
    {"ref": ORDERS, "kind": "table", "included_because": [{"via": "domain", "ref": "syn_sales"}]},
    {"ref": LEDGER, "kind": "metric_view", "included_because": [{"via": "explicit", "ref": LEDGER},
                                                                {"via": "domain", "ref": "syn_finance"}]},
    {"ref": AGENT, "kind": "genie_agent", "included_because": [{"via": "genie_agent", "ref": AGENT}]},
]}
DEFINITION_DOMAINS = [{"domain_id": "d-sales", "tag_key": "syn_sales", "name": "Synthetic Sales"},
                      {"domain_id": "d-fin", "tag_key": "syn_finance", "name": "Synthetic Finance"}]


def test_wi_m3b_05_the_runs_domains_come_from_its_scopes_domains_api_entries_and_the_resolvers_placement():
    store = _Store({"scope_id": "syn-scope", "scope_version": 3}, [_scope_row(DEFINITION_DOMAINS, RESOLUTION)])
    view = scope_domains(store, RUN)
    assert [d["tag_key"] for d in view.domains] == ["syn_sales", "syn_finance"]
    assert dict(view.members) == {node_of(f"table:{ORDERS}")[0]: "syn_sales",
                                  node_of(f"table:{LEDGER}")[0]: "syn_finance"}
    assert view.kinds[node_of(f"table:{LEDGER}")[0]] == "metric_view"


def test_q26_a_scopes_sub_domain_nests_under_its_tag_paths_parent_and_is_named_by_its_last_segment():
    """A scope saved with the API's resource path as a domain's name is labelled from its tag key, and a
    sub-domain ("A/B") sits under the scope's domain whose tag key is "A"."""
    domains = [{"domain_id": "d-air", "tag_key": "Example Airline Commercial", "name": "domains/d-air"},
               {"domain_id": "d-loy", "tag_key": "Example Airline Commercial/Loyalty", "name": "domains/d-loy"}]
    resolution = {"assets": [{"ref": ORDERS, "kind": "table",
                              "included_because": [{"via": "domain", "ref": "Example Airline Commercial/Loyalty"}]}]}
    view = scope_domains(_Store({"scope_id": "syn-scope", "scope_version": 3}, [_scope_row(domains, resolution)]), RUN)
    assert [(d["name"], d["parent_domain_id"]) for d in view.domains] == [
        ("Example Airline Commercial", None), ("Loyalty", "d-air")]


@pytest.mark.parametrize("store", [
    _Store({"scope_id": "syn-scope", "scope_version": 3}, []),  # the scope version isn't there
    _Store({"scope_id": "syn-scope", "scope_version": 3}, OSError("read failed")),
    _Store({"scope_id": "syn-scope", "scope_version": 3}, [_scope_row(DEFINITION_DOMAINS, None)]),  # unresolved
    _Store({"scope_id": "syn-scope", "scope_version": 3}, [{"definition_json": "{not json"}]),
    _Store({"scope_id": "syn-scope", "scope_version": 3},
           [_scope_row([{**DEFINITION_DOMAINS[0], "tag_key": ""}], RESOLUTION)]),  # a domain with no tag key
], ids=["no_row", "read_failed", "unresolved", "malformed", "no_tag_key"])
def test_wi_m3b_05_a_scope_whose_domains_cant_be_read_is_unreadable(store):
    assert scope_domains(store, RUN) is None


def test_wi_m3b_05_a_picked_domain_with_a_null_domain_id_still_places_its_assets_by_tag_key():
    """scope 1.1: tag_key alone matches, and a null domain_id is not an unreadable domain. A
    domain in a definition is a Domains API pick, so its tag key places the assets the resolution gave it. The run
    map shows domains from the picked scope, never "isn't built yet" (the dev finding of 2026-12-08)."""
    store = _Store({"scope_id": "syn-scope", "scope_version": 3},
                   [_scope_row([{**DEFINITION_DOMAINS[0], "domain_id": None}], RESOLUTION)])
    view = scope_domains(store, RUN)
    assert view is not None
    assert view.members[node_of(f"table:{ORDERS}")[0]] == DEFINITION_DOMAINS[0]["tag_key"]
    assert {d["tag_key"] for d in view.domains} == {DEFINITION_DOMAINS[0]["tag_key"]}
    run_map = build_run_map(RUN, *_run(), view, now=NOW)
    assert run_map["reason"] is None
    assert any(n["domain_id"] for n in run_map["graph"]["assets"]["nodes"])


def test_wi_m3b_05_the_listing_is_written_by_prepare_as_the_job_identity(monkeypatch):
    """uc 1.33: nothing wrote the listing, so every Genie Agent read "Listing couldn't
    be read". prepare's listing is recorded as the job's identity, before its other work, and with no client nothing is."""
    from genie_one_eval import eval_identity_snapshot, pipeline
    from genie_one_eval.store.ddl import EVAL_IDENTITY_SNAPSHOTS

    monkeypatch.setattr(eval_identity_snapshot, "ensure_tables", lambda *a, **k: None)

    calls = []

    class _Client:
        class genie:  # noqa: N801 -- the SDK's shape
            @staticmethod
            def list_spaces(page_size=None, page_token=None):
                class _Page:
                    spaces = [type("S", (), {"space_id": "abc", "title": "Sales agent"})()]
                    next_page_token = None
                return _Page()

        class lakeview:  # noqa: N801
            @staticmethod
            def list(page_size=None):
                return []

    class _Recording(_Store):
        executor, catalog, schema = None, "c", "s"  # record() passes these to ensure_tables (patched below)

        def insert_new(self, table, rows):
            calls.append((table, rows))

        def ensure_tables(self):
            return []

    store = _Recording({"scope_id": None}, [])
    services = type("S", (), {})()
    services.store, services.identity_client, services.eval_principal = store, _Client(), "app-sp-id"
    services.now = lambda: NOW
    pipeline._record_identity_listing(RUN, services)
    snapshots = [rows for table, rows in calls if table == EVAL_IDENTITY_SNAPSHOTS]
    assert snapshots and snapshots[0][0]["recorded_by"] == "prepare" and snapshots[0][0]["complete"] is True
    assert snapshots[0][0]["principal"] == "app-sp-id" and snapshots[0][0]["run_ref"] == RUN
    services.identity_client = None
    calls.clear()
    pipeline._record_identity_listing(RUN, services)
    assert calls == []


def test_wi_m3b_05_a_run_with_no_scope_has_no_domains_and_nothing_unread():
    view = scope_domains(_Store({"scope_id": None}, AssertionError("never read")), RUN)
    assert view == DomainView(domains=(), members={})


# --- AC-WI-M3b-05.4 -----------------------------------------------------------------------------------------------


def _validator(name: str) -> Draft202012Validator:
    doc = load_yaml(OPENAPI)
    return Draft202012Validator({"$ref": f"#/components/schemas/{name}", "components": doc["components"]})


def test_wi_m3b_05_the_builders_output_validates_against_the_contracts_run_map_and_ontology_graph():
    questions, observations = _run()
    for view in (VIEW, None):
        built = build_run_map(RUN, questions, observations, view, now=NOW)
        assert sorted(e.message for e in _validator("RunMap").iter_errors(built)) == []
        props = load_yaml(OPENAPI)["components"]["schemas"]["OntologyGraphNode"]["properties"]
        for level in ("domains", "assets"):
            for node in built["graph"][level]["nodes"]:
                assert set(node) <= set(props), set(node) - set(props)


def test_wi_m3b_05_the_snapshot_row_is_the_run_maps_graph_questions_and_reason():
    questions, observations = _run()
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW)
    row = snapshot_row(built, NOW)
    assert set(row) == {c.name for c in MAP_SNAPSHOTS.columns}
    assert (row["run_id"], row["scope"], row["created_at"]) == (RUN, "run", NOW)
    assert json.loads(row["graph_json"]) == {"schema_version": 1, "graph": built["graph"],
                                             "questions": built["questions"], "reason": None}


def fixture_text() -> str:
    """The frontend fixture's text: the builder's output for ``_run`` with both a grouped and an ungrouped asset."""
    questions, observations = _run()
    return json.dumps(build_run_map(RUN, questions, observations, VIEW, now=NOW), indent=2, sort_keys=True) + "\n"


def test_wi_m3b_05_the_frontend_fixture_is_the_builders_output():
    """The fixture the frontend's wi_m3b_05.test.ts reads through the ported types is exactly what the builder writes,
    so the TypeScript check validates the package's own output. On a builder change, print
    ``fixture_text()`` and replace the file with it."""
    if not FIXTURE.exists():
        pytest.skip("the frontend isn't in this copy")
    assert FIXTURE.read_text() == fixture_text()
