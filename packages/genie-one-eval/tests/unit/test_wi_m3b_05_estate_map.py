"""WI-M3b-05 (slice 6's 6.2): the estate map, the run map's graph over the whole of the run's scope.

- Every asset the scope version resolved is on the map, under its domain, beside every asset the run's questions
  touched; an asset no question touched has size 0 (a coverage gap), and so does a domain none of whose assets was.
- AC-WI-M3b-05.3: past 2,000 candidate assets the graph sets truncated and total, keeping the run's path and expected
  nodes first, then by citation count, then by name (the one cap rule).
- Grade writes the estate snapshot beside the run's for a run with a scope, none for a run without one, and a failing
  estate step never fails grade or loses the run map.

Synthetic data only: every catalog, table and domain name below is made up.
"""

from __future__ import annotations

import json

from genie_one_eval.map import graph as mg
from genie_one_eval.map.graph import build_estate_map, build_run_map, node_of
from genie_one_eval.pipeline import run_phase

from .test_wi_m3b_05_cap import NOW, RUN, _big_run, _table
from .test_wi_m3b_05_grade_map import RUN_1, _asked, _errors, _snapshots
from .test_wi_m3b_05_run_graph import LEDGER, ORDERS, REFUNDS, VIEW, _nodes, _run

UNTESTED = "cat_syn.sch_sales.tbl_untested"
FAR = "cat_syn.sch_far.tbl_far"  # resolved by the scope, in no domain
EMPTY_DOMAIN_ASSET = "cat_syn.sch_fin.tbl_quiet"


def _scope_assets() -> dict[str, str]:
    """The scope version's resolved assets (node ID -> kind): the run's tables, plus three no question touched."""
    ids = {node_of(f"table:{t}")[0]: "table" for t in (ORDERS, REFUNDS, UNTESTED, FAR, EMPTY_DOMAIN_ASSET)}
    ids[node_of(f"table:{LEDGER}")[0]] = "metric_view"
    return ids


def _view():
    members = dict(VIEW.members)
    members[node_of(f"table:{UNTESTED}")[0]] = "syn_sales"
    members[node_of(f"table:{EMPTY_DOMAIN_ASSET}")[0]] = "syn_finance"
    return mg.DomainView(domains=VIEW.domains, members=members, kinds=VIEW.kinds)


def test_wi_m3b_05_the_estate_holds_the_scopes_assets_only():
    # Walk 3: the estate is the scope's assets (the feature's "the scope's domains, sub-domains and assets").
    # An asset the run touched that the scope didn't resolve (an agent it handed to, a Page it cited) is on the run's
    # Path map, never the estate's.
    questions, observations = _run()
    run = build_run_map(RUN, questions, observations, _view(), now=NOW)
    estate = build_estate_map(RUN, questions, observations, _view(), _scope_assets(), now=NOW)
    run_ids, estate_ids = set(_nodes(run["graph"], "assets")), set(_nodes(estate["graph"], "assets"))
    assert estate_ids == set(_scope_assets())
    assert run_ids - estate_ids  # the run touched something outside the scope, and the estate leaves it out
    assert (estate["scope"], estate["status"]) == ("estate", "ready")
    for entry in estate["questions"]:  # a question's path names only the nodes the estate carries
        assert set(entry["path_ids"]) | set(entry["missing_ids"]) <= estate_ids | {
            n["id"] for n in estate["graph"]["assets"]["nodes"]}


def test_wi_m3b_05_the_estate_keeps_the_scopes_kind_for_an_asset_a_citation_first_met_as_a_table():
    # Walk 3: a citation or an expected source names a metric view as table_or_metric_view, which the map
    # first reads as a table; the scope resolved its kind, so the estate says metric view, with or without domains.
    questions, observations = _run()
    no_domains = mg.DomainView(domains=(), members={}, kinds={})
    ledger = node_of(f"table:{LEDGER}")[0]
    for view in (_view(), no_domains):
        estate = build_estate_map(RUN, questions, observations, view, _scope_assets(), now=NOW)
        assert _nodes(estate["graph"], "assets")[ledger]["kind"] == "metric_view"


def test_wi_m3b_05_an_asset_no_question_touched_is_a_coverage_gap_of_size_zero_under_its_domain():
    questions, observations = _run()
    estate = build_estate_map(RUN, questions, observations, _view(), _scope_assets(), now=NOW)
    assets = _nodes(estate["graph"], "assets")
    untested = assets[node_of(f"table:{UNTESTED}")[0]]
    assert (untested["size"], untested["domain_id"]) == (0, "domain:syn_sales")
    assert assets[node_of(f"table:{FAR}")[0]]["domain_id"] is None  # in no domain: the ungrouped tray
    assert assets[node_of(f"table:{ORDERS}")[0]]["size"] == 2  # a touched asset keeps its questions


def test_wi_m3b_05_a_domain_counts_its_untouched_assets_as_members_and_only_touched_questions_as_size():
    questions, observations = _run()
    run = _nodes(build_run_map(RUN, questions, observations, _view(), now=NOW)["graph"], "domains")
    estate = _nodes(build_estate_map(RUN, questions, observations, _view(), _scope_assets(), now=NOW)["graph"], "domains")
    assert estate["domain:syn_sales"]["size"] == run["domain:syn_sales"]["size"]
    # Walk 3: its members are the scope's assets in it, touched or not (orders, refunds and the untested one).
    assert estate["domain:syn_sales"]["member_count"] == 3


def test_wi_m3b_05_a_domain_whose_assets_no_question_touched_is_on_the_estate_with_size_zero():
    view = mg.DomainView(domains=VIEW.domains + ({"domain_id": "d-quiet", "tag_key": "syn_quiet", "name": "Synthetic Quiet",
                                                   "parent_domain_id": None},),
                         members={**_view().members, node_of(f"table:{FAR}")[0]: "syn_quiet"}, kinds=VIEW.kinds)
    questions, observations = _run()
    domains = _nodes(build_estate_map(RUN, questions, observations, view, _scope_assets(), now=NOW)["graph"], "domains")
    assert domains["domain:syn_quiet"]["size"] == 0


def test_wi_m3b_05_the_estate_past_the_cap_keeps_the_runs_path_first_then_citations_then_name():
    n = mg.CAP_NODES - 10
    questions, observations = _big_run(n, citing=3)  # the run's path: n tables, the first three cited
    # The scope resolved the run's n tables and 50 more (the estate holds only the scope's assets).
    extra = {node_of(f"table:{_table(i)}")[0]: "table" for i in range(n + 50)}
    estate = build_estate_map(RUN, questions, observations, None, extra, now=NOW)
    assets = estate["graph"]["assets"]
    kept = {node["id"] for node in assets["nodes"]}
    assert assets["truncated"] is True and assets["total"] == n + 50 and len(kept) == mg.CAP_NODES
    assert {node_of(f"table:{_table(i)}")[0] for i in range(n)} <= kept  # every path node first
    # then by name: of the scope's 50, the first 10 by name fill the cap
    assert {node_of(f"table:{_table(i)}")[0] for i in range(n, n + 10)} <= kept
    assert node_of(f"table:{_table(n + 10)}")[0] not in kept


# --- grade -------------------------------------------------------------------------------------------------------------


def test_wi_m3b_05_grade_writes_no_estate_snapshot_for_a_run_with_no_scope():
    w, config, s = _asked()
    run_phase("grade", RUN_1, config, s)
    assert [r["scope"] for r in _snapshots(w)] == ["run"]


def test_wi_m3b_05_grade_writes_the_estate_snapshot_beside_the_runs_for_a_run_with_a_scope(monkeypatch):
    w, config, s = _asked()
    monkeypatch.setattr(mg, "scope_assets", lambda store, run_id: {node_of(f"table:{UNTESTED}")[0]: "table"})
    run_phase("grade", RUN_1, config, s)
    rows = {r["scope"]: json.loads(r["graph_json"]) for r in _snapshots(w)}
    assert set(rows) == {"run", "estate"}
    estate_ids = {n["id"] for n in rows["estate"]["graph"]["assets"]["nodes"]}
    # Walk 3: the estate holds the scope's assets; the run's own touched assets stay on its run map.
    assert estate_ids == {node_of(f"table:{UNTESTED}")[0]}
    assert {n["id"] for n in rows["run"]["graph"]["assets"]["nodes"]} - estate_ids


def test_wi_m3b_05_a_failing_estate_step_never_fails_grade_and_keeps_the_run_map(monkeypatch):
    w, config, s = _asked()

    def boom(*a, **k):
        raise RuntimeError("synthetic estate failure")

    monkeypatch.setattr(mg, "scope_assets", boom)
    run_phase("grade", RUN_1, config, s)
    assert [r["scope"] for r in _snapshots(w)] == ["run"]
    assert "grade.map_estate: RuntimeError" in _errors(s)
    assert not any("synthetic estate failure" in e for e in _errors(s))
