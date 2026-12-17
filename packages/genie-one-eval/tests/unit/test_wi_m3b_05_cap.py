"""WI-M3b-05 (F-162's 05.3): the map graph's cap. AC-WI-M3b-05.3: given more than 2,000 candidate nodes, the graph sets
truncated and keeps path and expected nodes first, then by citation count, then by name.

Synthetic data only: every catalog, table and label below is made up.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from genie_one_eval.contracts.observation import Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map import graph as mg

RUN = "00000000-0000-4000-8000-0000000005c3"
T0 = datetime(2026, 11, 1, 9, 0, tzinfo=timezone.utc)
NOW = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)


def _table(i: int) -> str:
    return f"cat_syn.sch_bulk.tbl_{i:04d}"


def _big_run(n: int, *, citing: int = 0) -> tuple[list[Question], list[Observation]]:
    """One question whose observed path reaches n tables, the first ``citing`` of them by a citation event."""
    path = [PathEvent(seq=i + 1, kind="citation" if i < citing else "sql_table", ref=f"table:{_table(i)}",
                      label=f"tbl_{i:04d}", at=None) for i in range(n)]
    question = Question(id="q-big", question="Synthetic question?", expected_sources=[])
    observation = Observation(run_id=RUN, question_id="q-big", repeat=1, identity="app", status="completed",
                              asked_at=T0, completed_at=T0 + timedelta(seconds=30), polls=2,
                              final_answer="Synthetic.", citations=[], path=path, missing=None)
    return [question], [observation]


def _build(n: int, *, citing: int = 0) -> dict:
    questions, observations = _big_run(n, citing=citing)
    return mg.build_run_map(RUN, questions, observations, None, now=NOW)


def _asset_ids(run_map: dict) -> set[str]:
    return {node["id"] for node in run_map["graph"]["assets"]["nodes"]}


def test_wi_m3b_05_over_the_cap_the_assets_are_cut_to_the_cap_and_truncated():
    out = _build(mg.CAP_NODES + 1)
    graph = out["graph"]
    assert len(graph["assets"]["nodes"]) == mg.CAP_NODES
    assert graph["assets"]["truncated"] is True
    assert graph["domains"]["truncated"] is False
    assert graph["node_count"] == len(graph["domains"]["nodes"]) + len(graph["assets"]["nodes"])


def test_wi_m3b_05_at_the_cap_and_below_nothing_is_truncated():
    for n in (mg.CAP_NODES - 1, mg.CAP_NODES):
        graph = _build(n)["graph"]
        assert len(graph["assets"]["nodes"]) == n, n
        assert graph["assets"]["truncated"] is False, n
        assert graph["assets"]["total"] == n, n  # api 1.93: nothing cut, so the total is the kept count


def test_wi_m3b_05_the_total_is_the_candidate_count_before_the_cap():
    # AC-WI-M3b-05.3 (api 1.93 total): over the cap, the total is every candidate, not the kept count.
    graph = _build(mg.CAP_NODES + 37)["graph"]
    assert len(graph["assets"]["nodes"]) == mg.CAP_NODES
    assert graph["assets"]["total"] == mg.CAP_NODES + 37
    assert graph["domains"]["total"] == len(graph["domains"]["nodes"])


def test_wi_m3b_05_the_cut_is_by_citation_count_then_by_name_so_the_last_name_with_none_goes():
    # 2,001 tables: the first five are cited once each, so they rank first; the rest tie at no citations and are ordered
    # by name. The one cut is the greatest name among the uncited, tbl_2000.
    out = _build(mg.CAP_NODES + 1, citing=5)
    ids = _asset_ids(out)
    assert f"table:{_table(2000)}" not in ids
    assert f"table:{_table(1999)}" in ids
    assert all(f"table:{_table(i)}" in ids for i in range(5))


def test_wi_m3b_05_path_and_expected_nodes_survive_even_with_low_citation_counts():
    # CAP_NODES path or expected nodes with no citation, and two others with citations that are neither on the path nor
    # expected: the path and expected ones are kept first, so only the other two are cut.
    first = {f"table:{_table(i)}" for i in range(mg.CAP_NODES)}
    other = ["table:cat_syn.sch_bulk.zz_cited", "table:cat_syn.sch_bulk.zz_plain"]
    nodes = [{"id": i, "label": i.rsplit(".", 1)[1]} for i in sorted(first) + other]
    kept, _, truncated, total = mg.cap_assets(nodes, [], first=first, citations={other[0]: 50})
    assert truncated is True
    assert total == mg.CAP_NODES + 2  # api 1.93: the candidate count before the cap
    assert {n["id"] for n in kept} == first


def test_wi_m3b_05_a_cut_drops_every_edge_with_a_cut_endpoint():
    nodes = [{"id": f"n{i:04d}", "label": f"n{i:04d}"} for i in range(mg.CAP_NODES + 1)]
    cut = max(nodes, key=lambda n: n["label"])["id"]  # the last name, uncited: the one cut
    edges = [
        {"src": "n0000", "dst": "n0001", "kind": "co_query"},
        {"src": "n0000", "dst": cut, "kind": "co_query"},
        {"src": cut, "dst": "n0002", "kind": "co_query"},
    ]
    kept, kept_edges, truncated, _total = mg.cap_assets(nodes, edges, first=set(), citations={})
    assert truncated is True
    assert all(e["src"] != cut and e["dst"] != cut for e in kept_edges)
    assert kept_edges == [edges[0]]
    assert {n["id"] for n in kept} >= {"n0000", "n0001", "n0002"}


def test_wi_m3b_05_a_capped_map_never_names_a_cut_node_in_a_question():
    out = _build(mg.CAP_NODES + 5)
    ids = _asset_ids(out)
    for question in out["questions"]:
        for node_id in question["path_ids"] + question["missing_ids"]:
            assert node_id in ids, node_id
