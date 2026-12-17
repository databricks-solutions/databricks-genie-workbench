"""api 1.78 in the run map (lane M3's report on frame 09-pathmap): what the Path map's Held out band,
certified and deprecated marks and missing-definition ghosts read.

- ``MapQuestion.held_out``: the question's stored item's ``holdout`` (a benchmark question carries it through
  ``run_keys.with_stored_item``); a curated question is not held out.
- node ``meta.certified`` / ``meta.deprecated``: "true" when the asset's certification says so, read from the tags
  grade already read for source_certified and deprecated_cited (the one scoped read, generate/ported certification);
  absent otherwise, and never guessed when the tags can't be read.
- a ``missing_definition`` node per missing definition (``observation.missing`` reason missing_definition), under the
  asset or domain it belongs to, its ID in that question's ``missing_ids``.

Synthetic data only: every catalog, table, agent and domain name is made up (test_wi_m3b_05_run_graph's)."""

from __future__ import annotations

import json

from .contract_yaml import load_yaml
from jsonschema import Draft202012Validator

from genie_one_eval.contracts.observation import MissingSource
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.graph import build_run_map, data_asset_names, node_of
from genie_one_eval.pipeline import run_phase

from .test_wi_m1_08_job_phases import RUN_1
from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3b_05_run_graph import (
    AGENT,
    LEDGER,
    LOOSE,
    NOW,
    OPENAPI,
    ORDERS,
    REFUNDS,
    RUN,
    VIEW,
    _nodes,
    _run,
    ev,
    obs,
    q,
)

SYSTEM_TAG = "system.certification_status"


class Tags:
    """A TagReader over dicts: full name (any case) -> its (tag_name, tag_value) rows; a name in ``refuse`` raises, as
    a refused or failed read does; a name it was never given raises LookupError, as TableTagReader does for an asset
    outside its one scoped read. ``asked`` records each lookup."""

    def __init__(self, rows: dict[str, list[tuple[str, object]]], refuse: tuple[str, ...] = ()):
        self.rows = {k.casefold(): v for k, v in rows.items()}
        self.refuse = {r.casefold() for r in refuse}
        self.asked: list[str] = []

    def tag_rows(self, full_name: str):
        self.asked.append(full_name)
        key = full_name.replace("`", "").strip().casefold()
        if key in self.refuse:
            raise OSError("synthetic tag read refused")
        if key not in self.rows:
            raise LookupError(f"{full_name}: not in this run's tag read")
        return list(self.rows[key])


def _validator(name: str) -> Draft202012Validator:
    doc = load_yaml(OPENAPI)
    return Draft202012Validator({"$ref": f"#/components/schemas/{name}", "components": doc["components"]})


def _valid(built: dict) -> None:
    assert sorted(e.message for e in _validator("RunMap").iter_errors(built)) == []


# --- MapQuestion.held_out ------------------------------------------------------------------------------------------


def test_wi_m3b_05_held_out_is_the_questions_stored_holdout_and_a_curated_question_is_never_held_out():
    held = Question(id="q-h", question="Synthetic held?", holdout=True,
                    expected_sources=[{"kind": "table_or_metric_view", "ref": ORDERS}])
    kept = Question(id="q-k", question="Synthetic kept?", holdout=False,
                    expected_sources=[{"kind": "table_or_metric_view", "ref": ORDERS}])
    curated = q("q-c", ("table_or_metric_view", ORDERS))  # no stored item: holdout None
    built = build_run_map(RUN, [held, kept, curated], [obs("q-h", 1, []), obs("q-k", 1, []), obs("q-c", 1, [])],
                          VIEW, now=NOW)
    by_q = {m["question_id"]: m for m in built["questions"]}
    assert by_q["q-h"]["held_out"] is True
    assert by_q["q-k"].get("held_out", False) is False and by_q["q-c"].get("held_out", False) is False
    _valid(built)


# --- meta.certified and meta.deprecated ----------------------------------------------------------------------------


def test_wi_m3b_05_a_certified_or_deprecated_asset_carries_its_mark_from_the_certification_tags():
    questions, observations = _run()
    tags = Tags({ORDERS.upper(): [(SYSTEM_TAG, "certified")],  # the reader compares names case-insensitively
                 REFUNDS: [(SYSTEM_TAG, "deprecated"), ("certified", "true")],  # deprecated wins (ported rule)
                 LEDGER: [("certified", "true")]})
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW, tags=tags)
    assets = _nodes(built["graph"], "assets")
    orders, refunds, ledger = (node_of(f"table:{t}")[0] for t in (ORDERS, REFUNDS, LEDGER))
    assert assets[orders]["meta"] == {"certified": "true"}
    assert assets[refunds]["meta"] == {"deprecated": "true"}
    assert assets[ledger]["meta"] == {"certified": "true"}
    # an agent or a Page has no Unity Catalog certification: never looked up, never marked
    assert "meta" not in assets[node_of(f"agent:{AGENT}")[0]]
    assert all(name.count(".") == 2 for name in tags.asked)
    _valid(built)


def test_wi_m3b_05_an_asset_neither_certified_nor_deprecated_carries_no_mark():
    questions, observations = _run()
    tags = Tags({ORDERS: [], REFUNDS: [("certified", "false")], LEDGER: [("owner", "synthetic")]})
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW, tags=tags)
    assert [n["id"] for n in built["graph"]["assets"]["nodes"] if n.get("meta")] == []


def test_wi_m3b_05_tags_that_cant_be_read_give_no_mark_never_a_guess():
    questions, observations = _run()
    cases = [
        None,  # no tag reader: the run read no tags
        Tags({}, refuse=(ORDERS, REFUNDS, LEDGER)),  # the read refused or failed
        Tags({}),  # outside the run's one scoped read (assets it didn't cite)
        Tags({ORDERS: [(SYSTEM_TAG, "gold")], REFUNDS: [(SYSTEM_TAG, "certified"), ("certified", "false")],
              LEDGER: [(SYSTEM_TAG, 1)]}),  # off their lists, or the two sources disagree: unknown
    ]
    for tags in cases:
        built = build_run_map(RUN, questions, observations, VIEW, now=NOW, tags=tags)
        marked = [n["id"] for level in ("domains", "assets") for n in built["graph"][level]["nodes"] if n.get("meta")]
        assert marked == [], tags


# --- missing_definition nodes --------------------------------------------------------------------------------------


def _missing_run():
    """q-1 misses a definition on orders (its asset) and expected refunds uncited; q-2 misses a definition its
    diagnosis named by question, under Synthetic Finance; q-3 one under no listed domain."""
    questions = [q("q-1", ("table_or_metric_view", ORDERS), ("table_or_metric_view", REFUNDS)),
                 q("q-2", ("table_or_metric_view", LEDGER)), q("q-3", ("table_or_metric_view", LOOSE))]
    m1 = [MissingSource(ref=f"table_or_metric_view:{REFUNDS}", label="tbl_refunds", reason="uncited"),
          MissingSource(ref=f"table:{ORDERS}", label="tbl_orders", reason="missing_definition",
                        domain_ref="domain:syn_sales")]
    m2 = [MissingSource(ref="question:q-2", label="q-2", reason="missing_definition", domain_ref="domain:syn_finance")]
    m3 = [MissingSource(ref="question:q-3", label="q-3", reason="missing_definition", domain_ref="domain:syn_unlisted")]
    observations = [obs("q-1", 1, [ev(1, "sql_table", f"table:{ORDERS}", ORDERS)], m1),
                    obs("q-1", 2, [ev(1, "sql_table", f"table:{ORDERS}", ORDERS)], m1),
                    obs("q-2", 1, [], m2), obs("q-3", 1, [], m3)]
    return questions, observations


def test_wi_m3b_05_a_missing_definition_is_a_node_under_its_asset_or_domain_in_its_questions_missing_ids():
    questions, observations = _missing_run()
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW)
    assets = _nodes(built["graph"], "assets")
    orders, refunds = (node_of(f"table:{t}")[0] for t in (ORDERS, REFUNDS))
    ghosts = {i: n for i, n in assets.items() if n["kind"] == "missing_definition"}
    assert len(ghosts) == 3
    by_q = {m["question_id"]: m for m in built["questions"]}
    # q-1: the uncited source is its asset; the missing definition is its own node, under that asset
    (g1,) = [i for i in by_q["q-1"]["missing_ids"] if i in ghosts]
    assert by_q["q-1"]["missing_ids"] == [refunds, g1]  # each once across repeats, in their order
    assert (ghosts[g1]["label"], ghosts[g1]["parent_id"], ghosts[g1]["domain_id"]) == (
        "tbl_orders", orders, "domain:syn_sales")
    assert ghosts[g1]["size"] == 1 and orders in assets  # its asset is on the map
    # q-2: a definition named by no asset sits under the domain it belongs to
    (g2,) = by_q["q-2"]["missing_ids"]
    assert (ghosts[g2]["label"], ghosts[g2]["parent_id"], ghosts[g2]["domain_id"]) == (
        "q-2", "domain:syn_finance", "domain:syn_finance")
    # q-3: a domain no Domains API entry lists is never guessed: the ungrouped tray
    (g3,) = by_q["q-3"]["missing_ids"]
    assert (ghosts[g3]["parent_id"], ghosts[g3]["domain_id"]) == (None, None)
    assert len({g1, g2, g3}) == 3
    domains = _nodes(built["graph"], "domains")
    assert domains["domain:syn_finance"]["size"] == 1  # q-2 touched Finance through its missing definition
    assert built["graph"]["node_count"] == len(built["graph"]["assets"]["nodes"]) + len(domains)
    _valid(built)


def test_wi_m3b_05_a_missing_definition_with_unreadable_domains_sits_in_the_tray():
    questions, observations = _missing_run()
    built = build_run_map(RUN, questions, observations, None, now=NOW)
    ghosts = [n for n in built["graph"]["assets"]["nodes"] if n["kind"] == "missing_definition"]
    assert len(ghosts) == 3 and {n["domain_id"] for n in ghosts} == {None}
    # the one under its asset keeps that asset as its parent; the others have none
    assert sorted(str(n["parent_id"]) for n in ghosts) == sorted([node_of(f"table:{ORDERS}")[0], "None", "None"])


# --- grade: the map reads the stored item and the one tag read -------------------------------------------------------


def test_wi_m3b_05_grade_maps_held_out_from_the_questions_stored_item(fake_mlflow, monkeypatch):
    """The map takes held_out from benchmark_items even if a legacy question row lacks that field."""
    from genie_one_eval import pipeline

    from . import test_wi_m3g_11_benchmark_prepare as bench

    real_item = bench._item
    read = pipeline._question_from_row

    def item(item_id, *a, **over):
        return real_item(item_id, *a, **{**over, "holdout": item_id == bench.Q13})

    def legacy_question(row):
        expected = json.loads(row["expectations_json"])
        expected.pop("holdout", None)
        return read({**row, "expectations_json": json.dumps(expected)})

    monkeypatch.setattr(pipeline, "_question_from_row", legacy_question)
    monkeypatch.setattr(bench, "_item", item)
    s, w, _ = bench._graded_benchmark_run(fake_mlflow, monkeypatch)
    (row,) = [r for r in w.engine.table("map_snapshots").rows if r["run_id"] == bench.RUN_1]
    body = json.loads(row["graph_json"])
    held = {m["question_id"]: m.get("held_out", False) for m in body["questions"]}
    assert held == {bench.Q13: True, bench.Q01: False, bench.Q02: False}


def test_wi_m3b_05_grade_marks_the_map_from_the_runs_one_certification_tag_read():
    from .test_wi_m3b_05_grade_map import T100, _asked

    w, config, s = _asked()
    made = []

    def tags(assets):
        reader = Tags({T100: [(SYSTEM_TAG, "certified")]})
        made.append((sorted(assets), reader))
        return reader

    s.tags = tags
    run_phase("grade", RUN_1, config, s)
    assert len(made) == 1  # one tag read per grade run: the map reads the checks' reader, never a second
    (row,) = [r for r in w.engine.table("map_snapshots").rows if r["run_id"] == RUN_1]
    nodes = {n["id"]: n for n in json.loads(row["graph_json"])["graph"]["assets"]["nodes"]}
    assert nodes[node_of(f"table:{T100}")[0]].get("meta") == {"certified": "true"}


def test_wi_r2_a_path_only_asset_is_read_and_marked_and_the_read_set_is_the_maps_own():
    questions, observations = _run()  # REFUNDS: a sql_table path event, neither cited nor expected
    names = data_asset_names(questions, observations)
    assert REFUNDS.casefold() in names
    tags = Tags({REFUNDS: [(SYSTEM_TAG, "deprecated")]})
    built = build_run_map(RUN, questions, observations, VIEW, now=NOW, tags=tags)
    assets = _nodes(built["graph"], "assets")
    assert assets[node_of(f"table:{REFUNDS}")[0]]["meta"] == {"deprecated": "true"}
    table_nodes = {i.split(":", 1)[1] for i in assets if i.startswith("table:")}
    assert table_nodes <= set(names)  # every data asset the map shows is in the read set
    _valid(built)