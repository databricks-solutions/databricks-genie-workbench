"""WI-M3G-03 W-05: curated SQL from a Genie Agent's benchmarks and a dashboard's datasets
(lanes/semantics/requirements.md R-02). A statement counts only as one read-only SELECT
or WITH by sqlcheck; anything else is refused with its provenance."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.generate.curated_sql import (
    CODES,
    CURATED_SOURCES,
    CuratedRead,
    CuratedSource,
    CuratedSqlError,
    Refusal,
    agent_benchmark_sources,
    dashboard_dataset_sources,
    statement_refusal,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_03"
BENCHMARK = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
SPACE = json.loads((FIXTURES / "space.json").read_text())
DASHBOARD = json.loads((FIXTURES / "dashboard.json").read_text())
AGENT, DASH = "01ef0000aaaa", "01ef0000bbbb"


def test_wi_m3g_03_agent_benchmarks_and_dashboard_datasets_become_curated_sources():
    agent = agent_benchmark_sources(AGENT, SPACE)
    q1 = f"{AGENT}/0000000000000000000000000000a001"
    assert agent.sources == (
        CuratedSource("agent_benchmark", q1,
                      "SELECT region, SUM(amount) AS revenue\nFROM main.demo.orders\nGROUP BY region",
                      f"agent_benchmark:{q1}"),
        CuratedSource("agent_benchmark", f"{AGENT}/0000000000000000000000000000a002",
                      "WITH t AS (SELECT * FROM main.demo.orders) SELECT COUNT(*) FROM t",
                      f"agent_benchmark:{AGENT}/0000000000000000000000000000a002"),
    )
    dash = dashboard_dataset_sources(DASH, DASHBOARD)
    assert [(s.source, s.ref, s.provenance) for s in dash.sources] == [
        ("dashboard_dataset", f"{DASH}/d1a2b3c4", f"dashboard_dataset:{DASH}/d1a2b3c4"),
        ("dashboard_dataset", f"{DASH}/d5e6f7a8", f"dashboard_dataset:{DASH}/d5e6f7a8"),
    ]
    assert dash.sources[0].sql == "SELECT region, SUM(amount) AS revenue FROM main.demo.orders GROUP BY region"
    assert {s.source for s in (*agent.sources, *dash.sources)} <= set(CURATED_SOURCES)


def test_wi_m3g_03_each_refusal_keeps_its_provenance():
    agent = agent_benchmark_sources(AGENT, SPACE)
    ref = f"{AGENT}/0000000000000000000000000000a0"
    assert agent.refusals == (
        Refusal("agent_benchmark", ref + "03", "not_read_only"),
        Refusal("agent_benchmark", ref + "04", "not_read_only"),
        Refusal("agent_benchmark", ref + "05", "unparseable"),
        Refusal("agent_benchmark", ref + "06", "no_sql"),
        Refusal("agent_benchmark", ref + "07", "parameterized"),
        Refusal("agent_benchmark", None, "no_id"),
        Refusal("agent_benchmark", ref + "09", "duplicate_id"),
        Refusal("agent_benchmark", ref + "09", "duplicate_id"),
    )
    dash = dashboard_dataset_sources(DASH, DASHBOARD)
    assert dash.refusals == (
        Refusal("dashboard_dataset", f"{DASH}/d9b0c1d2", "not_read_only"),
        Refusal("dashboard_dataset", f"{DASH}/d3e4f5a6", "ambiguous_query"),
        Refusal("dashboard_dataset", f"{DASH}/d7b8c9d0", "not_read_only"),
    )
    assert all(r.code in CODES for r in (*agent.refusals, *dash.refusals))


@pytest.mark.parametrize("sql,code", [
    ("INSERT INTO t VALUES (1)", "not_read_only"),
    ("SELECT 1; DELETE FROM t", "not_read_only"),
    ("SELECT 1; SELECT 2", "not_read_only"),
    ("VALUES (1)", "not_read_only"),
    ("EXPLAIN SELECT 1", "not_read_only"),
    ("SHOW TABLES", "not_read_only"),
    ("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "not_read_only"),
    ("SELECT * FROM t WHERE a = 'open", "unparseable"),
    ("SELECT * FROM t /* open comment", "unparseable"),
    ("SELECT (a FROM t", "unparseable"),
    ("SELECT a) FROM t", "unparseable"),
    ("SELECT * FROM t WHERE a = :a", "parameterized"),
    ("", "no_sql"),
    ("  ;  ", "not_read_only"),
    (None, "no_sql"),
])
def test_wi_m3g_03_a_statement_that_is_not_one_read_only_select_or_with_is_refused(sql, code):
    assert statement_refusal(sql) == code


@pytest.mark.parametrize("sql", [
    "SELECT 1", "select a from t;", "(SELECT 1)", "WITH x AS (SELECT 1) SELECT * FROM x",
    "SELECT 'a; DROP TABLE t' AS s", "-- note: DELETE\nSELECT 1",
])
def test_wi_m3g_03_one_read_only_select_or_with_is_accepted(sql):  # the rule's control
    assert statement_refusal(sql) is None


@pytest.mark.parametrize("item,code", [
    ({"id": "q1", "answer": [{"format": "SQL", "content": ["SELECT 1"]}, {"format": "SQL", "content": ["SELECT 2"]}]},
     "several_answers"),
    ({"id": "q1", "answer": [{"format": "TEXT", "content": ["SELECT 1"]}]}, "no_sql"),
    ({"id": "q1", "answer": "SELECT 1"}, "no_sql"),
    ({"id": "q1"}, "no_sql"),
    ({"id": "q1", "answer": [{"format": "SQL", "content": [1, 2]}]}, "no_sql"),
    ({"id": "q/1", "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}, "no_id"),
    ({"id": "", "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}, "no_id"),
    ("SELECT 1", "no_id"),
])
def test_wi_m3g_03_a_partial_item_is_refused_with_its_provenance(item, code):
    good = {"id": "q0", "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}
    read = agent_benchmark_sources(AGENT, {"benchmarks": {"questions": [good, item]}})
    assert [s.ref for s in read.sources] == [f"{AGENT}/q0"]
    assert [r.code for r in read.refusals] == [code]
    ref = read.refusals[0].ref
    assert ref == (f"{AGENT}/q1" if code not in ("no_id",) else None)


@pytest.mark.parametrize("dataset,code", [
    ({"name": "d1", "queryLines": "SELECT 1"}, None),  # one string, not an array: read as written
    ({"name": "d1", "queryLines": [1]}, "no_sql"),
    ({"name": "d1"}, "no_sql"),
    ({"name": "d1", "query": "   "}, "no_sql"),
    ({"name": "d1", "query": "SELECT 1", "queryLines": ["SELECT 1"]}, None),
])
def test_wi_m3g_03_a_partial_dataset_is_refused(dataset, code):
    read = dashboard_dataset_sources(DASH, {"datasets": [dataset]})
    assert [r.code for r in read.refusals] == ([code] if code else [])
    assert len(read.sources) == (0 if code else 1)


def test_wi_m3g_03_a_stated_empty_list_gives_no_sources():
    assert agent_benchmark_sources(AGENT, {"benchmarks": {"questions": []}}) == CuratedRead((), ())
    assert dashboard_dataset_sources(DASH, {"datasets": []}) == CuratedRead((), ())


def test_wi_m3g_03_a_duplicate_id_refuses_both():
    item = {"id": "q1", "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}
    read = agent_benchmark_sources(AGENT, {"benchmarks": {"questions": [item, dict(item)]}})
    assert read.sources == () and [r.code for r in read.refusals] == ["duplicate_id", "duplicate_id"]


@pytest.mark.parametrize("call,args,code", [
    (agent_benchmark_sources, (AGENT, "{}"), "not_a_mapping"),
    (agent_benchmark_sources, (AGENT, {}), "no_benchmarks"),
    (agent_benchmark_sources, (AGENT, {"benchmarks": []}), "no_benchmarks"),
    (agent_benchmark_sources, (AGENT, {"benchmarks": {}}), "no_benchmarks"),
    (agent_benchmark_sources, (AGENT, {"benchmarks": {"questions": None}}), "no_benchmarks"),
    (agent_benchmark_sources, ("a/b", SPACE), "bad_id"),
    (agent_benchmark_sources, ("", SPACE), "bad_id"),
    (agent_benchmark_sources, (None, SPACE), "bad_id"),
    (dashboard_dataset_sources, (DASH, None), "not_a_mapping"),
    (dashboard_dataset_sources, (DASH, {}), "no_datasets"),
    (dashboard_dataset_sources, (DASH, {"datasets": {"d1": {}}}), "no_datasets"),
    (dashboard_dataset_sources, ("d 1", DASHBOARD), "bad_id"),
])
def test_wi_m3g_03_an_unreadable_curated_input_is_an_error_never_empty(call, args, code):
    with pytest.raises(CuratedSqlError) as e:
        call(*args)
    assert e.value.args == (code,)


def test_wi_m3g_03_curated_sources_are_the_benchmark_contracts():
    contract = load_yaml(BENCHMARK)
    assert CURATED_SOURCES == tuple(contract["curated_sources"])
