"""WI-M3G-08 W-02: the concept identity behind pattern_id (ported/concepts.py, benchmark 1.1's rule;
AC-WI-M3G-08.3). Routes are contracts.benchmark's GoldenRoute, built by its own parse."""

from __future__ import annotations

import ast
import copy
from pathlib import Path

import pytest

import genie_one_eval
from genie_one_eval.contracts.benchmark import GoldenRoute, parse
from genie_one_eval.generate.ported.concepts import concept_id, pattern_id

MODULE = Path(genie_one_eval.__file__).resolve().parent / "generate" / "ported" / "concepts.py"

BASE = {
    "schema_version": 1, "kind": "metric_view",
    "asset_refs": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
    "sql": "SELECT MEASURE(net_revenue) FROM main.demo.mv_revenue", "measure": "net_revenue", "group_by": [],
    "filters": [], "time_grain": None, "as_of": None, "timezone": "America/New_York", "run_as": "app_sp",
    "curated": None, "corroboration": None, "agent": None,
    "accepted_sources": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
}


def route(**changes) -> GoldenRoute:
    return parse(GoldenRoute, {**copy.deepcopy(BASE), **changes})


def curated(**changes) -> GoldenRoute:
    return route(kind="curated_sql", asset_refs=[{"kind": "table", "ref": "main.sales.Orders-2026"}],
                 curated={"source": "agent_benchmark", "ref": "01ef/q1"}, **changes)


def agent(agent_id="01EFabc", **changes) -> GoldenRoute:
    return route(kind="agent", asset_refs=[{"kind": "genie_agent", "ref": agent_id}], run_as="eval_sp",
                 agent={"agent_id": agent_id, "conversation_id": "c1", "message_id": "m1",
                        "question_source": "agent_sample", "question_fallback": None}, **changes)


def test_wi_m3g_08_checks_concepts_the_contracts_example():
    assert concept_id(route()) == "revenue.net_revenue"
    assert pattern_id(route(), "comparison") == "revenue.net_revenue:comparison"


@pytest.mark.parametrize("make,expected", [
    (lambda: route(asset_refs=[{"kind": "metric_view", "ref": "main.demo.revenue"}]), "revenue.net_revenue"),
    (lambda: route(asset_refs=[{"kind": "metric_view", "ref": "main.demo.MV_Revenue"}]), "revenue.net_revenue"),
    (lambda: route(asset_refs=[{"kind": "metric_view", "ref": "main.demo.mv_mv_x"}]), "mv_x.net_revenue"),  # once
    (lambda: curated(), "orders_2026.net_revenue"),
    (lambda: curated(measure=None), "orders_2026.lookup"),
    # 1.8: a governed lookup takes the SQL rule's concept, the one its corroborated route had
    (lambda: route(measure=None), "mv_revenue.lookup"),
    (lambda: route(kind="corroborated_sql", asset_refs=[{"kind": "table", "ref": "main.sales.orders"}],
                   corroboration={"models": ["a", "b"], "agreed": True}), "orders.net_revenue"),
    (lambda: agent(), "agent.01efabc.net_revenue"),
    (lambda: agent(measure=None), "agent.01efabc.lookup"),
])
def test_wi_m3g_08_checks_concepts_follow_benchmark_1_1_by_route_kind(make, expected):
    assert concept_id(make()) == expected


def test_wi_m3g_08_checks_concepts_two_views_of_one_name_share_a_concept():  # on purpose (benchmark 1.1)
    other = route(asset_refs=[{"kind": "metric_view", "ref": "other.finance.mv_revenue"}])
    assert concept_id(other) == concept_id(route()) == "revenue.net_revenue"


@pytest.mark.parametrize("make", [
    lambda: route(asset_refs=[{"kind": "metric_view", "ref": "main.demo.mv_"}]),  # nothing left after mv_
    lambda: route(measure="   "),  # blank is not a lookup: only a measure that is None is
])
def test_wi_m3g_08_checks_concepts_an_empty_concept_is_none_never_guessed(make):
    assert concept_id(make()) is None
    assert pattern_id(make(), "lookup") is None


@pytest.mark.parametrize("shape", [None, "", "trend", "LOOKUP"])
def test_wi_m3g_08_checks_concepts_a_shape_off_scope_s_list_gives_no_pattern(shape):
    assert pattern_id(route(), shape) is None


def test_wi_m3g_08_checks_concepts_a_pattern_off_the_pattern_is_none():
    long_measure = "m" * 220  # over PATTERN_ID_PATTERN's 200 characters
    assert concept_id(route(measure=long_measure)) is not None
    assert pattern_id(route(measure=long_measure), "lookup") is None


def test_wi_m3g_08_checks_concepts_the_module_cites_benchmark_1_1_and_ports_no_code():
    text = MODULE.read_text()
    assert "package/benchmark.yaml 1.1" in text and "49643e2a" in text
    tree = ast.parse(text)
    imported = {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    imported |= {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert imported == {"__future__", "re", "typing", "genie_one_eval.contracts.benchmark",
                        "genie_one_eval.contracts.scope"}
