"""A map grade stored before it read the benchmark's saved names: an expected Genie Agent the answer never reached,
left "unnamed" (api 1.95 meta.unnamed), reads by the expected source's saved name (question_set 1.108) on GET
/runs/{run_id}/map. Synthetic names only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import RUN_A, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run
from backend.tests.test_wi_m3b_06_run_map_route import GRAPH, NODE, ORDERS

AGENT_REF = "a1" * 16
AGENT_ID = f"genie_agent:{AGENT_REF}"
AGENT = {"id": AGENT_ID, "label": AGENT_REF, "kind": "genie_agent", "domain_id": None, "parent_id": None,
         "parent_name": None, "x": 0, "y": 0, "size": 1, "meta": {"unnamed": "not_listed"}}
QUESTIONS = [{"question_id": "q1", "path_ids": [ORDERS], "missing_ids": [], "expected_ids": [AGENT_ID]}]


@pytest.fixture
def rig(g1e):
    g1e.warehouse.create_contract_tables()
    return g1e


def _setup(rig, source: dict, agent: dict = AGENT) -> None:
    insert_run(rig.warehouse, RUN_A)
    insert_questions(rig.warehouse, RUN_A, ["q1"], expectations_json=json.dumps(
        {"expected_answer": "Synthetic.", "expected_sources": [source]}))
    graph = {**GRAPH, "assets": {**GRAPH["assets"], "nodes": [NODE, agent]}}
    rig.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "graph": graph, "questions": QUESTIONS,
                                                "reason": None}))


def _agent(rig) -> dict:
    response = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"})
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RunMap", response.json())
    return next(n for n in response.json()["graph"]["assets"]["nodes"] if n["id"] == AGENT_ID)


def test_an_unnamed_expected_agent_reads_by_the_benchmarks_saved_name(rig):
    _setup(rig, {"kind": "agent", "ref": AGENT_REF, "name": "Synthetic operations agent"})
    agent = _agent(rig)
    assert agent["label"] == "Synthetic operations agent"
    assert "unnamed" not in (agent.get("meta") or {})


def test_with_no_saved_name_it_stays_unnamed(rig):
    _setup(rig, {"kind": "agent", "ref": AGENT_REF})
    agent = _agent(rig)
    assert agent["label"] == AGENT_REF and agent["meta"]["unnamed"] == "not_listed"


def test_its_other_marks_stay(rig):
    _setup(rig, {"kind": "agent", "ref": AGENT_REF, "name": "Synthetic operations agent"},
           agent={**AGENT, "meta": {"unnamed": "not_listed", "certified": "true"}})
    assert _agent(rig)["meta"] == {"certified": "true"}


def test_a_map_with_no_unnamed_node_reads_no_expectations(rig, monkeypatch):
    _setup(rig, {"kind": "agent", "ref": AGENT_REF, "name": "Synthetic operations agent"},
           agent={**AGENT, "label": "Listed title", "meta": None})

    def refuse(*_a, **_k):
        raise AssertionError("expectations read for a map with no unnamed node")

    monkeypatch.setattr(store, "question_expectations", refuse)
    assert _agent(rig)["label"] == "Listed title"


@pytest.mark.parametrize("kind, ref", [("agent", AGENT_REF), ("genie_agent", f"`{AGENT_REF}` "),
                                       ("dashboard", "01ef" + "3" * 28), ("page", "pg-1"), ("snippet", "s-1"),
                                       ("table_or_metric_view", "cat_syn.sch_syn.tbl"), ("mcp_server", "srv")])
def test_the_node_id_is_the_engines(kind, ref):
    from genie_one_eval.map.graph import _TITLED_KINDS, node_of

    found = node_of(f"{kind}:{ref}")
    engine = found[0] if found is not None and found[1] in _TITLED_KINDS else None
    assert results._map_node_id(kind, ref) == engine
