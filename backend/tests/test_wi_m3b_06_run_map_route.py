""": GET /runs/{run_id}/map?scope=run serves the run's map grade stored (uc 1.38 map_snapshots), read
under getRunQuestion's access rule, one rule ; a scope other than run or estate is 422 (estate, :
test_wi_m3b_06_estate_map_route.py), and a run still running with no snapshot answers an empty graph with status
running .

Fixture rows in the uc/genie_one_eval.yaml shapes on the fake warehouse; the engine is never imported. Synthetic
names only."""

from __future__ import annotations

import json

import pytest
from fastapi import HTTPException

from backend.routers import genie_one_eval as router_module
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    OTHER,
    RUN_A,
    RUN_B,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run

UNKNOWN = "99999999-9999-4999-8999-999999999999"
ORDERS = "table:cat_syn.sch_sales.tbl_orders"
NODE = {"id": ORDERS, "label": "cat_syn.sch_sales.tbl_orders", "kind": "table", "domain_id": "domain:syn_sales",
        "parent_id": "domain:syn_sales", "parent_name": "Synthetic Sales", "x": 0, "y": 0, "size": 2}
DOMAIN = {"id": "domain:syn_sales", "label": "Synthetic Sales", "kind": "domain", "domain_id": "domain:syn_sales",
          "parent_id": None, "parent_name": None, "x": 0, "y": 0, "size": 2, "member_count": 1}
GRAPH = {"domains": {"nodes": [DOMAIN], "edges": [], "truncated": False},
         "assets": {"nodes": [NODE], "edges": [], "truncated": False},
         "layout": "tree", "node_count": 2, "edge_count": 0, "state": "fresh",
         "as_of": "2026-11-01T10:00:00+00:00", "root": None}
QUESTIONS = [{"question_id": "q1", "path_ids": [ORDERS], "missing_ids": []},
             {"question_id": "q2", "path_ids": [], "missing_ids": [ORDERS]}]


@pytest.fixture
def rig(g1e):
    g1e.warehouse.create_contract_tables()
    return g1e


def _snapshot(rig, run_id: str, *, reason=None, body: dict | str | None = None, scope: str = "run") -> None:
    graph_json = body if isinstance(body, str) else json.dumps(
        body or {"schema_version": 1, "graph": GRAPH, "questions": QUESTIONS, "reason": reason})
    rig.warehouse.insert("map_snapshots", run_id=run_id, scope=scope, graph_json=graph_json,
                         created_at="2026-11-01T10:00:00+00:00")


def _map(rig, run_id: str = RUN_A, scope: str | None = "run", **kw):
    return rig.get(f"/runs/{run_id}/map", params={} if scope is None else {"scope": scope}, **kw)


# --- -------------------------------------------------------------------------------------------------


def test_wi_m3b_06_serves_the_snapshot_grade_stored_with_each_questions_path_and_missing_ids(rig):
    insert_run(rig.warehouse, RUN_A)
    insert_questions(rig.warehouse, RUN_A, ["q1", "q2"])
    _snapshot(rig, RUN_A)
    response = _map(rig)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", body)
    assert (body["run_id"], body["scope"], body["status"], body["reason"]) == (RUN_A, "run", "ready", None)
    # the graph as stored; a node's optional fields the snapshot left out are served null (the contract allows both)
    for level in ("domains", "assets"):
        (stored,) = GRAPH[level]["nodes"]
        (served,) = body["graph"][level]["nodes"]
        assert {k: v for k, v in served.items() if k in stored or v is not None} == stored
    assert {k: v for k, v in body["graph"].items() if k not in ("domains", "assets")} == {
        k: v for k, v in GRAPH.items() if k not in ("domains", "assets")}
    assert body["questions"] == QUESTIONS


def test_wi_m3b_06_serves_domains_unreadable_as_stored(rig):
    insert_run(rig.warehouse, RUN_A)
    _snapshot(rig, RUN_A, reason="domains_unreadable")
    body = _map(rig).json()
    assert body["reason"] == "domains_unreadable"


def test_wi_m3b_06_reads_only_this_runs_run_scope_snapshot(rig):
    insert_run(rig.warehouse, RUN_A)
    insert_run(rig.warehouse, RUN_B)
    _snapshot(rig, RUN_B)
    _snapshot(rig, RUN_A, scope="estate")
    assert _map(rig).status_code == 404  # RUN_A, finished, has no run-scope snapshot


def test_wi_m3b_06_reads_under_get_run_questions_access_rule_one_rule(rig, monkeypatch):
    """Both routes go through one read rule: when it refuses (as 's redaction will), both refuse alike."""
    insert_run(rig.warehouse, RUN_A)
    insert_questions(rig.warehouse, RUN_A, ["q1"])
    _snapshot(rig, RUN_A)
    seen = []

    async def refuse(what, fn, *args):
        seen.append(fn.__name__)
        raise HTTPException(status_code=403, detail="Forbidden")

    monkeypatch.setattr(router_module, "_read_as_run_question", refuse)
    assert rig.get(f"/runs/{RUN_A}/questions/q1").status_code == 403
    assert _map(rig).status_code == 403
    assert seen == ["question_detail", "run_map"]


def test_wi_m3b_06_refuses_outside_the_group_before_reading(rig):
    insert_run(rig.warehouse, RUN_A)
    _snapshot(rig, RUN_A)
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    before = len(rig.warehouse.statements)
    assert _map(rig, headers=OTHER).status_code == 403
    assert len(rig.warehouse.statements) == before


def test_wi_m3b_06_is_404_with_the_flag_off(rig):
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    assert _map(rig).status_code == 404


def test_wi_m3b_06_an_unknown_run_is_404(rig):
    assert _map(rig, UNKNOWN).status_code == 404


def test_wi_m3b_06_a_snapshot_off_its_shape_is_502_never_a_partial_map(rig):
    insert_run(rig.warehouse, RUN_A)
    _snapshot(rig, RUN_A, body={"schema_version": 2, "graph": GRAPH, "questions": QUESTIONS, "reason": None})
    assert _map(rig).status_code == 502


@pytest.mark.parametrize("body", ["{not json", json.dumps({"schema_version": 1, "graph": {}, "questions": [],
                                                           "reason": None})])
def test_wi_m3b_06_an_unreadable_snapshot_is_502(rig, body):
    insert_run(rig.warehouse, RUN_A)
    _snapshot(rig, RUN_A, body=body)
    assert _map(rig).status_code == 502


# --- -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m3b_06_a_running_run_with_no_snapshot_answers_an_empty_graph_with_status_running(rig, status):
    insert_run(rig.warehouse, RUN_A, status=status)
    response = _map(rig)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", body)
    assert (body["status"], body["questions"], body["reason"]) == ("running", [], None)
    graph = body["graph"]
    assert (graph["domains"]["nodes"], graph["assets"]["nodes"], graph["node_count"], graph["edge_count"]) == (
        [], [], 0, 0)
    assert rig.warehouse.rows("map_snapshots") == []  # reading stores nothing


def test_wi_m3b_06_a_finished_run_with_no_snapshot_is_404(rig):
    insert_run(rig.warehouse, RUN_A, status="succeeded")
    assert _map(rig).status_code == 404


@pytest.mark.parametrize("scope", ["domain", "RUN", "", None])
def test_wi_m3b_06_any_other_scope_is_422(rig, scope):
    insert_run(rig.warehouse, RUN_A)
    _snapshot(rig, RUN_A)
    before = len(rig.warehouse.statements)
    assert _map(rig, scope=scope).status_code == 422
    assert len(rig.warehouse.statements) == before


def test_wi_m3b_06_a_run_id_that_isnt_a_uuid_is_422(rig):
    assert rig.get("/runs/not-a-uuid/map", params={"scope": "run"}).status_code == 422
