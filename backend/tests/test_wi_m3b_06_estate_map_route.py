""": GET /runs/{run_id}/map?scope=estate serves the estate map grade stored beside the run map (uc
map_snapshots, scope estate), to an owner of the run's scope or an admin only, 's ownership,
); anyone else is 403 before the snapshot is read. A run with no scope has no estate map.

Fixture rows in the uc/genie_one_eval.yaml shapes on the fake warehouse; the engine is never imported. Synthetic
names only."""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import ADMIN, MEMBER, OTHER, RUN_A, contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_m2_fixtures import insert_run
from backend.tests.test_wi_m3b_06_run_map_route import GRAPH, QUESTIONS, UNKNOWN

SCOPE = "syn-sales"
OWNER = {"X-Forwarded-Groups": "users, genie-evaluators", "X-Forwarded-Email": "owner@example.com"}
UNTESTED = {"id": "table:cat_syn.sch_sales.tbl_untested", "label": "cat_syn.sch_sales.tbl_untested", "kind": "table",
            "domain_id": "domain:syn_sales", "parent_id": "domain:syn_sales", "parent_name": "Synthetic Sales",
            "x": 0, "y": 0, "size": 0}
ESTATE = {**GRAPH, "assets": {**GRAPH["assets"], "nodes": [*GRAPH["assets"]["nodes"], UNTESTED]}}


@pytest.fixture
def rig(g1e, monkeypatch):
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    g1e.warehouse.create_contract_tables()
    return g1e


def _scoped_run(rig, run_id: str = RUN_A, *, owners: list[str] | None = None, creator: str = "owner@example.com"):
    """A finished run of a generated benchmark version of SCOPE (insert_run's row, with the scope prepare records)."""
    rig.warehouse.insert("runs", run_id=run_id, scope="syn_sales", question_set_ref="main.demo.benchmark_syn_sales__b1",
                         question_set_version=None, status="succeeded", phase="publish", triggered_by="admin@example.com",
                         eval_identity="app", repeats=2, config_json=json.dumps({"schema_version": 1}), job_run_id=None,
                         started_at="2026-10-30T10:00:00+00:00", finished_at=None, cost_json=None, error=None,
                         scope_id=SCOPE, scope_version=1, benchmark_version=1)
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=1, created_by=creator, created_at="2026-11-01T09:00:00+00:00",
                         definition_json=json.dumps({"owners": owners or []}))


def _estate(rig, run_id: str = RUN_A, graph: dict | None = None):
    rig.warehouse.insert("map_snapshots", run_id=run_id, scope="estate", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "graph": graph or ESTATE, "questions": QUESTIONS,
                                                "reason": None}))


def _get(rig, headers, run_id: str = RUN_A):
    return rig.get(f"/runs/{run_id}/map", params={"scope": "estate"}, headers=headers)


def test_wi_m3b_06_an_owner_of_the_runs_scope_reads_its_estate_map(rig):
    _scoped_run(rig)
    _estate(rig)
    response = _get(rig, OWNER)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", body)
    assert (body["scope"], body["status"]) == ("estate", "ready")
    sizes = {n["id"]: n["size"] for n in body["graph"]["assets"]["nodes"]}
    assert sizes[UNTESTED["id"]] == 0  # a coverage gap, as grade stored it


def test_wi_m3b_06_a_listed_owner_reads_it_too(rig):
    _scoped_run(rig, owners=["member@example.com"])
    _estate(rig)
    assert _get(rig, MEMBER).status_code == 200


def test_wi_m3b_06_an_admin_reads_any_scopes_estate_map(rig):
    _scoped_run(rig)
    _estate(rig)
    assert _get(rig, ADMIN).status_code == 200


def test_wi_m3b_06_anyone_else_is_403_before_the_snapshot_is_read(rig):
    _scoped_run(rig)
    _estate(rig)
    before = len(rig.warehouse.statements)
    response = _get(rig, MEMBER)
    assert response.status_code == 403
    assert not [s for s in rig.warehouse.statements[before:] if "map_snapshots" in s]


def test_wi_m3b_06_a_run_with_no_scope_has_no_estate_map(rig):
    insert_run(rig.warehouse, RUN_A)
    _estate(rig)
    assert _get(rig, ADMIN).status_code == 404


def test_wi_m3b_06_an_unknown_run_is_404_for_the_estate(rig):
    assert _get(rig, ADMIN, run_id=UNKNOWN).status_code == 404


def test_wi_m3b_06_the_estate_reads_only_its_own_snapshot_never_the_run_maps(rig):
    _scoped_run(rig)
    rig.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "graph": GRAPH, "questions": QUESTIONS, "reason": None}))
    assert _get(rig, OWNER).status_code == 404  # finished, graded before the estate map: no estate snapshot


# (pre-walk review 2): the estate map goes through the run map's one redaction. An owner or an
# admin, the only readers today, sees it whole and no read check runs; were the estate ever served to anyone else, the
# nodes they can't read go with their IDs, as on the run map.

def test_wi_m3b_06_an_owner_reads_the_whole_estate_and_no_read_check_runs(rig, monkeypatch):
    from backend.services import genie_one_eval_redaction as redaction

    checks = []
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: checks.append(ref) or False)
    _scoped_run(rig)
    _estate(rig)
    body = _get(rig, OWNER).json()
    assert UNTESTED["id"] in {n["id"] for n in body["graph"]["assets"]["nodes"]}
    assert checks == []


def test_wi_m3b_06_an_estate_served_to_a_non_owner_loses_the_nodes_they_cant_read(rig, monkeypatch):
    from backend.services import genie_one_eval_estate as estate
    from backend.services import genie_one_eval_redaction as redaction

    monkeypatch.setattr(estate, "may_read_estate", lambda settings, scope_id, viewer: True)  # a wider access rule
    hidden = UNTESTED["label"]
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != hidden)
    _scoped_run(rig)
    _estate(rig)
    response = _get(rig, MEMBER)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", body)
    ids = {n["id"] for n in body["graph"]["assets"]["nodes"]}
    assert UNTESTED["id"] not in ids
    assert ids == {n["id"] for n in GRAPH["assets"]["nodes"]} - {UNTESTED["id"]}
    assert all(UNTESTED["id"] not in q["path_ids"] + q["missing_ids"] for q in body["questions"])
