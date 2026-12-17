""", app-backend's half: GET /runs/{run_id}/questions/{question_id} returns
Genie One's own tool calls (observation 1.7 path kind tool_call, api 1.17 PathEvent.kind) in
path order, never dropped. Before 1.17 the reader skipped them as malformed.
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401
    RUN_A,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import OBSERVATION_M2, seed_run_a

PATH = [
    {"seq": 1, "kind": "step", "ref": None, "label": "Searching", "at": "2026-10-30T10:01:05Z"},
    {"seq": 2, "kind": "tool_call", "ref": "crm.sales:lookup_account", "label": "observed",
     "at": "2026-10-30T10:01:10Z"},
    {"seq": 3, "kind": "citation", "ref": "page:p1", "label": "Revenue Page",
     "at": "2026-10-30T10:01:20Z"},
    {"seq": 4, "kind": "answer", "ref": None, "label": "Answered", "at": "2026-10-30T10:01:30Z"},
    {"seq": 5, "kind": "tool_call", "ref": "crm.sales:list_owners", "label": "observed", "at": None},
]


@pytest.fixture
def m3(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables()
    g1e.recs = seed_run_a(g1e.warehouse)
    g1e.warehouse.db.execute(
        "UPDATE observations SET observation = ? WHERE question_id = 'q3' AND repeat = 1",
        (json.dumps({**OBSERVATION_M2, "path": PATH}),))
    return g1e


def test_wi_m3_08_tool_call_events_are_returned_in_path_order(m3):
    response = m3.get(f"/runs/{RUN_A}/questions/q3")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", body)

    path = body["repeats"][0]["path"]
    assert path == PATH
    assert [e["kind"] for e in path] == ["step", "tool_call", "citation", "answer", "tool_call"]
    assert [e["seq"] for e in path] == [1, 2, 3, 4, 5]


def test_wi_m3_08_the_path_kinds_are_the_observation_contracts():
    """Every kind an observation can write is one the API returns, so none is dropped."""
    observed = contract("package/observation.yaml")["schema"]["properties"]["path"]["items"][
        "properties"]["kind"]["enum"]
    api = contract("api/openapi.yaml")["components"]["schemas"]["PathEvent"]["properties"][
        "kind"]["enum"]
    assert set(observed) == set(api)
    assert "tool_call" in api
