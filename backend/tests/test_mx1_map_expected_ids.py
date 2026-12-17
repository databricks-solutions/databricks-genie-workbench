""" (api 1.next): a run map question's expected_ids, each expected source's node ID reached or not, served as
grade stored it, redacted as path_ids is (a redacted question's withheld whole, with its turns'; a node the viewer
can't read gone from every list), and absent, never an empty list, on a map an older grade stored without it: the
reader tells the two apart by the key. Synthetic only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import ADMIN, MEMBER, RUN_A, contract, g1e, validate_against  # noqa: F401
from backend.tests.test_wi_m3_22_5_view_redaction import MAP_GRAPH, OPEN, SECRET, _node, rig  # noqa: F401


def _store(rig, questions: list[dict]) -> None:
    rig.warehouse.db.execute("DELETE FROM map_snapshots WHERE run_id = ?", (RUN_A,))
    rig.warehouse.db.commit()
    graph = {**MAP_GRAPH, "assets": {"nodes": [_node(SECRET), _node(OPEN)], "truncated": False, "edges": []},
             "node_count": 3, "edge_count": 0}
    rig.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "reason": None, "graph": graph,
                                                "questions": questions}))


def _map(rig, headers) -> dict:
    response = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"}, headers=headers)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", body)
    return {q["question_id"]: q for q in body["questions"]}


def test_mx1_the_map_serves_each_questions_expected_ids_as_grade_stored_them(rig):
    _store(rig, [{"question_id": "q2", "path_ids": [f"table:{OPEN}"], "missing_ids": [],
                  "expected_ids": [f"table:{OPEN}"]}])
    assert _map(rig, ADMIN)["q2"]["expected_ids"] == [f"table:{OPEN}"]


def test_mx1_an_older_snapshot_without_expected_ids_reads_with_the_key_absent(rig):
    _store(rig, [{"question_id": "q2", "path_ids": [f"table:{OPEN}"], "missing_ids": []}])
    q2 = _map(rig, ADMIN)["q2"]
    assert "expected_ids" not in q2
    assert q2["path_ids"] == [f"table:{OPEN}"]


def test_mx1_a_redacted_questions_expected_ids_and_its_turns_are_withheld(rig):
    _store(rig, [{"question_id": "q1", "path_ids": [f"table:{SECRET}"], "missing_ids": [],
                  "expected_ids": [f"table:{SECRET}", f"table:{OPEN}"],
                  "turns": [{"turn": 1, "path_ids": [f"table:{OPEN}"], "expected_ids": [f"table:{OPEN}"]}]}])
    q1 = _map(rig, MEMBER)["q1"]
    assert (q1["path_ids"], q1["missing_ids"], q1["expected_ids"]) == ([], [], [])
    assert q1["turns"] == [{"turn": 1, "path_ids": [], "expected_ids": []}]


def test_mx1_a_node_the_viewer_cant_read_goes_from_expected_ids_and_each_turns_lists(rig):
    _store(rig, [{"question_id": "q2", "path_ids": [f"table:{OPEN}", f"table:{SECRET}"], "missing_ids": [],
                  "expected_ids": [f"table:{OPEN}", f"table:{SECRET}"],
                  "turns": [{"turn": 1, "path_ids": [f"table:{SECRET}", f"table:{OPEN}"],
                             "expected_ids": [f"table:{SECRET}"]}]}])
    q2 = _map(rig, MEMBER)["q2"]
    assert q2["expected_ids"] == [f"table:{OPEN}"]
    assert q2["turns"] == [{"turn": 1, "path_ids": [f"table:{OPEN}"], "expected_ids": []}]
    assert SECRET not in json.dumps(q2)
