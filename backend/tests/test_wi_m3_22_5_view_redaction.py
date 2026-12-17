""", 22.3, 22.4, 22.5 (api 1.70): view-time redaction, one rule on every surface that shows a
question. A viewer who isn't an owner of the run's scope (or an admin) sees a question citing an asset their own read
check can't read redacted: on the run detail, the question (its replay), the run's map, the report and a
recommendation's artifact alike. The read check is the caller's, one per asset per view, faked here. Synthetic only."""

from __future__ import annotations

import json
import logging

import pytest

from backend.services import genie_one_eval_redaction as redaction
from backend.tests._g1e_fakes import ADMIN, CATALOG, MEMBER, RUN_A, SCHEMA, contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_m2_fixtures import seed_run_a
from backend.tests.test_wi_m3b_06_run_map_route import GRAPH as MAP_GRAPH

SECRET = "main.syn_secret.salaries"
OPEN = "main.syn_open.orders"
REPORT_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw/{RUN_A}/report.md"


def _cite(ref: str) -> dict:
    catalog, schema, name = ref.split(".")
    return {"kind": "table_or_metric_view", "ref": ref, "label": name,
            "url": f"https://workspace.example.com/explore/data/{catalog}/{schema}/{name}"}


def _observation(qid: str, ref: str) -> str:
    return json.dumps({
        "schema_version": 1, "run_id": RUN_A, "question_id": qid, "repeat": 1, "identity": "app",
        "status": "completed", "asked_at": "2026-10-30T10:01:00Z", "polls": 1, "final_answer": f"The answer for {qid}.",
        "citations": [_cite(ref)], "progress_steps": [], "result": [],
        "query_items": [{"item_id": "i1", "sql": f"SELECT 1 FROM {ref}", "source": "mcp", "statement_id": None}],
        "deep_link": "https://workspace.example.com/one/chat/threads/t1",
        "path": [{"seq": 1, "kind": "citation", "ref": f"table:{ref}", "label": "t", "at": "2026-10-30T10:01:10Z"}]})


@pytest.fixture
def rig(g1e, monkeypatch):  # noqa: F811
    g1e.warehouse.create_contract_tables()
    g1e.recs = seed_run_a(g1e.warehouse)
    for qid, ref in (("q1", SECRET), ("q2", OPEN)):
        g1e.warehouse.insert("observations", run_id=RUN_A, question_id=qid, repeat=1, status="completed",
                             latency_ms=1000, observation=_observation(qid, ref), created_at="2026-10-30T10:01:30+00:00")
    g1e.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "reason": None, "graph": MAP_GRAPH,
                             "questions": [{"question_id": "q1", "path_ids": ["n-secret"], "missing_ids": ["n-x"]},
                                           {"question_id": "q2", "path_ids": ["n-open"], "missing_ids": []}]}))
    g1e.ws.files_content[REPORT_PATH] = b"# Run report\n\nEvery answer, verbatim.\n"
    g1e.checks = []

    def can_read(kind: str, ref: str) -> bool:
        g1e.checks.append(ref)
        return ref != SECRET

    monkeypatch.setattr(redaction, "viewer_can_read", can_read)
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER's group: in the app, no owner
    return g1e


def _q(body: dict, qid: str) -> dict:
    return next(q for q in body["questions"] if q["question_id"] == qid)


def _rec_for(rig, qid: str) -> str:
    return rig.recs[qid]


def test_wi_m3_22_owner_sees_unredacted(rig):
    """An owner (here an admin) sees every surface whole, and no read check runs for them."""
    detail = rig.get(f"/runs/{RUN_A}", headers=ADMIN).json()
    assert "redaction" not in _q(detail, "q1") and _q(detail, "q1")["repeats"][0]["citations"]
    question = rig.get(f"/runs/{RUN_A}/questions/q1", headers=ADMIN).json()
    assert question.get("redaction") is None and question["repeats"][0]["final_answer"]
    graph = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"}, headers=ADMIN).json()
    assert next(q for q in graph["questions"] if q["question_id"] == "q1")["path_ids"] == ["n-secret"]
    report = rig.get(f"/runs/{RUN_A}/report", headers=ADMIN).json()
    assert report["report"] and not report.get("withheld")
    assert rig.get(f"/recommendations/{_rec_for(rig, 'q3')}/artifact", headers=ADMIN).status_code == 200
    assert rig.checks == []


def test_wi_m3_22_1_the_run_detail_redacts_a_question_citing_an_asset_the_viewer_cant_read(rig):
    response = rig.get(f"/runs/{RUN_A}", headers=MEMBER)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    q1, q2 = _q(body, "q1"), _q(body, "q2")
    assert q1["redaction"] == {"reason": "cites_unreadable_asset", "owner_check_incomplete": True}
    assert all(r["citations"] == [] and r["deep_link"] is None for r in q1["repeats"])
    assert "redaction" not in q2 and q2["repeats"][0]["citations"]
    assert rig.checks.count(SECRET) == 1  # one read check per asset per view


def test_wi_m3_22_3_the_question_and_its_replay_withhold_everything_but_the_question_and_name_no_asset(rig):
    body = rig.get(f"/runs/{RUN_A}/questions/q1", headers=MEMBER).json()
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", body)
    assert body["redaction"]["reason"] == "cites_unreadable_asset"
    assert body["question"]
    for repeat in body["repeats"]:
        assert (repeat["final_answer"], repeat["deep_link"], repeat["citations"], repeat["query_items"],
                repeat["path"], repeat["handoff"]) == (None, None, [], [], [], None)
    assert SECRET not in json.dumps(body) and "salaries" not in json.dumps(body)
    assert rig.get(f"/runs/{RUN_A}/questions/q2", headers=MEMBER).json().get("redaction") is None


def test_wi_m3_22_5_the_map_withholds_a_redacted_questions_path(rig):
    body = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"}, headers=MEMBER).json()
    by_id = {q["question_id"]: q for q in body["questions"]}
    assert (by_id["q1"]["path_ids"], by_id["q1"]["missing_ids"]) == ([], [])
    assert by_id["q2"]["path_ids"] == ["n-open"]


def test_wi_m3_22_5_the_report_is_withheld_when_any_question_is_redacted(rig):
    body = rig.get(f"/runs/{RUN_A}/report", headers=MEMBER).json()
    validate_against(contract("api/openapi.yaml"), "RunReport", body)
    assert (body["withheld"], body["report"], body["report_ref"]) == (True, None, None)


def complete_fix_observations(rig) -> None:
    """The run planned two repeats. Prove both for the fixes' visibility checks."""
    for qid, ref in (("q1", SECRET), ("q2", OPEN)):
        doc = json.loads(_observation(qid, ref)) | {"repeat": 2}
        rig.warehouse.insert("observations", run_id=RUN_A, question_id=qid, repeat=2, status="completed",
                             latency_ms=1000, observation=json.dumps(doc), created_at="2026-10-30T10:02:30+00:00")


def test_wi_m3_22_5_an_artifact_is_withheld_when_its_questions_include_a_redacted_one(rig):
    complete_fix_observations(rig)
    rid = redaction_rec(rig, ["q1"])
    withheld = rig.get(f"/recommendations/{rid}/artifact", headers=MEMBER)
    assert withheld.status_code == 403
    assert withheld.json() == {"detail": "withheld: cites an asset you can't read"}
    assert rig.get(f"/recommendations/{redaction_rec(rig, ['q2'])}/artifact", headers=MEMBER).status_code == 200


def test_wi_m3_22_4_a_read_check_that_fails_redacts_and_logs_no_asset_name(rig, monkeypatch, caplog):
    def broken(kind: str, ref: str) -> bool:
        raise TimeoutError(ref)

    monkeypatch.setattr(redaction, "viewer_can_read", broken)
    with caplog.at_level(logging.WARNING):
        body = rig.get(f"/runs/{RUN_A}", headers=MEMBER).json()
    assert _q(body, "q2")["redaction"]["reason"] == "read_check_failed"
    assert SECRET not in caplog.text and OPEN not in caplog.text


# --- , : a run graph's nodes the viewer can't read go, with their IDs ---------------


def _node(ref: str) -> dict:
    return {"id": f"table:{ref}", "label": ref, "kind": "table", "domain_id": "domain:syn", "parent_id": "domain:syn",
            "parent_name": "Synthetic", "x": 0, "y": 0, "size": 1}


def _map_with_both(rig) -> None:
    rig.warehouse.db.execute("DELETE FROM map_snapshots WHERE run_id = ?", (RUN_A,))
    rig.warehouse.db.commit()
    graph = {**MAP_GRAPH, "assets": {"nodes": [_node(SECRET), _node(OPEN)], "truncated": False,
                                     "edges": [{"src": f"table:{OPEN}", "dst": f"table:{SECRET}", "kind": "join"}]},
             "node_count": 3, "edge_count": 1}
    rig.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "reason": None, "graph": graph, "questions": [
                             {"question_id": "q2", "path_ids": [f"table:{OPEN}", f"table:{SECRET}"], "missing_ids": [f"table:{SECRET}"]}]}))


def test_wi_m3b_06_a_run_graphs_nodes_a_non_owner_cant_read_are_removed_with_their_ids(rig):
    _map_with_both(rig)
    body = rig.get(f"/runs/{RUN_A}", headers=MEMBER)  # warms nothing: each view reads its own checks
    response = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"}, headers=MEMBER)
    assert response.status_code == 200, response.text
    graph = response.json()
    validate_against(contract("api/openapi.yaml"), "RunMap", graph)
    ids = [n["id"] for n in graph["graph"]["assets"]["nodes"]]
    assert ids == [f"table:{OPEN}"]
    assert graph["graph"]["assets"]["edges"] == []
    assert (graph["graph"]["node_count"], graph["graph"]["edge_count"]) == (2, 0)
    (q2,) = graph["questions"]
    assert (q2["path_ids"], q2["missing_ids"]) == ([f"table:{OPEN}"], [])
    assert SECRET not in json.dumps(graph)
    assert body.status_code == 200


def test_wi_m3b_06_an_owner_sees_every_node(rig):
    _map_with_both(rig)
    graph = rig.get(f"/runs/{RUN_A}/map", params={"scope": "run"}, headers=ADMIN).json()
    assert len(graph["graph"]["assets"]["nodes"]) == 2 and graph["graph"]["assets"]["edges"]


# --- : a question-set run's owners, read from its file at each view (source 1, never cached) -------

QS_FILE = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets/syn_finance.yaml"


def _file_run(rig, owners: list[str] | None) -> None:
    rig.warehouse.db.execute("UPDATE runs SET question_set_ref = ? WHERE run_id = ?", (QS_FILE, RUN_A))
    rig.warehouse.db.commit()
    doc = "schema_version: 1\nscope: syn-finance\nkind: target\n"
    if owners is not None:
        doc += "owners: [" + ", ".join(owners) + "]\n"
    rig.ws.files_content[QS_FILE] = (doc + "questions:\n  - {id: q1, question: x}\n").encode()


def test_wi_m3_22_1_a_viewer_in_a_question_sets_owner_group_sees_its_run_unredacted(rig):
    _file_run(rig, ["group:genie-evaluators"])  # MEMBER's group
    body = rig.get(f"/runs/{RUN_A}", headers=MEMBER).json()
    assert "redaction" not in _q(body, "q1")
    assert rig.checks == []


def test_wi_m3_22_1_a_viewer_outside_the_sets_owners_still_gets_the_read_check(rig):
    _file_run(rig, ["group:syn-curators"])
    body = rig.get(f"/runs/{RUN_A}", headers=MEMBER).json()
    assert _q(body, "q1")["redaction"]["reason"] == "cites_unreadable_asset"


def test_wi_m3_22_9_the_sets_owners_are_read_again_at_every_view(rig):
    _file_run(rig, ["group:syn-curators"])
    assert "redaction" in _q(rig.get(f"/runs/{RUN_A}", headers=MEMBER).json(), "q1")
    _file_run(rig, ["group:genie-evaluators"])  # the file changed: the next view reads it
    assert "redaction" not in _q(rig.get(f"/runs/{RUN_A}", headers=MEMBER).json(), "q1")


def test_wi_m3_22_6_a_set_file_that_cant_be_read_grants_nothing(rig):
    _file_run(rig, ["group:genie-evaluators"])
    del rig.ws.files_content[QS_FILE]
    body = rig.get(f"/runs/{RUN_A}", headers=MEMBER).json()
    assert _q(body, "q1")["redaction"]["owner_check_incomplete"] is True


def redaction_rec(rig, question_ids: list[str]) -> str:
    from backend.tests._g1e_m2_fixtures import insert_recommendation

    return insert_recommendation(rig.warehouse, RUN_A, lever="comment", action="extend_comment",
                                 target_ref=f"table:{'-'.join(question_ids)}", category="vague_context",
                                 owner_role="source_owner", owner_ref="owners", question_ids=question_ids)
