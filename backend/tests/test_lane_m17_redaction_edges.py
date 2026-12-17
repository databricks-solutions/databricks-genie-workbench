"""(finding 12 of the review, AC-.3 to 22.5): the Redactor's remaining edges, each
fail closed, and one guard over the whole run-scoped surface.

- A view with no run detail to read its redactions from (a non-owner's): the report and the map are withheld, never
  shown whole.
- A redacted repeat's error keeps its code; its message, Genie One's own text, is withheld.
- The recommendations list's agent names leave out an agent only redacted questions cite.
- The caller's run verdicts leave out an answer redacted for them.
- The guard: every run-scoped GET the router serves, called as a non-owner over a run whose secret asset's name and
  agent's name are each unique, returns neither name in any body. A route that forgets the Redactor fails here.

's rig (test_wi_m3_22_5_view_redaction): q1 cites the secret table, q2 a table the viewer can read."""

from __future__ import annotations

import json
import re

import pytest
from fastapi.routing import APIRoute

from backend.models import RunMap, RunReport
from backend.routers.genie_one_eval import router
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_redaction as redaction
from backend.tests._g1e_fakes import MEMBER, RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests.test_wi_m3_22_5_view_redaction import REPORT_PATH, SECRET, _cite, rig  # noqa: F401 (the fixture)
from backend.tests.test_wi_m3b_06_run_map_route import GRAPH as MAP_GRAPH
from genie_one_eval.tracing.verdict import VerdictState

AGENT_NAME = "SYN-SECRET-AGENT-NAME"
AGENT = "01f0syn5ecre7a9e17000000000000aa"
GENIE_TEXT = f"Table {SECRET} is not accessible to this warehouse"
OTHER_RUN = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"


def _update(rig, sql: str, params: dict) -> None:  # noqa: F811
    with rig.warehouse.lock:
        rig.warehouse.db.execute(sql, params)
        rig.warehouse.db.commit()


def _observation(rig, qid: str) -> dict:  # noqa: F811
    row = next(r for r in rig.warehouse.rows("observations") if r["question_id"] == qid)
    return json.loads(row["observation"])


def _store_observation(rig, qid: str, doc: dict) -> None:  # noqa: F811
    _update(rig, "UPDATE observations SET observation = :o WHERE question_id = :q", {"o": json.dumps(doc), "q": qid})


def _secret_everywhere(rig) -> None:  # noqa: F811
    """The secret table's name and the secret agent's name in every place a run stores them: q1's answer, citations,
    trace and a failed repeat's Genie One message; the report; a fix and its target; the map; the diagnosis."""
    from backend.tests._g1e_m2_fixtures import insert_diagnosis, insert_recommendation

    q1 = _observation(rig, "q1")
    q1["citations"] = [_cite(SECRET), {"kind": "agent", "ref": AGENT, "label": AGENT_NAME,
                                       "url": f"https://workspace.example.com/genie/rooms/{AGENT}"}]
    q1.update(trace_id="tr-syn-q1", trace_status="ok")
    _store_observation(rig, "q1", q1)
    failed = {**q1, "repeat": 2, "status": "error", "final_answer": None, "completed_at": None,
              "error_at": "2026-10-30T10:02:00Z", "trace_id": None, "trace_status": None,
              "error": {"code": "query_failed", "message": GENIE_TEXT, "retryable": False}}
    rig.warehouse.insert("observations", run_id=RUN_A, question_id="q1", repeat=2, status="error", latency_ms=1000,
                         observation=json.dumps(failed), created_at="2026-10-30T10:02:30+00:00")
    q2 = {**_observation(rig, "q2"), "trace_id": "tr-syn-q2", "trace_status": "ok"}
    _store_observation(rig, "q2", q2)
    rig.ws.files_content[REPORT_PATH] = f"# Run report\n\nq1 read {SECRET} through {AGENT_NAME}.\n".encode()
    insert_recommendation(rig.warehouse, RUN_A, lever="comment", action="extend_comment",
                          target_ref=f"table:{SECRET}", category="vague_context", owner_role="source_owner",
                          owner_ref="owners", question_ids=["q1"], content=f"COMMENT ON TABLE {SECRET} IS 'x'")
    insert_diagnosis(rig.warehouse, RUN_A, "q1", "vague_context", f"table:{SECRET}")
    node = {"id": f"table:{SECRET}", "label": SECRET, "kind": "table", "domain_id": "domain:syn",
            "parent_id": "domain:syn", "parent_name": "Synthetic", "x": 0, "y": 0, "size": 1}
    graph = {**MAP_GRAPH, "assets": {"nodes": [node], "truncated": False, "edges": []}, "node_count": 2}
    _update(rig, "DELETE FROM map_snapshots WHERE run_id = :r", {"r": RUN_A})
    rig.warehouse.insert("map_snapshots", run_id=RUN_A, scope="run", created_at="2026-11-01T10:00:00+00:00",
                         graph_json=json.dumps({"schema_version": 1, "reason": None, "graph": graph, "questions": [
                             {"question_id": "q1", "path_ids": [f"table:{SECRET}"], "missing_ids": []}]}))


# --- the edges, one by one --------------------------------------------------------------------------------------------


@pytest.fixture
def non_owner(monkeypatch):
    monkeypatch.setattr(redaction, "_owner_view", lambda settings, run_id, viewer: (False, True))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != SECRET)
    return redaction.Redactor(None, RUN_A, None)


def test_with_no_run_detail_a_non_owners_report_is_withheld(non_owner):
    report = RunReport(run_id=RUN_A, status="succeeded", report=f"read {SECRET}", report_ref="/Volumes/x/report.md")
    shown = non_owner.report(report, None)
    assert (shown.report, shown.report_ref, shown.withheld) == (None, None, True)


def test_with_no_run_detail_a_non_owners_map_withholds_every_questions_path(non_owner):
    graph = RunMap.model_validate({"run_id": RUN_A, "scope": "run", "status": "ready", "reason": None,
                                   "graph": MAP_GRAPH, "questions": [
        {"question_id": "q2", "path_ids": ["n-open"], "missing_ids": ["n-x"]}]})
    shown = non_owner.run_map(graph, None)
    assert [(q.path_ids, q.missing_ids) for q in shown.questions] == [([], [])]


def test_a_redacted_repeats_error_keeps_its_code_and_withholds_genie_ones_text(rig):  # noqa: F811
    _secret_everywhere(rig)
    body = rig.get(f"/runs/{RUN_A}/questions/q1", headers=MEMBER).json()
    assert body["redaction"] is not None
    (failed,) = [r for r in body["repeats"] if r["status"] == "error"]
    assert failed["error"]["code"] == "query_failed" and GENIE_TEXT not in json.dumps(body)


def test_the_recommendations_list_names_no_agent_only_redacted_questions_cite(rig):  # noqa: F811
    _secret_everywhere(rig)
    body = rig.get(f"/runs/{RUN_A}/recommendations", headers=MEMBER).json()
    assert AGENT not in body.get("agent_names", {}) and AGENT_NAME not in json.dumps(body)


def test_the_callers_run_verdicts_leave_out_an_answer_redacted_for_them(rig, monkeypatch):  # noqa: F811
    _secret_everywhere(rig)
    monkeypatch.setattr(live, "principal_id", lambda token: "4242")
    monkeypatch.setattr(live, "_current_default", lambda **kw: VerdictState(verdict="right", assessment_id="a-1"))
    body = rig.get(f"/runs/{RUN_A}/verdicts", headers=MEMBER).json()
    refs = [v["ref"] for v in body["verdicts"]]
    assert f"{RUN_A}:q2:1" in refs and not [r for r in refs if ":q1:" in r]


# --- the guard: the whole run-scoped surface ----------------------------------------------------------------------------

PATH_VALUES = {"run_id": RUN_A, "question_id": "q1"}
QUERY_VALUES = {"scope": "run", "with": OTHER_RUN}


def _run_scoped_gets() -> list[APIRoute]:
    return [r for r in router.routes if isinstance(r, APIRoute) and "GET" in r.methods
            and ("{run_id}" in r.path or "{recommendation_id}" in r.path)]


def test_every_run_scoped_get_shows_a_non_owner_neither_the_secret_asset_nor_the_secret_agent(rig, monkeypatch):  # noqa: F811
    _secret_everywhere(rig)
    monkeypatch.setattr(live, "principal_id", lambda token: "4242")
    monkeypatch.setattr(live, "_current_default", lambda **kw: VerdictState(verdict="right", assessment_id="a-1"))
    rec = next(r["recommendation_id"] for r in rig.warehouse.rows("recommendations")
               if json.loads(r["expected_effect_json"])["question_ids"] == ["q1"])
    values = {**PATH_VALUES, "recommendation_id": rec}
    rig.client.raise_server_exceptions = False
    routes = _run_scoped_gets()
    assert len(routes) >= 10  # the surface, so a filter that matched nothing can't pass
    served = []
    for route in routes:
        names = re.findall(r"{(\w+)}", route.path)
        missing = [n for n in names if n not in values]
        assert not missing, f"{route.path}: give the guard a value for {missing}"
        path = route.path
        for n in names:
            path = path.replace("{" + n + "}", values[n])
        query = {}
        for param in route.dependant.query_params:
            if param.field_info.is_required():
                assert param.alias in QUERY_VALUES, f"{route.path}: give the guard a value for ?{param.alias}"
                query[param.alias] = QUERY_VALUES[param.alias]
        response = rig.client.get(path, params=query, headers=MEMBER)
        assert SECRET not in response.text and AGENT_NAME not in response.text, (route.path, response.status_code)
        served.append((route.path, response.status_code))
    ok = [p for p, status in served if status == 200]
    assert len(ok) >= 10, served  # most of the surface answered, so the check above read real bodies
