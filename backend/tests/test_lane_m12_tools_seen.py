"""GET /tools-seen lists the (service, tool) pairs Genie One called in the caller's own runs, read from
the stored observations' genie_one_tool_calls, so a person picks expected tools from real names. Another person's
run is never read. Synthetic data only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture

MINE, MY_CHAT, THEIRS = ("00000000-0000-4000-8000-0000000000c" + c for c in "123")


def _call(tool, service="finance-mcp"):
    return {"service": service, "tool": tool, "latency_ms": 5, "status": "ok", "at": None, "source": "gateway"}


def _seed(rig):
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER is in it
    w = rig.warehouse
    w.create_runs_table()
    w.create_job_tables()
    for run_id, who, started in ((MINE, "member@example.com", "2026-12-04T10:00:00+00:00"),
                                 (MY_CHAT, "member@example.com", "2026-12-05T09:00:00+00:00"),
                                 (THEIRS, "other@example.com", "2026-12-05T08:00:00+00:00")):
        w.insert("runs", run_id=run_id, question_set_ref="ref", question_set_version="e3b0" * 16, status="succeeded",
                 phase="publish", triggered_by=who, eval_identity="app", repeats=1, started_at=started)

    def obs(run_id, qid, calls):
        doc = {"run_id": run_id, "question_id": qid, "repeat": 1, "genie_one_tool_calls": calls}
        w.insert("observations", run_id=run_id, question_id=qid, repeat=1, status="completed", latency_ms=1,
                 observation=json.dumps(doc), created_at="2026-12-05T09:00:00+00:00", persona=None)

    obs(MINE, "q1", [_call("lookup_revenue"), _call("lookup_revenue"), _call("uc_search", service="genie-one")])
    obs(MINE, "q2", None)  # the join pending: no calls yet
    obs(MY_CHAT, "c1", [_call("lookup_revenue"), _call("unrecognised", service="unrecognised")])
    obs(THEIRS, "t1", [_call("secret_tool", service="their-mcp")])


def test_m12_the_list_holds_the_callers_own_tools_most_called_first_and_never_another_persons(g1e):
    _seed(g1e)
    response = g1e.client.get("/api/genie-one-eval/tools-seen", headers=MEMBER)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["tools"] == [{"service": "finance-mcp", "tool": "lookup_revenue", "calls": 3, "runs": 2},
                             {"service": "genie-one", "tool": "uc_search", "calls": 1, "runs": 1}]
    assert body["runs_read"] == 2
    assert "secret_tool" not in response.text and "unrecognised" not in response.text


def test_m12_q_filters_by_either_name_and_limit_caps_the_list(g1e):
    _seed(g1e)
    filtered = g1e.client.get("/api/genie-one-eval/tools-seen?q=UC_", headers=MEMBER).json()
    assert [t["tool"] for t in filtered["tools"]] == ["uc_search"]
    by_server = g1e.client.get("/api/genie-one-eval/tools-seen?q=finance", headers=MEMBER).json()
    assert [t["tool"] for t in by_server["tools"]] == ["lookup_revenue"]
    capped = g1e.client.get("/api/genie-one-eval/tools-seen?limit=1", headers=MEMBER).json()
    assert len(capped["tools"]) == 1


def test_m12_someone_with_no_runs_gets_an_empty_list(g1e):
    _seed(g1e)
    body = g1e.client.get("/api/genie-one-eval/tools-seen",
                          headers={**MEMBER, "X-Forwarded-Email": "nobody@example.com"}).json()
    assert body == {"tools": [], "runs_read": 0}


def test_m12_an_observation_whose_calls_cant_be_read_is_skipped(g1e):
    _seed(g1e)
    g1e.warehouse.insert("observations", run_id=MINE, question_id="q3", repeat=1, status="completed", latency_ms=1,
                         observation='{"genie_one_tool_calls": "not a list"}', created_at="2026-12-05T09:00:00+00:00",
                         persona=None)
    response = g1e.client.get("/api/genie-one-eval/tools-seen", headers=MEMBER)
    assert response.status_code == 200
    assert response.json()["tools"][0]["calls"] == 3
