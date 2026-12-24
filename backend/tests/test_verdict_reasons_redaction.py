"""api 1.232's verdict reasons name what the answer reached and the expected sources, so a question withheld from a
viewer (it cites an asset they can't read) withholds them too. The rig's fake warehouse; synthetic rows."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_run

AGENT = "0123456789abcdef0123456789abcdef"
MV = "main.flights.flight_operations"


def _score(check, outcome, *, repeat, reason=None, evidence=None):
    return dict(run_id=RUN_A, question_id="q1", repeat=repeat, check_id=check, outcome=outcome, reason=reason,
                grader_kind="exact", probability=None, grader_ref=None,
                evidence_json=json.dumps(evidence) if evidence is not None else None, trace_id=None,
                persona="base", turn=None)


def _seed(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Flights in 2025?",
              persona="default", expectations_json=json.dumps({
                  "schema_version": 1, "expected_facts": ["1,407,647"],
                  "expected_sources": [{"kind": "agent", "ref": AGENT, "name": "Flight Operations"}]}))
    route = {"route_differs": {"handed_to": [], "expected": [f"genie_agent:{AGENT}"],
                               "reached": [f"table_or_metric_view:{MV}"]}}
    for repeat in (0, 1):
        wh.insert("scores", **_score("facts_match", "pass", repeat=repeat))
        wh.insert("scores", **_score("route_match", "fail", repeat=repeat, reason="route_differs", evidence=route))
    wh.insert("observations", run_id=RUN_A, question_id="q1", repeat=1, status="completed", latency_ms=900,
              observation=json.dumps({"schema_version": 1, "run_id": RUN_A, "question_id": "q1", "repeat": 1,
                                      "status": "completed", "final_answer": "1,407,647 flights.",
                                      "citations": [{"kind": "table_or_metric_view", "ref": MV, "label": "flights"}]}),
              created_at="2026-12-05T10:00:00+00:00", persona="base", turn=None)


def test_a_withheld_question_withholds_its_verdict_reasons(g1e, monkeypatch):  # noqa: F811
    from backend.services import genie_one_eval_redaction as redaction

    _seed(g1e)
    monkeypatch.setattr(results, "_uc_kind", lambda ref: "metric_view")
    detail = results.question_detail(load_settings(), RUN_A, "q1")
    assert [r.check_id for r in detail.verdict_reasons or []] == ["route_match"]
    assert f"the metric view {MV}" in detail.verdict_reasons[0].text
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, False))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != MV)
    shown = redaction.Redactor(load_settings(), RUN_A, None).question_detail(detail)
    assert shown.redaction is not None and shown.verdict_reasons is None
