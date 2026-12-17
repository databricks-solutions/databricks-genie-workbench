"""(review of F-104's view-time redaction, 22.3, 22.5): surfaces that showed a redacted
question's answer, its assets or its trace to a viewer who isn't an owner, each closed by the one rule. 's
rig (test_wi_m3_22_5_view_redaction): q1 cites an asset the viewer can't read, q2 one they can. Synthetic only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import MEMBER, RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests.test_wi_m3_22_5_view_redaction import SECRET, redaction_rec, rig  # noqa: F401 (the fixture)

FIX_TEXT = "ALTER TABLE syn_secret_fix COMMENT 'the redacted fix'"
EXPECTED = "SYN-EXPECTED: salaries rose 12%"
TRACE = "tr-syn-redacted-q1"


def _update(rig, sql: str, params: dict) -> None:  # noqa: F811
    with rig.warehouse.lock:
        rig.warehouse.db.execute(sql, params)
        rig.warehouse.db.commit()


def _traced_q1(rig) -> None:  # noqa: F811
    """q1's stored answer carries a trace, and its questions row the expected answer the run asked with."""
    row = next(r for r in rig.warehouse.rows("observations") if r["question_id"] == "q1")
    doc = {**json.loads(row["observation"]), "trace_id": TRACE, "trace_status": "ok"}
    _update(rig, "UPDATE observations SET observation = :o WHERE question_id = 'q1'", {"o": json.dumps(doc)})
    _update(rig, "UPDATE questions SET expectations_json = :e WHERE question_id = 'q1'",
            {"e": json.dumps({"schema_version": 1, "reference_sql": "SELECT 1", "expected_answer": EXPECTED})})


def test_the_recommendations_list_withholds_a_redacted_questions_fix_as_its_artifact_is(rig):  # noqa: F811
    from backend.tests._g1e_m2_fixtures import insert_recommendation

    insert_recommendation(rig.warehouse, RUN_A, lever="comment", action="extend_comment",
                          target_ref=f"table:{SECRET}", category="vague_context", owner_role="source_owner",
                          owner_ref="owners", question_ids=["q1"], content=FIX_TEXT)
    open_rec = redaction_rec(rig, ["q2"])
    response = rig.get(f"/runs/{RUN_A}/recommendations", headers=MEMBER)
    assert response.status_code == 200, response.text
    text = json.dumps(response.json())
    assert FIX_TEXT not in text and SECRET not in text  # neither the fix nor the asset it targets
    assert open_rec in text  # a fix for a readable question still shows


def test_a_redacted_question_withholds_its_expected_answer_and_its_trace(rig):  # noqa: F811
    _traced_q1(rig)
    body = rig.get(f"/runs/{RUN_A}/questions/q1", headers=MEMBER).json()
    assert body["redaction"] is not None
    text = json.dumps(body)
    assert EXPECTED not in text  # the ground truth is the answer's content
    assert TRACE not in text  # the trace holds the whole answer


def test_a_redacted_questions_persona_verdicts_withhold_their_ground_truth_and_objects(monkeypatch):
    """The run detail's other personas' verdicts on a redacted question: their expected answer and sources, and a
    check's unreadable object, are the question's content too."""
    from backend.models import CheckOutcome, Citation, PersonaExpected, PersonaVerdict, QuestionResult, RepeatResult
    from backend.services import genie_one_eval_redaction as redaction

    monkeypatch.setattr(redaction, "_owner_view", lambda settings, run_id, viewer: (False, True))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != SECRET)
    check = CheckOutcome(check_id="rows_match", outcome="fail", reason="reference_no_access", object=SECRET)
    persona = PersonaVerdict(persona="finance", outcome="fail", checks=[check], expect="answer",
                             cant_tell=[{"asset": SECRET, "reason": "grants_unreadable"}],  # PX2 (api 1.209)
                             expected=PersonaExpected(expected_answer=EXPECTED, expected_facts=[EXPECTED],
                                                      expected_sources=[{"kind": "table_or_metric_view",
                                                                         "ref": SECRET, "label": None}]))
    q = QuestionResult(question_id="q1", question="Question q1?", kind="target", outcome="fail", inconsistent=False,
                       repeats_errored=0, checks=[check], personas=[persona],
                       repeats=[RepeatResult(repeat=1, status="completed", error_code=None, deep_link=None,
                                             citations=[Citation(kind="table_or_metric_view", ref=SECRET,
                                                                 label="salaries", url="https://example.com/t")])])
    shown = redaction.Redactor(None, RUN_A, None).question_result(q)
    assert shown.redaction is not None
    text = shown.model_dump_json()
    assert EXPECTED not in text and SECRET not in text
    assert [p.persona for p in shown.personas] == ["finance"]  # who else asked still shows, never what they got


def test_a_non_owner_cant_grade_a_redacted_answer_and_so_cant_keep_it(rig, monkeypatch):  # noqa: F811
    _traced_q1(rig)
    monkeypatch.setattr(live, "principal_id", lambda token: "4242")
    refused = rig.post(f"/ask/{RUN_A}:q1:1/verdict", json={"verdict": "right"}, headers=MEMBER)
    assert refused.status_code == 404  # before any MLflow read: the answer is redacted for this caller
    with pytest.raises(drafts.DraftError) as kept:
        drafts.accept_resolver(load_settings(), "t0ken")(f"{RUN_A}:q1:1")
    assert kept.value.status == 404  # accept_answer can't copy the redacted answer into the caller's draft
