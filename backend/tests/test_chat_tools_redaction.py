"""the Chat agent's reads of a run go through the one Redactor, as the routes' do, with the
chat's caller as viewer. A non-owner's run results, question detail and fixes come back redacted, the unreadable asset
named nowhere; an owner's come back whole. The Redactor itself is the real one: only its two inputs (the owner check
and the caller's read check per asset) are stood in for."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from backend.models import (
    CheckOutcome, Citation, LeverGroup, ObservationView, OwnerGroup, QuestionDetail, QuestionGroundTruth, QuestionResult,
    Recommendation, RepeatResult, RunDetail, RunRecommendations, RunSummary,
)
from backend.services import genie_one_eval_redaction as redaction
from backend.services.genie_one_eval_chat import tools
from genie_one_eval.scope_ownership import Viewer

RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
SECRET = "main.hr.salaries"
OWNER = Viewer(user="owner@example.com", groups=frozenset(), is_admin=False)
OTHER = Viewer(user="other@example.com", groups=frozenset(), is_admin=False)


@pytest.fixture
def run(monkeypatch):
    s = SimpleNamespace(catalog="main", schema="genie_one_eval")
    monkeypatch.setattr(tools, "load_settings", lambda: s)
    # The Redactor's two inputs: who owns the run, and which assets the caller may read.
    monkeypatch.setattr(redaction, "_owner_view", lambda settings, run_id, viewer: (viewer is not None and viewer.user == OWNER.user, False))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != SECRET)
    secret = Citation.model_construct(kind="table_or_metric_view", ref=SECRET, label="hr.salaries", url="")
    q1 = QuestionResult.model_construct(
        question_id="q1", question="What is the average salary in engineering?", kind="target", outcome="pass",
        inconsistent=False, repeats_errored=0, personas=[],
        checks=[CheckOutcome.model_construct(check_id="rows_match", outcome="pass", reason=None, object=None)],
        repeats=[RepeatResult.model_construct(repeat=1, status="completed", error_code=None, deep_link=None, citations=[secret])],
        redaction=None)
    detail = RunDetail.model_construct(run=RunSummary.model_construct(run_id=RUN, status="succeeded", personas=[]),
                                       error=None, job_run_url=None, asks_failed=0, questions=[q1])
    question = QuestionDetail.model_construct(
        question_id="q1", not_evaluable_reason=None, reference=None, diagnosis=None, redaction=None, sources=None, checks=[],
        ground_truth=QuestionGroundTruth.model_construct(expected_answer="About $182,000 a year.", expected_facts=["182000"]),
        repeats=[ObservationView.model_construct(repeat=1, status="completed", final_answer="It is $182,000, from hr.salaries.",
                                                 citations=[secret], query_items=[], path=[], missing=[], path_reasons=[],
                                                 scores=[], handoff=None, error=None, deep_link=None, trace_id="t1")])
    rec = Recommendation.model_construct(
        recommendation_id="r1", action="Add a salary band note", lever="instruction", target_ref=SECRET,
        confidence="Likely", fix_state="proposed", proposed_content=f"Join {SECRET} on band_id.",
        evidence={"items": [{"detail": f"{SECRET} was read"}]}, expected_effect={"question_ids": ["q1"]}, open_asset_url=None)
    recs = RunRecommendations.model_construct(
        run_id=RUN, status="succeeded", ready=True, agent_names={},
        groups=[OwnerGroup.model_construct(owner_role="space_owner", owner_ref="o", levers=[
            LeverGroup.model_construct(lever="instruction", recommendations=[rec])])])
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id, *a: detail)
    monkeypatch.setattr(tools.results, "question_detail", lambda s, run_id, qid, *a: question)
    monkeypatch.setattr(tools.results, "run_recommendations", lambda s, run_id, *a: recs)


def _says(out) -> str:
    return json.dumps(out, default=str)


def test_a_non_owner_s_run_results_are_redacted_and_name_the_asset_nowhere(run):
    out = tools.run("run_results", {"run_id": RUN}, OTHER)

    q = out["questions"][0]
    assert q.get("redacted")
    assert "answers" not in q and "expected_answer" not in q
    assert SECRET not in _says(out) and "hr.salaries" not in _says(out) and "182,000" not in _says(out)


def test_a_non_owner_s_question_detail_is_redacted_with_its_ground_truth(run):
    out = tools._question_detail(RUN, "q1", OTHER)

    assert "182" not in _says(out) and SECRET not in _says(out)
    assert "expected_answer" not in out


def test_a_non_owner_s_fixes_withhold_what_a_redacted_question_s_fix_proposes(run):
    out = tools.run("run_fixes", {"run_id": RUN}, OTHER)

    assert out["owners"], "the fix is listed, withheld"
    assert SECRET not in _says(out)


def test_no_viewer_is_treated_as_a_non_owner(run):
    assert SECRET not in _says(tools.run("run_results", {"run_id": RUN}))
    assert SECRET not in _says(tools.run("run_fixes", {"run_id": RUN}))


def test_an_owner_sees_the_run_whole(run):
    results = tools.run("run_results", {"run_id": RUN}, OWNER)
    fixes = tools.run("run_fixes", {"run_id": RUN}, OWNER)

    assert results["questions"][0].get("redacted") is None
    assert results["questions"][0]["expected_answer"] == "About $182,000 a year."
    assert SECRET in _says(fixes)
