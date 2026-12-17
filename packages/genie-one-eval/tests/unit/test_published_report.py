"""One recorded publication, even if the grade-time inputs have since changed."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest
from genie_one_eval.contracts.recommendation import recommendation_id
from genie_one_eval.report import markdown
from genie_one_eval.rules.publication_proofs import matching_proposals
from genie_one_eval.rules.published_results import (
    build_publication,
    verify_publication_integrity,
)

from .test_publication_v2 import _inputs
from .test_published_results import T0, _obs, _q, _run
from .test_wi_m2_12_report import COST, RUN, diag, rec, report, score


def _case(*, confidence="Likely", second=False):
    run = _run(RUN, repeats=1)
    ids = ["q1", "q2"] if second else ["q1"]
    questions = [_q(RUN, q, {"reference_sql": "SELECT 8"}) for q in ids]
    observations = [_obs(RUN, q) for q in ids]
    scores = [score(q, "rows_match", "fail", reason="rows_differ") for q in ids]
    diagnoses = [diag(q) for q in ids]
    recommendations = [rec(["q1"], confidence)]
    if second:
        target = "table:main.synthetic.second"
        diagnoses[1] = diag("q2", asset=target)
        recommendations.append(rec(["q2"], "Possible").model_copy(update={
            "target_ref": target, "recommendation_id": recommendation_id(RUN, "page", target, "missing_context"),
        }))
    published = build_publication(
        run=run, questions=questions, scores=scores, observations=observations, diagnoses=diagnoses,
        recommendations=recommendations, published_at=T0, status="succeeded",
    )
    return {
        "run": run, "questions": ids, "repeats": 1, "observations": observations, "scores": scores,
        "diagnoses": diagnoses, "recommendations": recommendations, "cost": COST,
        "answer_checks": dict.fromkeys(ids, "rows_match"), "judge_trusted": True, "published": published,
    }


@pytest.mark.parametrize(("original", "replacement", "percent"), [
    ("Likely", "Possible", "100%"), ("Possible", "Likely", "0%"),
])
def test_wi_m2_12_publication_owns_confidence_not_a_reused_proposal_id(original, replacement, percent):
    args = _case(confidence=original)
    args["proposal_records"] = [r.to_row() for r in args["recommendations"]]
    first = markdown.render(**args)
    assert f"| Fix confidence | {percent} | 1 of 1 evaluable |" in first
    assert "`q1`" in first.split("### Placed diagnoses with fixes")[1].split("###")[0]
    assert f"Recommendation: {original}." in first
    for later in ([rec(["q1"], replacement, owner_ref="later-owner")], []):
        assert markdown.render(**(args | {"recommendations": later})) == first


def test_wi_m2_12_mixed_confidence_cannot_be_attributed_from_v1_membership():
    args = _case(second=True)
    pub = args["published"]
    rows = []
    for r in pub.question_rows:
        evidence = json.loads(r["evidence_refs_json"])
        evidence.pop("proposal_proofs", None)
        rows.append(dict(r, evidence_refs_json=json.dumps(dict(evidence, schema_version=1))))
    args["published"] = replace(pub, schema_version=1, question_rows=tuple(rows))
    text = markdown.render(**args)
    assert "| Fix confidence | 50% | 2 of 2 evaluable |" in text
    placed = text.split("### Placed diagnoses with fixes")[1].split("###")[0]
    assert "`q1`" in placed and "`q2`" in placed
    assert "Likely" not in placed and "Possible" not in placed
    assert "confidence unavailable" in placed


def test_report_v2_uses_recorded_mixed_confidence_without_live_proposals():
    args = _case(second=True)
    args["proposal_records"] = [r.to_row() for r in args["recommendations"]]
    text = markdown.render(**(args | {"recommendations": []}))
    placed = text.split("### Placed diagnoses with fixes")[1].split("###")[0]
    assert "Recommendation: Likely." in placed and "Recommendation: Possible." in placed


@pytest.mark.parametrize("missing", ["a", "b", "proposal", "original_content"])
def test_wi_ux2_07_report_withholds_unproven_proposals_across_merged_members(missing):
    args = _inputs()
    args["observations"] = [o for o in args["observations"] if o.question_id != missing]
    pub = build_publication(**args)
    if missing == "proposal":
        args["recommendations"].pop(0)
    if missing == "original_content":
        args["recommendations"][0] = rec(["a", "b"], "Possible")
    assert matching_proposals(pub.question_rows, [r.to_row() for r in args["recommendations"]]) is None
    text = markdown.render(
        run=args["run"], questions=list("abcd"), repeats=1, observations=args["observations"],
        scores=args["scores"], diagnoses=args["diagnoses"], recommendations=args["recommendations"],
        cost=COST, answer_checks=dict.fromkeys("abcd", "rows_match"), judge_trusted=True, published=pub,
    )
    placed = text.split("### Placed diagnoses with fixes")[1].split("###")[0]
    review = text.split("### Failed checks needing review")[1].split("###")[0]
    assert not any(f"`{qid}`" in placed for qid in "abc")
    assert all(f"`{qid}`" in review for qid in "abc")
    assert "Recommendation:" not in review and "`rows_match`" in review
    assert "| Fix confidence | Unavailable |" in text


@pytest.mark.parametrize("changed", ["diagnosis", "history", "observation", "membership"])
def test_wi_m2_12_published_details_ignore_drifted_rows(changed):
    args = _case()
    first = markdown.render(**args)
    updates = {
        "diagnosis": {"diagnoses": [diag("q1", "wrong_agent", reason="Different asset.")]},
        "history": {"scores": [score("q1", "earlier_conversation", "fail", repeat=1)]},
        "observation": {"observations": []},
        "membership": {"questions": ["q1", "late"]},
    }
    assert markdown.render(**(args | updates[changed])) == first
    assert "| context | 1 |" in first and "context / comments" not in first
    assert "Answers citing an earlier conversation: 0." in first
    assert "finance-curators" not in first


def test_wi_m2_12_report_separates_unchecked_answer_from_failed_supporting_claims():
    args = _case()
    args["published"] = build_publication(
        run=args["run"], questions=[_q(RUN, "q1", {})],
        scores=[score("q1", "groundedness", "fail", kind="ai")],
        observations=args["observations"], diagnoses=[], recommendations=[], published_at=T0, status="succeeded",
    )
    text = markdown.render(**args)
    assert "`groundedness`" in text and "`no_ground_truth`" in text
    assert "no rule placed it" not in text
    assert "No placed misses." in text


def test_wi_m2_12_legacy_diagnosis_without_proposal_is_review_only():
    text = report(diagnoses=[diag("q-2")], recommendations=[])
    assert "`q-2`" not in text.split("### Placed diagnoses with fixes")[1].split("###")[0]
    review = text.split("### Failed checks needing review")[1].split("###")[0]
    assert "`q-2`" in review and "Recommendation: no recommendation." in review
    assert "no rule placed it" not in review


@pytest.mark.parametrize("published", [False, True])
def test_wi_m2_12_secondary_failure_not_a_measure_and_advisory_is_not_a_miss(published):
    args = _case(second=True)
    scores = [score(q, "rows_match", "pass") for q in args["questions"]]
    scores.extend([score("q1", "groundedness", "fail", kind="ai"), score("q2", "scope_match", "fail")])
    args.update(diagnoses=[], recommendations=[], scores=scores, published=None)
    if published:
        args["published"] = build_publication(
            run=args["run"], questions=[_q(RUN, q, {"reference_sql": "SELECT 8"}) for q in args["questions"]],
            scores=scores, observations=args["observations"], diagnoses=[], recommendations=[],
            published_at=T0, status="succeeded",
        )
    review = markdown.render(**args).split("### Failed checks needing review")[1].split("###")[0]
    assert "`q1`" in review and "`groundedness`" in review
    assert "`q2`" not in review


@pytest.mark.parametrize(("field", "invalid"), [("held_out", None), ("incomplete", None), ("counts_in_accuracy", 2)])
def test_publication_flags_cannot_be_coerced_into_an_apparently_valid_publication(field, invalid):
    args = _case()
    pub = args["published"]
    run = args["run"] | {"publication_id": pub.publication_id, "publication_meta_json": pub.meta_json,
                         "publication_required_version": pub.schema_version}
    assert not verify_publication_integrity(run, [pub.question_rows[0] | {field: invalid}], pub.measure_rows)[0]


def test_publication_integrity_checks_input_digest_against_publication_id():
    args = _case()
    pub = args["published"]
    run = args["run"] | {"publication_id": pub.publication_id, "publication_meta_json": pub.meta_json,
                         "publication_required_version": pub.schema_version}
    assert verify_publication_integrity(run, pub.question_rows, pub.measure_rows) == (True, None)
    run["publication_meta_json"] = json.dumps(json.loads(pub.meta_json) | {"input_digest": "a" * 64})
    assert verify_publication_integrity(run, pub.question_rows, pub.measure_rows) == (False, "publication_id_mismatch")


def test_report_missing_grade_identifies_the_question_without_claiming_no_ground_truth():
    args = _case()
    pub = build_publication(
        run=args["run"], questions=[_q(RUN, "q1", {"reference_sql": "SELECT 8"})],
        observations=args["observations"], scores=[], diagnoses=[], recommendations=[], published_at=T0, status="succeeded",
    )
    text = markdown.render(**(args | {"published": pub}))
    assert "`q1`: incomplete grading evidence" in text
    assert "`no_ground_truth`" not in text
    assert "no_miss" not in text and "no_rule" not in text


@pytest.mark.parametrize("change", [{"publication_required_version": 1}, {"publication_required_version": True},
                                    {"status": "running"}, {"status": "cancelled"}, {"status": "partial"}])
def test_commit_requires_supported_marker_and_consistent_final_status(change):
    args = _case()
    pub = args["published"]
    run = args["run"] | {"publication_id": pub.publication_id, "publication_meta_json": pub.meta_json,
                         "publication_required_version": pub.schema_version}
    assert verify_publication_integrity(run, pub.question_rows, pub.measure_rows) == (True, None)
    assert not verify_publication_integrity(run | change, pub.question_rows, pub.measure_rows)[0]
