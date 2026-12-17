"""UC 1.86: independently checked content, member and exact before/after pins."""

import hashlib
import json
from dataclasses import replace
from datetime import timedelta
from uuid import UUID

import pytest
from genie_one_eval.contracts.recommendation import recommendation_id
from genie_one_eval.pipeline import RunConfig, build_services, run_phase
from genie_one_eval.rules import published_results as publication
from genie_one_eval.rules.proposal import proposal_hash
from genie_one_eval.store.publication import (
    PublicationConflictError,
    PublicationError,
    read_committed_publication,
    stage_and_verify_publication,
)
from hypothesis import given
from hypothesis import strategies as st

from .test_publication_recovery import _setup_run
from .test_published_results import T0, T1, _measure, _obs, _q, _qrow, _run
from .test_wi_m2_12_report import RUN, diag, rec, score


def _inputs():
    ids = ["a", "b", "c", "d"]
    second = "table:main.synthetic.other"
    possible = rec(["c"], "Possible").model_copy(update={
        "target_ref": second, "recommendation_id": recommendation_id(RUN, "page", second, "missing_context"),
    })
    return {"run": _run(RUN, repeats=1), "questions": [_q(RUN, q, {"reference_sql": "SELECT 1"}) for q in ids],
                "observations": [_obs(RUN, q) for q in ids],
                "scores": [score(q, "rows_match", "fail", reason="rows_differ") for q in ids],
                "diagnoses": [diag("a"), diag("b"), diag("c", asset=second), diag("d")],
                "recommendations": [rec(["a", "b"]), possible], "published_at": T0, "status": "succeeded"}


def _header(pub):
    return {"run_id": pub.run_id, "publication_required_version": pub.schema_version, "status": "succeeded",
            "publication_id": pub.publication_id, "publication_meta_json": pub.meta_json}


def test_v2_proof_binds_content_and_mixed_member_confidence():
    args = _inputs()
    pub = publication.build_publication(**args)
    assert pub.schema_version == 2 and json.loads(pub.meta_json)["verification_proofs"] == []
    measure = _measure(pub, "overall", "fix_confidence")
    assert (measure["numerator"], measure["denominator"]) == (2, 4)
    assert publication.published_failures(measure, {r["question_id"]: r for r in pub.question_rows}) == ["c", "d"]
    first, second = args["recommendations"]
    for qid, record in zip("abc", [first, first, second], strict=True):
        evidence = json.loads(_qrow(pub, qid)["evidence_refs_json"])
        row = record.to_row()
        fields = ("run_id", "recommendation_id", "lever", "action", "target_ref", "owner_role", "owner_ref",
                  "proposed_content", "confidence", "reach", "verification_status", "evidence_json",
                  "expected_effect_json", "prerequisites_json")
        encoded = ":".join(hashlib.sha256(row[k].encode()).hexdigest() for k in fields)
        assert evidence["schema_version"] == 2
        assert evidence["proposal_proofs"] == [{
            "recommendation_id": record.recommendation_id, "proposal_hash": proposal_hash(row),
            "content_hash": hashlib.sha256(encoded.encode()).hexdigest(), "confidence": record.confidence,
            "eligible": True,
        }]
        assert record.owner_ref not in json.dumps(evidence) and record.proposed_content not in json.dumps(evidence)
    assert publication.verify_publication_integrity(_header(pub), pub.question_rows, pub.measure_rows) == (True, None)
    for key in ("questions", "observations", "scores", "diagnoses", "recommendations"):
        args[key].reverse()
    assert publication.build_publication(**(args | {"published_at": T1})).publication_id == pub.publication_id


@given(st.text(min_size=1, max_size=24))
def test_v2_same_id_different_content_never_reuses_a_revision(suffix):
    args = _inputs()
    old = publication.build_publication(**args)
    first = args["recommendations"][0]
    args["recommendations"][0] = first.model_copy(update={"proposed_content": first.proposed_content + suffix})
    changed = publication.build_publication(**args)
    assert old.publication_id != changed.publication_id
    assert old.input_digest != changed.input_digest


def test_refusal_cannot_transfer_between_askers_or_merged_members():
    args = _inputs()
    refusal = score("a", "recommendation", "not_evaluable", reason="leakage")
    args["refusals"] = [dict(refusal, persona="buyer")]
    args["observations"].append(_obs(RUN, "a", persona="buyer"))
    pub = publication.build_publication(**args)
    base = json.loads(_qrow(pub, "a")["evidence_refs_json"])
    buyer = json.loads(_qrow(pub, "a", "persona:buyer")["evidence_refs_json"])
    assert base["refusal_reasons"] == [] and buyer["refusal_reasons"] == ["leakage"]
    assert buyer["proposal_proofs"] == [] and base["proposal_proofs"][0]["eligible"]
    args["refusals"] = [refusal]
    pub = publication.build_publication(**args)
    assert [json.loads(_qrow(pub, q)["evidence_refs_json"])["proposal_proofs"][0]["eligible"]
            for q in "ab"] == [False, True]


@pytest.mark.parametrize("defect", ["missing_question", "duplicate_id", "conflicting_members"])
def test_publication_cannot_discard_dangling_or_ambiguous_members(defect):
    args = _inputs()
    if defect == "missing_question":
        args["questions"].pop(1)
    elif defect == "duplicate_id":
        args["recommendations"].append(args["recommendations"][0])
    else:
        args["recommendations"][0].evidence.question_ids = ["a"]
    with pytest.raises(ValueError, match="proposal"):
        publication.build_publication(**args)


def test_proposal_with_ambiguous_json_membership_is_not_published():
    args = _inputs()
    row = args["recommendations"][0].to_row()
    row["expected_effect_json"] = '{"question_ids":["c"],' + row["expected_effect_json"][1:]
    args["recommendations"][0] = row
    with pytest.raises(ValueError, match="duplicate_field"):
        publication.build_publication(**args)


def test_v1_candidate_cannot_stage_on_a_v2_marker():
    engine, store, *_ = _setup_run(RUN)
    candidate = publication.build_publication(**_inputs())
    with pytest.raises(PublicationError):
        stage_and_verify_publication(store, replace(candidate, schema_version=1))
    assert not engine.table("question_evaluation_results").rows
    assert not engine.table("run_evaluation_results").rows


def test_legacy_verification_entry_cannot_write_an_unstaged_candidate():
    from genie_one_eval.verify.publish import verify

    engine, store, *_ = _setup_run(RUN)
    candidate = publication.build_publication(**_inputs())
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(RUN)["question_set_ref"], repeats=2)
    with pytest.raises(ValueError, match="publication"):
        verify(RUN, build_services(engine, store.files, cfg), "succeeded", published=candidate)
    assert not engine.table("verifications").rows


def test_v1_frozen_digest_stays_readable_but_never_rewritten():
    # Digests from 1df36ed05 for legacy-run with one question and no evidence; no V1 writer retained.
    pub = publication.build_publication(run={"run_id": "legacy-run"}, questions=[{"question_id": "q"}],
                                        scores=[], observations=[], diagnoses=[], recommendations=[],
                                        status="succeeded", published_at=T0)
    meta = json.loads(pub.meta_json)
    meta.pop("verification_proofs", None)
    meta.update(schema_version=1, input_digest="3db32dc0f857625ba752a3023f1968fab7bbcc494e028445db93523926eb5560",
                integrity_digest="2df514b30c31e65d514cca1d510f35def9d0d12971f0d08a7cca6fc11b912bfe")
    old = "6112a4748f589e228c5879546b861f83082c2f4b2adfd5051a45b5899e65282c"
    row = dict(pub.question_rows[0], publication_id=old)
    refs = json.loads(row["evidence_refs_json"])
    refs.pop("proposal_proofs", None)
    row["evidence_refs_json"] = json.dumps(dict(refs, schema_version=1), sort_keys=True)
    measures = [dict(m, publication_id=old) for m in pub.measure_rows]
    run = dict(_header(pub), publication_id=old, publication_required_version=1, publication_meta_json=json.dumps(meta))
    assert publication.verify_publication_integrity(run, [row], measures) == (True, None)
    engine, store, rid, *_ = _setup_run()
    store.update_run(rid, publication_required_version=1)
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(rid)["question_set_ref"], repeats=2)
    with pytest.raises(PublicationConflictError):
        run_phase("publish", rid, cfg, build_services(engine, store.files, cfg))
    assert store.get_run(rid)["publication_id"] is None


@pytest.mark.parametrize("fault", ["missing_marker", "duplicate_meta", "missing_list", "wrong_version"])
def test_v2_requires_unambiguous_headers_and_proofs(fault):
    pub = publication.build_publication(**_inputs())
    header = _header(pub)
    if fault == "missing_marker":
        del header["publication_required_version"]
    elif fault == "duplicate_meta":
        header["publication_meta_json"] = '{"verification_proofs":[{}],' + pub.meta_json[1:]
    else:
        meta = json.loads(pub.meta_json)
        if fault == "missing_list":
            del meta["verification_proofs"]
        else:
            meta["schema_version"] = 1
        header["publication_meta_json"] = json.dumps(meta)
    assert not publication.verify_publication_integrity(header, pub.question_rows, pub.measure_rows)[0]


@pytest.mark.parametrize("fault", ["holdout", "missing_attempt", "no_miss", "wrong_target", "guard", "wrong_asker"])
def test_v2_one_ineligible_member_withholds_the_whole_proposal(fault):
    from genie_one_eval.rules.publication_proofs import matching_proposals

    args = _inputs()
    if fault == "holdout":
        args["questions"][0] = _q(RUN, "a", {"reference_sql": "SELECT 1", "holdout": True})
    elif fault == "missing_attempt":
        args["observations"].pop(0)
    elif fault == "no_miss":
        args["scores"][0] = score("a", "rows_match", "pass")
    elif fault == "guard":
        args["questions"][0]["kind"] = "must_never_break"
    elif fault == "wrong_asker":
        args["questions"][0]["persona"] = "buyer"
    else:
        args["diagnoses"][0] = diag("a", asset="table:main.synthetic.other")
    pub = publication.build_publication(**args)
    assert not json.loads(_qrow(pub, "a")["evidence_refs_json"])["proposal_proofs"][0]["eligible"]
    assert matching_proposals(pub.question_rows, [r.to_row() for r in args["recommendations"]]) is None


def _published_pair(*, missing_attempt=False):
    engine, store, before_id, *_ = _setup_run(RUN)
    recommendation = rec(["q2"])
    store.replace_recommendations(before_id, [recommendation])
    store.replace_diagnoses(before_id, [diag("q2")])
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(before_id)["question_set_ref"], repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T0
    run_phase("publish", before_id, cfg, services)
    after_id = str(UUID(int=2, version=4))
    for name in ("runs", "questions", "observations", "scores"):
        rows = engine.table(name).rows
        for source in list(rows):
            if missing_attempt and name == "observations" and source["question_id"] == "q2" and int(source["repeat"]) == 2:
                continue
            row = dict(source, run_id=after_id)
            if name == "runs":
                row.update(publication_id=None, publication_meta_json=None, started_at=T1, finished_at=None,
                           phase="grade", status="running")
            if name == "observations":
                row["observation"] = json.dumps(dict(json.loads(row["observation"]), run_id=after_id))
            rows.append(row)
    engine.table("fix_applications").rows.append({
        "recommendation_id": recommendation.recommendation_id, "before_run_id": before_id,
        "proposal_hash": proposal_hash(recommendation.to_row()), "applied_by": "viewer",
        "applied_at": T0 + timedelta(minutes=5),
    })
    services.now = lambda: T1 + timedelta(minutes=8)
    run_phase("publish", after_id, cfg, services)
    return engine, store, before_id, after_id, services, cfg


def test_v2_partial_retest_cannot_verify_a_member_from_combined_scores_alone():
    engine, store, _, after, *_ = _published_pair(missing_attempt=True)
    committed = read_committed_publication(store, after)
    assert committed.source == "published"
    assert len(json.loads(_qrow(committed, "q2")["evidence_refs_json"])["attempts"]) == 1
    assert not json.loads(store.get_run(after)["publication_meta_json"])["verification_proofs"]
    assert not engine.table("verifications").rows


def test_v2_pipeline_pins_both_commits_and_retries_without_rewriting():
    engine, store, before, after, services, cfg = _published_pair()
    header = store.get_run(after)
    meta = json.loads(header["publication_meta_json"])
    pin, = meta["verification_proofs"]
    assert pin["before_publication_id"] == store.get_run(before)["publication_id"]
    assert pin["retest_publication_id"] == header["publication_id"]
    assert pin["before_run_id"] == before and pin["retest_run_id"] == after
    row, = engine.table("verifications").rows
    assert pin["result"] == row["result"] and pin["detail_hash"] == hashlib.sha256(row["detail_json"].encode()).hexdigest()
    assert read_committed_publication(store, after).source == "published"
    services.now = lambda: T1 + timedelta(days=1)
    run_phase("publish", after, cfg, services)
    assert store.get_run(after) == header
    for key in ("before_publication_id", "retest_publication_id", "proposal_hash", "detail_hash", "breaks_hash"):
        changed = dict(meta, verification_proofs=[dict(pin, **{key: "e" * 64})])
        run = dict(header, publication_meta_json=json.dumps(changed))
        assert not publication.verify_publication_integrity(
            run, store.question_evaluation_results(after), store.run_evaluation_results(after))[0]
