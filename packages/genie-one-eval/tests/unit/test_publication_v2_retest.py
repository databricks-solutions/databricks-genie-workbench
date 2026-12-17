"""A marked, explicit RT-1 retest through the real publisher and offline SQL store."""

import json
from datetime import timedelta

import pytest
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.pipeline import RunConfig, build_services, run_phase
from genie_one_eval.report import markdown
from genie_one_eval.rules.proposal import proposal_hash
from genie_one_eval.rules.publication_proofs import matches_verification
from genie_one_eval.rules.review import REVIEW_HASH, REVIEW_REF
from genie_one_eval.store import ensure_tables
from genie_one_eval.store.ddl import (
    FIX_APPLICATIONS,
    QUESTION_EVALUATION_RESULTS,
    QUESTIONS,
    RUN_EVALUATION_RESULTS,
    VERIFICATIONS,
)
from genie_one_eval.store.fake import FakeFiles, FakeSqlEngine
from genie_one_eval.store.publication import (
    PublicationError,
    read_committed_publication,
)
from genie_one_eval.verify.publish import run_readings

from .seeded_defects import RUN as BEFORE
from .test_direct_publication import APPLIED, NET, SALES, VERSION, _freeze, _packet
from .test_eval_to_fix import replay
from .test_wi_m1_08_job_phases import RUN_2 as AFTER
from .test_wi_ux2_19_verify import T0

FINISH = T0 + timedelta(days=2, minutes=5)


def _pair(after=NET, *, missing_control=None, inferred_control=False, engine=None, crossed_baseline=False):
    engine = engine if engine is not None else FakeSqlEngine()
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml",
                    repeats=1, publication_writer_enabled=False)
    ensure_tables(engine, cfg.catalog, cfg.schema)
    services = build_services(engine, FakeFiles(), cfg)
    store = services.store
    first = _packet(SALES, n=4)
    proposal = _freeze(first)
    ids = proposal.expected_effect.question_ids
    diagnosis, = replay(SALES, "reference_right").diagnoses
    fix = {"recommendation_id": proposal.recommendation_id, "before_run_id": BEFORE,
           "applied_at": APPLIED.isoformat(), "question_ids": ids}
    for run, questions, scores, observations in (first, _packet(after, AFTER, n=4)):
        rid = run["run_id"]
        config = json.loads(run["config_json"])
        if rid == AFTER:
            config["retest"] = {"schema_version": 1, "target_version": VERSION, "fixes": [fix],
                                "recommendation_ids": [proposal.recommendation_id], "question_ids": ids,
                                "must_never_break_ref": None}
        store.create_run(run_id=rid, question_set_ref=cfg.question_set_ref, eval_identity="group",
                         triggered_by="tester", started_at=run["started_at"], config_json=json.dumps(config), repeats=1)
        store.update_run(rid, scope=run["scope"], question_set_version=VERSION, publication_required_version=2,
                         phase="grade", status="running")
        # Independent failures that stay wrong in the retest: Fisher's exact p = 1/70.
        for i in range(4):
            qid = f"control-{i}"
            override = {"key_strength": "corroborated"} if i == 0 and inferred_control else {}
            questions.append(questions[0].model_copy(update={"id": qid, **override}))
            observations.append(observations[0].model_copy(update={"question_id": qid, "trace_id": f"{rid}-{qid}"}))
            scores.append(Score(run_id=rid, question_id=qid, check_id="rows_match", repeat=0,
                                outcome="fail", reason="rows_differ", grader_kind="exact"))
        store.merge(QUESTIONS, [{"run_id": rid, "question_id": q.id, "kind": "target", "question": q.question,
                                 "expectations_json": json.dumps(q.expectations()), "persona": q.persona}
                                for q in questions])
        store.upsert_scores(scores)
        for obs in observations:
            if rid == missing_control and obs.question_id == "control-0":
                continue
            if crossed_baseline and rid == BEFORE and obs.question_id == "sale-0":
                obs = obs.model_copy(update={"run_as": "another-group"})
            store.upsert_observation(obs, created_at=obs.asked_at)
        if rid == BEFORE:
            store.replace_diagnoses(rid, [diagnosis.model_copy(update={"question_id": q}) for q in ids])
            store.replace_recommendations(rid, [proposal])
            services.now = lambda: T0
            run_phase("publish", BEFORE, cfg, services)
            store.merge(FIX_APPLICATIONS, [{"recommendation_id": proposal.recommendation_id, "before_run_id": BEFORE,
                                            "applied_by": "tester", "applied_at": APPLIED,
                                            "proposal_hash": proposal_hash(proposal.to_row())}])
    services.now = lambda: FINISH
    return services, cfg, proposal.recommendation_id


def _change_baseline(services, cfg):
    store = services.store
    old = store.get_run(BEFORE)["publication_id"]
    store.update_run(BEFORE, phase="grade", status="running")
    store.upsert_scores([Score(run_id=BEFORE, question_id="control-0", check_id="rows_match",
                               repeat=0, outcome="pass", grader_kind="exact")])
    run_phase("publish", BEFORE, cfg, services)
    assert store.get_run(BEFORE)["publication_id"] != old


def test_explicit_retest_uses_committed_baseline_and_replays_only_the_original_pair(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    # Mutable before scores no longer agree with the decision that was published.
    store.upsert_scores([Score(run_id=BEFORE, question_id="control-0", check_id="rows_match",
                               repeat=0, outcome="pass", grader_kind="exact")])
    run_phase("publish", AFTER, cfg, services)
    before, after = store.get_run(BEFORE), store.get_run(AFTER)
    pin, = json.loads(after["publication_meta_json"])["verification_proofs"]
    row, = store.verifications(rec)
    app, = store.fix_applications(rec)
    assert pin["before_publication_id"] == before["publication_id"]
    assert pin["retest_publication_id"] == after["publication_id"]
    assert matches_verification(row, app, before, after)
    assert (row["result"], row["improved"]) == ("verified", 4)
    detail = json.loads(row["detail_json"])
    assert detail["control"]["read"] == 4 and detail["direct"]["recovered"] == 4

    _change_baseline(services, cfg)
    assert not matches_verification(row, app, store.get_run(BEFORE), after)
    services.now = lambda: FINISH + timedelta(days=1)
    monkeypatch.setattr(store, "update_run", lambda *a, **kw: pytest.fail("second commit"))
    monkeypatch.setattr(store, "upsert_verifications", lambda rows: pytest.fail("rewrote verification"))
    monkeypatch.setattr(markdown, "write", lambda *a: pytest.fail("rewrote report"))
    run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER) == after and store.verifications(rec) == [row]


def _interrupt(services, cfg, monkeypatch, boundary):
    store = services.store

    def interrupt(*args, **kwargs):
        raise OSError("interrupted publication")

    with monkeypatch.context() as patch:
        if boundary == "measures":
            patch.setattr(store, "stage_run_measures", interrupt)
        elif boundary == "commit":
            patch.setattr("genie_one_eval.store.publication.commit_publication", interrupt)
        else:
            patch.setattr(markdown, "write", interrupt)
        with pytest.raises(OSError, match="interrupted publication"):
            run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["status"] == "failed"
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert not run_readings(store, AFTER)
    staged, = {r["publication_id"] for r in store.select(QUESTION_EVALUATION_RESULTS, run_id=AFTER)}
    services.now = lambda: FINISH + timedelta(hours=1)
    return staged


@pytest.mark.parametrize("boundary", ["measures", "report", "commit"])
def test_interrupted_retest_resumes_identical_staged_revision_once(monkeypatch, boundary):
    services, cfg, rec = _pair()
    store = services.store
    staged = _interrupt(services, cfg, monkeypatch, boundary)
    if boundary == "commit":
        assert store.verifications(rec) == []
        row, = store.select(VERIFICATIONS, retest_run_id=AFTER, publication_id=staged)
        assert not matches_verification(row, store.fix_applications(rec)[0], store.get_run(BEFORE), store.get_run(AFTER))
    else:
        assert store.verifications(rec) == []
    run_phase("publish", AFTER, cfg, services)
    after = store.get_run(AFTER)
    assert after["publication_id"] == staged
    assert after["status"] == "succeeded" and after["finished_at"] == services.now()
    for table in (QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS):
        assert {r["publication_id"] for r in store.select(table, run_id=AFTER)} == {staged}
    assert read_committed_publication(store, AFTER).source == "published"
    row, = store.verifications(rec)
    assert row["verified_at"] == FINISH
    assert matches_verification(row, store.fix_applications(rec)[0], store.get_run(BEFORE), after)


def test_interrupted_retest_cannot_rebase_on_a_different_baseline(monkeypatch):
    services, cfg, rec = _pair()
    staged = _interrupt(services, cfg, monkeypatch, "measures")
    _change_baseline(services, cfg)
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    store = services.store
    assert store.get_run(AFTER)["status"] == "failed"
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert store.verifications(rec) == []
    assert {r["publication_id"] for r in store.select(QUESTION_EVALUATION_RESULTS, run_id=AFTER)} == {staged}


@pytest.mark.parametrize("missing_control", [BEFORE, AFTER])
def test_combined_score_without_a_control_ask_cannot_prove_recovery(missing_control):
    services, cfg, rec = _pair(missing_control=missing_control)
    run_phase("publish", AFTER, cfg, services)
    row, = services.store.verifications(rec)
    assert row["result"] == "not_enough_evidence"
    assert json.loads(row["detail_json"])["control"]["read"] == 3


@pytest.mark.parametrize("fault", ["identity", "run_as", "trace_id", "missing_trace", "duplicate_trace"])
def test_a_crossed_group_or_trace_cannot_prove_recovery(fault):
    services, cfg, rec = _pair()
    store = services.store
    attempts = {o.question_id: o for o in store.observations(AFTER)}
    obs = attempts["sale-0"]
    patch = {
        "identity": {"identity": "another-id"}, "run_as": {"run_as": "another-group"},
        "trace_id": {"trace_id": "another-trace"}, "missing_trace": {"trace_id": None, "trace_status": None},
        "duplicate_trace": {"trace_id": attempts["sale-1"].trace_id},
    }[fault]
    store.upsert_observation(obs.model_copy(update=patch), created_at=obs.asked_at)
    run_phase("publish", AFTER, cfg, services)
    saved = read_committed_publication(store, AFTER)
    assert saved.source == "published"
    if fault in ("identity", "run_as"):
        member = next(q for q in saved.question_rows if q["question_id"] == "sale-0")
        assert member["answer_outcome"] is None and member["incomplete"] and not member["counts_in_accuracy"]
    assert not store.verifications(rec)
    assert json.loads(store.get_run(AFTER)["publication_meta_json"])["verification_proofs"] == []


@pytest.mark.parametrize("side", [BEFORE, AFTER])
@pytest.mark.parametrize("trace_owner", [BEFORE, AFTER])
def test_a_scripted_turn_cannot_share_a_comparison_trace(side, trace_owner):
    services, cfg, rec = _pair()
    store = services.store
    trace = next(o.trace_id for o in store.observations(trace_owner) if o.question_id == "sale-0")
    turn = store.observations(side)[0].model_copy(update={"turn": 1, "trace_id": trace, "question_id": "scripted"})
    store.upsert_observation(turn, created_at=turn.asked_at)
    assert store.scripted_turns(side)[0].trace_id == trace
    run_phase("publish", AFTER, cfg, services)
    assert not store.verifications(rec)
    assert not json.loads(store.get_run(AFTER)["publication_meta_json"])["verification_proofs"]


def test_retest_cannot_recycle_the_baseline_trace_even_with_matching_check_refs():
    services, cfg, rec = _pair()
    store = services.store
    original = next(o for o in store.observations(BEFORE) if o.question_id == "sale-0")
    attempt = next(o for o in store.observations(AFTER) if o.question_id == "sale-0")
    store.upsert_observation(attempt.model_copy(update={"trace_id": original.trace_id}), created_at=attempt.asked_at)
    scores = _packet(NET, AFTER, n=4)[2]
    store.upsert_scores([s.model_copy(update={"trace_id": original.trace_id}) for s in scores
                         if s.question_id == attempt.question_id and s.trace_id])
    run_phase("publish", AFTER, cfg, services)
    assert not store.verifications(rec)


def _rebind(store, rid):
    config = json.loads(store.get_run(rid)["config_json"])
    config.update(eval_principal="other-id", eval_principal_name="other-group")
    config["asking_groups"][0].update(group_id="other-id", group_name="other-group")
    store.update_run(rid, config_json=json.dumps(config))
    for o in store.observations(rid):
        moved = o.model_copy(update={"identity": "other-id", "run_as": "other-group"})
        store.upsert_observation(moved, created_at=moved.asked_at)


def test_changing_both_asking_groups_and_all_asks_cannot_rebind_a_committed_baseline():
    services, cfg, rec = _pair()
    store = services.store
    _rebind(store, BEFORE)
    _rebind(store, AFTER)
    run_phase("publish", AFTER, cfg, services)
    assert not store.verifications(rec)
    with pytest.raises(PublicationError):
        run_phase("publish", BEFORE, cfg, services)


def test_replacing_a_crossed_baseline_ask_cannot_retroactively_authorize_a_fix():
    services, cfg, rec = _pair(crossed_baseline=True)
    store = services.store
    for obs in _packet(SALES, n=4)[3]:
        store.upsert_observation(obs, created_at=obs.asked_at)
    run_phase("publish", AFTER, cfg, services)
    assert not store.verifications(rec)


@pytest.mark.parametrize("inferred_before", [True, False])
def test_control_eligibility_comes_from_both_publications_not_mutable_questions(inferred_before):
    services, cfg, rec = _pair(inferred_control=inferred_before)
    store = services.store
    before = read_committed_publication(store, BEFORE)
    assert any(m["cohort"] == "level:inferred" for m in before.measure_rows) == inferred_before
    question = next(q for q in store.questions(BEFORE) if q["question_id"] == "control-0")
    exp = json.loads(question["expectations_json"])
    exp["key_strength"] = "defined" if inferred_before else "corroborated"
    store.merge(QUESTIONS, [dict(question, expectations_json=json.dumps(exp))])
    run_phase("publish", AFTER, cfg, services)
    row, = store.verifications(rec)
    assert json.loads(row["detail_json"])["control"]["read"] == (3 if inferred_before else 4)
    assert row["result"] == ("not_enough_evidence" if inferred_before else "verified")


def test_disputed_retest_member_cannot_support_an_official_comparison():
    services, cfg, rec = _pair(SALES)
    store = services.store
    obs = next(o for o in store.observations(AFTER) if o.question_id == "sale-0")
    store.upsert_scores([Score(
        run_id=AFTER, question_id=obs.question_id, repeat=1, persona="base",
        check_id="reference_wrong", outcome=judged_outcome("reference_wrong", pick="reference_wrong"),
        reason="reference_wrong", grader_kind="ai", grader_ref=REVIEW_REF, trace_id=obs.trace_id,
        evidence={"pick": "reference_wrong", "rows_match": "rows_differ", "prompt": REVIEW_REF,
                  "prompt_hash": REVIEW_HASH},
    )])
    run_phase("publish", AFTER, cfg, services)
    published = read_committed_publication(store, AFTER)
    member = next(q for q in published.question_rows if q["question_id"] == obs.question_id)
    assert any(r["code"] == "review_expectation" for r in json.loads(member["findings_json"]))
    assert not store.verifications(rec)


def test_a_lost_marker_cannot_route_a_marked_retest_to_legacy(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    update = store.update_run

    def lose_marker(rid, **fields):
        if rid == AFTER and fields.get("status") == "running":
            fields["publication_required_version"] = None
        return update(rid, **fields)

    monkeypatch.setattr(store, "update_run", lose_marker)
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["status"] != "succeeded"
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert not store.verifications(rec)


def test_regrade_during_staging_cannot_publish_a_stale_verdict(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    write = markdown.write

    def regrade(*args):
        write(*args)
        store.update_run(BEFORE, phase="grade", status="running")

    monkeypatch.setattr(markdown, "write", regrade)
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert not store.verifications(rec)


def test_unacknowledged_commit_reads_back_verified_rows_once_and_never_replays(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    events = []
    write, select, update = store.stage_verifications, store.select, store.update_run

    def stage(rows):
        events.append("write")
        write(rows)

    def read(table, **where):
        rows = select(table, **where)
        if table == VERIFICATIONS and where.get("retest_run_id") == AFTER:
            assert len(rows) == 1 and rows[0]["recommendation_id"] == rec
            events.append("read")
        return rows

    def lose_ack(rid, **fields):
        affected = update(rid, **fields)
        if fields.get("publication_id"):
            events.append("commit")
            raise TimeoutError
        return affected

    monkeypatch.setattr(store, "stage_verifications", stage)
    monkeypatch.setattr(store, "select", read)
    monkeypatch.setattr(store, "update_run", lose_ack)
    run_phase("publish", AFTER, cfg, services)
    assert events == ["write", "read", "commit"]
    assert read_committed_publication(store, AFTER).source == "published"
    services.now = lambda: FINISH + timedelta(days=1)
    run_phase("publish", AFTER, cfg, services)
    assert events == ["write", "read", "commit", "read"]


def test_commit_readback_without_the_v2_marker_cannot_confirm_success(monkeypatch):
    services, cfg, _ = _pair()
    store = services.store
    read = store.get_run

    def incomplete_read(rid):
        row = read(rid)
        if rid == AFTER and row.get("publication_id"):
            row.pop("publication_required_version")
        return row

    monkeypatch.setattr(store, "get_run", incomplete_read)
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert read(AFTER)["status"] == "succeeded"  # an uncertain acknowledgement must not undo a real commit


@pytest.mark.parametrize("fault", ["missing", "changed"])
def test_verification_readback_must_match_before_success(monkeypatch, fault):
    services, cfg, rec = _pair()
    store = services.store
    write = store.stage_verifications

    def faulty_write(rows):
        if fault == "changed":
            write([dict(rows[0], detail_json="{}")])

    monkeypatch.setattr(store, "stage_verifications", faulty_write)
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["status"] == "failed"
    assert read_committed_publication(store, AFTER).source == "unavailable"
    assert not any(matches_verification(row, store.fix_applications(rec)[0], store.get_run(BEFORE), store.get_run(AFTER))
                   for row in store.verifications(rec))


def test_committed_replay_detects_a_lost_verification_without_rewriting_it():
    services, cfg, rec = _pair()
    store = services.store
    run_phase("publish", AFTER, cfg, services)
    after = store.get_run(AFTER)
    row, = store.verifications(rec)
    with pytest.raises(ValueError, match="cannot_replace_revision"):
        store.upsert_verifications([dict(row, result="no_effect")])
    store.stage_verifications([dict(row, result="no_effect")])
    assert store.verifications(rec) == [row]
    store.merge(VERIFICATIONS, [dict(row, result="no_effect")])  # simulate physical corruption
    with pytest.raises(PublicationError):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER) == after
    assert store.verifications(rec)[0]["result"] == "no_effect"


def test_direct_check_cannot_claim_recovery_from_later_retest_scores(monkeypatch):
    services, cfg, rec = _pair(SALES)
    store = services.store
    scores = store.scores

    def replace_after_read(rid):
        rows = scores(rid)
        if rid == AFTER:
            _, _, changed, obs = _packet(NET, AFTER, n=4)
            store.upsert_scores(changed)
            for o in obs:
                store.upsert_observation(o, created_at=o.asked_at)
        return rows

    monkeypatch.setattr(store, "scores", replace_after_read)
    run_phase("publish", AFTER, cfg, services)
    row, = store.verifications(rec)
    assert row["result"] == "no_effect"
    direct = json.loads(row["detail_json"])["direct"]
    assert (direct["recovered"], direct["still_missing"]) == (0, 4)
