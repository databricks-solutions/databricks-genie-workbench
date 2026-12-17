"""Recovery, conflict, immutability, and reader-before-writer guard tests for Task 2A.

Covers:
1. Interrupted writes (crash after staging question rows, crash after staging both tables before commit)
   -> staged rows stay 100% invisible to committed readers; retry completes cleanly without duplicates
2. Staged corruption caught by read-back integrity verification -> commit refused
3. Duplicate delivery / idempotent retry -> no-op with same publication_id and unchanged row counts
4. Conflicting publisher -> raises PublicationConflictError and conditional UPDATE leaves committed row intact
5. Post-commit immutability -> mutating raw scores does NOT alter committed publication or verify.run_readings
6. Reader-before-writer guard -> marked run without publication or with corrupt publication returns
   source="unavailable" and NEVER downgrades to legacy; true legacy run returns source="legacy"
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.score import Score
from genie_one_eval.pipeline import RunConfig, build_services, run_phase
from genie_one_eval.report import markdown as report_markdown
from genie_one_eval.rules.published_results import (
    PUBLICATION_SCHEMA_VERSION,
    build_publication,
)
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import (
    QUESTION_EVALUATION_RESULTS,
    QUESTIONS,
    RUN_EVALUATION_RESULTS,
    SCORES,
)
from genie_one_eval.store.fake import FakeFiles, FakeSqlEngine
from genie_one_eval.store.publication import (
    PublicationConflictError,
    PublicationError,
    commit_publication,
    read_committed_publication,
    stage_and_verify_publication,
)
from genie_one_eval.verify import publish as verify_publish

T0 = datetime(2026, 12, 14, 10, 0, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 14, 11, 0, 0, tzinfo=timezone.utc)


def _setup_run(run_id: str = "22222222-3333-4444-8555-666666666666", *, mark_required: bool = True):
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval", files=FakeFiles())
    store.create_run(
        run_id=run_id,
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml",
        triggered_by="tester@example.com",
        eval_identity="app",
        repeats=2,
        started_at=T0,
        config_json=json.dumps({"schema_version": 1}),
    )
    if mark_required:
        store.update_run(run_id, scope="demo-airline", question_set_version="a" * 64,
                         publication_required_version=PUBLICATION_SCHEMA_VERSION)
    else:
        store.update_run(run_id, scope="demo-airline", question_set_version="a" * 64)

    questions = [
        {
            "run_id": run_id,
            "question_id": "q1",
            "kind": "target",
            "question": "Total flights?",
            "expectations_json": json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}),
            "persona": "default",
        },
        {
            "run_id": run_id,
            "question_id": "q2",
            "kind": "target",
            "question": "Total seats?",
            "expectations_json": json.dumps({"schema_version": 1, "reference_sql": "SELECT 2"}),
            "persona": "default",
        },
    ]
    store.merge(QUESTIONS, questions)
    observations = []
    for qid in ("q1", "q2"):
        for rep in (1, 2):
            obs = Observation(run_id=run_id, question_id=qid, repeat=rep, identity="app", status="completed",
                              polls=1, final_answer="42", asked_at=T0)
            store.upsert_observation(obs, created_at=T0)
            observations.append(obs)
    scores = [
        Score(run_id=run_id, question_id="q1", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
        Score(run_id=run_id, question_id="q2", repeat=0, check_id="rows_match", outcome="fail",
              reason="rows_differ", grader_kind="exact", grader_ref="exact.rows_match@1"),
    ]
    store.upsert_scores(scores)
    return engine, store, run_id, questions, observations, scores


def test_stage_refuses_legacy_even_if_the_caller_bypasses_prepare():
    engine, store, run_id, questions, observations, scores = _setup_run(mark_required=False)
    candidate = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[], published_at=T0, status="succeeded",
    )
    with pytest.raises(PublicationError, match="publication_marker"):
        stage_and_verify_publication(store, candidate)
    assert not engine.table(QUESTION_EVALUATION_RESULTS.name).rows
    assert not engine.table(RUN_EVALUATION_RESULTS.name).rows
    assert read_committed_publication(store, run_id).source == "legacy"
    store.update_run(run_id, publication_meta_json=candidate.meta_json)
    assert read_committed_publication(store, run_id).source == "unavailable"


def test_publish_retry_cannot_replace_a_committed_report_or_finish_time(monkeypatch):
    engine, store, run_id, *_ = _setup_run()
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(run_id)["question_set_ref"], repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T0
    run_phase("publish", run_id, cfg, services)
    before = dict(store.get_run(run_id))
    services.now = lambda: T1
    monkeypatch.setattr(report_markdown, "write", lambda *_: pytest.fail("rewrote committed report"))
    run_phase("publish", run_id, cfg, services)
    assert store.get_run(run_id) == before


def test_lost_acknowledgement_does_not_turn_a_committed_run_into_a_failure(monkeypatch):
    engine, store, run_id, *_ = _setup_run()
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(run_id)["question_set_ref"], repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T1
    update = services.store.update_run

    def lose_response(*args, **kwargs):
        affected = update(*args, **kwargs)
        if kwargs.get("publication_id"):
            raise TimeoutError("lost acknowledgement")
        return affected

    monkeypatch.setattr(services.store, "update_run", lose_response)
    run_phase("publish", run_id, cfg, services)
    assert store.get_run(run_id)["status"] == "succeeded"
    assert read_committed_publication(store, run_id).source == "published"


def test_interrupted_write_after_staging_question_rows_stays_invisible_and_recovers():
    engine, store, run_id, questions, observations, scores = _setup_run()
    pub = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )

    # Simulate crash after staging ONLY question_evaluation_results (no measure rows, no commit)
    store.stage_question_results(list(pub.question_rows))
    assert len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows) == 2
    assert len(engine.table(RUN_EVALUATION_RESULTS.name).rows) == 0

    # Committed readers NEVER see staged rows and NEVER fall back to legacy!
    assert store.question_evaluation_results(run_id) == []
    assert store.run_evaluation_results(run_id) == []
    read = read_committed_publication(store, run_id)
    assert read.source == "unavailable" and read.reason == "publication_missing"
    assert verify_publish.run_readings(store, run_id) == {}

    # Retry stages cleanly (insert-only MERGE does not duplicate existing question rows), verifies, and commits
    fields = stage_and_verify_publication(store, pub)
    commit_publication(store, run_id, fields, status="succeeded", finished_at=T1)

    assert len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows) == 2
    assert len(engine.table(RUN_EVALUATION_RESULTS.name).rows) == len(pub.measure_rows)
    committed = read_committed_publication(store, run_id)
    assert committed.source == "published"
    assert committed.publication_id == pub.publication_id
    assert verify_publish.run_readings(store, run_id) == {"q1": "pass", "q2": "fail"}


def test_interrupted_publish_when_report_write_fails_keeps_publication_uncommitted_then_recovers(monkeypatch):
    engine, store, run_id, *_ = _setup_run()
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml", repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T1

    # Crash right after staging/verification when markdown.write runs (before update_run commit!)
    real_write = report_markdown.write
    monkeypatch.setattr(report_markdown, "write", lambda *_a, **_kw: (_ for _ in ()).throw(OSError("volume offline")))
    with pytest.raises(OSError):
        run_phase("publish", run_id, cfg, services)

    # Rows were staged, but runs.publication_id stayed None -> completely invisible!
    assert len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows) == 2
    assert store.get_run(run_id)["publication_id"] is None
    assert read_committed_publication(store, run_id).source == "unavailable"
    assert verify_publish.run_readings(store, run_id) == {}

    # Repair publish succeeds cleanly without duplicating staged rows
    monkeypatch.setattr(report_markdown, "write", real_write)
    run_phase("publish", run_id, cfg, services)

    assert len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows) == 2
    committed = read_committed_publication(store, run_id)
    assert committed.source == "published"
    assert verify_publish.run_readings(store, run_id) == {"q1": "pass", "q2": "fail"}


def test_corrupt_staged_batch_blocks_commit():
    engine, store, run_id, questions, observations, scores = _setup_run()
    pub = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )
    # Pre-plant a corrupted staged row for the same publication_id (insert-only MERGE won't overwrite it)
    corrupt_row = {**pub.question_rows[0], "answer_outcome": "fail"}
    store.stage_question_results([corrupt_row])

    with pytest.raises(PublicationError, match="integrity_digest_mismatch"):
        stage_and_verify_publication(store, pub)

    # Commit never happened
    assert store.get_run(run_id)["publication_id"] is None


def test_duplicate_delivery_is_idempotent_noop():
    engine, store, run_id, questions, observations, scores = _setup_run()
    pub1 = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )
    fields1 = stage_and_verify_publication(store, pub1)
    commit_publication(store, run_id, fields1, status="succeeded", finished_at=T0)
    q_count = len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows)
    m_count = len(engine.table(RUN_EVALUATION_RESULTS.name).rows)

    # Re-deliver same evaluation inputs at a later timestamp
    pub2 = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T1, status="succeeded",
    )
    assert pub2.publication_id == pub1.publication_id
    fields2 = stage_and_verify_publication(store, pub2)
    assert fields2 == fields1
    commit_publication(store, run_id, fields2, status="succeeded", finished_at=T1)

    assert store.get_run(run_id)["finished_at"] == T0
    assert len(engine.table(QUESTION_EVALUATION_RESULTS.name).rows) == q_count
    assert len(engine.table(RUN_EVALUATION_RESULTS.name).rows) == m_count
    assert store.get_run(run_id)["publication_id"] == pub1.publication_id


def test_conflicting_publisher_raises_conflict_and_conditional_update_protects_committed_id():
    engine, store, run_id, questions, observations, scores = _setup_run()
    pub1 = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )
    fields1 = stage_and_verify_publication(store, pub1)
    commit_publication(store, run_id, fields1, status="succeeded", finished_at=T0)

    # Build a different candidate publication (different verdict on q2)
    altered_scores = [
        scores[0],
        Score(run_id=run_id, question_id="q2", repeat=0, check_id="rows_match", outcome="pass",
              grader_kind="exact", grader_ref="exact.rows_match@1"),
    ]
    pub2 = build_publication(
        run=store.get_run(run_id), questions=questions, scores=altered_scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T1, status="succeeded",
    )
    assert pub2.publication_id != pub1.publication_id

    # Guarded stager refuses conflict
    with pytest.raises(PublicationConflictError):
        stage_and_verify_publication(store, pub2)

    # Even a direct concurrent conditional update_run or commit_publication refuses to overwrite!
    store.update_run(run_id, publication_id=pub2.publication_id, publication_meta_json=pub2.meta_json)
    assert store.get_run(run_id)["publication_id"] == pub1.publication_id

    with pytest.raises(PublicationConflictError):
        commit_publication(store, run_id, {"publication_id": pub2.publication_id, "publication_meta_json": pub2.meta_json})
    assert store.get_run(run_id)["publication_id"] == pub1.publication_id


def test_post_commit_score_mutation_does_not_change_published_results_or_verify_readings():
    engine, store, run_id, questions, observations, scores = _setup_run()
    pub = build_publication(
        run=store.get_run(run_id), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )
    fields = stage_and_verify_publication(store, pub)
    commit_publication(store, run_id, fields, status="succeeded", finished_at=T0)
    assert verify_publish.run_readings(store, run_id) == {"q1": "pass", "q2": "fail"}

    # Mutate raw scores table AFTER publication committed
    for row in engine.table(SCORES.name).rows:
        row["outcome"] = "pass" if row["question_id"] == "q2" else "fail"

    # Committed publication and verify.run_readings stay 100% immutable!
    committed = read_committed_publication(store, run_id)
    assert committed.source == "published"
    assert {r["question_id"]: r["answer_outcome"] for r in committed.question_rows} == {"q1": "pass", "q2": "fail"}
    assert verify_publish.run_readings(store, run_id) == {"q1": "pass", "q2": "fail"}


def test_reader_before_writer_guard_distinguishes_marked_corrupt_and_legacy_runs():
    # 1. Marked run without publication_id -> unavailable (NEVER legacy!)
    _, store_marked, run_marked, *_ = _setup_run("33333333-4444-4555-8666-777777777777", mark_required=True)
    res_marked = read_committed_publication(store_marked, run_marked)
    assert res_marked.source == "unavailable" and res_marked.reason == "publication_missing"
    assert verify_publish.run_readings(store_marked, run_marked) == {}

    # 2. Marked run with committed publication_id whose rows were corrupted/dropped -> unavailable (NEVER legacy!)
    engine_c, store_c, run_c, questions, observations, scores = _setup_run(
        "44444444-5555-4666-8777-888888888888", mark_required=True,
    )
    pub = build_publication(
        run=store_c.get_run(run_c), questions=questions, scores=scores,
        observations=observations, diagnoses=[], recommendations=[],
        published_at=T0, status="succeeded",
    )
    commit_publication(store_c, run_c, stage_and_verify_publication(store_c, pub), status="succeeded", finished_at=T0)
    # Tamper a committed row directly in storage
    engine_c.table(QUESTION_EVALUATION_RESULTS.name).rows[0]["answer_outcome"] = "fail"
    res_corrupt = read_committed_publication(store_c, run_c)
    assert res_corrupt.source == "unavailable" and res_corrupt.reason == "integrity_digest_mismatch"
    assert verify_publish.run_readings(store_c, run_c) == {}

    # 3. True legacy run (both publication_required_version and publication_id are None) -> legacy fallback!
    _, store_legacy, run_legacy, *_ = _setup_run("55555555-6666-4777-8888-999999999999", mark_required=False)
    res_legacy = read_committed_publication(store_legacy, run_legacy)
    assert res_legacy.source == "legacy" and res_legacy.reason is None
    assert verify_publish.run_readings(store_legacy, run_legacy) == {"q1": "pass", "q2": "fail"}


def test_explicit_regrade_preserves_prior_publication_rows_and_commits_new_version():
    """Explicit re-grade (`grade` -> `publish`) creates a new versioned publication_id without mutating pub_1."""
    engine, store, run_id, *_ = _setup_run("66666666-7777-4888-8999-000000000000", mark_required=True)
    # Remove synthetic rows_match scores so real grade drives everything
    engine.table(SCORES.name).rows.clear()
    for row in engine.table("questions").rows:
        row["expectations_json"] = json.dumps({
            "schema_version": 1,
            "expected_facts": ["999"] if row["question_id"] == "q1" else ["42"],
        })
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml", repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T1

    # Round 1: grade & publish (q1 answer "42" misses ["999"] -> fail; q2 finds ["42"] -> handoff/None)
    run_phase("grade", run_id, cfg, services)
    run_phase("publish", run_id, cfg, services)
    pub1_id = store.get_run(run_id)["publication_id"]
    assert pub1_id and len(pub1_id) == 64
    pub1_rows = list(store.question_evaluation_results(run_id, publication_id=pub1_id))
    assert {r["question_id"]: r["answer_outcome"] for r in pub1_rows} == {"q1": "fail", "q2": None}

    # Flip expectations so re-grade produces a different authoritative evaluation, then grade -> publish
    for row in engine.table("questions").rows:
        row["expectations_json"] = json.dumps({
            "schema_version": 1,
            "expected_facts": ["42"] if row["question_id"] == "q1" else ["999"],
        })
    run_phase("grade", run_id, cfg, services)
    run_phase("publish", run_id, cfg, services)

    pub2_id = store.get_run(run_id)["publication_id"]
    assert pub2_id and pub2_id != pub1_id
    # Committed reader serves ONLY pub2
    committed = read_committed_publication(store, run_id)
    assert committed.source == "published" and committed.publication_id == pub2_id
    assert {r["question_id"]: r["answer_outcome"] for r in committed.question_rows} == {"q1": None, "q2": "fail"}
    # Historical pub1 rows remain untouched & immutable in UC Delta
    preserved_pub1 = store.question_evaluation_results(run_id, publication_id=pub1_id)
    assert {r["question_id"]: r["answer_outcome"] for r in preserved_pub1} == {"q1": "fail", "q2": None}
    meta2 = json.loads(store.get_run(run_id)["publication_meta_json"])
    assert meta2.get("supersedes_publication_id") == pub1_id


def test_publish_conflict_never_clobbers_committed_status_or_nulls_publication_id():
    """Publish-only conflict leaves committed status & publication_id intact; failed re-grade keeps pub1 live."""
    engine, store, run_id, *_ = _setup_run("77777777-8888-4999-8aaa-bbbbbbbbbbbb", mark_required=True)
    cfg = RunConfig(catalog="main", question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml", repeats=2)
    services = build_services(engine, store.files, cfg)
    services.now = lambda: T1

    run_phase("publish", run_id, cfg, services)
    before = dict(store.get_run(run_id))
    assert before["status"] == "succeeded" and before["publication_id"]

    # Mutate underlying score WITHOUT running an explicit re-grade, then retry publish directly
    for row in engine.table(SCORES.name).rows:
        if row["question_id"] == "q2":
            row["outcome"] = "pass"

    with pytest.raises(PublicationConflictError):
        run_phase("publish", run_id, cfg, services)

    after = store.get_run(run_id)
    assert after["status"] == "succeeded"
    assert after["publication_id"] == before["publication_id"]
    assert after["publication_meta_json"] == before["publication_meta_json"]

    # Empty string publication_id on a run fails closed as unavailable, NEVER legacy
    engine.table("runs").rows[0]["publication_id"] = ""
    engine.table("runs").rows[0]["publication_required_version"] = None
    res_empty = read_committed_publication(store, run_id)
    assert res_empty.source == "unavailable" and res_empty.reason == "publication_id_missing"
