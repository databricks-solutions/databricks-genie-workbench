"""P0 regression suite for Sections 3 & 4:
- Section 4: Reader-before-writer rollout (writer disabled by default, schema compatibility check,
  guarded opt-in for new runs only, rollback without downgrading marked runs or backfilling legacy,
  idempotent retries, interrupted publish, concurrent conflict safety).
- Section 3: Independent parity with 1 passing main question + 1 failing holdout (preserving explicit
  distinct denominators) and genuine historical drift immunity (mutating underlying score verdicts).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.run import RunConfig
from genie_one_eval.contracts.score import Score
from genie_one_eval.pipeline import PublicationRolloutError, build_services, run_phase
from genie_one_eval.report import markdown
from genie_one_eval.report.scorecard import measures_from_published
from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION, build_publication
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import QUESTIONS, SCORES, ensure_tables
from genie_one_eval.store.publication import (
    PUBLICATION_WRITER_ENV,
    PublicationConflictError,
    PublicationSchemaIncompatibleError,
    check_publication_schema_compatibility,
    publication_writer_enabled,
    read_committed_publication,
)
from genie_one_eval.verify.publish import run_readings
from .test_publication_compatibility import compatible_rollout
from .test_published_results import FakeFiles, FakeSqlEngine
from .test_wi_m1_08_job_phases import RUN_1, RUN_2, _config, _start, _workspace

T0 = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 14, 10, 5, tzinfo=timezone.utc)


def _seed_ready_run(engine: FakeSqlEngine, files: FakeFiles, run_id: str, *, marked: bool = False) -> Store:
    setup = Store(engine, "main", "genie_one_eval", files=files)
    setup.create_run(
        run_id=run_id,
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/rollout.yaml",
        triggered_by="tester@example.com",
        eval_identity="app",
        repeats=1,
        started_at=T0,
        config_json=json.dumps({"schema_version": 1}),
    )
    fields: dict = {"scope": "rollout-scope", "question_set_version": "a" * 64}
    if marked:
        fields["publication_required_version"] = PUBLICATION_SCHEMA_VERSION
    setup.update_run(run_id, **fields)
    setup.merge(QUESTIONS, [{
        "run_id": run_id,
        "question_id": "q-main",
        "kind": "target",
        "question": "How many flights?",
        "persona": "base",
        "expectations_json": json.dumps({"schema_version": 1, "expected_facts": ["8"]}),
    }])
    setup.upsert_observation(
        Observation(
            run_id=run_id,
            question_id="q-main",
            repeat=1,
            identity="app",
            status="completed",
            polls=1,
            final_answer="8 flights",
            asked_at=T0,
        ),
        created_at=T0,
    )
    setup.merge(SCORES, [{
        "run_id": run_id,
        "question_id": "q-main",
        "repeat": 0,
        "persona": "base",
        "turn": 0,
        "check_id": "facts_match",
        "outcome": "fail",
        "reason": "facts_missing",
        "rationale": None,
        "grader_kind": "exact",
        "grader_ref": "exact.facts_match@1",
        "trace_id": None,
        "evidence_json": json.dumps({"schema_version": 1}),
    }])
    return setup


def test_requested_publication_without_trusted_rollout_cannot_mark_a_run(monkeypatch):
    w = _workspace()
    cfg = _config(repeats=1)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    with pytest.raises(ValueError, match="publication_rollout_unconfirmed"):
        run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] is None
    assert services.store.get_run(RUN_1)["status"] == "failed"
    services.publication_rollout = compatible_rollout
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


@pytest.mark.parametrize("missing", ["schema", "qualification"])
def test_rollback_pauses_unmarked_preflight_retry_until_writer_reenabled(monkeypatch, missing):
    w = _workspace()
    cfg = _config(repeats=1)
    if missing == "qualification":
        ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    with pytest.raises(PublicationSchemaIncompatibleError if missing == "schema" else PublicationRolloutError):
        run_phase("prepare", RUN_1, cfg, services)

    # Repairing a missing dependency after rollback is not permission to start a new publication.
    monkeypatch.delenv(PUBLICATION_WRITER_ENV)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services.publication_rollout = compatible_rollout
    with pytest.raises(PublicationRolloutError, match="publication_writer_disabled"):
        run_phase("prepare", RUN_1, cfg, services)
    row = services.store.get_run(RUN_1)
    assert row["status"] == "failed" and row["publication_required_version"] is None
    assert row["question_set_version"] is None

    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


@pytest.mark.parametrize("fault", ["bootstrap", "marker"])
@pytest.mark.parametrize("enabled", [False, True])
def test_unprepared_retry_still_needs_qualification_after_another_error(monkeypatch, fault, enabled):
    w = _workspace()
    cfg = _config(repeats=1)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    store = services.store
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    with pytest.raises(PublicationRolloutError):
        run_phase("prepare", RUN_1, cfg, services)

    def unavailable():
        raise OSError("bootstrap interrupted")

    update = store.update_run

    def reject_marker(rid, **fields):
        if "publication_required_version" in fields:
            raise TimeoutError("marker not written")
        return update(rid, **fields)

    with monkeypatch.context() as patch:
        if fault == "bootstrap":
            patch.delenv(PUBLICATION_WRITER_ENV)
            patch.setattr(store, "ensure_tables", unavailable)
            expected = OSError
        else:
            services.publication_rollout = compatible_rollout
            patch.setattr(store, "update_run", reject_marker)
            expected = TimeoutError
        with pytest.raises(expected):
            run_phase("prepare", RUN_1, cfg, services)
    assert store.get_run(RUN_1)["error"] == f"prepare: {expected.__name__}"

    # A fresh task sees the new error, not the original preflight refusal.
    retry = build_services(w.engine, w.fake_files, cfg)
    if not enabled:
        monkeypatch.delenv(PUBLICATION_WRITER_ENV)
        retry.publication_rollout = compatible_rollout
    reason = "publication_rollout_unconfirmed" if enabled else "publication_writer_disabled"
    with pytest.raises(PublicationRolloutError, match=reason):
        run_phase("prepare", RUN_1, cfg, retry)
    row = store.get_run(RUN_1)
    assert row["status"] == "failed" and row["phase"] is None
    assert row["publication_required_version"] is row["question_set_version"] is None

    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    retry.publication_rollout = compatible_rollout
    run_phase("prepare", RUN_1, cfg, retry)
    assert store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


@pytest.mark.parametrize("marker_persisted", [False, True])
@pytest.mark.parametrize("lost", ["error", "error_and_accounting"])
def test_rollback_cannot_mistake_interrupted_marker_for_fresh_queue(monkeypatch, marker_persisted, lost):
    w = _workspace()
    cfg = _config(repeats=1)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    services.publication_rollout = compatible_rollout
    update = services.store.update_run

    def interrupted(rid, **fields):
        if "publication_required_version" in fields:
            if marker_persisted:
                update(rid, **fields)
            raise TimeoutError("marker write interrupted")
        if fields.get("status") == "failed" or (lost == "error_and_accounting" and "cost_json" in fields):
            raise OSError("record unavailable")
        return update(rid, **fields)

    with monkeypatch.context() as fault:
        fault.setenv(PUBLICATION_WRITER_ENV, "true")
        fault.setattr(services.store, "update_run", interrupted)
        with pytest.raises(TimeoutError, match="marker write"):
            run_phase("prepare", RUN_1, cfg, services)
    monkeypatch.delenv(PUBLICATION_WRITER_ENV, raising=False)
    retry = build_services(w.engine, w.fake_files, cfg)
    assert not retry.store.get_run(RUN_1)["error"]
    if not marker_persisted:
        with pytest.raises(PublicationRolloutError, match="publication_writer_disabled"):
            run_phase("prepare", RUN_1, cfg, retry)
        row = retry.store.get_run(RUN_1)
        assert row["question_set_version"] is row["publication_required_version"] is None
        monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
        retry.publication_rollout = compatible_rollout
    run_phase("prepare", RUN_1, cfg, retry)
    row = retry.store.get_run(RUN_1)
    assert row["question_set_version"] and row["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


@pytest.mark.parametrize("lost", ["intent", "marker"])
def test_unconfirmed_prepare_write_stops_before_snapshot(monkeypatch, lost):
    w = _workspace()
    cfg = _config(repeats=1, publication_writer_enabled=True)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    services.publication_rollout = compatible_rollout
    update = services.store.update_run

    def no_op(rid, **fields):
        if fields.get("status") == "running" and ("publication_required_version" in fields) == (lost == "marker"):
            return 0
        return update(rid, **fields)

    monkeypatch.setattr(services.store, "update_run", no_op)
    with pytest.raises(PublicationConflictError, match="publication_prepare_unconfirmed"):
        run_phase("prepare", RUN_1, cfg, services)
    row = services.store.get_run(RUN_1)
    assert row["phase"] is row["question_set_version"] is row["publication_required_version"] is None


@pytest.mark.parametrize("phase", ["ask", "grade", "publish"])
def test_failed_first_prepare_cannot_be_bypassed_by_a_later_task(phase):
    w = _workspace()
    cfg = _config(repeats=1, publication_writer_enabled=True)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    with pytest.raises(PublicationRolloutError):
        run_phase("prepare", RUN_1, cfg, services)
    with pytest.raises(PublicationRolloutError, match="publication_prepare_required"):
        run_phase(phase, RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["phase"] is None


@pytest.mark.parametrize("marked", [False, True])
def test_failed_after_prepare_started_keeps_its_original_choice_without_a_snapshot(monkeypatch, marked):
    w = _workspace()
    cfg = _config(repeats=1)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    services.publication_rollout = compatible_rollout
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, str(marked))
    with monkeypatch.context() as fault:
        fault.delitem(w.fake_files.files, cfg.question_set_ref)
        with pytest.raises(FileNotFoundError):
            run_phase("prepare", RUN_1, cfg, services)
    row = services.store.get_run(RUN_1)
    assert row["phase"] == "prepare" and row["question_set_version"] is None
    services.publication_rollout = None
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, str(not marked))
    run_phase("prepare", RUN_1, cfg, services)
    expected = PUBLICATION_SCHEMA_VERSION if marked else None
    assert services.store.get_run(RUN_1)["publication_required_version"] == expected


def test_first_prepare_pins_rollout_even_if_flag_changes_before_retry_or_publish(monkeypatch):
    w = _workspace()
    cfg = _config(repeats=1)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    monkeypatch.delenv(PUBLICATION_WRITER_ENV, raising=False)
    run_phase("prepare", RUN_1, cfg, services)
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] is None
    for phase in ("ask", "grade", "publish"):
        run_phase(phase, RUN_1, cfg, services)
    assert read_committed_publication(services.store, RUN_1).source == "legacy"
    assert not services.store.question_evaluation_results(RUN_1)

    second = _start(w, run_id=RUN_2, config=cfg)
    second.publication_rollout = compatible_rollout
    run_phase("prepare", RUN_2, cfg, second)
    second.publication_rollout = None
    assert second.store.get_run(RUN_2)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    monkeypatch.delenv(PUBLICATION_WRITER_ENV)
    for phase in ("ask", "grade", "publish"):
        run_phase(phase, RUN_2, cfg, second)
    assert read_committed_publication(second.store, RUN_2).source == "published"


def test_runtime_bootstrap_does_not_perform_publication_migration():
    w = _workspace()
    cfg = _config(repeats=1, publication_writer_enabled=True)
    services = _start(w, config=cfg)
    services.publication_rollout = compatible_rollout
    with pytest.raises(PublicationSchemaIncompatibleError):
        run_phase("prepare", RUN_1, cfg, services)
    assert "publication_required_version" not in w.engine.table("runs").names()
    assert "publication_id" not in w.engine.table("verifications").names()
    assert not any("evaluation_results" in name for name in w.engine.tables)
    with pytest.raises(PublicationSchemaIncompatibleError):
        run_phase("prepare", RUN_1, cfg, services)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


def test_verification_storage_must_be_ready_before_the_first_marker():
    w = _workspace()
    cfg = _config(repeats=1, publication_writer_enabled=True)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    services.publication_rollout = compatible_rollout
    verdicts = w.engine.table("verifications")
    verdicts.columns = [c for c in verdicts.columns if c.name != "publication_id"]
    with pytest.raises(PublicationSchemaIncompatibleError, match="verifications:publication_id"):
        run_phase("prepare", RUN_1, cfg, services)
    assert "publication_id" not in verdicts.names()
    assert services.store.get_run(RUN_1)["publication_required_version"] is None


def test_publish_only_retry_cannot_backfill_unmarked_runs(monkeypatch):
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    files = FakeFiles()
    store = _seed_ready_run(engine, files, RUN_1)
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(RUN_1)["question_set_ref"], repeats=1)
    services = build_services(engine, files, cfg)
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    run_phase("publish", RUN_1, cfg, services)
    assert read_committed_publication(store, RUN_1).source == "legacy"
    assert not store.run_evaluation_results(RUN_1)


def test_rollout_writer_disabled_by_default_and_rollback_never_downgrades_marked_runs(monkeypatch) -> None:
    monkeypatch.delenv(PUBLICATION_WRITER_ENV, raising=False)
    assert publication_writer_enabled() is False

    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    files = FakeFiles()

    # 1. Writer OFF (default): fresh run stays legacy, writes zero publication rows.
    legacy_run_id = "11111111-1111-4111-8111-111111111001"
    setup = _seed_ready_run(engine, files, legacy_run_id, marked=False)
    cfg_off = RunConfig(
        catalog="main",
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/rollout.yaml",
        repeats=1,
        llm_endpoint=None,
    )
    services_off = build_services(engine, files, cfg_off)
    services_off.now = lambda: T1
    run_phase("publish", legacy_run_id, cfg_off, services_off)

    legacy_row = setup.get_run(legacy_run_id)
    assert legacy_row["status"] == "succeeded"
    assert legacy_row["publication_required_version"] is None
    assert legacy_row["publication_id"] is None
    assert setup.question_evaluation_results(legacy_run_id) == []
    assert setup.run_evaluation_results(legacy_run_id) == []
    assert read_committed_publication(setup, legacy_run_id).source == "legacy"

    # 2. Writer ON: only a run marked at preparation can publish.
    pub_run_id = "11111111-1111-4111-8111-111111111002"
    _seed_ready_run(engine, files, pub_run_id, marked=True)
    cfg_on = RunConfig(
        catalog="main",
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/rollout.yaml",
        repeats=1,
        llm_endpoint=None,
        publication_writer_enabled=True,
    )
    services_on = build_services(engine, files, cfg_on)
    services_on.now = lambda: T1
    run_phase("publish", pub_run_id, cfg_on, services_on)

    pub_row = setup.get_run(pub_run_id)
    assert pub_row["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    assert pub_row["publication_id"] and len(pub_row["publication_id"]) == 64
    assert read_committed_publication(setup, pub_run_id).source == "published"
    assert read_committed_publication(setup, legacy_run_id).source == "legacy"  # never backfilled!

    # 3. Rollback (writer turned OFF): an ALREADY-MARKED run NEVER downgrades to legacy!
    marked_run_id = "11111111-1111-4111-8111-111111111003"
    _seed_ready_run(engine, files, marked_run_id, marked=True)
    # Before publish finishes, marked run fails closed as unavailable (publication_missing).
    interrupted = read_committed_publication(setup, marked_run_id)
    assert interrupted.source == "unavailable"
    assert interrupted.reason == "publication_missing"

    # Even with writer OFF, publishing the already-marked run MUST still commit its publication (never downgrade!).
    services_rb = build_services(engine, files, cfg_off)
    services_rb.now = lambda: T1
    run_phase("publish", marked_run_id, cfg_off, services_rb)
    marked_after = setup.get_run(marked_run_id)
    assert marked_after["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    assert marked_after["publication_id"] is not None
    assert read_committed_publication(setup, marked_run_id).source == "published"

    # New run after rollback stays legacy cleanly.
    post_rb_id = "11111111-1111-4111-8111-111111111004"
    _seed_ready_run(engine, files, post_rb_id, marked=False)
    services_rb2 = build_services(engine, files, cfg_off)
    services_rb2.now = lambda: T1
    run_phase("publish", post_rb_id, cfg_off, services_rb2)
    assert read_committed_publication(setup, post_rb_id).source == "legacy"


def test_schema_compatibility_check_fails_closed_when_publication_tables_missing() -> None:
    engine = FakeSqlEngine()
    engine.execute("CREATE SCHEMA IF NOT EXISTS `main`.`genie_one_eval`")
    # Create only runs WITHOUT publication columns or tables (simulating pre-migration warehouse).
    engine.execute(
        "CREATE TABLE IF NOT EXISTS `main`.`genie_one_eval`.`runs` "
        "(`run_id` STRING NOT NULL, `status` STRING NOT NULL) USING DELTA COMMENT 'runs'"
    )
    store = Store(engine, "main", "genie_one_eval", files=FakeFiles())
    with pytest.raises(PublicationSchemaIncompatibleError, match="runs_missing_publication_columns"):
        check_publication_schema_compatibility(store)

    # Add runs columns, still missing question_evaluation_results -> still fails closed!
    engine.execute(
        "ALTER TABLE `main`.`genie_one_eval`.`runs` "
        "ADD COLUMNS (`publication_required_version` INT, `publication_id` STRING, `publication_meta_json` STRING)"
    )
    with pytest.raises(PublicationSchemaIncompatibleError, match="publication_table_missing:question_evaluation_results"):
        check_publication_schema_compatibility(store)


def test_independent_parity_passing_main_and_failing_holdout_plus_genuine_score_drift() -> None:
    """Section 3: 1 passing main question + 1 failing holdout question verified across publication,
    scorecard measures, markdown report, and verification readings — plus genuine post-commit
    mutation of underlying scores proving committed publications remain authoritative."""
    run_id = "22222222-2222-4222-8222-222222222001"
    run = {
        "run_id": run_id,
        "status": "succeeded",
        "repeats": 1,
        "scope": "parity-scope",
        "question_set_ref": "parity_set",
        "question_set_version": "b" * 64,
        "config_json": json.dumps({"schema_version": 1}),
    }
    questions = [
        {
            "run_id": run_id,
            "question_id": "q-main-pass",
            "kind": "target",
            "question": "Main cohort question",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 1", "key_strength": "certified"}),
        },
        {
            "run_id": run_id,
            "question_id": "q-holdout-fail",
            "kind": "target",
            "question": "Holdout cohort question",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 2", "key_strength": "certified", "holdout": True}),
        },
    ]
    obs = [
        Observation(run_id=run_id, question_id="q-main-pass", repeat=1, identity="app", status="completed", polls=1, final_answer="1", asked_at=T0),
        Observation(run_id=run_id, question_id="q-holdout-fail", repeat=1, identity="app", status="completed", polls=1, final_answer="99", asked_at=T0),
    ]
    scores = [
        Score(run_id=run_id, question_id="q-main-pass", repeat=0, check_id="rows_match", outcome="pass", grader_kind="exact"),
        Score(run_id=run_id, question_id="q-holdout-fail", repeat=0, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
    ]

    pub = build_publication(
        run=run,
        questions=questions,
        scores=scores,
        observations=obs,
        diagnoses=[],
        recommendations=[],
        published_at=T1,
        status="succeeded",
    )

    # 1. Independently calculated expected main vs holdout populations (distinct denominators!)
    main_measures = {m["id"]: m for m in measures_from_published(pub.measure_rows, pub.question_rows, cohort="overall")}
    holdout_measures = {m["id"]: m for m in measures_from_published(pub.measure_rows, pub.question_rows, cohort="holdout")}

    assert main_measures["answer_accuracy"]["value"] == 1.0
    assert main_measures["answer_accuracy"]["evaluable"] == 1
    assert main_measures["answer_accuracy"]["total"] == 1
    assert main_measures["answer_accuracy"]["failed_question_ids"] == []

    assert holdout_measures["answer_accuracy"]["value"] == 0.0
    assert holdout_measures["answer_accuracy"]["evaluable"] == 1
    assert holdout_measures["answer_accuracy"]["total"] == 1
    assert holdout_measures["answer_accuracy"]["failed_question_ids"] == ["q-holdout-fail"]

    # 2. Markdown report from published run preserves BOTH distinct labeled populations and never leaks holdout fail into main fails!
    cost = {
        "schema_version": 1,
        "genie_calls": 2,
        "warehouse_statements": 4,
        "grader_calls": {},
        "actual": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None},
    }
    report_text = markdown.render(
        run=run,
        questions=["q-main-pass", "q-holdout-fail"],
        repeats=1,
        observations=obs,
        scores=[Score(run_id=run_id, question_id="q-main-pass", repeat=0, check_id="rows_match", outcome="fail", grader_kind="exact")],  # drifted raw scores!
        diagnoses=[],
        recommendations=[],
        cost=cost,
        answer_checks={"q-main-pass": "rows_match", "q-holdout-fail": "rows_match"},
        judge_trusted=True,
        published=pub,
    )
    assert "| Answer accuracy | 100% | 1 of 1 evaluable |" in report_text
    assert "| Holdout answer accuracy (separate holdout cohort) | 0% | 1 of 1 evaluable |" in report_text
    assert "`q-main-pass`" not in report_text  # drifted raw score did NOT flip committed report!
    assert "`q-holdout-fail`" not in report_text  # holdout failure not leaked into public review section!

    # 3. Genuine historical drift in SQL store: commit publication, THEN flip raw `scores.outcome`!
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval", files=FakeFiles())
    store.create_run(
        run_id=run_id,
        question_set_ref="parity_set",
        triggered_by="tester@example.com",
        eval_identity="app",
        repeats=1,
        started_at=T0,
        config_json=json.dumps({"schema_version": 1}),
    )
    store.merge(QUESTIONS, questions)
    store.merge(SCORES, [
        {
            "run_id": run_id,
            "question_id": "q-main-pass",
            "repeat": 0,
            "persona": "base",
            "turn": 0,
            "check_id": "rows_match",
            "outcome": "fail",  # DRIFTED raw score verdict (was 'pass' when committed!)
            "reason": "rows_differ",
            "rationale": None,
            "grader_kind": "exact",
            "grader_ref": "exact.rows_match@1",
            "trace_id": None,
            "evidence_json": json.dumps({"schema_version": 1}),
        },
    ])
    store.stage_question_results(list(pub.question_rows))
    store.stage_run_measures(list(pub.measure_rows))
    store.update_run(
        run_id,
        status="succeeded",
        publication_required_version=PUBLICATION_SCHEMA_VERSION,
        publication_id=pub.publication_id,
        publication_meta_json=pub.meta_json,
    )

    # Verification reader MUST read committed publication ('pass' for main, 'fail' for holdout), ignoring drifted scores!
    assert run_readings(store, run_id) == {"q-main-pass": "pass", "q-holdout-fail": "fail"}
