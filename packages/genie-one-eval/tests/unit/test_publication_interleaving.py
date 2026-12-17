"""Task 2A.2: competing deliveries and publish-only repair after an explicit regrade."""

import hashlib
import json
from datetime import timedelta

import pytest
from genie_one_eval import pipeline
from genie_one_eval.contracts.score import Score
from genie_one_eval.pipeline import RunConfig, build_services, run_phase
from genie_one_eval.report import markdown
from genie_one_eval.rules.publication_proofs import matches_verification
from genie_one_eval.rules.published_results import report_heading
from genie_one_eval.store import publication
from genie_one_eval.store.ddl import QUESTION_EVALUATION_RESULTS, VERIFICATIONS

from .test_publication_recovery import T0, T1, _setup_run
from .test_publication_v2_retest import AFTER, BEFORE, FINISH, _pair


def _snapshot(store, rec):
    header = store.get_run(AFTER)
    meta = json.loads(header["publication_meta_json"])
    assert meta["output_version"] == 1
    path = store.volume_path("raw", AFTER, f"report-{meta['report_sha256']}.md")
    data = store.files.read_bytes(path)
    assert hashlib.sha256(data).hexdigest() == meta["report_sha256"]
    assert header["publication_id"].encode() in data
    return header, store.verifications(rec), data, list(store.files.writes)


@pytest.mark.parametrize("status", ["succeeded", "partial"])
def test_same_grade_keeps_sealed_cost_and_report_until_a_distinct_revision(status):
    engine, store, rid, *_ = _setup_run()
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(rid)["question_set_ref"], repeats=2)
    engine.table("scores").rows.clear()
    for row in engine.table("questions").rows:
        row["expectations_json"] = json.dumps({"schema_version": 1, "expected_facts": ["42"]})
    if status == "partial":
        engine.table("observations").rows.pop()

    def evaluate(at):
        start = len(engine.statements)
        for phase in ("grade", "publish"):
            services = build_services(engine, store.files, cfg)  # independent job tasks
            services.now = lambda: at
            run_phase(phase, rid, cfg, services)
        executed = len(engine.statements) - start
        header = store.get_run(rid)
        assert (header["phase"], header["status"], header["error"]) == ("publish", status, None)
        assert publication.read_committed_publication(store, rid).source == "published"
        return header, executed

    first, count = evaluate(T0)
    writes = list(store.files.writes)
    original = store.files.read_bytes(writes[-1])
    assert json.loads(first["cost_json"])["warehouse_statements"] == count
    assert f"Warehouse statements: {count};".encode() in original
    again, _ = evaluate(T1)
    assert again["publication_id"] == first["publication_id"]
    assert again["publication_meta_json"] == first["publication_meta_json"]
    assert (again["cost_json"], again["finished_at"]) == (first["cost_json"], first["finished_at"])
    assert store.files.writes == writes and store.files.read_bytes(writes[-1]) == original

    # A publish-only delivery must not charge the next real revision for its reads.
    replay = build_services(engine, store.files, cfg)
    run_phase("publish", rid, cfg, replay)
    assert replay.statements.count == 0
    assert store.get_run(rid) == again
    engine.table("questions").rows[0]["expectations_json"] = json.dumps(
        {"schema_version": 1, "expected_facts": ["999"]}
    )
    changed, extra = evaluate(T1)
    assert changed["publication_id"] != first["publication_id"]
    assert json.loads(changed["publication_meta_json"])["supersedes_publication_id"] == first["publication_id"]
    assert changed["finished_at"] == T1
    assert json.loads(changed["cost_json"])["warehouse_statements"] == count + extra
    assert f"Warehouse statements: {count + extra};".encode() in store.files.read_bytes(store.files.writes[-1])
    assert store.files.read_bytes(writes[-1]) == original


@pytest.mark.parametrize("boundary", ["initial_read", "grade_read", "report_read"])
def test_interrupted_identical_regrade_never_reprices_a_committed_report(monkeypatch, boundary):
    engine, store, rid, *_ = _setup_run()
    cfg = RunConfig(catalog="main", question_set_ref=store.get_run(rid)["question_set_ref"], repeats=2)
    engine.table("scores").rows.clear()
    for row in engine.table("questions").rows:
        row["expectations_json"] = json.dumps({"schema_version": 1, "expected_facts": ["42"]})

    def task(phase, now, fault=None):
        services = build_services(engine, store.files, cfg)
        services.now = lambda: now
        if fault:
            def unavailable(*args, **kwargs):
                raise OSError("transient read")

            owner, method = {
                "initial_read": (services.store, "get_run"),
                "grade_read": (pipeline, "_read_results"),
                "report_read": (store.files, "read_bytes"),
            }[boundary]
            fault.setattr(owner, method, unavailable)
        run_phase(phase, rid, cfg, services)

    def sealed():
        row = store.get_run(rid)
        return tuple(row[k] for k in ("publication_id", "publication_meta_json", "cost_json", "finished_at"))

    task("grade", T0)
    task("publish", T0)
    original, writes = sealed(), list(store.files.writes)
    if boundary == "report_read":
        task("grade", T1)
    expected = publication.PublicationError if boundary == "report_read" else OSError
    with monkeypatch.context() as fault, pytest.raises(expected):
        task("publish" if boundary == "report_read" else "grade", T1, fault)
    assert sealed() == original
    for phase in ("grade", "publish"):
        task(phase, T1)
        assert sealed() == original
    assert store.get_run(rid)["status"] == "succeeded" and store.files.writes == writes


@pytest.mark.parametrize("historical", [False, True])
@pytest.mark.parametrize("damage", [None, "report", "verdict"])
def test_same_revision_regrade_validates_existing_outputs_without_replacing_them(historical, damage):
    services, cfg, rec = _pair()
    store = services.store
    run_phase("publish", AFTER, cfg, services)
    header, _, _, _ = _snapshot(store, rec)
    path = store.files.writes[-1]
    verdict, = services.statements.inner.table("verifications").rows
    if historical:
        # Older V2 commits selected unversioned verification rows and the shared report.
        meta = json.loads(header["publication_meta_json"])
        del meta["report_sha256"], meta["output_version"]
        store.update_run(AFTER, publication_meta_json=json.dumps(meta))
        verdict["publication_id"] = None
        path = markdown.write(store, AFTER, report_heading(AFTER, header["publication_id"]) + "\n\nOriginal\n")
    if damage == "report":
        store.files.files[path] = b"not this revision\n"
    if damage == "verdict":
        verdict["result"] = "regressed"
    saved = store.get_run(AFTER)
    files, writes = dict(store.files.files), list(store.files.writes)
    rows = store.select(VERIFICATIONS, retest_run_id=AFTER)
    store.update_run(AFTER, phase="grade", status="running")
    # Same proof time makes this the exact same retest decision.
    if damage:
        with pytest.raises(publication.PublicationError, match="report" if damage == "report" else "verification"):
            run_phase("publish", AFTER, cfg, services)
    else:
        run_phase("publish", AFTER, cfg, services)
        assert store.get_run(AFTER) == saved
        run_phase("publish", AFTER, cfg, services)
        assert store.get_run(AFTER) == saved
    assert store.get_run(AFTER)["publication_meta_json"] == saved["publication_meta_json"]
    assert store.files.files == files and store.files.writes == writes
    assert store.select(VERIFICATIONS, retest_run_id=AFTER) == rows


@pytest.mark.parametrize("field", ["publication_meta_json", "cost_json"])
def test_same_revision_compare_and_swap_cannot_replace_sealed_fields(field):
    services, cfg, _ = _pair()
    store = services.store
    run_phase("publish", AFTER, cfg, services)
    store.update_run(AFTER, status="running", phase="publish")
    saved = store.get_run(AFTER)
    fields = {key: saved[key] for key in ("publication_id", "publication_meta_json", "publication_required_version")}
    extra = {"status": "succeeded"}
    if field == "cost_json":
        extra[field] = "{}"
    else:
        fields[field] = json.dumps(json.loads(saved[field]) | {"report_sha256": "a" * 64})
    with pytest.raises(publication.PublicationConflictError):
        publication.commit_publication(store, AFTER, fields, expected_publication_id=saved["publication_id"], **extra)
    assert store.get_run(AFTER) == saved


def test_interrupted_regrade_keeps_prior_outputs_and_never_exposes_staged_verdict(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    old, staged = _interrupt_regrade(services, cfg, monkeypatch, "commit")
    physical = store.select(VERIFICATIONS, retest_run_id=AFTER)
    assert {r.get("publication_id") for r in physical} == {old, staged}
    run, verdicts, _, _ = _snapshot(store, rec)
    assert run["publication_id"] == old
    assert [v["publication_id"] for v in verdicts] == [old]
    run_phase("publish", AFTER, cfg, services)
    assert [v["publication_id"] for v in store.verifications(rec)] == [staged]


def test_late_same_revision_writer_cannot_replace_the_winning_report_or_cost(monkeypatch):
    slow, cfg, rec = _pair()
    store = slow.store
    fast = build_services(slow.statements.inner, store.files, cfg)
    fast.now = lambda: FINISH
    write = markdown.write
    render = markdown.render
    winner = None

    def race(*args, **kwargs):
        nonlocal winner
        monkeypatch.setattr(markdown, "write", write)
        monkeypatch.setattr(markdown, "render", render)
        run_phase("publish", AFTER, cfg, fast)
        winner = _snapshot(store, rec)[:3]
        return write(*args, **kwargs)

    monkeypatch.setattr(markdown, "write", race)
    monkeypatch.setattr(markdown, "render", lambda **kwargs: render(**kwargs) + "\nLate delivery\n")
    with pytest.raises(publication.PublicationConflictError):
        run_phase("publish", AFTER, cfg, slow)
    assert winner == _snapshot(store, rec)[:3]
    assert b"Late delivery" not in winner[2]


def test_report_readback_failure_refuses_to_commit(monkeypatch):
    services, cfg, rec = _pair()
    store = services.store
    monkeypatch.setattr(store.files, "read_bytes", lambda path: b"incomplete")
    with pytest.raises(publication.PublicationError, match="report"):
        run_phase("publish", AFTER, cfg, services)
    assert not store.get_run(AFTER)["publication_id"]
    assert not store.verifications(rec)


@pytest.mark.parametrize("damage", [{"report_sha256": "../report"}, {"output_version": True},
                                    {"report_sha256": None}, {"output_version": 2}])
def test_a_malformed_output_pin_never_falls_back_to_shared_files(damage):
    services, cfg, rec = _pair()
    run_phase("publish", AFTER, cfg, services)
    store = services.store
    header, _, data, _ = _snapshot(store, rec)
    store.files.write_bytes(store.volume_path("raw", AFTER, markdown.REPORT_FILE), data)
    meta = json.loads(header["publication_meta_json"])
    store.update_run(AFTER, publication_meta_json=json.dumps(meta | damage))
    assert publication.read_committed_publication(store, AFTER).source == "unavailable"
    assert not store.verifications(rec)


def test_a_missing_committed_report_is_never_regenerated_from_current_inputs():
    services, cfg, rec = _pair()
    run_phase("publish", AFTER, cfg, services)
    store = services.store
    header, _, _, writes = _snapshot(store, rec)
    del store.files.files[writes[-1]]
    with pytest.raises(publication.PublicationError, match="report"):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER) == header
    assert store.files.writes == writes


@pytest.mark.parametrize("delivery", ["conflict", "identical", "interrupted"])
def test_another_delivery_commits_while_the_first_is_staging(monkeypatch, delivery):
    slow, cfg, rec = _pair()
    store = slow.store
    fast = build_services(slow.statements.inner, store.files, cfg)
    fast.now = lambda: FINISH if delivery == "identical" else FINISH + timedelta(minutes=1)
    stage = store.stage_question_results
    winner = None

    def interleave(rows):
        nonlocal winner
        run_phase("publish", AFTER, cfg, fast)
        winner = _snapshot(fast.store, rec)
        if delivery == "interrupted":
            raise OSError("lost staging acknowledgement")
        stage(rows)

    monkeypatch.setattr(store, "stage_question_results", interleave)
    if delivery == "identical":
        run_phase("publish", AFTER, cfg, slow)
    else:
        with pytest.raises(OSError if delivery == "interrupted" else publication.PublicationConflictError):
            run_phase("publish", AFTER, cfg, slow)
    run_phase("publish", AFTER, cfg, fast)  # The winner's own pins must still replay.
    assert _snapshot(fast.store, rec) == winner


@pytest.mark.parametrize("regrade", [False, True])
def test_competing_batches_before_commit_cannot_change_shared_outputs(monkeypatch, regrade):
    services, cfg, rec = _pair()
    store = services.store
    if regrade:
        run_phase("publish", AFTER, cfg, services)
        store.update_run(AFTER, phase="grade", status="running")
        services.now = lambda: FINISH + timedelta(hours=1)
    saved = dict(store.files.files), store.verifications(rec), store.get_run(AFTER)["publication_id"]
    stage = store.stage_run_measures

    def competing(rows):
        stage(rows)
        stage([dict(rows[0], publication_id="e" * 64)])

    monkeypatch.setattr(store, "stage_run_measures", competing)
    with pytest.raises(publication.PublicationConflictError, match="ambiguous_staged_publication"):
        run_phase("publish", AFTER, cfg, services)
    assert (store.files.files, store.verifications(rec), store.get_run(AFTER)["publication_id"]) == saved


def _interrupt_regrade(services, cfg, monkeypatch, boundary, *, depth=1):
    store = services.store
    history = set()
    for i in range(depth):
        services.now = lambda i=i: FINISH + timedelta(minutes=i)
        store.update_run(AFTER, phase="grade", status="running")
        run_phase("publish", AFTER, cfg, services)
        history.add(store.get_run(AFTER)["publication_id"])
    assert len(history) == depth
    original = store.get_run(AFTER)["publication_id"]
    store.update_run(AFTER, phase="grade", status="running")
    services.now = lambda: FINISH + timedelta(hours=1)

    def stop(*args, **kwargs):
        raise OSError("publication interrupted")

    with monkeypatch.context() as patch:
        owner, name = {"measures": (store, "stage_run_measures"), "report": (markdown, "write"),
                       "commit": (publication, "commit_publication")}[boundary]
        patch.setattr(owner, name, stop)
        with pytest.raises(OSError, match="publication interrupted"):
            run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["publication_id"] == original
    staged, = {r["publication_id"] for r in store.select(QUESTION_EVALUATION_RESULTS, run_id=AFTER)} - history
    services.now = lambda: FINISH + timedelta(hours=2)
    return original, staged


@pytest.mark.parametrize("boundary", ["measures", "report", "commit"])
@pytest.mark.parametrize("depth", [1, 3, 5])
def test_interrupted_superseding_publication_repairs_the_exact_staged_retest(monkeypatch, boundary, depth):
    services, cfg, rec = _pair()
    original, staged = _interrupt_regrade(services, cfg, monkeypatch, boundary, depth=depth)
    store = services.store
    run_phase("publish", AFTER, cfg, services)
    after = store.get_run(AFTER)
    assert after["publication_id"] == staged
    assert json.loads(after["publication_meta_json"])["supersedes_publication_id"] == original
    assert publication.read_committed_publication(store, AFTER).source == "published"
    row, = store.verifications(rec)
    assert row["verified_at"] == FINISH + timedelta(hours=1)
    assert matches_verification(row, store.fix_applications(rec)[0], store.get_run(BEFORE), after)
    saved = _snapshot(store, rec)
    run_phase("publish", AFTER, cfg, services)
    assert _snapshot(store, rec) == saved


@pytest.mark.parametrize("minutes", [3, 56], ids=["tied-with-current", "two-newer-stages"])
def test_deep_supersede_cannot_choose_an_ambiguous_stage(monkeypatch, minutes):
    services, cfg, _ = _pair()
    original, staged = _interrupt_regrade(services, cfg, monkeypatch, "commit", depth=4)
    store = services.store
    rows = store.question_evaluation_results(AFTER, publication_id=staged)
    store.stage_question_results([dict(rows[0], publication_id="d" * 64, published_at=FINISH + timedelta(minutes=minutes))])
    with pytest.raises(publication.PublicationError, match="ambiguous_staged_publication"):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["publication_id"] == original


def test_superseding_repair_refuses_changed_evidence(monkeypatch):
    services, cfg, rec = _pair()
    original, staged = _interrupt_regrade(services, cfg, monkeypatch, "report")
    store = services.store
    store.upsert_scores([Score(run_id=AFTER, question_id="control-0", repeat=0, check_id="rows_match",
                               outcome="pass", grader_kind="exact")])
    with pytest.raises(publication.PublicationError, match="staged_publication_changed"):
        run_phase("publish", AFTER, cfg, services)
    assert store.get_run(AFTER)["publication_id"] == original
    assert {r["publication_id"] for r in store.select(QUESTION_EVALUATION_RESULTS, run_id=AFTER)} == {original, staged}
    row, = store.verifications(rec)
    assert row["verified_at"] == FINISH
