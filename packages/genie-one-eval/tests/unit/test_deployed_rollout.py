"""Exercise run_task("prepare") as shipped. SDK response types, synthetic installation, no network."""

import io
import json
import pkgutil
import sys
import sysconfig
import time
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import Mock, call
from zipfile import ZipFile

import pytest
from databricks.sdk.service import apps, compute, iam, jobs, workspace
from genie_one_eval.contracts.run import PHASES
from genie_one_eval.jobs import entry
from genie_one_eval.pipeline import PublicationRolloutError
from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION
from genie_one_eval.store.ddl import ensure_tables
from genie_one_eval.store.publication import PUBLICATION_WRITER_ENV

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _start, _workspace

ADMIN = "/deployment/control/freeze.json"
REVIEW = "/review/control/qualification.json"
WHEEL = "/Workspace/deployment/genie_one_eval-0.1.0-py3-none-any.whl"
TARGET = {"workspace_id": 123, "catalog": "main", "schema": "genie_one_eval"}


def _encode(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()


def _digest(data):
    return sha256(data).hexdigest()


@pytest.fixture
def installation(monkeypatch, tmp_path):
    monkeypatch.delenv(PUBLICATION_WRITER_ENV, raising=False)
    root = tmp_path / "genie_one_eval"
    (root / "jobs").mkdir(parents=True)
    source = root / "jobs" / "entry.py"
    source.write_text("def prepare(): pass")
    (root / "pipeline.py").write_text("def run_phase(): pass")
    loaded = {}

    def resource(package, name):
        assert package == "genie_one_eval"
        return loaded[name] if name in loaded else (root / name).read_bytes()

    monkeypatch.setattr(pkgutil, "get_data", resource)
    monkeypatch.setattr(sysconfig, "get_path", lambda name: str(tmp_path))
    config = {
        **TARGET, "enabled": True, "job_id": 7, "app_name": "fixture-app",
        "freeze": {"path": ADMIN, "object_id": 11},
        "qualification": {"path": REVIEW, "object_id": 22},
    }
    anchor = source.with_name("publication_rollout.json")
    anchor.write_bytes(_encode(config))
    blob = io.BytesIO()
    with ZipFile(blob, "w") as wheel:
        for path in root.rglob("*"):
            if path.is_file():
                wheel.write(path, path.relative_to(tmp_path))

    w = _workspace()
    ensure_tables(w.engine, TARGET["catalog"], TARGET["schema"])
    store = _start(w).store
    store.update_run(RUN_1, job_run_id=50)
    w.get_workspace_id = lambda: 123
    w.current_user = Mock(me=Mock(return_value=iam.User(id="9")))
    ctx = Mock()
    ctx.workspaceId().get.return_value = "123"
    ctx.jobId().get.return_value = "7"
    ctx.currentRunId().get().id.return_value = 51
    runtime = Mock()
    runtime.dbutils.notebook.entry_point.getDbutils().notebook().getContext.return_value = ctx
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", runtime)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda: w)
    monkeypatch.setattr(entry, "widget_params", lambda: {
        "run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
        "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1",
    })
    app = apps.App(
        name=config["app_name"], id="fixture-app-id", service_principal_client_id="principal",
        service_principal_id=9, app_status=apps.ApplicationStatus(state=apps.ApplicationState.RUNNING),
        active_deployment=apps.AppDeployment(
            deployment_id="revision", status=apps.AppDeploymentStatus(state=apps.AppDeploymentState.SUCCEEDED),
        ),
    )
    w.apps = Mock(get=Mock(return_value=app))
    tasks = [
        jobs.Task(task_key=phase, max_retries=0, retry_on_timeout=False, disabled=False, environment_key="default",
                  depends_on=[jobs.TaskDependency(task_key=PHASES[index - 1])] if index else None,
                  run_if=jobs.RunIf.ALL_SUCCESS,
                  notebook_task=jobs.NotebookTask(notebook_path=f"/deployment/run_{phase}"))
        for index, phase in enumerate(PHASES)
    ]
    settings = jobs.JobSettings(
        max_concurrent_runs=1, queue=jobs.QueueSettings(enabled=False), tasks=tasks,
        environments=[jobs.JobEnvironment("default", compute.Environment(dependencies=[WHEEL]))],
    )
    job = jobs.Job(job_id=7, run_as_user_name="principal", settings=settings)
    now = int(time.time())
    running = jobs.RunState(life_cycle_state=jobs.RunLifeCycleState.RUNNING)
    blocked = jobs.RunState(life_cycle_state=jobs.RunLifeCycleState.BLOCKED)
    run = jobs.Run(
        job_id=7, run_id=50, original_attempt_run_id=50, attempt_number=0, run_type=jobs.RunType.JOB_RUN,
        start_time=(now - 10) * 1000, state=running, queue_duration=0,
        tasks=[jobs.RunTask.from_dict({
            **t.as_dict(), "run_id": 51 + index, "attempt_number": 0,
            "state": (running if index == 0 else blocked).as_dict(),
        }) for index, t in enumerate(tasks)],
    )
    w.jobs = Mock(get=Mock(return_value=job), get_run=Mock(return_value=run),
                  list_runs=Mock(return_value=[jobs.BaseRun(job_id=7, run_id=50, state=running)]))
    freeze = {
        **TARGET, "job_id": 7, "app_name": app.name, "app_id": app.id,
        "app_deployment_id": app.active_deployment.deployment_id, "app_sha256": _digest(b"reader"),
        "settings_sha256": _digest(_encode(settings.as_dict())), "wheel_sha256": _digest(blob.getvalue()),
        "valid_from": now - 60, "valid_until": now + 180, "freeze_id": _digest(b"new freeze"),
        "exclusive_through_drain": True, "other_readers_writers_excluded": True,
        "old_starts_retries_repairs_blocked": True, "queue_drained": True,
    }
    review = {
        **TARGET, "generation": _digest(_encode(freeze)), "schema_version": PUBLICATION_SCHEMA_VERSION,
        "valid_from": now - 45, "valid_until": now + 120, "app_sha256": freeze["app_sha256"],
        "wheel_sha256": freeze["wheel_sha256"], "inventory_complete": True, "independently_verified": True,
        "revision_storage_compatible": True, "pre_marker_jobs_excluded": True, "single_writer_enforced": True,
    }
    objects = {ADMIN: 11, REVIEW: 22}
    w.workspace = Mock()
    w.workspace.get_status.side_effect = lambda path: workspace.ObjectInfo(
        path=path, object_id=objects[path], object_type=workspace.ObjectType.FILE,
    )
    files = {WHEEL: blob.getvalue()}

    def download(path, *, format):
        assert format == workspace.ExportFormat.AUTO
        return io.BytesIO(files.get(path) if path in files else _encode({ADMIN: freeze, REVIEW: review}[path]))

    w.workspace.download.side_effect = download
    return SimpleNamespace(w=w, ctx=ctx, app=app, job=job, run=run, config=config, anchor=anchor, loaded=loaded,
                           freeze=freeze, review=review, files=files, source=source, objects=objects, store=store)


@pytest.mark.parametrize("dispatch", [
    "matched", "missing", "other_run", "task_id", "duplicate", "changed", "interactive_duplicate", "shared_dispatch",
])
def test_packaged_opt_in_checks_live_apps_jobs_and_both_current_records(installation, dispatch):
    i = installation
    if dispatch == "missing":
        i.store.update_run(RUN_1, job_run_id=None)
    if dispatch == "other_run":
        i.store.update_run(RUN_1, job_run_id=99)
    if dispatch == "task_id":
        i.store.update_run(RUN_1, job_run_id=i.run.tasks[0].run_id)
    if dispatch == "duplicate":
        rows = i.w.engine.table("runs").rows
        rows.append({**rows[0], "job_run_id": 99})
    if dispatch in ("interactive_duplicate", "shared_dispatch"):
        rows = i.w.engine.table("runs").rows
        rows.append({**rows[0], "job_run_id": 99 if dispatch == "interactive_duplicate" else 50,
                     "config_json": '{"mode":"interactive"}'})
        before = [dict(row) for row in rows]
    if dispatch == "changed":
        download = i.w.workspace.download.side_effect

        def reassign(path, *, format):
            data = download(path, format=format)
            if path == REVIEW and i.w.jobs.get_run.call_count == 2:
                i.store.update_run(RUN_1, job_run_id=99)
            return data

        i.w.workspace.download.side_effect = reassign
    if dispatch != "matched":
        with pytest.raises(PublicationRolloutError, match="^publication_rollout_unconfirmed$"):
            entry.run_task("prepare")
        row = i.store.get_run(RUN_1)
        assert row["publication_required_version"] is None and not row.get("phase")
        if dispatch in ("interactive_duplicate", "shared_dispatch"):
            assert rows == before
        return
    assert entry.run_task("prepare") == RUN_1
    assert i.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    assert i.w.apps.get.call_args_list == [call(name="fixture-app")] * 2
    assert i.w.jobs.get.call_args_list == [call(job_id=7)] * 2
    assert i.w.jobs.list_runs.call_args_list == [call(job_id=7, active_only=True)] * 2
    assert i.w.jobs.get_run.call_args_list == [call(run_id=50, include_history=True)] * 2
    reads = [c.args[0] for c in i.w.workspace.download.call_args_list]
    assert reads.count(ADMIN) == reads.count(REVIEW) == reads.count(WHEEL) == 2
    assert reads.index(ADMIN) < reads.index(REVIEW) < len(reads) - 1 - reads[::-1].index(ADMIN)
    # A rollback doesn't turn a recorded obligation into a legacy run, or require new permission.
    i.anchor.unlink()
    i.w.workspace.reset_mock()
    assert entry.run_task("prepare") == RUN_1
    assert i.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    assert not i.w.workspace.mock_calls


def test_a_reassigned_dispatch_cannot_receive_the_marker(installation, monkeypatch):
    from genie_one_eval.store.publication import PublicationConflictError

    engine = installation.w.engine
    execute = engine.execute
    changed = []

    def reassign_at_update(sql, params=()):
        if sql.startswith("UPDATE ") and "`publication_required_version` =" in sql:
            row, = engine.table("runs").rows
            row["job_run_id"] = 99
            changed.append(dict(row))
        return execute(sql, params)

    monkeypatch.setattr(engine, "execute", reassign_at_update)
    with pytest.raises(PublicationConflictError):
        entry.run_task("prepare")
    assert len(changed) == 1 and engine.table("runs").rows == changed


def test_no_packaged_authority_is_off_and_cannot_be_replaced_by_env(installation, monkeypatch):
    i = installation
    i.anchor.unlink()
    monkeypatch.setenv("G1E_PUBLICATION_ROLLOUT", _encode(i.config).decode())
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    with pytest.raises(PublicationRolloutError, match="publication_rollout_unconfirmed"):
        entry.run_task("prepare")
    assert i.store.get_run(RUN_1)["publication_required_version"] is None
    assert not i.w.workspace.mock_calls


def test_new_deployment_never_backfills_a_legacy_prepare(installation):
    i = installation
    i.anchor.unlink()
    i.store.update_run(RUN_1, job_run_id=None)
    assert entry.run_task("prepare") == RUN_1
    i.anchor.write_bytes(_encode(i.config))
    assert entry.run_task("prepare") == RUN_1
    assert i.store.get_run(RUN_1)["publication_required_version"] is None
    assert not i.w.workspace.mock_calls


@pytest.mark.parametrize("field", ["workspaceId", "jobId", "sdk"])
def test_another_installation_is_rejected_before_touching_the_run(installation, field):
    i = installation
    if field == "sdk":
        i.w.get_workspace_id = lambda: 124
    else:
        getattr(i.ctx, field)().get.return_value = "999"
    with pytest.raises(PublicationRolloutError):
        entry.run_task("prepare")
    assert i.store.get_run(RUN_1)["status"] == "queued"
    assert not i.w.workspace.mock_calls


@pytest.mark.parametrize("fault", [
    "wrong_workspace", "wrong_job", "wrong_task", "sdk_workspace", "wrong_catalog", "same_object",
    "shared_location", "replaced_file", "invalid_json", "duplicate_key", "unexpected_field", "unknown_flag",
    "wrong_approval_target", "wrong_freeze_target", "no_freeze", "other_reader", "old_jobs", "not_drained",
    "expired", "future", "unbounded", "stale_approval", "renewed_freeze", "unqualified_app", "unqualified_job",
    "not_independent", "incomplete", "bad_schema", "other_principal", "run_as", "stopped_app", "pending_app",
    "app_redeployed", "job_changed", "parallel", "queued", "automatic_retry", "extra_active", "missing_active",
    "before_freeze", "before_review", "past_freeze", "queued_run", "retry", "repair", "task_retry",
    "actual_retry", "unknown_retry", "actual_timeout_retry", "actual_disabled", "unknown_enabled", "later_attempt",
    "missing_dependency", "wrong_dependency", "conditional_dependency", "wrong_run_if", "unknown_run_if",
    "concurrent_publish", "finished_publish", "unknown_publish_state", "conflicting_status", "bad_qualified_graph",
    "task_replaced", "partial_run", "partial_job", "swapped_run", "mutated_freeze",
    "other_wheel", "different_install", "extra_module", "loaded_elsewhere", "unavailable", "revoked", "changed_during_read",
])
def test_unprovable_deployments_never_mark_new_runs(installation, fault):
    i = installation
    if fault == "wrong_workspace":
        i.ctx.workspaceId().get.return_value = "124"
    if fault == "wrong_job":
        i.ctx.jobId().get.return_value = "8"
    if fault == "wrong_task":
        i.ctx.currentRunId().get().id.return_value = 52
    if fault == "sdk_workspace":
        i.w.get_workspace_id = lambda: 124
    if fault == "wrong_catalog":
        i.config["catalog"] = "different"
    if fault == "same_object":
        i.config["qualification"]["object_id"] = i.objects[REVIEW] = 11
    if fault == "shared_location":
        i.config["freeze"]["path"] = "/Shared/freeze.json"
    i.anchor.write_bytes(_encode(i.config))
    if fault == "replaced_file":
        i.objects[REVIEW] = 23
    if fault == "invalid_json":
        i.files[ADMIN] = b"private diagnostic"
    if fault == "duplicate_key":
        i.files[REVIEW] = b'{"inventory_complete":false,' + _encode(i.review)[1:]
    if fault == "unexpected_field":
        i.review["allow_override"] = True
    if fault == "unknown_flag":
        i.freeze["exclusive_through_drain"] = 1
    if fault == "wrong_approval_target":
        i.review["schema"] = "other"
    if fault == "wrong_freeze_target":
        i.freeze["workspace_id"] = 124
    if fault == "no_freeze":
        i.freeze["exclusive_through_drain"] = False
    if fault == "other_reader":
        i.freeze["other_readers_writers_excluded"] = False
    if fault == "old_jobs":
        i.freeze["old_starts_retries_repairs_blocked"] = False
    if fault == "not_drained":
        i.freeze["queue_drained"] = False
    if fault == "expired":
        i.freeze["valid_until"] = int(time.time())
    if fault == "future":
        i.freeze["valid_from"] = int(time.time()) + 30
    if fault == "unbounded":
        i.freeze["valid_until"] += 86400
    if fault == "stale_approval":
        i.review["valid_until"] = int(time.time())
    if fault == "unqualified_app":
        i.review["app_sha256"] = _digest(b"older")
    if fault == "unqualified_job":
        i.review["wheel_sha256"] = _digest(b"older")
    if fault == "not_independent":
        i.review["independently_verified"] = False
    if fault == "incomplete":
        i.review["inventory_complete"] = "true"
    if fault == "bad_schema":
        i.review["schema_version"] = True
    if fault == "other_principal":
        i.w.current_user.me.return_value.id = "10"
    if fault == "run_as":
        i.job.run_as_user_name = "other"
    if fault == "stopped_app":
        i.app.app_status.state = apps.ApplicationState.UNAVAILABLE
    if fault == "pending_app":
        i.app.pending_deployment = apps.AppDeployment()
    if fault == "app_redeployed":
        i.app.active_deployment.deployment_id = "next"
    if fault == "job_changed":
        i.job.settings.tags = {"version": "new"}
    if fault == "parallel":
        i.job.settings.max_concurrent_runs = 4
    if fault == "queued":
        i.job.settings.queue.enabled = True
    if fault == "automatic_retry":
        i.job.settings.tasks[-1].max_retries = 1
    if fault in {"parallel", "queued", "automatic_retry"}:
        i.freeze["settings_sha256"] = _digest(_encode(i.job.settings.as_dict()))
    if fault == "extra_active":
        i.w.jobs.list_runs.return_value.append(jobs.BaseRun(run_id=99))
    if fault == "missing_active":
        i.w.jobs.list_runs.return_value = []
    if fault == "before_freeze":
        i.run.start_time -= 120_000
    if fault == "before_review":
        i.run.start_time = (i.review["valid_from"] - 1) * 1000
    if fault == "past_freeze":
        i.review["valid_until"] = i.freeze["valid_until"] + 1
    if fault == "queued_run":
        i.run.queue_duration = 3000
    if fault == "swapped_run":
        i.run.job_run_id = 99
    if fault == "mutated_freeze":
        # The reviewer must certify the exact freeze, even if all release pins are unchanged.
        i.files[ADMIN] = _encode(i.freeze) + b"\n"
    if fault == "retry":
        i.run.attempt_number = 1
    if fault == "repair":
        i.run.repair_history = [jobs.RepairHistoryItem(type=jobs.RepairHistoryItemType.REPAIR)]
    if fault == "task_retry":
        i.run.tasks[0].attempt_number = 1
    publish = i.run.tasks[-1]
    if fault == "actual_retry":
        publish.max_retries = 1
    if fault == "unknown_retry":
        publish.max_retries = None
    if fault == "actual_timeout_retry":
        publish.retry_on_timeout = True
    if fault == "actual_disabled":
        publish.disabled = True
    if fault == "unknown_enabled":
        publish.disabled = None
    if fault == "later_attempt":
        publish.attempt_number = 1
    if fault == "missing_dependency":
        publish.depends_on = None
    if fault == "wrong_dependency":
        publish.depends_on[0].task_key = "prepare"
    if fault == "conditional_dependency":
        publish.depends_on[0].outcome = "true"
    if fault == "wrong_run_if":
        publish.run_if = jobs.RunIf.ALL_DONE
    if fault == "unknown_run_if":
        publish.run_if = None
    if fault == "concurrent_publish":
        publish.state.life_cycle_state = jobs.RunLifeCycleState.RUNNING
    if fault == "finished_publish":
        publish.state.life_cycle_state = jobs.RunLifeCycleState.TERMINATED
    if fault == "unknown_publish_state":
        publish.state = None
    if fault == "conflicting_status":
        publish.status = jobs.RunStatus(state=jobs.RunLifecycleStateV2State.RUNNING)
    if fault == "bad_qualified_graph":
        publish.depends_on = i.job.settings.tasks[-1].depends_on = []
        i.freeze["settings_sha256"] = _digest(_encode(i.job.settings.as_dict()))
    if fault == "task_replaced":
        i.run.tasks[-1].notebook_task = jobs.NotebookTask(notebook_path="/other/publish")
    if fault == "partial_run":
        i.run.next_page_token = "partial"
    if fault == "partial_job":
        i.job.has_more = True
    if fault == "other_wheel":
        i.files[WHEEL] = b"another artifact"
    if fault == "different_install":
        i.source.write_text("def old_prepare(): pass")
    if fault == "loaded_elsewhere":
        i.loaded["pipeline.py"] = b"def old_run_phase(): pass"
    if fault == "extra_module":
        i.source.with_name("extra.py").write_text("pass")
    if fault == "unavailable":
        i.w.workspace.download.side_effect = RuntimeError("private diagnostic")
    if fault in {"revoked", "changed_during_read"}:
        original = i.w.workspace.download.side_effect
        watched = REVIEW if fault == "revoked" else ADMIN

        def changed(path, *, format):
            result = original(path, format=format)
            if path == watched:
                i.files[watched] = b"{}"
            return result

        i.w.workspace.download.side_effect = changed
    if fault != "renewed_freeze":
        i.review["generation"] = _digest(_encode(i.freeze))
    else:
        i.freeze["freeze_id"] = _digest(b"another freeze")
    with pytest.raises(PublicationRolloutError, match="^publication_rollout_unconfirmed$"):
        entry.run_task("prepare")
    row = i.store.get_run(RUN_1)
    assert row["publication_required_version"] is None and not row.get("phase")
    assert "private diagnostic" not in str(row.get("error"))
