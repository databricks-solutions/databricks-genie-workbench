"""Read-only publication admission for one isolated installation.

The build owner packages jobs/publication_rollout.json in the immutable runner
wheel, never in this repository. It pins two pre-existing Workspace files by
path AND object ID. Only the operator may replace the freeze contents; only
the independent reviewer may replace the qualification. The app, runner and
submitters must have no write access to either. These ownership boundaries
and exclusion through drain are prerequisites, not inferred from Jobs lists.

Supported topology: one active app deployment, one non-queued runner, one
wheel for every phase and any permitted repair. No other eligible builds.
"""

from __future__ import annotations

import io
import json
import pkgutil
import re
import sysconfig
import time
from hashlib import sha256
from pathlib import Path
from typing import Annotated
from zipfile import ZipFile

from databricks.sdk.service import apps, jobs, workspace
from pydantic import BaseModel, ConfigDict, Field, PositiveInt

from genie_one_eval.contracts.run import PHASES
from genie_one_eval.store.rollout import (
    AdmissionWindow,
    RolloutApproval,
    RolloutAuthority,
    RolloutDeployment,
    RolloutQualification,
    RolloutTarget,
    WriterInventory,
)

_DOCUMENT_LIMIT = 16 * 1024
_WHEEL_LIMIT = 10 * 1024 * 1024
_ADMISSION_SECONDS = 15 * 60
_Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Name = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,255}$")]


def _require(ok: bool) -> None:
    if not ok:
        raise ValueError("publication_rollout_unconfirmed")


class _Record(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class _File(_Record):
    path: str
    object_id: PositiveInt


class _Target(_Record):
    workspace_id: PositiveInt
    catalog: _Name
    schema_name: _Name = Field(alias="schema")

    def target(self) -> RolloutTarget:
        return RolloutTarget(workspace_id=self.workspace_id, catalog=self.catalog, schema=self.schema_name)


class Installation(_Target):
    enabled: bool
    app_name: _Name
    job_id: PositiveInt
    freeze: _File
    qualification: _File


class _RecordWithPins(_Target):
    valid_from: PositiveInt
    valid_until: PositiveInt
    app_sha256: _Digest
    wheel_sha256: _Digest

    def deployment(self, generation: str) -> RolloutDeployment:
        wheel = frozenset({self.wheel_sha256})
        return RolloutDeployment(generation=generation, app_readers=frozenset({self.app_sha256}),
                                 job_writers=wheel, job_consumers=wheel, retry_jobs=wheel)


class _Freeze(_RecordWithPins):
    freeze_id: _Digest  # new for every admission window, including rollback
    app_name: _Name
    app_id: _Name
    app_deployment_id: _Name
    job_id: PositiveInt
    settings_sha256: _Digest
    exclusive_through_drain: bool
    other_readers_writers_excluded: bool
    old_starts_retries_repairs_blocked: bool
    queue_drained: bool


class _Review(_RecordWithPins):
    generation: _Digest  # SHA-256 of the operator's exact freeze bytes
    schema_version: PositiveInt
    inventory_complete: bool
    independently_verified: bool
    revision_storage_compatible: bool
    pre_marker_jobs_excluded: bool
    single_writer_enforced: bool


def _unique(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs))
    return result


def _parse(raw: bytes, model):
    _require(0 < len(raw) <= _DOCUMENT_LIMIT)
    return model.model_validate(json.loads(raw.decode("utf-8"), object_pairs_hook=_unique))


def installation() -> Installation | None:
    """Absence alone is the normal off build. A broken opt-in must never silently run legacy."""
    try:
        resource = pkgutil.get_data("genie_one_eval", "jobs/publication_rollout.json")
    except FileNotFoundError:
        return None
    _require(type(resource) is bytes)
    pin = _parse(resource, Installation)
    _require(pin.enabled and pin.freeze.path != pin.qualification.path
             and pin.freeze.object_id != pin.qualification.object_id)
    for record in (pin.freeze, pin.qualification):
        _require(re.fullmatch(r"(?:/[A-Za-z0-9_@.+-]+)+\.json", record.path) is not None
                 and not {".", ".."}.intersection(record.path.split("/"))
                 and record.path.split("/")[1].lower() not in {"shared", "workspace"})
    return pin


def _download(w, path: str, limit: int) -> bytes:
    with w.workspace.download(path, format=workspace.ExportFormat.AUTO) as stream:
        data = stream.read(limit + 1)
        _require(0 < len(data) <= limit and not stream.read(1))
        return data


def _record(w, pin: _File) -> bytes:
    status = w.workspace.get_status(pin.path)
    _require(status.object_type is workspace.ObjectType.FILE and status.path == pin.path
             and type(status.object_id) is int and status.object_id == pin.object_id)
    data = _download(w, pin.path, _DOCUMENT_LIMIT)
    _require(w.workspace.get_status(pin.path) == status)
    return data


def _writer(w, dependencies: list[str], expected: str) -> str:
    """The configured wheel isn't proof of what this task loaded (e.g. an old cached wheel)."""
    path, = [p for p in dependencies if re.fullmatch(r"/Workspace/.+/genie_one_eval-[^/]+\.whl", p)]
    data = _download(w, path, _WHEEL_LIMIT)
    digest = sha256(data).hexdigest()
    _require(digest == expected)
    # Only unpacked, pure-Python wheel installs. Compare both the complete
    # installed file set and the resources of the package Python actually loaded.
    root = Path(sysconfig.get_path("purelib")) / "genie_one_eval"
    _require(root.is_absolute() and root.is_dir() and not root.is_symlink())
    installed = {}
    for file in root.rglob("*"):
        _require(not file.is_symlink())
        if file.is_file() and "__pycache__" not in file.relative_to(root).parts:
            installed[file.relative_to(root.parent).as_posix()] = file
    with ZipFile(io.BytesIO(data)) as wheel:
        members = [m for m in wheel.infolist() if m.filename.startswith("genie_one_eval/") and not m.is_dir()]
        _require(0 < len(installed) == len(members) and set(installed) == {m.filename for m in members}
                 and sum(m.file_size for m in members) <= 4 * _WHEEL_LIMIT)
        for member in members:
            loaded = pkgutil.get_data("genie_one_eval", member.filename.removeprefix("genie_one_eval/"))
            _require(wheel.read(member) == installed[member.filename].read_bytes() == loaded)
    return digest


def _require_phase(task: jobs.Task | jobs.RunTask) -> None:
    """Both snapshots must independently prove the same single-attempt, success-only chain."""
    index = PHASES.index(task.task_key)
    dependencies = [jobs.TaskDependency(task_key=PHASES[index - 1])] if index else []
    # An absent SDK enum can also mean an unknown server value.
    _require(task.disabled is False and task.retry_on_timeout is False
             and type(task.max_retries) is int and task.max_retries == 0
             and task.run_if is jobs.RunIf.ALL_SUCCESS
             and (task.depends_on if task.depends_on is not None else []) == dependencies)


def _observed_runner(w, pin: Installation, freeze: _Freeze) -> jobs.JobSettings:
    app = w.apps.get(name=pin.app_name)
    _require(app.name == pin.app_name and app.id == freeze.app_id and app.pending_deployment is None
             and app.app_status.state is apps.ApplicationState.RUNNING
             and app.active_deployment.status.state is apps.AppDeploymentState.SUCCEEDED
             and app.active_deployment.deployment_id == freeze.app_deployment_id)
    job = w.jobs.get(job_id=pin.job_id)
    _require(type(job.job_id) is int and job.job_id == pin.job_id and not job.has_more and not job.next_page_token
             and type(app.service_principal_id) is int and app.service_principal_id > 0
             and w.current_user.me().id == str(app.service_principal_id)
             and type(app.service_principal_client_id) is str and bool(app.service_principal_client_id.strip())
             and job.run_as_user_name == app.service_principal_client_id)
    settings = job.settings
    canonical = json.dumps(settings.as_dict(), sort_keys=True, separators=(",", ":")).encode()
    _require(sha256(canonical).hexdigest() == freeze.settings_sha256
             and type(settings.max_concurrent_runs) is int and settings.max_concurrent_runs == 1
             and settings.queue.enabled is False and settings.continuous is None
             and settings.schedule is None and settings.trigger is None and settings.git_source is None)
    env, = settings.environments
    _require(bool(env.environment_key) and len(settings.tasks) == len(PHASES)
             and {t.task_key for t in settings.tasks} == set(PHASES))
    for task in settings.tasks:
        _require_phase(task)
        _require(task.environment_key == env.environment_key and not task.libraries
                 and bool(task.notebook_task.notebook_path) and task.notebook_task.source in (None, jobs.Source.WORKSPACE))
    return settings


def _execution(w, job_id: int, task_id: int, settings: jobs.JobSettings) -> jobs.Run:
    # Exhaust the SDK iterator, including queued work. No task/job parameters
    # are used as evidence. Checking this job is not a workspace-wide lock.
    active, = w.jobs.list_runs(job_id=job_id, active_only=True)
    _require(type(active.run_id) is int and active.run_id > 0 and type(active.job_id) is int and active.job_id == job_id
             and active.state.life_cycle_state is jobs.RunLifeCycleState.RUNNING)
    run = w.jobs.get_run(run_id=active.run_id, include_history=True)
    _require(run.run_type is jobs.RunType.JOB_RUN and type(run.job_id) is int and run.job_id == job_id
             and type(run.run_id) is int and run.run_id == active.run_id
             and (run.job_run_id is None or (type(run.job_run_id) is int and run.job_run_id == run.run_id))
             and run.state.life_cycle_state is jobs.RunLifeCycleState.RUNNING
             and not run.next_page_token and not run.has_more and not run.git_source
             and type(run.start_time) is int and run.start_time > 0
             and type(run.queue_duration) is int and run.queue_duration == 0
             and type(run.attempt_number) is int and run.attempt_number == 0
             and type(run.original_attempt_run_id) is int and run.original_attempt_run_id == run.run_id
             and all(h.type is jobs.RepairHistoryItemType.ORIGINAL for h in run.repair_history or ()))
    tasks = {task.task_key: task for task in run.tasks}
    _require(len(run.tasks) == len(PHASES) and tasks.keys() == set(PHASES))
    for configured in settings.tasks:
        actual = tasks[configured.task_key]
        _require_phase(actual)
        _require(actual.environment_key == configured.environment_key and not actual.libraries
                 and actual.notebook_task.notebook_path == configured.notebook_task.notebook_path
                 and actual.notebook_task.source in (None, jobs.Source.WORKSPACE) and not actual.git_source
                 and type(actual.attempt_number) is int and actual.attempt_number == 0
                 and actual.state.result_state is None)
        state = actual.state.life_cycle_state
        if actual.task_key == "prepare":
            _require(type(actual.run_id) is int and actual.run_id == task_id
                     and state is jobs.RunLifeCycleState.RUNNING)
        else:
            _require(state in (jobs.RunLifeCycleState.BLOCKED, jobs.RunLifeCycleState.PENDING))
        if actual.status is not None:
            _require(actual.status.state is jobs.RunLifecycleStateV2State(state.value)
                     and actual.status.termination_details is None)
    return run


def bind_deployed(w, pin: Installation, *, catalog: str, schema: str) -> RolloutAuthority:
    """Reject a different installation before even the pipeline's initial status write."""
    from databricks.sdk.runtime import dbutils

    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    workspace_id = w.get_workspace_id()
    _require(type(workspace_id) is int and workspace_id == pin.workspace_id
             and (catalog, schema) == (pin.catalog, pin.schema_name)
             and str(ctx.workspaceId().get()) == str(pin.workspace_id)
             and str(ctx.jobId().get()) == str(pin.job_id))
    task_id = ctx.currentRunId().get().id()
    _require(type(task_id) is int and task_id > 0)

    def inventory(expected: RolloutTarget) -> WriterInventory:
        _require(expected == pin.target())
        raw = _record(w, pin.freeze)
        freeze = _parse(raw, _Freeze)
        _require(freeze.target() == expected and freeze.job_id == pin.job_id and freeze.app_name == pin.app_name
                 and freeze.exclusive_through_drain and freeze.other_readers_writers_excluded
                 and freeze.old_starts_retries_repairs_blocked and freeze.queue_drained
                 and freeze.valid_from <= time.time() < freeze.valid_until
                 and freeze.valid_until - freeze.valid_from <= _ADMISSION_SECONDS)
        settings = _observed_runner(w, pin, freeze)
        run = _execution(w, pin.job_id, task_id, settings)
        window = AdmissionWindow(valid_from=freeze.valid_from, valid_until=freeze.valid_until,
                                 job_run_id=run.run_id, started_ms=run.start_time)
        writer = _writer(w, settings.environments[0].spec.dependencies, freeze.wheel_sha256)
        return WriterInventory(target=freeze.target(), deployment=freeze.deployment(sha256(raw).hexdigest()),
                               writer=writer, window=window)

    def approval(expected: RolloutTarget, generation: str) -> RolloutApproval:
        review = _parse(_record(w, pin.qualification), _Review)
        _require(review.target() == expected and review.generation == generation
                 and review.valid_until - review.valid_from <= _ADMISSION_SECONDS)
        qualification = RolloutQualification(
            deployment=review.deployment(review.generation), schema_version=review.schema_version,
            inventory_complete=review.inventory_complete, independently_verified=review.independently_verified,
            revision_storage_compatible=review.revision_storage_compatible,
            pre_marker_jobs_excluded=review.pre_marker_jobs_excluded,
            single_writer_enforced=review.single_writer_enforced,
        )
        return RolloutApproval(target=review.target(), qualification=qualification,
                               valid_from=review.valid_from, valid_until=review.valid_until)

    return RolloutAuthority(inventory=inventory, approval=approval)
