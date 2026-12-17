"""The Genie One Eval job (genie-one-eval-runner) through the Jobs API, as the app SP.

``start_run`` sends exactly the job parameters package/job_params.yaml@1 declares;
``phase_statuses`` reads each phase's status and times from the job run's tasks
, falling back to ``runs.phase`` when the Jobs API can't answer.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from backend.models import PhaseStatus
from backend.services.auth import get_databricks_host, get_service_principal_client
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

PHASES: tuple[str, ...] = ("prepare", "ask", "grade", "publish")
DEFAULT_CONCURRENCY = 4

# package/job_params.yaml@1 schema.properties, in contract order (1.6, ADR-118: no eval_identity; a run asks as its
# asking groups, which runs.config_json records). run_now rejects an
# undeclared key, and the job reads every one of these.
JOB_PARAMETER_KEYS: tuple[str, ...] = (
    "run_id", "catalog", "schema", "question_set_ref", "repeats", "concurrency", "warehouse_id",
)


# The optional keys (package/job_params.yaml 1.1), each defaulting to "".
# job_params 1.6: eval_secret_scope is no longer sent; the eval_sp mode is removed.
M2_JOB_PARAMETER_KEYS: tuple[str, ...] = ("llm_endpoint", "experiment_folder")

# The optional key StartRunRequest.clear_history sets (package/job_params.yaml 1.3), with the
# default the job applies when it is absent. It goes only when the job declares it; a job that
# doesn't clears by this default, so an opt-out on such a job is refused.
CLEAR_HISTORY_KEY = "clear_history"
CLEAR_HISTORY_JOB_DEFAULTS: dict[str, str] = {CLEAR_HISTORY_KEY: "true"}


def can_opt_out(declared: set[str] | None) -> bool:
    """True only when the job is read and declares clear_history: an unread job is no opt-out."""
    return declared is not None and CLEAR_HISTORY_KEY in declared


def declared_parameters(settings: EvalSettings) -> set[str] | None:
    """The parameter names the job declares, or None when the job can't be read."""
    try:
        job = get_service_principal_client().jobs.get(settings.job_id)
        return {p.name for p in (getattr(job.settings, "parameters", None) or [])}
    except Exception as exc:  # noqa: BLE001 - then only the keys go, which every job declares
        logger.warning("Could not read the job's parameters; sending the M1 set (%s)", type(exc).__name__)
        return None


def job_parameters(settings: EvalSettings, *, run_id: str, question_set_ref: str,
                   repeats: int, declared: set[str] | None = None,
                   clear_history: bool = True) -> dict[str, str]:
    """The run_now ``job_parameters``: strings, as Jobs job parameters are.

    An key goes only when its setting is non-empty and the job declares it, since
    run_now rejects an undeclared key: an early deploy still starts M1-style runs
    (WI-M2-15 is the human's).
    job_params 1.6: no ``eval_identity``; the run's asker is the asking run the ask task submits as the
    group (genie_one_eval_asking), never a job parameter."""
    parameters = {
        "run_id": run_id,
        "catalog": settings.catalog or "",
        "schema": settings.schema or "",
        "question_set_ref": question_set_ref,
        "repeats": str(repeats),
        "concurrency": str(DEFAULT_CONCURRENCY),
        "warehouse_id": settings.warehouse_id or "",
    }
    for key in M2_JOB_PARAMETER_KEYS:
        value = getattr(settings, key)
        if not value:
            continue
        if declared is None or key not in declared:
            logger.warning("%s is set but the job doesn't declare it; not sent", key)
            continue
        parameters[key] = value
    if can_opt_out(declared):
        parameters[CLEAR_HISTORY_KEY] = "true" if clear_history is True else "false"
    elif clear_history is not True:
        # The router refuses this start first; never send a run that would clear anyway.
        raise ValueError("clear_history false on a job that doesn't declare it")
    return parameters


def start_run(settings: EvalSettings, parameters: dict[str, str]) -> int:
    """``jobs.run_now`` on the configured job; returns the job run ID."""
    ws = get_service_principal_client()
    waiter = ws.jobs.run_now(
        job_id=settings.job_id,
        idempotency_token=parameters["run_id"],
        job_parameters=parameters,
    )
    return int(waiter.run_id)


def cancel_run(job_run_id: int) -> None:
    """``jobs.cancel_run`` without waiting: the runs row is the router's to mark (uc 1.19)."""
    get_service_principal_client().jobs.cancel_run(run_id=int(job_run_id))


def workspace_host() -> str | None:
    """The workspace URL for links, or None: a missing link must not fail a read."""
    try:
        return get_databricks_host() or None
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not resolve the workspace host for links (%s)", type(exc).__name__)
        return None


def run_page_url(job_id: int | None, job_run_id: int | None) -> str | None:
    """A job run's page, the one shape every link uses; None without a job, run or host."""
    if job_run_id is None or job_id is None:
        return None
    host = workspace_host()
    return f"{host}/jobs/{job_id}/runs/{job_run_id}" if host else None


def job_run_url(settings: EvalSettings, job_run_id: int | None) -> str | None:
    """An evaluation run's page (the eval job)."""
    return run_page_url(settings.job_id, job_run_id)


def generate_run_url(settings: EvalSettings, job_run_id: int | None) -> str | None:
    """api 1.56: a generate run's page (the generate job)."""
    return run_page_url(settings.generate_job_id, job_run_id)


def _ms(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value / 1000, tz=UTC) if value else None


def _enum(value: Any) -> str:
    return str(getattr(value, "value", value) or "")


_ENDED_LIFE_CYCLES = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR"})

# The closed words a run's error takes when the job ended without the run recording its own end
# ('<phase>: <word>', api RunDetail.error). Each is read from the Jobs API, never from a message.
JOB_END_WORDS: tuple[str, ...] = ("timed_out", "cancelled", "failed", "internal_error", "unrecorded")


@dataclass(frozen=True)
class JobRunEnd:
    """How a job run ended. ``phase`` is the task that stopped the run (None when no task did);
    ``word`` one of JOB_END_WORDS; ``cancelled`` when the job run itself was cancelled."""
    phase: str | None
    word: str
    cancelled: bool
    finished_at: datetime | None


def _job_state(job_run) -> tuple[str, str]:
    state = getattr(job_run, "state", None)
    return (_enum(getattr(state, "life_cycle_state", None)), _enum(getattr(state, "result_state", None)))


def _stop_word(life: str, result: str) -> str | None:
    """The closed word for one task's (or the job's) end, or None when it didn't stop the run itself: it succeeded, was
    skipped, or stopped only because a task before it did (UPSTREAM_*)."""
    if life == "INTERNAL_ERROR":
        return "internal_error"
    if result == "TIMEDOUT":
        return "timed_out"
    if result == "CANCELED":
        return "cancelled"
    if result in {"FAILED", "MAXIMUM_CONCURRENT_RUNS_REACHED"}:
        return "failed"
    return None


def job_run_end(job_run_id: int) -> JobRunEnd | bool | None:
    """A job run's end, read once as the app service principal. A JobRunEnd when it has ended; False while it
    is still going; None when the Jobs API can't say (unknown: the caller keeps the run as its row says)."""
    try:
        job_run = get_service_principal_client().jobs.get_run(job_run_id)
    except Exception as exc:  # noqa: BLE001 - unknown, so the caller keeps the run as going
        logger.warning("jobs.get_run failed for job run %s (%s)", job_run_id, type(exc).__name__)
        return None
    life, result = _job_state(job_run)
    if not life:
        return None
    if life not in _ENDED_LIFE_CYCLES:
        return False
    phase = word = None
    for name, task in _latest_tasks(job_run).items():  # in PHASES order: the first task that stopped the run
        state = getattr(task, "state", None)
        found = _stop_word(_enum(getattr(state, "life_cycle_state", None)), _enum(getattr(state, "result_state", None)))
        if found is not None:
            phase, word = name, found
            break
    if word is None:
        # No task names why: the job's own end does, else the job ended without the run recording its end.
        word = _stop_word(life, result) or "unrecorded"
    return JobRunEnd(phase=phase, word=word, cancelled=result == "CANCELED",
                     finished_at=_ms(getattr(job_run, "end_time", None)))


def job_run_ended(job_run_id: int) -> bool | None:
    """Whether a job run has ended, by the Jobs API's life cycle, read as the app service principal (X2:
    a runs row the job left queued or running doesn't block its set for good). None when it can't be read. Lane W64:
    the same read as job_run_end."""
    end = job_run_end(job_run_id)
    return None if end is None else end is not False


def _task_status(task) -> str:
    state = getattr(task, "state", None)
    life = _enum(getattr(state, "life_cycle_state", None))
    result = _enum(getattr(state, "result_state", None))
    if life == "SKIPPED" or result in {"EXCLUDED", "DISABLED"}:
        return "skipped"
    if result in {"CANCELED", "UPSTREAM_CANCELED"}:
        return "cancelled"
    if result in {"SUCCESS", "SUCCESS_WITH_FAILURES"}:
        return "succeeded"
    if result or life == "INTERNAL_ERROR":
        return "failed"
    if life in {"RUNNING", "TERMINATING"}:
        return "running"
    return "pending"


def _latest_tasks(job_run) -> dict[str, Any]:
    """Each phase's task, in PHASES order. A repaired run lists each attempt; the latest one is the phase's state."""
    latest: dict[str, Any] = {}
    for task in getattr(job_run, "tasks", None) or []:
        key = getattr(task, "task_key", None)
        if key not in PHASES:
            continue
        if key not in latest or (task.attempt_number or 0) >= (latest[key].attempt_number or 0):
            latest[key] = task
    return {name: latest[name] for name in PHASES if name in latest}


def _from_tasks(job_run) -> list[PhaseStatus]:
    latest = _latest_tasks(job_run)
    phases = []
    for name in PHASES:
        task = latest.get(name)
        if task is None:
            phases.append(PhaseStatus(name=name, status="pending", started_at=None, finished_at=None))
            continue
        phases.append(PhaseStatus(
            name=name,
            status=_task_status(task),
            started_at=_ms(task.start_time),
            finished_at=_ms(task.end_time),
        ))
    return phases


def _from_run_row(status: str, phase: str | None) -> list[PhaseStatus]:
    """Phases implied by ``runs.status`` and ``runs.phase``; no timings."""
    current = PHASES.index(phase) if phase in PHASES else None
    phases = []
    for i, name in enumerate(PHASES):
        if status == "succeeded" or status == "partial":
            state = "succeeded"
        elif current is None:
            state = "cancelled" if status == "cancelled" else "pending"
        elif i < current:
            state = "succeeded"
        elif i == current:
            state = {"failed": "failed", "cancelled": "cancelled"}.get(status, "running")
        else:
            state = "skipped" if status in {"failed", "cancelled"} else "pending"
        phases.append(PhaseStatus(name=name, status=state, started_at=None, finished_at=None))
    return phases


def phase_statuses(job_run_id: int | None, *, status: str, phase: str | None) -> list[PhaseStatus]:
    if job_run_id is not None:
        try:
            job_run = get_service_principal_client().jobs.get_run(job_run_id)
            return _from_tasks(job_run)
        except Exception as exc:  # noqa: BLE001 - ADR-105: runs.phase is the fallback
            logger.warning("jobs.get_run failed for job run %s; using runs.phase (%s)", job_run_id,
                           type(exc).__name__)
    return _from_run_row(status, phase)
