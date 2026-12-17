"""The one rule for a run's effective status when its job ended without the run writing its end.

A runs row reads queued or running until a phase writes the run's end. A job run that is cancelled in Jobs, crashes
(INTERNAL_ERROR) or hits a task's timeout ends with nothing left to write it, so the row would read running for good,
and every screen with it. ``ended_rows`` is the one place that decides: a row that reads queued or running, whose job
run the Jobs API says has ended, is ended. Status cancelled when the job run was cancelled, else failed; error
``<phase>: <word>`` (jobs.JOB_END_WORDS) from the task that stopped the run; finished_at the job run's end.

The decision is written back to the row, once, as the app service principal, only over a row still queued or running
(store.mark_run_ended_by_job), so the engine's own guards, POST /runs' claim and every reader agree with the screens;
the row is then re-read, so a row the job finished first keeps the job's end. When the write or the re-read fails, the
decision is still what the reader is given. When the Jobs API can't be read, the row is kept as it is: unknown is never
ended.

Reads stay cheap: only a row older than GRACE_S, at most MAX_JOB_READS job runs per call (newest first), and each job
run's answer is held for GOING_TTL_S while it is going or unknown (an ended one is held for good, as it can't change).
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from datetime import UTC, datetime, timedelta

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

GOING = ("queued", "running")
GRACE_S = 60.0  # a run younger than this isn't checked: a job run just started can't have ended unrecorded yet
MAX_JOB_READS = 8  # job runs read per call, at most; the rest wait for the next read (each is written back once)
GOING_TTL_S = 30.0  # how long a going (or unknown) answer is held before the Jobs API is asked again
_MEMO_MAX = 512

_memo: OrderedDict[int, tuple[float, object]] = OrderedDict()
_memo_lock = threading.Lock()


def clear_memo() -> None:
    with _memo_lock:
        _memo.clear()


def _job_end(job_run_id: int):
    """jobs.job_run_end, held: an ended answer for good, a going or unknown one for GOING_TTL_S."""
    now = time.monotonic()
    with _memo_lock:
        hit = _memo.get(job_run_id)
        if hit is not None and (isinstance(hit[1], jobs.JobRunEnd) or now - hit[0] < GOING_TTL_S):
            return hit[1]
    end = jobs.job_run_end(job_run_id)
    with _memo_lock:
        _memo[job_run_id] = (now, end)
        _memo.move_to_end(job_run_id)
        while len(_memo) > _MEMO_MAX:
            _memo.popitem(last=False)
    return end


def decide(row: dict, end: jobs.JobRunEnd) -> dict:
    """THE rule: a going row's end, from how its job run ended. status, error and finished_at."""
    phase = end.phase or (row.get("phase") if row.get("phase") in jobs.PHASES else None) or "prepare"
    return {"status": "cancelled" if end.cancelled else "failed",
            "error": f"{phase}: {end.word}",
            "finished_at": end.finished_at or datetime.now(UTC)}


def _due(row: dict, now: datetime) -> bool:
    if row.get("status") not in GOING or row.get("job_run_id") in (None, ""):
        return False
    started = store.as_datetime(row.get("started_at"))
    return started is not None and now - started >= timedelta(seconds=GRACE_S)


def ended_rows(settings: EvalSettings, rows: list[dict], now: datetime | None = None) -> list[dict]:
    """``rows`` in order, each going row whose job run has ended given its end (and that end written back to it). Every
    other row is returned as it is. Never raises for the Jobs read or the write: a reader still answers."""
    now = now or datetime.now(UTC)
    due = sorted((r for r in rows if _due(r, now)),
                 key=lambda r: store.as_datetime(r.get("started_at")), reverse=True)
    picked: dict[str, dict] = {}
    for row in due:
        if len(picked) >= MAX_JOB_READS:
            # A due run past the read limit is left as it read: the list is answered, not kept, so the
            # next read reads the rest (the ended runs converge over reads).
            read_cache.partial()
            break
        picked.setdefault(row["run_id"], row)
    if not picked:
        return rows
    try:
        answers = store.together(*(lambda r=r: _job_end(int(r["job_run_id"])) for r in picked.values()))
    except Exception as exc:  # noqa: BLE001 - unknown, so the rows stay as they read
        logger.warning("Genie One Eval: the runs' job runs weren't read (%s)", type(exc).__name__)
        read_cache.partial()
        return rows
    decided = {run_id: decide(row, end) for (run_id, row), end in zip(picked.items(), answers)
               if isinstance(end, jobs.JobRunEnd)}
    if not decided:
        return rows
    for run_id, end in decided.items():
        try:
            store.mark_run_ended_by_job(settings, run_id, end["status"], end["error"], end["finished_at"])
        except Exception as exc:  # noqa: BLE001 - the reader is still given the decision
            logger.warning("Genie One Eval: run %s's end wasn't written back (%s)", run_id, type(exc).__name__)
    try:
        held = store.run_ends(settings, list(decided))
    except Exception as exc:  # noqa: BLE001 - the decision stands for this read
        logger.warning("Genie One Eval: the ended runs weren't re-read (%s)", type(exc).__name__)
        read_cache.partial()
        held = {}
    out = []
    for row in rows:
        end = decided.get(row["run_id"])
        if end is None:
            out.append(row)
            continue
        now_held = held.get(row["run_id"])
        # The row's own end when it has one (the write, or the job's own end landing first); else the decision.
        fields = now_held if now_held is not None and now_held.get("status") not in GOING else end
        out.append({**row, "status": fields["status"], "error": fields.get("error"),
                    "finished_at": fields.get("finished_at")})
    return out
