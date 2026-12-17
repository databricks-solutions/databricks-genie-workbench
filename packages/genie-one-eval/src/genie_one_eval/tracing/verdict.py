"""Chat 3's verdict: a person's Right or Wrong on one live ask, as an MLflow assessment with a human source on the ask's
trace (api 1.90; mlflow_conventions assessments.human_verdict 1.26, charter C3r).

- The assessment is ``g1e.human_verdict``, source type HUMAN, source id the asker's Databricks user id, never an email.
  It is never the AI correctness score: the AI feedback is another name and another source, and it is left as it is.
- Once per change: the same verdict again writes nothing (``recorded`` False); a changed verdict overrides the asker's
  earlier one (MLflow marks that assessment invalid), so the trace keeps the history and reads its latest.
- The note is the assessment's rationale, free text no score reads.

This is the one module that writes an assessment (its allowlist row is ``tracing/verdict.py`` in the conventions).
"""

from __future__ import annotations

import threading
from dataclasses import dataclass

import mlflow
from mlflow.entities import AssessmentSource

from genie_one_eval.contracts import mlflow_conventions as conventions

VERDICT_NAME = conventions.HUMAN_VERDICT_NAME
VERDICTS = conventions.HUMAN_VERDICT_VALUES
HUMAN = "HUMAN"
# One person's verdicts on one trace are read and written one at a time in this process (the app runs one),
# so two at once (a double click, two tabs) can't both find no earlier verdict and both log one.
# A fixed set of locks, picked by the pair, so the set never grows with the answers graded.
_WRITING = tuple(threading.Lock() for _ in range(64))


def _writing(trace_id: str, source_id: str) -> threading.Lock:
    return _WRITING[hash((trace_id, source_id)) % len(_WRITING)]


# Lane B28i (the lead's walk 3; mlflow_conventions 1.44 assessments.human_verdict.read_your_writes). On a
# Unity Catalog trace, mlflow.get_trace reads the assessments through BatchGetTraces over the trace tables (MLflow
# 3.17.2 tracing/client.py get_trace, its v4 branch), which on dev lagged a log_feedback MLflow had just acknowledged
# by up to a minute; MLflow documents no read-after-write there. log_feedback and override_feedback return the created
# Assessment, so the app knows what MLflow accepted. That acknowledged write, per (trace_id, source_id), is laid over
# MLflow's read until the read holds it, or for ACKNOWLEDGED_FOR_S: MLflow stays the one source, and a verdict just
# recorded is the one read.
# Lane B28j (option 1; mlflow_conventions 1.45 pending_store): the acknowledged writes live behind
# one port, PendingWrites. The app installs its Lakebase rows (every process and restart reads the same ones); with
# none installed, an in-process store is the fallback. A store that can't be reached raises PendingWritesUnavailable
# from get, put or drop, and the read or write fails as an MLflow failure does: never the fallback.
ACKNOWLEDGED_FOR_S = conventions.HUMAN_VERDICT_ACKNOWLEDGED_FOR_S


@dataclass(frozen=True)
class Pending:
    """A verdict write MLflow acknowledged: while MLflow's read lacks ``assessment_id``, it is the current verdict."""
    trace_id: str
    source_id: str
    verdict: str
    assessment_id: str
    acknowledged_at: float  # epoch seconds, so every process reads one clock


class PendingWritesUnavailable(Exception):
    """The shared pending store can't be read or written (Lakebase configured but not connected, or failing)."""


class PendingWrites:
    """The port (pending_store.port): the person's pending write on a trace, at most one per (trace_id, source_id)."""

    def get(self, trace_id: str, source_id: str) -> Pending | None:
        raise NotImplementedError

    def put(self, pending: Pending) -> None:
        """Replaces the person's row on that trace."""
        raise NotImplementedError

    def drop(self, trace_id: str, source_id: str, assessment_id: str) -> None:
        """Deletes the row only while it still holds ``assessment_id``: a newer write is kept."""
        raise NotImplementedError


class InProcessPendingWrites(PendingWrites):
    """The fallback with no Lakebase (pending_store.fallback): one process's rows, lost on restart."""

    def __init__(self):
        self._rows: dict[tuple[str, str], Pending] = {}
        self._lock = threading.Lock()

    def get(self, trace_id, source_id):
        with self._lock:
            return self._rows.get((trace_id, source_id))

    def put(self, pending):
        with self._lock:
            self._rows[(pending.trace_id, pending.source_id)] = pending

    def drop(self, trace_id, source_id, assessment_id):
        with self._lock:
            held = self._rows.get((trace_id, source_id))
            if held is not None and held.assessment_id == assessment_id:
                del self._rows[(trace_id, source_id)]


_FALLBACK = InProcessPendingWrites()
_INSTALLED: list[PendingWrites | None] = [None]


def set_pending_writes(store: PendingWrites | None) -> None:
    """The app installs its shared store at startup; None puts the in-process fallback back."""
    _INSTALLED[0] = store


def pending_writes() -> PendingWrites:
    return _INSTALLED[0] if _INSTALLED[0] is not None else _FALLBACK


def _now() -> float:
    import time

    return time.time()


def reset_acknowledged_for_tests() -> None:
    _FALLBACK._rows.clear()
    _INSTALLED[0] = None


def _acknowledge(store: PendingWrites, trace_id: str, source_id: str, verdict: str, assessment_id: str | None) -> None:
    if not assessment_id:
        return  # nothing acknowledged to carry: MLflow's read alone
    store.put(Pending(trace_id, source_id, verdict, assessment_id, _now()))


def _latest(trace, trace_id: str, source_id: str, store: PendingWrites) -> tuple[str | None, str | None]:
    """(verdict, assessment_id) of the person's current verdict: MLflow's latest valid human verdict, with their pending
    write laid over it while MLflow's read doesn't hold it yet. A row MLflow's read holds, or one past
    ACKNOWLEDGED_FOR_S, lapses and is deleted on sight (pending_store.lapse). Only the person's own row is read."""
    mine = _asker_verdicts(trace, source_id)
    held = store.get(trace_id, source_id)
    if held is not None and held.source_id == source_id:
        shown = any(a.assessment_id == held.assessment_id for a in mine)
        if not shown and _now() - held.acknowledged_at <= ACKNOWLEDGED_FOR_S:
            return held.verdict, held.assessment_id  # MLflow accepted it and hasn't shown it yet
        store.drop(trace_id, source_id, held.assessment_id)  # lapsed: MLflow's read alone from now on
    if not mine:
        return None, None
    return mine[-1].value, mine[-1].assessment_id


@dataclass(frozen=True)
class VerdictResult:
    recorded: bool  # False when the verdict was already the asker's current one: nothing was written
    trace_id: str
    assessment_id: str | None


@dataclass(frozen=True)
class VerdictState:
    """A person's current verdict on a trace (api 1.92, the read-back): None, None when they have recorded none."""
    verdict: str | None
    assessment_id: str | None


def _get_trace(api, trace_id: str):
    return mlflow.get_trace(trace_id) if api is None else api.get_trace(trace_id)


def _log_feedback(api, **kw):
    return mlflow.log_feedback(**kw) if api is None else api.log_feedback(**kw)


def _override_feedback(api, **kw):
    return mlflow.override_feedback(**kw) if api is None else api.override_feedback(**kw)


def _asker_verdicts(trace, source_id: str) -> list:
    """The asker's own valid human verdicts on the trace, in the order MLflow lists them. ``valid`` None is not
    overridden (valid); an overridden assessment is False."""
    return [a for a in (trace.info.assessments or [])
            if a.name == VERDICT_NAME and a.valid is not False and a.source is not None
            and a.source.source_type == HUMAN and a.source.source_id == source_id]


def _checked_source_id(source_id) -> str:
    if not isinstance(source_id, str) or not source_id.strip() or "@" in source_id:
        raise ValueError("source_id: the caller's Databricks user id, never an email")
    return source_id


def current_verdict(*, trace_id: str, source_id: str, mlflow_api=None, pending: PendingWrites | None = None) -> VerdictState:
    """The person's own current verdict on the trace: their latest valid human verdict, or None (api 1.92, the read-back).
    Another person's assessments are never returned, and nothing is written but a lapsed pending row's delete. Raises
    ValueError for a source id that is empty or an email, as the write does; PendingWritesUnavailable when the pending
    store can't be read. ``pending``: a test's store; None reads the installed one (pending_writes)."""
    source_id = _checked_source_id(source_id)
    store = pending if pending is not None else pending_writes()
    value, assessment_id = _latest(_get_trace(mlflow_api, trace_id), trace_id, source_id, store)  # read your writes
    return VerdictState(verdict=value, assessment_id=assessment_id)


def record_verdict(*, trace_id: str, verdict: str, source_id: str, note: str | None = None,
                   mlflow_api=None, pending: PendingWrites | None = None) -> VerdictResult:
    """Record ``verdict`` on the trace as the asker. Raises ValueError for a verdict that isn't right or wrong, or for a
    source id that is empty or looks like an email (the assessment is the user's id, never a person's address).
    ``mlflow_api`` is the MLflow module's functions when a test gives its own; None uses MLflow. ``pending``: as
    current_verdict's. A pending store that can't be reached raises PendingWritesUnavailable."""
    if verdict not in VERDICTS:
        raise ValueError("verdict: right or wrong")
    source_id = _checked_source_id(source_id)
    store = pending if pending is not None else pending_writes()
    with _writing(trace_id, source_id):  # The read and the write it decides, one person at a time
        trace = _get_trace(mlflow_api, trace_id)
        # The read this write decides on lays the person's acknowledged write over MLflow's, so a second
        # click overrides the verdict just written, never logs a second valid one beside it
        latest_value, latest_id = _latest(trace, trace_id, source_id, store)
        if latest_id is not None and latest_value == verdict:
            return VerdictResult(recorded=False, trace_id=trace_id, assessment_id=latest_id)
        source = AssessmentSource(source_type=HUMAN, source_id=source_id)
        if latest_id is None:
            written = _log_feedback(mlflow_api, trace_id=trace_id, name=VERDICT_NAME, value=verdict, source=source,
                                    rationale=note)
        else:
            written = _override_feedback(mlflow_api, trace_id=trace_id, assessment_id=latest_id,
                                         value=verdict, source=source, rationale=note)
        _acknowledge(store, trace_id, source_id, verdict, written.assessment_id)
    return VerdictResult(recorded=True, trace_id=trace_id, assessment_id=written.assessment_id)
