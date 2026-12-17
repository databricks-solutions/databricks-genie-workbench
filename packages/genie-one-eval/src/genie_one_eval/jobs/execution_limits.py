"""Optional, restrictive execution window in an operator-built wheel.

The same bytes travel to the separately submitted asking job. No widget or
request can extend the window. This is not a grant, a lock, a kill switch for
work already sent, or a substitute for Jobs timeouts and cancellation.
"""

import hashlib
import json
import pkgutil
from dataclasses import dataclass
from functools import cache
from math import floor
from time import monotonic, time


class ExecutionStopped(RuntimeError):
    """A bounded deployment cannot prove it is still allowed to proceed."""


@dataclass(frozen=True, slots=True)
class _Window:
    workspace_id: int
    job_id: int
    kind: str
    issued_at: int
    expires_at: int
    stop_tick: float
    fingerprint: str


def _resource() -> bytes | None:
    try:
        raw = pkgutil.get_data("genie_one_eval", "jobs/execution_window.json")
    except FileNotFoundError:
        return None
    if not isinstance(raw, bytes):
        raise ExecutionStopped("execution_window_invalid")
    return raw


def _fields(pairs):
    out = dict(pairs)
    if len(out) != len(pairs):
        raise ValueError
    return out


@cache
def _window() -> _Window | None:
    # One immutable installation per Python process, including worker threads.
    try:
        raw = _resource()
        if raw is None:
            return None
        if not 0 < len(raw) <= 2048:
            raise ValueError
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_fields)
        if not isinstance(doc, dict) or doc.get("kind") not in ("runner", "generate"):
            raise ValueError
        if any(type(doc[k]) is not int or doc[k] <= 0 for k in ("job_id", "workspace_id", "issued_at", "expires_at")):
            raise ValueError
        now = time()
        if not (doc["issued_at"] <= now < doc["expires_at"] <= doc["issued_at"] + 900):
            raise ValueError
        return _Window(**doc, stop_tick=monotonic() + (doc["expires_at"] - now),
                       fingerprint=hashlib.sha256(raw).hexdigest())
    except (OSError, KeyError, TypeError, ValueError, RecursionError):
        raise ExecutionStopped("execution_window_invalid") from None


def remaining_seconds() -> int:
    window = _window()
    if window is None:
        raise ExecutionStopped("execution_window_missing")
    now = time()
    left = floor(min(window.expires_at - now, window.stop_tick - monotonic()))
    if now < window.issued_at or left < 1:
        raise ExecutionStopped("execution_window_expired")
    return left


def single_attempt() -> bool:
    if _window() is None:
        return False
    remaining_seconds()
    return True


def _coordinates() -> tuple[int, int]:
    from databricks.sdk.runtime import dbutils

    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    return int(str(ctx.workspaceId().get())), int(str(ctx.jobId().get()))


def check_task(kind: str) -> None:
    window = _window()
    if window is not None:
        remaining_seconds()
        try:
            if kind == window.kind and _coordinates() == (window.workspace_id, window.job_id):
                return
        except Exception:  # noqa: BLE001 - never disclose the notebook's context on failure
            raise ExecutionStopped("execution_window_context_unavailable") from None
        raise ExecutionStopped("execution_window_wrong_job")


def check_child(workspace_id: str) -> None:
    window = _window()
    if window is not None:
        remaining_seconds()
        if window.kind != "runner" or str(window.workspace_id) != workspace_id:
            raise ExecutionStopped("execution_window_wrong_child")


def bounded_mode(operation: str) -> str:
    """Only matching runner wheels can derive the same mode. Never take a deadline from a widget."""
    window = _window()
    if window is None or window.kind != "runner":
        raise ExecutionStopped("execution_window_wrong_child")
    remaining_seconds()
    return f"bounded-v1:{window.fingerprint}:{operation}"
