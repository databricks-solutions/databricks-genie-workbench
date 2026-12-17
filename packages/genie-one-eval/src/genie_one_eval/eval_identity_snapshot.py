"""What the evaluation identity can see of Genie Agents and dashboards (uc 1.33; the human's 2026-11-13 access
decision 3; slice 3 charter C4).

Written only by the generate job's resolve step and a run's prepare, each as the evaluation identity, through the
client that identity already holds (the backend never reads a secret). One snapshot row and its asset
rows are written before any other work of that step, append-only. A list that fails or is cut writes the snapshot
kept incomplete with its error class (the class name only, never the message), and no asset rows: an incomplete
listing is never read as the identity's view. A job with no evaluation identity writes nothing.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Callable

from databricks.sdk.errors import NotFound, PermissionDenied, TemporarilyUnavailable, TooManyRequests, Unauthenticated

from genie_one_eval.store.ddl import EVAL_IDENTITY_ASSETS, EVAL_IDENTITY_SNAPSHOTS, ensure_tables

GENIE_AGENT = "genie_agent"
DASHBOARD = "dashboard"
PAGE_SIZE = 100  # one page of the Genie spaces listing; every page is read until the token runs out


def _genie_agents(client) -> list[tuple[str, str | None]]:
    """Every Genie space the identity can open, page by page, as (space ID, title)."""
    out: list[tuple[str, str | None]] = []
    token = None
    while True:
        page = client.genie.list_spaces(page_size=PAGE_SIZE, page_token=token)
        out += [(s.space_id, s.title) for s in (page.spaces or [])]
        token = page.next_page_token
        if not token:
            return out


def _dashboards(client) -> list[tuple[str, str | None]]:
    """Every Lakeview dashboard the identity can open; the SDK's iterator reads each page through."""
    return [(d.dashboard_id, d.display_name) for d in client.lakeview.list(page_size=PAGE_SIZE)]


# An exception's class, named from this closed list only (no reflection, the WI-M2-27 and WI-M2-29 guards); first
# match wins. The message of an SDK or transport error can carry a workspace value, so it is never kept.
ERROR_CLASSES = ((PermissionDenied, "PermissionDenied"), (Unauthenticated, "Unauthenticated"),
                 (NotFound, "NotFound"), (TooManyRequests, "TooManyRequests"),
                 (TemporarilyUnavailable, "TemporarilyUnavailable"), (TimeoutError, "TimeoutError"),
                 (PermissionError, "PermissionError"), (OSError, "OSError"), (KeyError, "KeyError"),
                 (ValueError, "ValueError"), (TypeError, "TypeError"), (RuntimeError, "RuntimeError"))
OTHER_ERROR = "other"


def error_class(exc: BaseException) -> str:
    return next((name for cls, name in ERROR_CLASSES if isinstance(exc, cls)), OTHER_ERROR)


def record(store, *, client, principal: str, recorded_by: str, run_ref: str,
           now: Callable[[], datetime] = lambda: datetime.now(UTC)) -> str:
    """Read both lists as the evaluation identity and write one snapshot, with its asset rows when both
    lists were read whole. Returns the snapshot ID. Only the two lists' own failures are kept as a class;
    a failed write raises, so the step that asked stops before its other work."""
    ensure_tables(store.executor, store.catalog, store.schema, (EVAL_IDENTITY_SNAPSHOTS, EVAL_IDENTITY_ASSETS))
    snapshot_id = str(uuid.uuid4())
    failure, agents, dashboards = None, [], []
    try:
        agents = _genie_agents(client)
    except Exception as exc:  # noqa: BLE001 - any failure or cut keeps the snapshot incomplete
        failure = error_class(exc)
    if failure is None:
        try:
            dashboards = _dashboards(client)
        except Exception as exc:  # noqa: BLE001
            failure = error_class(exc)
    complete = failure is None
    listed = {(GENIE_AGENT, ref): title for ref, title in agents}  # a repeated ID across pages is one asset
    listed.update({(DASHBOARD, ref): title for ref, title in dashboards})
    assets = [{"snapshot_id": snapshot_id, "kind": kind, "ref": ref, "title": title}
              for (kind, ref), title in listed.items()] if complete else []
    if assets:
        store.insert_new(EVAL_IDENTITY_ASSETS, assets)
    store.insert_new(EVAL_IDENTITY_SNAPSHOTS, [{
        "snapshot_id": snapshot_id, "principal": principal, "recorded_by": recorded_by, "run_ref": run_ref,
        "recorded_at": now(), "complete": complete, "error_class": failure,
    }])
    return snapshot_id
