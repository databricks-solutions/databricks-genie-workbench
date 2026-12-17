"""Clearing the asking group's Genie One history before its asks.

``clear_as_group`` runs in each asking run's clearing task, as the group. It never reads who it is (a group identity can't
call scim/Me), so the group's own name and ID are the only identity it names. In order:

1. Every page is listed before anything is deleted, so a delete can't shift a later page. A failed page, a repeated page
   token, too many pages, or an item not in the listed shape stops it before any delete.
2. Only listed conversations whose ``update_time`` is before ``guard_at`` are deleted; the others are counted in
   ``kept_recent``. An unknown time is never "before".
3. Each delete takes an ID this listing returned (the deleter refuses any other). A 404 on one of those is already
   deleted (serving/genie_one_api: the listing lags deletes), so it is counted as deleted and step 4 decides. Any other
   failed delete stops the clearing there: it never goes on with old history in place.
4. After the deletes the listing is read again, complete and validated, backing off for up to ``VERIFY_BOUND_S`` while it
   lags. Cleared only when no conversation from before ``guard_at`` remains; else ``delete_failed``.

A stop raises ``HistoryNotCleared`` whose ``record`` is ``{status, deleted, failed, reason}`` (the asking run's history,
uc): ``deleted`` is the chats this clearing deleted, ``failed`` the chats from before ``guard_at`` it could not
delete or see gone, and both are None when the stop came before it counted them. The record and the logs hold counts
only, never a conversation ID.
"""

from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable

from genie_one_eval.jobs import execution_limits
from genie_one_eval.targets.genie_one_api import (
    DELETE_FAILED,
    ERROR,
    FORBIDDEN,
    GenieOneApiError,
    api_error,
    conversation_path,
)

if TYPE_CHECKING:
    from genie_one_eval.targets.genie_one_api import GenieOneApi

_log = logging.getLogger("genie_one_eval.history")

GUARD_WINDOW_S = 4 * 7200  # 4 tasks x the task timeout (m2-slice-cut "Stricter", rule 2); the in-progress guards read it
MAX_PAGES = 1000  # 100,000 conversations at 100 a page: past that, the listing isn't shown to end
# The verification after the deletes (step 4): the listing lags acknowledged deletes, so up to VERIFY_ATTEMPTS complete
# listings, VERIFY_BACKOFF_S seconds between them, and all of it within VERIFY_BOUND_S, listings included. The lag is
# minutes, not seconds (four acknowledged deletes were still listed across three listings in 30 s on dev, and
# one was gone about 20 minutes later), so the pauses back off from 2 s to a 2-minute cap within 10 minutes; a clearing
# that still sees them stops, and its run again waits out the rest.
VERIFY_BACKOFF_S = (2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 120.0, 120.0, 120.0)
VERIFY_ATTEMPTS = len(VERIFY_BACKOFF_S) + 1
VERIFY_BOUND_S = 600.0  # one monotonic deadline: pages, request timeouts, back-off and pauses
ALREADY_DELETED = 404  # a delete's status for an ID this listing returned that is already deleted (step 3)
_monotonic = time.monotonic

CLEARED, NOT_CLEARED = "cleared", "not_cleared"
NOT_CLEARED_REASONS = frozenset({"preview_off", "forbidden", DELETE_FAILED, ERROR})
_RFC3339 = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$")


class HistoryNotCleared(RuntimeError):
    """``str(exc) == f"genie_one_history {reason}"``; ``.record`` is the asking run's history to store. Built by
    ``not_cleared`` (no ``__init__`` override, as test_wi_m2_27's reflection guard asks)."""

    reason: str
    record: dict


def not_cleared(reason: str, record) -> HistoryNotCleared:
    exc = HistoryNotCleared(f"genie_one_history {reason}")
    exc.reason = reason
    exc.record = record
    return exc


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_update_time(value: object) -> datetime | None:
    """An RFC 3339 time with an offset, or None when it isn't one (absent, naive, malformed)."""
    if not isinstance(value, str) or not _RFC3339.match(value):
        return None
    try:
        t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo is not None else None


def _group_stop(reason: str, *, deleted: int | None, failed: int | None) -> HistoryNotCleared:
    """The clearing that stopped: its record (status, deleted, failed, reason), with the counts it reached."""
    record = {"status": NOT_CLEARED, "deleted": deleted, "failed": failed, "reason": reason}
    _log.warning("genie_one_history as group not_cleared %s: deleted=%s failed=%s", reason, deleted, failed)
    return not_cleared(reason, record)


def clear_as_group(api: "GenieOneApi | None", run_id: str, guard_at: datetime, *,
                   sleep: Callable[[float], None] | None = None) -> dict:
    """The asking run's clearing, as the group: the steps in the module docstring. Returns the cleared record
    ``{status, reason, deleted, failed, before, kept_recent, verify_attempts, guard_at}``; raises HistoryNotCleared
    with the not-cleared record, and nothing more is deleted. ``sleep`` is the verification's pause (tests pass one)."""
    if api is None:
        raise _group_stop(FORBIDDEN, deleted=0, failed=None)  # clearing fails closed: nothing is asked without a client
    single = execution_limits.single_attempt()
    listed = _list_all(api, run_id, execution_limits.remaining_seconds if single else None)
    if isinstance(listed, str):
        raise _group_stop(listed, deleted=0, failed=None)
    decided = _decide(listed, guard_at)
    if decided is None:
        raise _group_stop(ERROR, deleted=0, failed=None)
    before, recent = decided
    # A bounded run can only observe an already empty history, including the guard window.
    if single and (before or recent):
        raise _group_stop(ERROR, deleted=0, failed=len(before))
    if not before:  # nothing old: nothing deleted, nothing to verify
        return _cleared(len(listed), deleted=0, kept=len(recent), guard_at=guard_at, attempts=None)

    delete_one_owned = _deleter(api, run_id, owned=frozenset(before))  # the group's clearing site
    deleted = 0
    for cid in before:
        try:
            delete_one_owned(cid)
        except GenieOneApiError as exc:
            if exc.reason == DELETE_FAILED and exc.status == ALREADY_DELETED:
                deleted += 1  # already deleted: verified below like the rest (step 3)
                continue
            reason = exc.reason if exc.reason in NOT_CLEARED_REASONS else ERROR
            raise _group_stop(reason, deleted=deleted, failed=len(before) - deleted) from None
        except Exception:  # noqa: BLE001 -- any other failure of the delete stops the clearing; its class is never recorded
            raise _group_stop(ERROR, deleted=deleted, failed=len(before) - deleted) from None
        deleted += 1

    attempts, kept = _verify(api, run_id, guard_at, before, recent, deleted, sleep)
    return _cleared(len(listed), deleted=deleted, kept=kept, guard_at=guard_at, attempts=attempts)


def _cleared(listed_count: int, *, deleted: int, kept: int, guard_at: datetime, attempts: int | None) -> dict:
    _log.info("genie_one_history cleared as group: deleted=%d kept_recent=%d", deleted, kept)
    return {"status": CLEARED, "reason": None, "deleted": deleted, "failed": 0, "before": listed_count,
            "kept_recent": kept, "verify_attempts": attempts, "guard_at": _iso(guard_at)}


def _verify(api: "GenieOneApi", run_id: str, guard_at: datetime, before: list[str], recent: list[str], deleted: int,
            sleep: Callable[[float], None] | None) -> tuple[int, int]:
    """Step 4: list again, completely and validated, up to VERIFY_ATTEMPTS times, pausing VERIFY_BACKOFF_S between them,
    within VERIFY_BOUND_S. Returns (the listings made, the recent conversations kept); raises when anything is still
    listed at the bound, or a deleted ID that was gone is listed again (a delete that isn't lag)."""
    pause = sleep if sleep is not None else time.sleep
    clock = _monotonic  # read at call time, so a test can stand in for it
    deadline = clock() + VERIFY_BOUND_S  # every page, request timeout, back-off and pause stays inside it

    def time_left() -> float:
        return deadline - clock()

    seen_recent, gone = set(recent), set()
    for attempt in range(1, VERIFY_ATTEMPTS + 1):
        relisted = _list_all(api, run_id, time_left)
        if isinstance(relisted, str):
            raise _group_stop(relisted, deleted=deleted, failed=None)
        remaining = _decide(relisted, guard_at)
        if remaining is None:
            raise _group_stop(ERROR, deleted=deleted, failed=None)
        still, newly_recent = remaining
        seen_recent |= set(newly_recent)  # a recent conversation seen in any listing is kept and counted
        listed_ids = set(still) | set(newly_recent)
        if gone & listed_ids:  # deleted, shown gone, listed again: it isn't lag
            raise _group_stop(DELETE_FAILED, deleted=deleted, failed=len(still))
        gone |= set(before) - listed_ids
        if not still:
            _log.info("genie_one_history verified on listing %d of %d", attempt, VERIFY_ATTEMPTS)
            return attempt, len(seen_recent)
        if attempt == VERIFY_ATTEMPTS:
            raise _group_stop(DELETE_FAILED, deleted=deleted, failed=len(still))
        wait = VERIFY_BACKOFF_S[attempt - 1]
        if wait >= time_left():  # no time to pause and list again inside the deadline
            raise _group_stop(DELETE_FAILED, deleted=deleted, failed=len(still))
        pause(wait)
    raise AssertionError("unreachable: the last listing returns or raises")


def _list_all(api: "GenieOneApi", run_id: str, time_left: Callable[[], float] | None = None) -> list | str:
    """Every page of the group's listing, or the reason it isn't shown complete: a failed page, a repeated page token, or
    more than MAX_PAGES pages. With ``time_left`` (the verification's deadline), no page is asked for with no time left,
    each request gets the time left as its ceiling, and a page that comes back after the deadline is rejected:
    DELETE_FAILED, the deletes not shown in time."""
    listed: list = []
    tokens: set[str] = set()
    token: str | None = None
    for _ in range(MAX_PAGES):
        if time_left is not None and time_left() <= 0:
            return DELETE_FAILED
        try:
            if time_left is None:
                items, token = api.list_page(run_id=run_id, page_token=token)
            else:
                items, token = api.list_page(run_id=run_id, page_token=token, time_left=time_left)
        except GenieOneApiError as exc:
            return exc.reason if exc.reason in NOT_CLEARED_REASONS else ERROR
        except Exception:  # noqa: BLE001 -- the listing's failure is its class only, never its text
            return ERROR
        if time_left is not None and time_left() <= 0:
            return DELETE_FAILED  # arrived after the deadline: never read as a result
        if not isinstance(items, list):
            return ERROR
        listed += items
        if token is None:
            return listed
        if token in tokens:  # the same page again: the listing isn't shown to end
            return ERROR
        tokens.add(token)
    return ERROR


def _decide(listed: list, guard_at: datetime) -> tuple[list[str], list[str]] | None:
    """(the IDs from before guard_at, the IDs from at or after it); None when any item isn't in the listed shape (no ID, a
    repeated ID, an unknown time): an unknown time is never "before"."""
    seen: set[str] = set()
    before: list[str] = []
    recent: list[str] = []
    for item in listed:
        cid = item.get("conversation_id") if isinstance(item, dict) else None
        when = parse_update_time(item.get("update_time")) if isinstance(item, dict) else None
        if not isinstance(cid, str) or not cid or cid in seen or when is None:
            return None
        seen.add(cid)
        (before if when < guard_at else recent).append(cid)
    return before, recent


def _deleter(api: "GenieOneApi", run_id: str, *, owned: frozenset[str]) -> Callable[[str], None]:
    """The deleting capability, built here and nowhere else (history review r2): one conversation's delete through the
    client's raw sender. The verb is named only here, and only ``clear_as_group`` builds a deleter (test_wi_m2_29_guard,
    with test_wi_m2_27's package-wide refusal of reflection, so nothing else can reach it). It deletes only an ID in
    ``owned``, the group's own listing in this run; any other is refused before a request."""
    verb = "DELETE"

    def delete_one(conversation_id: str) -> None:
        if conversation_id not in owned:
            raise api_error(DELETE_FAILED)
        api.send_raw(verb, conversation_path(conversation_id), run_id=run_id)

    return delete_one
