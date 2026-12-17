"""WI-M2-29 against a listing that lags its deletes by minutes (the lead's walk on dev), on the
asking run's clearing (history.clear_as_group, ADR-118 C3a).

On dev, a run deleted all 4 listed conversations, each acknowledged, and three verification listings in 30 s still
showed some: ``not_cleared`` / ``delete_failed``. The verification waits out minutes of lag, backing off, within
VERIFY_BOUND_S; past it, anything still listed stops the clearing (it never goes on with old history in place).

serving/genie_one_api 1.3: a 404 on deleting an ID the caller's own listing returned is "already deleted" (the list holds
only the caller's own conversations), counted as deleted; the listing after the deletes decides.

The fake: each delete takes effect at once, but the listing keeps a deleted conversation for ``lag_s`` simulated seconds,
and deleting one already deleted answers 404, as dev did.
"""

from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

import pytest

import genie_one_eval.history as history
from genie_one_eval.history import VERIFY_ATTEMPTS, VERIFY_BACKOFF_S, VERIFY_BOUND_S, HistoryNotCleared, clear_as_group
from genie_one_eval.targets.fake import FakeGenieOneApi
from genie_one_eval.targets.genie_one_api import CONVERSATIONS_PATH, api_error, reason_for

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
OLD = "2026-12-06T09:00:00.000Z"  # the run two hours earlier asked these


class _Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def clock(monkeypatch):
    c = _Clock()
    monkeypatch.setattr(history, "_monotonic", c)
    return c


class _LagsDeletes(FakeGenieOneApi):
    """A delete takes effect at once and is acknowledged, but the listing shows the deleted conversation for ``lag_s``
    more simulated seconds; deleting one already deleted answers 404 (dev). ``deleted_before`` are IDs an
    earlier run deleted at second 0. ``deletes`` counts the deletes that took effect."""

    def __init__(self, conversations, *, clock, lag_s, deleted_before=()):
        super().__init__(conversations)
        self.clock, self.lag_s = clock, lag_s
        self.deleted_at = {cid: 0.0 for cid in deleted_before}
        self.deletes = 0

    def list_page(self, **kw):
        now = self.clock()
        self.conversations = [c for c in self.conversations
                              if not (c["conversation_id"] in self.deleted_at
                                      and now - self.deleted_at[c["conversation_id"]] >= self.lag_s)]
        return super().list_page(**kw)

    def send_raw(self, method, path, *, run_id):
        cid = unquote(path[len(CONVERSATIONS_PATH) + 1:])
        self.requests.append((method, f"{CONVERSATIONS_PATH}/{cid}"))
        self._fail(method, cid)
        if cid in self.deleted_at or not any(c["conversation_id"] == cid for c in self.conversations):
            raise api_error(reason_for(method, 404), 404)
        self.deleted_at[cid] = self.clock()
        self.deletes += 1


def _convs(n):
    return [{"conversation_id": f"c{i:03d}", "update_time": OLD} for i in range(n)]


def _clear(api, clock, *, waited=None):
    waited = waited if waited is not None else []

    def wait(seconds):
        waited.append(seconds)
        clock.t += seconds

    return clear_as_group(api, RUN, NOW, sleep=wait)


def _deletes_sent(api):
    return [p.rsplit("/", 1)[1] for m, p in api.requests if m == "DELETE"]


# --- 1. a 404 on an ID this listing returned is already deleted ---------------------------------------------------


def test_a_listed_id_whose_delete_answers_404_is_counted_deleted_and_the_clearing_clears(clock):
    """c001 was deleted by an earlier run and is still listed; its delete answers 404. Counted, never delete_failed:
    the deletes go on, and the listing that drops all three clears the asking run."""
    api = _LagsDeletes(_convs(3), clock=clock, lag_s=20.0, deleted_before={"c001"})
    record = _clear(api, clock)
    assert (record["status"], record["reason"], record["deleted"], record["failed"]) == ("cleared", None, 3, 0)
    assert _deletes_sent(api) == ["c000", "c001", "c002"] and api.deletes == 2


def test_a_404_that_stays_listed_never_clears(clock):
    """A 404 is counted, not trusted: an ID still listed when the bound runs out stops the clearing (fail closed)."""
    api = _LagsDeletes(_convs(2), clock=clock, lag_s=10 * VERIFY_BOUND_S, deleted_before={"c000", "c001"})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api, clock)
    assert e.value.record == {"status": "not_cleared", "deleted": 2, "failed": 2, "reason": "delete_failed"}


def test_every_delete_404_then_the_preview_off_listing_stops_preview_off(clock):
    """The preview turned off between the listing and the deletes: every delete answers 404 (counted), and the
    verification listing answers 404 too. It stops there, preview_off: a 404 never clears anything by itself."""

    class _PreviewOff(_LagsDeletes):
        def send_raw(self, method, path, *, run_id):
            self.fail[("GET", None)] = 404  # from now on the listing answers 404
            self.requests.append((method, path))
            raise api_error(reason_for(method, 404), 404)

    api = _PreviewOff(_convs(2), clock=clock, lag_s=0.0)
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api, clock)
    assert e.value.record == {"status": "not_cleared", "deleted": 2, "failed": None, "reason": "preview_off"}


@pytest.mark.parametrize("status, reason", [(500, "delete_failed"), (403, "forbidden"), (400, "delete_failed")])
def test_any_other_failed_delete_still_stops_at_once(clock, status, reason):
    """Only 404 on a listed ID means already deleted: any other failure stops the clearing there (condition 2)."""
    api = _LagsDeletes(_convs(3), clock=clock, lag_s=0.0)
    api.fail[("DELETE", "c001")] = status
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api, clock)
    assert e.value.record == {"status": "not_cleared", "deleted": 1, "failed": 2, "reason": reason}
    assert _deletes_sent(api) == ["c000", "c001"]


# --- 2. the verification waits out minutes of lag ------------------------------------------------------------------


def test_the_bound_is_minutes_with_back_off():
    """The platform's lag outlasted 30 s on dev and was gone within about 20 minutes (qa's R4 to R6):
    the verification backs off from 2 s to 2 minutes, for up to 10 minutes."""
    assert VERIFY_BOUND_S == 600.0
    assert VERIFY_BACKOFF_S == (2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 120.0, 120.0, 120.0)
    assert VERIFY_ATTEMPTS == len(VERIFY_BACKOFF_S) + 1 == 10
    assert sum(VERIFY_BACKOFF_S) < VERIFY_BOUND_S


def test_the_walks_lag_clears_inside_the_bound(clock):
    """The walk's case: 4 deletes acknowledged, still listed 30 s later; gone after 3 minutes. Cleared, with the
    back-off's pauses up to the listing that showed them gone."""
    api = _LagsDeletes(_convs(4), clock=clock, lag_s=180.0)
    waited = []
    record = _clear(api, clock, waited=waited)
    assert (record["status"], record["deleted"]) == ("cleared", 4)
    assert waited == [2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 120.0]  # listed at 0, 2, 6, 14, 30, 62, 126, then 246 s
    assert record["verify_attempts"] == 8


def test_past_the_bound_with_only_acknowledged_ids_listed_stops(clock):
    """The human's F-065 condition 2 ("it never goes on with old history in place"): still listed when the bound runs
    out, the clearing stops before any ask, delete_failed with every delete counted, and never pauses past the bound."""
    api = _LagsDeletes(_convs(4), clock=clock, lag_s=20 * 60.0)
    waited = []
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api, clock, waited=waited)
    assert e.value.record == {"status": "not_cleared", "deleted": 4, "failed": 4, "reason": "delete_failed"}
    assert api.deletes == 4 and clock.t <= VERIFY_BOUND_S and sum(waited) <= VERIFY_BOUND_S


# --- 3. a new asking run's clearing after a lag stop never 404-loops --------------------------------------------


def test_a_later_clearing_after_a_lag_stop_clears_and_never_404_loops_on_new_deletes(clock):
    """The first asking run stops (still listed at its bound); the next one a minute later lists the same 4 IDs, each
    delete answers 404 (already deleted), all are counted, and the listing clears inside its own bound."""
    api = _LagsDeletes(_convs(4), clock=clock, lag_s=15 * 60.0)
    with pytest.raises(HistoryNotCleared) as first:
        _clear(api, clock)
    assert (first.value.reason, first.value.record["deleted"]) == ("delete_failed", 4)
    clock.t += 60.0
    before = len(_deletes_sent(api))
    record = _clear(api, clock)
    assert (record["status"], record["reason"], record["deleted"]) == ("cleared", None, 4)
    assert _deletes_sent(api)[before:] == ["c000", "c001", "c002", "c003"] and api.deletes == 4  # all 404, none new
