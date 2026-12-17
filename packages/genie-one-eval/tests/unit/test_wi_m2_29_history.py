"""WI-M2-29, ADR-118 (C3a): the asking run's clearing, as the group (history.clear_as_group), on FakeGenieOneApi.

Every page is listed before any delete; only the chats updated before guard_at are deleted; a failed step stops the
clearing with its record (status, deleted, failed, reason) and nothing more is asked. The group never reads who it is:
there is no principal and no in-progress check here (the pipeline's own guard, and the asking run's order, do those).
The listing's lag after the deletes is test_wi_m2_29_history_lag.py's.
"""

import logging
from datetime import datetime, timedelta, timezone

import pytest

from genie_one_eval.history import HistoryNotCleared, clear_as_group
from genie_one_eval.targets.fake import FakeGenieOneApi
from genie_one_eval.targets.genie_one_api import CONVERSATIONS_PATH

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
NOW = datetime(2026, 11, 1, 12, 0, 0, tzinfo=timezone.utc)
GUARD = "2026-11-01T12:00:00.000Z"


def _ts(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _convs(n, *, start=0, at=NOW - timedelta(days=1)):
    return [{"conversation_id": f"c{start + i:03d}", "title": f"secret title {i}",
             "update_time": _ts(at - timedelta(minutes=i))} for i in range(n)]


def _clear(api, **kw):
    """The asking run's clearing, with the verification's pauses not waited for (the lag module tests them)."""
    return clear_as_group(api, RUN, NOW, sleep=lambda _s: None, **kw)


def _outcome(api):
    """The record, whether the clearing returned it or raised it."""
    try:
        return _clear(api)
    except HistoryNotCleared as exc:
        return exc.record


def _ids(api, method):
    return [p.rsplit("/", 1)[1] for m, p in api.requests if m == method]


def _rec(reason, *, deleted, failed):
    return {"status": "not_cleared", "deleted": deleted, "failed": failed, "reason": reason}


# --- every page before any delete; the cleared record ------------------------------------------------------------------


def test_two_pages_are_read_before_any_delete_and_the_record_is_cleared():
    convs = _convs(150)
    api = FakeGenieOneApi(convs, page_size=100)
    record = _clear(api)
    methods = [m for m, _ in api.requests]
    assert methods == ["GET", "GET"] + ["DELETE"] * 150 + ["GET"]  # both pages, the deletes, then the check
    assert sorted(_ids(api, "DELETE")) == sorted(c["conversation_id"] for c in convs)
    assert (record["status"], record["reason"], record["deleted"], record["failed"], record["verify_attempts"]) == (
        "cleared", None, 150, 0, 1)  # shown gone on the first verification listing
    assert api.conversations == []


def test_an_empty_history_clears_with_zero_deleted_and_no_verification():
    api = FakeGenieOneApi([])
    record = _clear(api)
    assert (record["status"], record["deleted"], record["failed"], record["verify_attempts"]) == ("cleared", 0, 0, None)
    assert api.requests == [("GET", CONVERSATIONS_PATH)]


def test_only_listed_ids_before_guard_at_are_deleted_and_the_rest_kept_recent():
    old = _convs(3)
    recent = [{"conversation_id": "r-at", "update_time": _ts(NOW)},  # at guard_at: kept
              {"conversation_id": "r-after", "update_time": _ts(NOW + timedelta(seconds=1))}]
    api = FakeGenieOneApi(recent + old)
    record = _clear(api)
    assert _ids(api, "DELETE") == ["c000", "c001", "c002"]
    assert record["deleted"] == 3 and record["kept_recent"] == 2
    assert {c["conversation_id"] for c in api.conversations} == {"r-at", "r-after"}
    assert all(p == CONVERSATIONS_PATH or p.startswith(CONVERSATIONS_PATH + "/") for _, p in api.requests)


# --- failures stop at the first, with the counts so far ----------------------------------------------------------------


@pytest.mark.parametrize("status, reason", [(404, "preview_off"), (401, "forbidden"), (403, "forbidden"),
                                            (500, "error"), (429, "error"), (400, "error")])
def test_a_failing_list_stops_before_any_delete(status, reason):
    api = FakeGenieOneApi(_convs(150), fail={("GET", None): status})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api)
    assert str(e.value) == f"genie_one_history {reason}"
    assert e.value.reason == reason
    assert e.value.record == _rec(reason, deleted=0, failed=None)
    assert [m for m, _ in api.requests] == ["GET"]


def test_a_failing_second_page_deletes_nothing():
    api = FakeGenieOneApi(_convs(150), fail={("GET", "page-2"): 503})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api)
    assert e.value.record == _rec("error", deleted=0, failed=None)
    assert [m for m, _ in api.requests] == ["GET", "GET"]


@pytest.mark.parametrize("status, reason", [(500, "delete_failed"), (400, "delete_failed"), (403, "forbidden")])
def test_a_failing_delete_stops_there_with_the_counts_so_far(status, reason):
    # 404 isn't here: on an ID this listing returned it is already deleted (test_wi_m2_29_history_lag.py)
    convs = _convs(5) + [{"conversation_id": "recent", "update_time": _ts(NOW + timedelta(minutes=1))}]
    api = FakeGenieOneApi(convs, fail={("DELETE", "c002"): status})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api)
    assert e.value.record == _rec(reason, deleted=2, failed=3)  # two deleted, three from before guard_at still there
    assert _ids(api, "DELETE") == ["c000", "c001", "c002"]  # stopped at the first failure


def test_a_partial_delete_is_a_failure_even_when_only_the_last_one_fails():
    """The human's condition 2 (2026-11-01 approval): any failed delete stops the clearing."""
    api = FakeGenieOneApi(_convs(150), fail={("DELETE", "c149"): 503})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api)
    assert str(e.value) == "genie_one_history delete_failed"
    assert e.value.record == _rec("delete_failed", deleted=149, failed=1)
    assert [c["conversation_id"] for c in api.conversations] == ["c149"]


def test_no_client_is_not_cleared_forbidden_and_nothing_is_asked():
    with pytest.raises(HistoryNotCleared) as e:
        _clear(None)
    assert e.value.record == _rec("forbidden", deleted=0, failed=None)


@pytest.mark.parametrize("bad", [None, "", "yesterday", "2026-10-31T02:30:50.340", "2026-10-31 02:30:50Z",
                                 "2026-13-31T02:30:50.340Z", 1730000000, "2026-10-31T02:30:50.340Z junk"])
def test_an_unknown_update_time_is_never_before_and_nothing_is_deleted(bad):
    convs = _convs(3)
    convs[2]["update_time"] = bad
    if bad is None:
        del convs[2]["update_time"]
    api = FakeGenieOneApi(convs)
    assert _outcome(api) == _rec("error", deleted=0, failed=None)
    assert _ids(api, "DELETE") == []


def test_a_conversation_listed_twice_stops_before_any_delete():
    convs = _convs(2)
    convs.append(dict(convs[0]))
    api = FakeGenieOneApi(convs)
    assert _outcome(api) == _rec("error", deleted=0, failed=None)
    assert _ids(api, "DELETE") == []


class _LoopingApi(FakeGenieOneApi):
    """A listing whose next-page token never ends."""

    def list_page(self, **kw):
        return [], "more"


def test_a_listing_that_never_ends_is_not_cleared():
    assert _outcome(_LoopingApi([])) == _rec("error", deleted=0, failed=None)


class _CrashingApi(FakeGenieOneApi):
    def list_page(self, **kw):
        raise RuntimeError("synthetic client crash")


def test_any_other_exception_from_the_client_is_not_cleared_error():
    assert _outcome(_CrashingApi([])) == _rec("error", deleted=0, failed=None)


def test_the_deleter_refuses_an_id_this_listing_did_not_return_before_any_request():
    from genie_one_eval.history import _deleter
    from genie_one_eval.targets.genie_one_api import DELETE_FAILED, GenieOneApiError

    api = FakeGenieOneApi(_convs(1))
    with pytest.raises(GenieOneApiError) as e:
        _deleter(api, RUN, owned=frozenset({"c000"}))("theirs")
    assert (e.value.reason, e.value.status, api.requests) == (DELETE_FAILED, None, [])


def test_records_and_logs_hold_counts_only(caplog):
    caplog.set_level(logging.INFO, logger="genie_one_eval.history")
    api = FakeGenieOneApi(_convs(2), fail={("DELETE", "c001"): 500})
    with pytest.raises(HistoryNotCleared) as e:
        _clear(api)
    text = " ".join(r.getMessage() for r in caplog.records) + repr(e.value.record)
    assert "c000" not in text and "c001" not in text and "secret title" not in text
