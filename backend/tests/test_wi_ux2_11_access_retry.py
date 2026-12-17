"""Finding A1 (slice-1 smoke): the access reads survive throttling.

A throttled, unavailable, timed-out or connection-dropped grants read is retried with a bounded backoff,
inside one access read's budget. A refusal or a missing securable is never retried. A read that still
fails is cant_tell, as before: unknown is never readable."""

from __future__ import annotations

import pytest
from databricks.sdk.errors import (
    NotFound,
    PermissionDenied,
    TemporarilyUnavailable,
    TooManyRequests,
)

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, ORDERS, rig  # noqa: F401
from backend.tests.test_wi_ux2_11_access_api import _access, _setup

HELD = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
        ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): {"SELECT"}}


def _access_with_failures(rig, monkeypatch, failures):  # noqa: F811
    """Every grants read answers as HELD, except the metric view's, which raises ``failures`` in order first."""
    _setup(rig, held=HELD, owners={})
    real = rig.ws._grants_get_effective
    pending = list(failures)
    calls: list[tuple[str, str]] = []

    def flaky(securable_type, full_name, principal=None):
        if (securable_type, full_name) == ("TABLE", MV):
            calls.append((securable_type, full_name))
            if pending:
                raise pending.pop(0)
        return real(securable_type, full_name, principal)

    rig.ws._grants_get_effective = flaky
    sleeps: list[float] = []
    monkeypatch.setattr(scopes, "_pause", sleeps.append, raising=False)
    _, by_ref = _access(rig)
    return by_ref, calls, sleeps


def test_a_read_throttled_twice_then_answered_is_readable(rig, monkeypatch):  # noqa: F811
    by_ref, calls, sleeps = _access_with_failures(
        rig, monkeypatch, [TooManyRequests("slow down"), TemporarilyUnavailable("busy")])
    assert by_ref[MV]["status"] == "readable"
    assert len(calls) == 3 and len(sleeps) == 2


def test_a_read_that_keeps_timing_out_is_cant_tell_after_its_attempts(rig, monkeypatch):  # noqa: F811
    by_ref, calls, sleeps = _access_with_failures(rig, monkeypatch, [TimeoutError("slow")] * 10)
    assert by_ref[MV]["status"] == "cant_tell"
    assert len(calls) == 1 + len(scopes.ACCESS_BACKOFF_S)
    assert len(sleeps) == len(scopes.ACCESS_BACKOFF_S)


@pytest.mark.parametrize("error", [PermissionDenied("denied"), NotFound("gone")])
def test_a_refused_or_missing_read_is_not_retried_and_is_cant_tell(rig, monkeypatch, error):  # noqa: F811
    by_ref, calls, sleeps = _access_with_failures(rig, monkeypatch, [error])
    assert by_ref[MV]["status"] == "cant_tell"
    assert len(calls) == 1 and sleeps == []


@pytest.mark.parametrize("error, retried", [
    (TooManyRequests("x"), True), (TemporarilyUnavailable("x"), True), (TimeoutError(), True),
    (ConnectionResetError(), True), (PermissionDenied("x"), False), (NotFound("x"), False),
    (RuntimeError("x"), False)])
def test_only_throttles_timeouts_and_dropped_connections_are_retried(error, retried):
    assert scopes._transient(error) is retried


def test_the_retries_never_start_an_attempt_past_the_budget(monkeypatch):
    now = [0.0]
    starts: list[float] = []
    slow_s = 20.0  # each attempt runs into the HTTP timeout

    def call():
        starts.append(now[0])
        now[0] += slow_s
        raise TimeoutError("slow")

    def sleep(seconds):
        now[0] += seconds

    deadline = scopes.ACCESS_BUDGET_S
    with pytest.raises(TimeoutError):
        scopes._with_retry(call, deadline=deadline, clock=lambda: now[0], sleep=sleep,
                           jitter=lambda lo, hi: 1.0)
    assert len(starts) < 1 + len(scopes.ACCESS_BACKOFF_S)  # the budget cut the retries short
    assert all(s < deadline for s in starts)


def test_the_budget_and_the_worker_count_are_named_constants():
    assert scopes.ACCESS_BUDGET_S == 45.0
    assert scopes.ACCESS_BACKOFF_S == (0.5, 1.0, 2.0)
    assert scopes.ACCESS_WORKERS == 4
