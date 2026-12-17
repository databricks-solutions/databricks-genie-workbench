"""Caller groups for Genie One Eval's access check.

Databricks Apps forwards no group header, so in a real deployment the groups come
from the workspace directory. Found in the smoke deploy: every admin got 403
from GET /config because the check read only X-Forwarded-Groups.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from starlette.requests import Request

from backend.services import genie_one_eval_identity as identity


def _request(headers: dict[str, str]) -> Request:
    raw = [(k.lower().encode(), v.encode()) for k, v in headers.items()]
    return Request({"type": "http", "headers": raw})


def _user(name, *groups):
    return SimpleNamespace(user_name=name, groups=[SimpleNamespace(display=g) for g in groups])


class _Users:
    def __init__(self, users, calls):
        self._users, self._calls = users, calls

    def list(self, filter, attributes):
        self._calls.append(filter)
        return iter(self._users)


@pytest.fixture(autouse=True)
def _fresh_cache(monkeypatch):
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)  # outside Apps unless a test says so
    identity.clear_cache()
    yield
    identity.clear_cache()


@pytest.fixture
def sources(monkeypatch):
    # opened records each client the module asks for, since the module catches what a
    # stub raises: an assertion raised inside a stub can't fail a test.
    state = SimpleNamespace(me=None, me_error=None, users=[], directory_error=None, calls=[],
                            opened=[])

    def obo():
        state.opened.append("user token")
        if state.me_error:
            raise state.me_error
        return SimpleNamespace(current_user=SimpleNamespace(me=lambda: state.me))

    def sp():
        state.opened.append("directory")
        if state.directory_error:
            raise state.directory_error
        return SimpleNamespace(users=_Users(state.users, state.calls))

    monkeypatch.setattr(identity, "get_workspace_client", obo)
    monkeypatch.setattr(identity, "get_service_principal_client", sp)
    return state


EMAIL = {"X-Forwarded-Email": "Admin@Example.com"}


def test_the_forwarded_header_wins_when_present(sources):
    sources.me_error = AssertionError("must not be called")
    got = identity.caller_groups(_request({"X-Forwarded-Groups": "users, ADMINS ", **EMAIL}))
    assert got == {"users", "admins"}


def test_the_users_own_token_is_used_when_it_names_the_caller(sources):
    sources.me = _user("admin@example.com", "admins", "users")
    assert identity.caller_groups(_request(EMAIL)) == {"admins", "users"}
    assert sources.calls == []


def test_a_token_for_someone_else_falls_through_to_the_directory(sources):
    sources.me = _user("app-sp-id")  # no OBO token: the SP client answered
    sources.users = [_user("admin@example.com", "admins")]
    assert identity.caller_groups(_request(EMAIL)) == {"admins"}
    assert sources.calls == ['userName eq "admin@example.com"']


def test_a_missing_scope_falls_through_to_the_directory(sources):
    sources.me_error = PermissionError("scope")
    sources.users = [_user("admin@example.com", "users")]
    assert identity.caller_groups(_request(EMAIL)) == {"users"}


@pytest.mark.parametrize("users", [[], [_user("admin@example.com"), _user("admin@example.com")],
                                   [_user("other@example.com", "admins")]])
def test_no_single_exact_match_means_no_groups(sources, users):
    sources.me_error = PermissionError("scope")
    sources.users = users
    assert identity.caller_groups(_request(EMAIL)) == frozenset()


def test_a_failed_lookup_refuses_and_is_not_cached(sources):
    sources.me_error = PermissionError("scope")
    sources.directory_error = RuntimeError("down")
    assert identity.caller_groups(_request(EMAIL)) == frozenset()
    sources.directory_error = None
    sources.users = [_user("admin@example.com", "admins")]
    assert identity.caller_groups(_request(EMAIL)) == {"admins"}


def test_groups_are_cached_per_caller(sources):
    clock = [100.0]
    sources.me = _user("admin@example.com", "admins")
    assert identity.caller_groups(_request(EMAIL), now=lambda: clock[0]) == {"admins"}
    sources.me = _user("admin@example.com", "users")
    clock[0] += identity.CACHE_SECONDS - 1
    assert identity.caller_groups(_request(EMAIL), now=lambda: clock[0]) == {"admins"}
    clock[0] += 2
    assert identity.caller_groups(_request(EMAIL), now=lambda: clock[0]) == {"users"}


def test_the_cache_keeps_two_callers_apart(sources):
    clock = [100.0]
    sources.me_error = PermissionError("scope")
    sources.users = [_user("admin@example.com", "admins"), _user("reader@example.com", "users")]
    admin, reader = EMAIL, {"X-Forwarded-Email": "reader@example.com"}

    assert identity.caller_groups(_request(admin), now=lambda: clock[0]) == {"admins"}
    assert identity.caller_groups(_request(reader), now=lambda: clock[0]) == {"users"}
    clock[0] += identity.CACHE_SECONDS - 1  # both entries still live
    sources.directory_error = RuntimeError("down")  # so both answers come from the cache
    assert identity.caller_groups(_request(reader), now=lambda: clock[0]) == {"users"}
    assert identity.caller_groups(_request(admin), now=lambda: clock[0]) == {"admins"}


@pytest.mark.parametrize("email", ["", "not-an-email", 'x"@example.com', "a@b.com\" or 1 eq 1"])
def test_an_unusable_email_gets_no_groups_and_no_lookup(sources, email):
    # Both sources would answer with admins if they were asked.
    sources.me = _user(email, "admins")
    sources.users = [_user(email, "admins")]
    assert identity.caller_groups(_request({"X-Forwarded-Email": email})) == frozenset()
    assert sources.opened == []


# ── : the groups header is never trusted inside Databricks Apps ──

FORGED = {"X-Forwarded-Groups": "admins", **EMAIL}


def test_wi_m1_13_in_apps_a_forged_header_with_failing_lookups_gives_no_groups(sources, monkeypatch):
    monkeypatch.setenv("DATABRICKS_APP_NAME", "genie-workbench")
    sources.me_error = PermissionError("scope")
    sources.directory_error = RuntimeError("down")
    assert identity.caller_groups(_request(FORGED)) == frozenset()


def test_wi_m1_13_in_apps_groups_come_from_the_directory_not_the_header(sources, monkeypatch):
    monkeypatch.setenv("DATABRICKS_APP_NAME", "genie-workbench")
    sources.me_error = PermissionError("scope")
    sources.users = [_user("admin@example.com", "eval")]
    assert identity.caller_groups(_request(FORGED)) == {"eval"}


def test_wi_m1_13_in_apps_groups_come_from_the_user_token_not_the_header(sources, monkeypatch):
    monkeypatch.setenv("DATABRICKS_APP_NAME", "genie-workbench")
    sources.me = _user("admin@example.com", "users")
    assert identity.caller_groups(_request(FORGED)) == {"users"}


@pytest.mark.parametrize("app_name", [None, "", "   "])
def test_wi_m1_13_outside_apps_the_header_is_read(sources, monkeypatch, app_name):
    if app_name is not None:
        monkeypatch.setenv("DATABRICKS_APP_NAME", app_name)
    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "1234567890")  # dev sessions and CI set it
    sources.me_error = AssertionError("must not be called")
    assert identity.caller_groups(_request(FORGED)) == {"admins"}
