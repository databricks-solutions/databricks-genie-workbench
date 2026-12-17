"""One chooser for a scope's asking group. Access, GET /asking-group, the run start
and the generate start all take the newest group any run or generate run of the scope recorded, else the shared default,
else none. Access checks the default by name when the scope has none of its own.
"""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store

KEY = "finance_revenue"
T1 = datetime(2026, 12, 1, 9, tzinfo=UTC)
T2 = datetime(2026, 12, 2, 9, tzinfo=UTC)


def run(group: str | None, *, ref: str = KEY) -> dict:
    config = {"question_set_ref": ref}
    if group is not None:
        config["asking_groups"] = [{"group_name": group, "group_id": "1001", "source": "chosen"}]
    return config


def generate(group: str | None) -> dict:
    return run(group, ref="unused") if group is not None else {}


# ── the one reader: the newest row of the scope that recorded a group ─────────────────────────────────────────────────


def test_fd9_the_newest_group_is_a_runs_when_the_run_is_newer():
    found = asking.last_used_in_scope([(T2, run("finance"))], [(T1, generate("ops"))], KEY)
    assert found == ("finance", "1001")


def test_fd9_the_newest_group_is_a_generate_runs_when_the_generate_run_is_newer():
    found = asking.last_used_in_scope([(T1, run("finance"))], [(T2, generate("ops"))], KEY)
    assert found == ("ops", "1001")


def test_fd9_a_row_that_recorded_no_group_is_passed_over_for_an_older_one():
    found = asking.last_used_in_scope([], [(T2, generate(None)), (T1, generate("ops"))], KEY)
    assert found == ("ops", "1001")


def test_fd9_another_scopes_runs_never_count():
    found = asking.last_used_in_scope([(T2, run("other", ref="other_scope"))], [], KEY)
    assert found is None


def test_fd9_no_recorded_group_is_none():
    assert asking.last_used_in_scope([(T2, run(None))], [(T1, generate(None))], KEY) is None
    assert asking.last_used_in_scope([], [], KEY) is None


def test_fd9_a_row_with_no_start_time_counts_oldest():
    found = asking.last_used_in_scope([(None, run("stale"))], [(T1, generate("dated"))], KEY)
    assert found == ("dated", "1001")


# ── the chooser: named, else the last-used, else the default (the same choose at every call site) ───────────────────────


def test_fd9_choose_takes_the_last_used_before_the_default_and_none_when_nothing_is_set():
    assert asking.choose(None, last_used="ops", default="ask-group") == ("ops", "chosen")
    assert asking.choose(None, last_used=None, default="ask-group") == ("ask-group", "default")
    assert asking.choose(None, last_used=None, default="") is None


# ── Access: the same chooser, with the default checked by name when the scope has none of its own ─────────────────────


def settings():
    return SimpleNamespace()


def access(monkeypatch, *, runs=(), generates=(), default: str = "ask-group"):
    # SU-1 (b): the default asking group is read through its one reader (the app_settings row), not the settings object
    from backend.services import genie_one_eval_default_group as default_group

    monkeypatch.setattr(default_group, "group", lambda _settings: default)
    monkeypatch.setattr(store, "recent_run_starts", lambda settings, limit=200: list(runs))
    monkeypatch.setattr(scopes, "scope_generate_starts", lambda settings, key: list(generates))
    monkeypatch.setattr(store, "group_run_configs", lambda settings: [])
    return scopes._asking_identity(settings(), KEY)


def test_fd9_access_with_no_runs_checks_the_default_by_name(monkeypatch):
    identity, group, principal = access(monkeypatch)
    assert (identity, group.name, group.group_id, principal) == ("not_yet_observed", "ask-group", None, None)


def test_fd9_access_names_the_scopes_last_used_group_when_a_generate_run_is_newest(monkeypatch):
    identity, group, _ = access(monkeypatch, runs=[(T1, run("finance"))], generates=[(T2, generate("ops"))])
    assert (group.name, group.group_id) == ("ops", "1001")


def test_fd9_access_with_nothing_set_is_unknown(monkeypatch):
    identity, group, principal = access(monkeypatch, default="")
    assert (identity, group, principal) == ("unknown", None, None)


def test_fd9_the_one_chooser_takes_the_named_group_first_then_the_scopes_last_used(monkeypatch):
    from backend.services import genie_one_eval_default_group as default_group

    monkeypatch.setattr(default_group, "group", lambda _settings: "ask-group")
    monkeypatch.setattr(store, "recent_run_starts", lambda settings, limit=200: [(T1, run("finance"))])
    monkeypatch.setattr(scopes, "scope_generate_starts", lambda settings, key: [])
    assert scopes.scope_asking_group(settings(), "named", KEY) == ("named", "chosen")
    assert scopes.scope_asking_group(settings(), None, KEY) == ("finance", "chosen")
    monkeypatch.setattr(default_group, "group", lambda _settings: "")
    assert scopes.scope_asking_group(settings(), None, "other_scope") is None
