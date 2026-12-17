"""FX-17 slice 2 (audit gap 2): Setup's Act-as on the default asking group (eval_identity.app_sp.act_as_default, optional), and
the app's declared user API scopes (user_authorization.scopes, required: Chat and Run these grants as me). Fakes
only; no workspace or Apps call."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import EvalSettings, ProbeContext

GROUP = "Synthetic Analysts"
ACT_AS = grants.ACT_AS_DEFAULT_GRANT
SCOPES = grants.USER_SCOPES_GRANT


def _settings(default_group: str = "") -> EvalSettings:
    # SU-1 (b): app.yaml's value is only the starting value; the default's read goes through its one reader, which the
    # tests below stand in (see _default_is).
    return EvalSettings(enabled=True, group="", catalog="syn", schema="sch", job_id=1, warehouse_id="w",
                        app_yaml_default_ask_group=default_group)


@pytest.fixture(autouse=True)
def _default_is(monkeypatch):
    """The default asking group's one reader reads the setting's row; with no warehouse here, it stands app.yaml's value."""
    from backend.services import genie_one_eval_default_group as default_group

    monkeypatch.setattr(default_group, "group", lambda settings: settings.app_yaml_default_ask_group or "")


def _ctx(default_group: str = "", ws=None) -> ProbeContext:
    return ProbeContext(settings=_settings(default_group), ws=ws, app_id="app-sp")


def _spec(gid: str):
    return next(s for s in grants.GRANTS if s.id == gid)


def _run(gid: str, ctx: ProbeContext):
    return grants._run_probe(_spec(gid), ctx)


# ── the default asking group's Act-as (the scope Access check's own function) ─────────────────────────────────────────


def test_no_default_group_is_not_applicable_and_reads_nothing(monkeypatch):
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: pytest.fail("no read with no default group"))
    assert _run(ACT_AS, _ctx("")).status == grants.NOT_APPLICABLE


def test_a_default_group_whose_newest_submit_was_accepted_is_ok(monkeypatch):
    config = {"asking_runs": [{"group_name": GROUP, "asking_run_id": "ar-1"}]}
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: [config])
    assert _run(ACT_AS, _ctx(GROUP)).status == grants.OK


def test_a_default_group_whose_newest_submit_was_refused_is_missing_and_named(monkeypatch):
    config = {"asking_runs": [{"group_name": GROUP, "asking_run_id": None}]}
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: [config])
    result = _run(ACT_AS, _ctx(GROUP))
    assert result.status == grants.MISSING and result.objects == (GROUP,)


def test_a_default_group_with_no_submit_yet_is_unknown(monkeypatch):
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: [])
    assert _run(ACT_AS, _ctx(GROUP)).status == grants.UNKNOWN


def test_the_act_as_row_reads_through_the_access_checks_function(monkeypatch):
    """One source: the probe calls asking.app_can_act_from, the function the scope Access check calls."""
    from backend.services import genie_one_eval_asking as asking

    seen = []
    real = asking.app_can_act_from

    def spy(runs, group):
        seen.append(group)
        return real(runs, group)

    monkeypatch.setattr(asking, "app_can_act_from", spy)
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: [])
    _run(ACT_AS, _ctx(GROUP))
    assert seen == [GROUP]


def test_the_act_as_words_name_the_group_and_point_to_the_scope_access_step():
    words = grants._act_as_words((GROUP,), "app-sp")
    assert GROUP in words and "can't act as" in words and "Access step" in words


def test_the_act_as_row_never_blocks_start(monkeypatch):
    monkeypatch.setattr(grants.store, "recent_run_configs", lambda *a, **k: [{"asking_runs": [
        {"group_name": GROUP, "asking_run_id": None}]}])
    status = _run(ACT_AS, _ctx(GROUP))
    assert grants.missing_required([SimpleNamespace(id=ACT_AS, required=False, source="config", status=status.status)]) == []


# ── the app's declared user API scopes (the Apps API, as the app's service principal) ──────────────────────────────


def _apps(scopes, *, raises=None):
    def get(name):
        assert name == "genie-workbench"  # the app's own name, from the Apps environment
        if raises is not None:
            raise raises
        return SimpleNamespace(user_api_scopes=scopes)
    return SimpleNamespace(apps=SimpleNamespace(get=get))


@pytest.fixture
def app_name(monkeypatch):
    monkeypatch.setenv("DATABRICKS_APP_NAME", "genie-workbench")


def test_both_scopes_declared_is_ok(app_name):
    assert _run(SCOPES, _ctx(ws=_apps(["genie", "sql", "files"]))).status == grants.OK


@pytest.mark.parametrize(("declared", "missing"), [
    (["genie"], ("sql",)),
    (["sql"], ("genie",)),
    ([], ("genie", "sql")),
])
def test_a_missing_scope_is_missing_and_named(app_name, declared, missing):
    result = _run(SCOPES, _ctx(ws=_apps(declared)))
    assert result.status == grants.MISSING and result.objects == missing


def test_an_unreadable_app_declaration_is_unknown_never_missing(app_name):
    assert _run(SCOPES, _ctx(ws=_apps(None, raises=RuntimeError("apps api down")))).status == grants.UNKNOWN


def test_no_app_name_is_unknown(monkeypatch):
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    assert _run(SCOPES, _ctx(ws=_apps(["sql", "genie"]))).status == grants.UNKNOWN


def test_the_scope_words_say_chat_and_adr_119_need_them():
    words = grants._user_scopes_words(("sql",), "app-sp")
    assert "sql" in words and "Chat" in words and "ADR-119" in words and "Run these grants as me" in words


def test_the_scopes_the_code_needs_are_the_constant_it_names():
    assert grants.OBO_REQUIRED_SCOPES == ("genie", "sql")


def test_a_missing_declared_scope_blocks_start_because_the_row_is_required():
    status = SimpleNamespace(id=SCOPES, required=True, source="config", status=grants.MISSING)
    assert grants.missing_required([status]) == [SCOPES]


def test_both_new_rows_are_in_the_grant_table_with_their_required_flags():
    assert _spec(ACT_AS).required is False and _spec(SCOPES).required is True
    assert _spec(ACT_AS).source == "config" and _spec(SCOPES).source == "config"
