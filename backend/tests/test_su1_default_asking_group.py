"""SU-1 (b) (api 1.206, uc 1.80): the default asking group is an admin setting. GET and PUT
/settings/default-asking-group read and save the newest app_settings row for setting_key default_asking_group (the one
rule the app and the engine share); app.yaml's G1E_DEFAULT_ASK_GROUP is the starting value, saved once when no row
exists. A save checks the app can act as the group (the start's check) and says what is missing, in words, never SQL.
Synthetic names only."""

from __future__ import annotations

import re

import pytest

from backend.models import GroupCheck
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_default_group as default_group
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import ADMIN, MEMBER, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture

URL = "/settings/default-asking-group"
API = "api/openapi.yaml"
KEY = "default_asking_group"
STARTER = "ask-group"  # the rig's G1E_DEFAULT_ASK_GROUP
SET = "Synthetic Analysts"
SQL_WORDS = re.compile(r"\b(GRANT|REVOKE|CREATE|SELECT|CATALOG|SCHEMA)\b")


@pytest.fixture
def rig(g1e, monkeypatch):  # noqa: F811
    g1e.warehouse.create_contract_tables("app_settings", "grant_runs")
    default_group.clear_cache()
    yield g1e
    default_group.clear_cache()


def _get(rig, headers=ADMIN):
    response = rig.get(URL, headers=headers)
    assert response.status_code == 200, response.text
    validate_against(contract(API), "DefaultAskingGroupSetting", response.json())
    return response.json()


def _put(rig, value, headers=ADMIN):
    return rig.client.put(f"/api/genie-one-eval{URL}", json={"group_name": value}, headers=headers)


def _rows(rig):
    return [r for r in rig.warehouse.rows("app_settings") if r.get("setting_key") == KEY]


def _ready_with(monkeypatch, *, answer: str, status: str = "ready"):
    """The group check as the app would answer it: membership ok, the app's Act-as as given (no workspace read)."""

    def fake(name, *, person, ctx, app_can_act):
        return GroupCheck(name=name, group_id="1001", status=status, member=True, you_can_act="ok",
                          app_can_act=answer)

    monkeypatch.setattr(asking, "check_group", fake)


def test_su1_app_yamls_group_is_the_starting_value_once_then_the_row_wins(rig, monkeypatch):
    first = _get(rig)
    assert (first["group_name"], first["source"]) == (STARTER, "app_yaml")
    assert [r["source"] for r in _rows(rig)] == ["app_yaml"]  # saved once

    monkeypatch.setenv("G1E_DEFAULT_ASK_GROUP", "Other Starter")
    default_group.clear_cache()
    again = _get(rig)
    assert again["group_name"] == STARTER  # the row wins over app.yaml from now on
    assert len(_rows(rig)) == 1


def test_su1_the_engine_and_the_app_read_the_same_row(rig):
    _get(rig)  # seeds the starting row
    assert _put(rig, SET).status_code == 200
    settings = load_settings()
    assert default_group.group(settings) == SET  # the one reader every caller uses
    from genie_one_eval import app_settings as app

    assert app.newest([r for r in _rows(rig)])["value"] == SET


def test_su1_a_save_is_a_new_row_and_clearing_means_no_default(rig):
    _get(rig)  # the starting row
    assert _put(rig, SET).status_code == 200
    cleared = _put(rig, None)
    assert cleared.status_code == 200, cleared.text
    body = cleared.json()
    validate_against(contract(API), "DefaultAskingGroupSetting", body)
    assert (body["group_name"], body["source"], body["steps"]) == (None, "app", [])
    assert default_group.group(load_settings()) == ""  # the row says none, so app.yaml's value doesn't come back
    assert len(_rows(rig)) == 3  # starting, set, cleared: never an update
    assert _get(rig)["group_name"] is None


def test_su1_only_an_admin_saves(rig):
    _get(rig)
    before = len(_rows(rig))
    refused = _put(rig, SET, headers=MEMBER)
    assert refused.status_code == 403
    assert len(_rows(rig)) == before


@pytest.mark.parametrize("bad", ['"Quoted Group"', "back\\slash", "__G1E_DEFAULT_ASK_GROUP__", "bell\x07group", "x" * 256])
def test_su1_a_name_the_app_refuses_is_422_and_nothing_is_saved(rig, bad):
    _get(rig)
    before = len(_rows(rig))
    response = _put(rig, bad)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == "invalid_default_asking_group"
    assert len(_rows(rig)) == before


def test_su1_a_save_reports_a_missing_act_as_in_words_with_no_sql(rig, monkeypatch):
    _get(rig)
    _ready_with(monkeypatch, answer="missing", status="waiting_for_manager")
    body = _put(rig, SET).json()
    validate_against(contract(API), "DefaultAskingGroupSetting", body)
    assert body["act_as"]["app_can_act"] == "missing"
    assert len(body["steps"]) == 1
    step = body["steps"][0]
    assert "Act as" in step and "service principal" in step
    assert not SQL_WORDS.search(step), step  # the account console, never SQL


def test_su1_a_save_before_any_submit_says_the_first_run_checks_it(rig, monkeypatch):
    _get(rig)
    _ready_with(monkeypatch, answer="unknown", status="unknown_until_run")
    body = _put(rig, SET).json()
    assert body["act_as"]["app_can_act"] == "unknown"
    assert len(body["steps"]) == 1 and "first run" in body["steps"][0]
    assert not SQL_WORDS.search(body["steps"][0])


def test_su1_a_save_the_app_can_act_as_has_no_steps(rig, monkeypatch):
    _get(rig)
    _ready_with(monkeypatch, answer="ok", status="ready")
    body = _put(rig, SET).json()
    assert body["act_as"]["app_can_act"] == "ok"
    assert body["steps"] == []


def test_su1_the_group_setup_reads_is_the_saved_one(rig, monkeypatch):
    _get(rig)
    _ready_with(monkeypatch, answer="ok", status="ready")
    assert _put(rig, SET).status_code == 200
    config = rig.get("/config").json()
    names = [row["group_name"] for row in config["act_as"]]
    assert SET in names and STARTER not in names


def test_su1_the_name_shape_rule_is_the_deploy_rule(monkeypatch):
    from genie_one_eval import app_settings as app

    assert app.valid_group_name("  Genie One Eval tester  ") == "Genie One Eval tester"
    assert app.valid_group_name("") is None and app.valid_group_name(None) is None
    for bad in ['"q"', "a\\b", "__X__", "tab\tname"]:
        with pytest.raises(ValueError):
            app.valid_group_name(bad)
