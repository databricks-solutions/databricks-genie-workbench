"""step A: the asking group a run asks as, the person's and the app's Act-as, the manager request,
the one writer of config_json.asking_groups, and the start's refusals in words. The check's rules are tested with
injected readers; the route tests use the g1e rig, whose group check is a ready fake (see _g1e_fakes.py)."""

from __future__ import annotations

import json

import pytest

from backend.models import GroupCheck
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, QS_DIR, g1e  # noqa: F401 - g1e is a fixture

def _written_runs(g1e) -> list[dict]:
    """The runs the rig wrote; a refused start writes none, and the rig's table may not exist yet."""
    try:
        return g1e.warehouse.rows("runs")
    except Exception:  # noqa: BLE001 - no table: no row was written
        return []


def _person(email="me@example.com", groups=frozenset()):
    return asking.Person(email=email, groups=frozenset(groups), display="Me Person")


def _ctx(find_name="finance-analysts", group_id="1234"):
    found = asking.GroupRef(find_name, group_id) if find_name else None
    return asking.Context(find=lambda name: found, account_id="acct-1",
                          app_id="app-1", app_name="Genie One Eval", host="https://workspace.example.com")


# ── choose: the named group, else the scope's last-used one, else the default role ──────────────────────────────────


def test_choose_named_then_last_used_then_default_then_none():
    assert asking.choose(" finance ", last_used="ops", default="ask-group") == ("finance", "chosen")
    assert asking.choose(None, last_used="ops", default="ask-group") == ("ops", "chosen")
    assert asking.choose(None, last_used=None, default="ask-group") == ("ask-group", "default")
    assert asking.choose(None, last_used=None, default="") is None


def test_last_used_group_is_per_benchmark_not_per_question_set_ref():
    # Two runs of the same generated benchmark (a version each) share its key, so the newest one's group is last-used.
    gen_v1 = "main.genie_one_eval.benchmark_finance__b1"
    gen_v2 = "main.genie_one_eval.benchmark_finance__b2"
    configs = [
        {"question_set_ref": gen_v2, "asking_groups": [{"group_name": "newest"}]},
        {"question_set_ref": gen_v1, "asking_groups": [{"group_name": "older"}]},
    ]
    assert asking.group_key(gen_v1) == asking.group_key(gen_v2) == "finance"
    assert asking.last_used_group(configs, gen_v1) == "newest"
    # A different set's runs never count.
    assert asking.last_used_group(configs, "/Volumes/main/genie_one_eval/question_sets/other.yaml") is None
    assert asking.last_used_group([{}], gen_v1) is None


def test_persona_scope_is_the_generated_scope_or_none_for_a_yaml_set():
    assert asking.scope_key_of("main.genie_one_eval.benchmark_finance__b1") == "finance"
    assert asking.scope_key_of("/Volumes/main/genie_one_eval/question_sets/other.yaml") is None


def test_a_workspace_local_group_is_not_eligible_and_an_unknown_kind_is_not_refused_here():
    local = asking.GroupRef("ops-local", "77", workspace_local=True)
    ctx = asking.Context(find=lambda name: local, account_id=None, app_id=None, app_name=None, host=None)
    check = asking.check_group("ops-local", person=_person(groups={"ops-local"}), ctx=ctx, app_can_act="ok")
    assert (check.status, check.you_can_act) == ("not_eligible", "unknown")
    unknown = asking.GroupRef("ops", "78", workspace_local=None)
    ctx_unknown = asking.Context(find=lambda name: unknown, account_id=None, app_id=None, app_name=None, host=None)
    check_unknown = asking.check_group("ops", person=_person(groups={"ops"}), ctx=ctx_unknown, app_can_act="unknown")
    assert check_unknown.status == "unknown_until_run"


# ── the person's Act-as is membership only: the group names in the person's own identity ───────────────────────


def test_membership_is_the_person_being_one_of_the_groups_case_insensitively():
    check = asking.check_group("Finance-Analysts", person=_person(groups={"finance-analysts"}), ctx=_ctx(),
                               app_can_act="ok")
    assert (check.you_can_act, check.member) == ("ok", True)
    assert not hasattr(asking, "person_assumes") and not hasattr(asking, "managers")  # the rule-set reads are gone


# ── the app's Act-as comes from the newest submit as the group ──────────────────────────────────────────────────────


def test_app_can_act_from_the_newest_submit_as_the_group():
    runs = [{"group_name": "finance-analysts", "asking_run_id": None},
            {"group_name": "finance-analysts", "asking_run_id": "9"}]
    assert asking.app_can_act_from(runs, "finance-analysts") == "missing"  # the newest is first
    assert asking.app_can_act_from(runs[1:], "finance-analysts") == "ok"
    assert asking.app_can_act_from([], "finance-analysts") == "unknown"


def test_asking_runs_newest_first_across_runs():
    configs = [{"asking_runs": [{"group_name": "a", "asking_run_id": "1"}, {"group_name": "a", "asking_run_id": "2"}]},
               {"asking_runs": [{"group_name": "a", "asking_run_id": None}]}]
    flat = asking.asking_runs(configs)
    # Each run's list is in submit order, so its newest submit comes first; the runs are newest first as given.
    assert [r["asking_run_id"] for r in flat] == ["2", "1", None]


# ── check_group: the person's and the app's Act-as, fail closed, words in the status ─────────────────────────────────


def test_member_and_app_ok_is_ready():
    check = asking.check_group("finance-analysts", person=_person(groups={"finance-analysts"}),
                               ctx=_ctx(), app_can_act="ok")
    assert (check.status, check.member, check.you_can_act, check.app_can_act) == ("ready", True, "ok", "ok")
    assert check.manager_request is None


def test_app_unknown_until_a_run_is_unknown_until_run():
    check = asking.check_group("finance-analysts", person=_person(groups={"finance-analysts"}),
                               ctx=_ctx(), app_can_act="unknown")
    assert check.status == "unknown_until_run"


def test_a_non_member_cannot_act_and_the_request_asks_for_membership_only():
    # No Assume is read or granted to a person; a non-member is cannot_act, and the request asks for membership.
    check = asking.check_group("finance-analysts", person=_person(), ctx=_ctx(), app_can_act="unknown")
    assert (check.status, check.member, check.you_can_act) == ("cannot_act", False, "missing")
    request = check.manager_request
    assert request.what.startswith("Please add me (Me Person) as a member of finance-analysts.")
    assert "Assume" not in request.what and "act as" not in request.what
    assert request.one_command == ""  # the app's Act-as is not needed here (app unknown), so no command either


def test_a_member_with_an_app_that_cant_act_is_waiting_and_the_request_is_for_the_app_only():
    check = asking.check_group("finance-analysts", person=_person(groups={"finance-analysts"}), ctx=_ctx(),
                               app_can_act="missing")
    assert check.status == "waiting_for_manager"
    request = check.manager_request
    assert "as a member" not in request.what  # the person is a member: no membership line
    assert "Assume" in request.what and "service principal" in request.what
    assert request.one_command.startswith("databricks api get /api/2.0/preview/accounts/access-control/rule-sets")


def test_app_missing_after_a_refused_submit_is_waiting_for_manager_for_a_member():
    # ID-5 item 8: the person can act as the group, the app can't (its newest submit was refused): the manager's grant
    # is what's missing, so the state is waiting_for_manager, with the request.
    check = asking.check_group("finance-analysts", person=_person(groups={"finance-analysts"}),
                               ctx=_ctx(), app_can_act="missing")
    assert (check.status, check.you_can_act, check.app_can_act) == ("waiting_for_manager", "ok", "missing")
    assert check.manager_request is not None


def test_cannot_act_is_the_person_is_not_a_member():
    check = asking.check_group("finance-analysts", person=_person(), ctx=_ctx(), app_can_act="missing")
    assert check.status == "cannot_act"
    what = check.manager_request.what  # one request, both lines when both are missing: the person's membership, the app's Assume
    assert "as a member of finance-analysts" in what and "the group's Assume permission" in what


def test_admins_users_account_users_are_not_eligible_and_unknown_names_are_not_found():
    for name in ("admins", "users", "account users"):
        check = asking.check_group(name, person=_person(groups={name}), ctx=_ctx(find_name=name), app_can_act="ok")
        assert check.status == "not_eligible"
        assert check.manager_request is None
    missing = asking.check_group("nobody-group", person=_person(), ctx=_ctx(find_name=None), app_can_act="ok")
    assert (missing.status, missing.group_id) == ("not_found", None)


def test_a_quote_in_the_name_is_not_looked_up():
    check = asking.check_group('a"b', person=_person(), ctx=_ctx(), app_can_act="ok")
    assert check.status == "not_found"


# ── the manager request: the two names, the Permissions page, the one command pre-filled when readable ──────────────


def test_manager_request_for_membership_and_the_apps_assume_is_one_request_with_both_lines():
    request = asking.manager_request(asking.GroupRef("finance-analysts", "1234"), person=_person(), ctx=_ctx(),
                                     you_missing=True, app_missing=True)
    assert request.to == "the manager of `finance-analysts`, or an account admin"
    assert request.subject == "Please add me to finance-analysts, and let Genie One Eval act as it"
    assert request.what.startswith("Please add me (Me Person) as a member of finance-analysts.")
    assert "application ID app-1" in request.what and "Assume permission" in request.what
    assert request.permissions_url.endswith("/groups/1234")
    assert request.one_command.startswith("databricks api get /api/2.0/preview/accounts/access-control/rule-sets")


def test_manager_request_for_membership_alone_has_no_assume_and_no_command():
    request = asking.manager_request(asking.GroupRef("finance-analysts", "1234"), person=_person(), ctx=_ctx(),
                                     you_missing=True, app_missing=False)
    assert request.subject == "Please add me to finance-analysts"
    assert "Assume" not in request.what and request.one_command == ""
    assert request.person_name == "Me Person"  # the person's name is their email or preferred name, never a user ID


# ── the one writer of config_json.asking_groups ────────────────────────────────────────────────────────────────────


def test_asking_groups_record_is_the_one_shape_and_rejects_an_unknown_source():
    record = asking.asking_groups_record([("finance-analysts", "1234", "chosen"), ("ask-group", None, "default")])
    assert record == [{"group_name": "finance-analysts", "group_id": "1234", "source": "chosen"},
                      {"group_name": "ask-group", "group_id": None, "source": "default"}]
    with pytest.raises(ValueError):
        asking.asking_groups_record([("x", "1", "eval_sp")])


def test_asks_as_matches_a_runs_asking_groups_by_name():
    assert asking.asks_as({"asking_groups": [{"group_name": "Finance-Analysts"}]}, "finance-analysts") is True
    assert asking.asks_as({"asking_groups": []}, "finance-analysts") is False
    assert asking.asks_as({}, "finance-analysts") is False


def test_setup_rows_are_one_pair_per_group_with_the_manager_request_as_the_fix():
    rows = asking.setup_rows(["finance-analysts", "Finance-Analysts", ""], person=_person(groups={"finance-analysts"}),
                             ctx=_ctx(), configs_newest_first=[])
    assert len(rows) == 1
    assert (rows[0].group_name, rows[0].you_can_act, rows[0].fix) == ("finance-analysts", "ok", "manager_request")


def test_act_as_detail_says_why_and_the_fix_in_words():
    refused = asking.check_group("finance-analysts", person=_person(), ctx=_ctx(), app_can_act="unknown")
    assert "not a member" in asking.act_as_detail(refused) and "add you as a member" in asking.act_as_detail(refused)
    admins = asking.check_group("admins", person=_person(), ctx=_ctx(find_name="admins"), app_can_act="ok")
    assert "built-in group" in asking.act_as_detail(admins)


# ── the route: the check and the start, through the rig ────────────────────────────────────────────────────────────

START_BODY = {"question_set_ref": f"{QS_DIR}/finance.yaml", "repeats": 2}


def test_groups_check_route_answers_a_group_check(g1e):  # noqa: F811
    response = g1e.client.get("/api/genie-one-eval/groups/check", params={"name": "finance-analysts"},
                              headers=ADMIN)
    assert response.status_code == 200, response.text
    GroupCheck.model_validate(response.json())
    assert response.json()["name"] == "finance-analysts"


def test_start_with_no_group_and_no_default_is_409_no_asking_group(g1e):  # noqa: F811
    g1e.monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP")
    response = g1e.post("/runs", json=START_BODY)
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["code"] == "no_asking_group" and body["missing_grants"] == []
    assert "Name one" in body["detail"] and "default asking group" in body["detail"]  # SU-1 (b)


def test_start_naming_a_group_records_it_as_chosen_with_the_group_id(g1e):  # noqa: F811
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 200, response.text
    [row] = g1e.warehouse.rows("runs")
    config = json.loads(row["config_json"])
    assert row["eval_identity"] == "group"
    assert config["asking_groups"] == [{"group_name": "finance-analysts", "group_id": "1001", "source": "chosen"}]
    assert config["eval_principal"] == "1001" and config["eval_principal_name"] == "finance-analysts"


def test_start_with_no_named_group_uses_the_default_role_as_default(g1e):  # noqa: F811
    response = g1e.post("/runs", json=START_BODY)
    assert response.status_code == 200, response.text
    [row] = g1e.warehouse.rows("runs")
    assert json.loads(row["config_json"])["asking_groups"][0] == {
        "group_name": "ask-group", "group_id": "1001", "source": "default"}


def test_start_refused_when_the_group_cant_be_acted_as_is_act_as_missing_with_the_row(g1e, monkeypatch):  # noqa: F811
    refused = GroupCheck(name="finance-analysts", group_id="1234", status="cannot_act", member=False,
                         you_can_act="missing", app_can_act="unknown", manager_request=None)
    monkeypatch.setattr(asking, "check_group", lambda name, **kwargs: refused)
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["code"] == "act_as_missing" and body["missing_grants"] == []
    assert body["act_as"][0]["group_name"] == "finance-analysts" and body["act_as"][0]["fix"] == "manager_request"
    assert _written_runs(g1e) == []  # nothing written


def test_start_refused_while_another_run_asks_as_the_group_is_run_going(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(store, "running_asks",
                        lambda settings: [(77, {"asking_groups": [{"group_name": "finance-analysts"}]})])
    monkeypatch.setattr(asking, "check_group", lambda name, **kwargs: GroupCheck(
        name=name, group_id="1234", status="ready", member=True, you_can_act="ok", app_can_act="ok"))
    from backend.services import genie_one_eval_jobs as jobs
    monkeypatch.setattr(jobs, "job_run_ended", lambda job_run_id: False)
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "run_going"
    assert _written_runs(g1e) == []


def _scoped_start(monkeypatch, persona_groups):
    """A start whose set belongs to scope ``finance`` with the given stored persona groups (the set is a YAML file here)."""
    from backend.services import genie_one_eval_personas as personas
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")
    monkeypatch.setattr(personas, "role_groups", lambda settings, scope: list(persona_groups))


def test_a_scopes_persona_groups_join_the_asking_groups_as_persona(g1e, monkeypatch):  # noqa: F811
    _scoped_start(monkeypatch, ["ops-team"])
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 200, response.text
    [row] = g1e.warehouse.rows("runs")
    assert json.loads(row["config_json"])["asking_groups"] == [
        {"group_name": "finance-analysts", "group_id": "1001", "source": "chosen"},
        {"group_name": "ops-team", "group_id": "1001", "source": "persona"},
    ]


def test_a_persona_group_the_person_cant_act_as_refuses_the_start_as_act_as_missing(g1e, monkeypatch):  # noqa: F811
    _scoped_start(monkeypatch, ["ops-team"])
    refused = GroupCheck(name="ops-team", group_id="9", status="cannot_act", member=False,
                         you_can_act="missing", app_can_act="unknown", manager_request=None)
    original = asking.check_group

    def check(name, **kwargs):
        return refused if name == "ops-team" else original(name, **kwargs)

    monkeypatch.setattr(asking, "check_group", check)
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "act_as_missing"
    assert response.json()["act_as"][0]["group_name"] == "ops-team"
    assert _written_runs(g1e) == []


def test_groups_check_route_is_502_when_the_directory_read_fails(g1e, monkeypatch):  # noqa: F811
    def boom(name, **kwargs):
        raise RuntimeError("directory unavailable")

    monkeypatch.setattr(asking, "check_group", boom)
    response = g1e.client.get("/api/genie-one-eval/groups/check", params={"name": "finance-analysts"}, headers=ADMIN)
    assert response.status_code == 502, response.text
