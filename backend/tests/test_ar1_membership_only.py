"""AR-1 (supersedes FD-8): a person may start a run as a group they're a member of. Membership is read
from the person's own identity; the group's rule set is never read, by the person's token or by the app's service
principal. The app's own Act-as comes from its submit. Each person's word says membership, and the manager request asks
for membership for the person, and Assume only for the app's service principal.
"""

from __future__ import annotations

import dataclasses

from starlette.requests import Request

from backend.models import GroupCheck
from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_asking as asking


def person(email="me@example.com", groups=frozenset()):
    return asking.Person(email=email, groups=frozenset(groups), display=email)


def context(find_name="finance-analysts", group_id="1234"):
    found = asking.GroupRef(find_name, group_id)
    return asking.Context(find=lambda name: found, account_id="acct-1", app_id="app-1",
                          app_name="Genie One Eval", host="https://workspace.example.com")


def request_with(headers: dict[str, str]) -> Request:
    raw = [(key.lower().encode(), value.encode()) for key, value in headers.items()]
    return Request({"type": "http", "method": "GET", "path": "/", "query_string": b"", "headers": raw})


# ── no rule-set read exists: the context has no reader, and the module has no rule-set code ──────────────────────────


def test_ar1_the_context_has_no_rule_set_reader():
    assert "read_rules" not in {f.name for f in dataclasses.fields(asking.Context)}


def test_ar1_person_has_no_token_and_no_rule_set_helpers_remain():
    assert {f.name for f in dataclasses.fields(asking.Person)} == {"email", "groups", "display"}
    for gone in ("person_assumes", "managers"):
        assert not hasattr(asking, gone), gone


# ── membership decides the person's row; the app decides its own from the submit ─────────────────────────────────────


def test_ar1_a_member_can_act_and_the_row_says_so():
    check = asking.check_group("finance-analysts", person=person(groups={"finance-analysts"}), ctx=context(),
                               app_can_act="ok")
    assert (check.status, check.member, check.you_can_act, check.app_can_act) == ("ready", True, "ok", "ok")
    assert check.manager_request is None


def test_ar1_a_non_member_cannot_act_even_with_an_app_read_that_would_have_said_assume():
    check = asking.check_group("finance-analysts", person=person(), ctx=context(), app_can_act="ok")
    assert (check.status, check.member, check.you_can_act) == ("cannot_act", False, "missing")
    assert check.manager_request.what.startswith("Please add me (me@example.com) as a member of finance-analysts.")


def test_ar1_the_apps_act_as_from_its_submit_is_unchanged():
    assert asking.check_group("finance-analysts", person=person(groups={"finance-analysts"}), ctx=context(),
                              app_can_act="missing").status == "waiting_for_manager"
    assert asking.check_group("finance-analysts", person=person(groups={"finance-analysts"}), ctx=context(),
                              app_can_act="unknown").status == "unknown_until_run"


def test_ar1_a_non_member_whose_app_is_missing_gets_both_lines_in_one_request():
    check = asking.check_group("finance-analysts", person=person(), ctx=context(), app_can_act="missing")
    what = check.manager_request.what
    assert "as a member of finance-analysts" in what and "the group's Assume permission" in what
    assert check.manager_request.subject == "Please add me to finance-analysts, and let Genie One Eval act as it"


def test_ar1_the_app_only_request_asks_for_assume_and_never_for_the_person():
    request = asking.manager_request(asking.GroupRef("finance-analysts", "1234"), person=person(), ctx=context(),
                                     you_missing=False, app_missing=True)
    assert "as a member" not in request.what and "Assume permission" in request.what
    assert request.subject == "Please let Genie One Eval act as finance-analysts"


# ── the words follow the state: membership, never Assume, for the person ─────────────────────────────────────────────


def test_ar1_refusal_words_say_membership_for_a_non_member():
    check = asking.check_group("finance-analysts", person=person(), ctx=context(), app_can_act="unknown")
    words = asking.act_as_detail(check)
    assert words.startswith("You're not a member of `finance-analysts`")
    assert "add you as a member" in words and "Assume" not in words


def test_ar1_refusal_words_for_a_refused_app_name_the_app_not_the_person():
    check = asking.check_group("finance-analysts", person=person(groups={"finance-analysts"}), ctx=context(),
                               app_can_act="missing")
    assert "Genie One Eval can't act as `finance-analysts`" in asking.act_as_detail(check)


# ── The person is named by the email, never the forwarded user ID ──────────────────────────────────────────────────


def test_ar1_the_person_is_named_by_the_forwarded_email(monkeypatch):
    monkeypatch.setattr(router.identity, "caller_groups", lambda request: [])
    who = router._person(request_with({"X-Forwarded-Email": "Me@Example.com", "X-Forwarded-User": "123@456"}))
    assert who.display == "Me@Example.com" and who.email == "me@example.com"
    check = asking.check_group("finance-analysts", person=who, ctx=context(), app_can_act="ok")
    assert check.manager_request.person_name == "Me@Example.com" and "123@456" not in check.manager_request.what


def test_ar1_the_preferred_username_names_the_person_when_there_is_no_email(monkeypatch):
    monkeypatch.setattr(router.identity, "caller_groups", lambda request: [])
    who = router._person(request_with({"X-Forwarded-Preferred-Username": "Me Person", "X-Forwarded-User": "123@456"}))
    assert who.display == "Me Person"


def test_ar1_check_group_still_returns_the_groupcheck_shape():
    check = asking.check_group("finance-analysts", person=person(), ctx=context(), app_can_act="unknown")
    GroupCheck.model_validate(check.model_dump())
