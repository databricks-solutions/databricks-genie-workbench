"""api 1.231: GET /groups/mine, the picker's list of the person's own account groups a run could ask as."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import MyGroups
from backend.services import genie_one_eval_asking as asking
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture

ROUTE = "/api/genie-one-eval/groups/mine"
PERSON = {"X-Forwarded-Groups": "Finance-Analysts,eval-readers,admins,users,local-team,gone",
          "X-Forwarded-Email": "ana@example.com"}


def _ref(name, gid, local=False):
    return asking.GroupRef(name=name, group_id=gid, workspace_local=local)


def _lookup(asked: list[list[str]]):
    directory = [_ref("Finance-Analysts", "11"), _ref("eval-readers", "22", local=None), _ref("local-team", "33", local=True),
                 _ref("admins", "44")]

    def lookup(names):
        asked.append(list(names))
        return [r for r in directory if r.name.lower() in names]
    return lookup


def test_lists_only_account_groups_a_run_could_ask_as_by_their_directory_names_sorted():
    asked: list[list[str]] = []
    out = asking.my_groups({"finance-analysts", "eval-readers", "admins", "users", "account users", "local-team", "gone"},
                           _lookup(asked))

    # admins, users and account users are never asked about; a workspace group and one the directory lacks are left out;
    # a group whose type the directory doesn't say stays, as the check's rule.
    assert asked == [["eval-readers", "finance-analysts", "gone", "local-team"]]
    assert [(r.name, r.group_id) for r in out] == [("eval-readers", "22"), ("Finance-Analysts", "11")]


def test_no_groups_reads_nothing():
    asked: list[list[str]] = []
    assert asking.my_groups({"users", "admins"}, _lookup(asked)) == []
    assert asked == []


def test_a_name_with_a_quote_is_never_put_in_a_filter():
    asked: list[list[str]] = []
    asking.my_groups({'bad"name', "eval-readers"}, _lookup(asked))
    assert asked == [["eval-readers"]]


def test_the_production_lookup_asks_a_few_names_a_call(monkeypatch):
    calls = []

    class Groups:
        def list(self, filter, attributes):
            calls.append(filter)
            return [SimpleNamespace(display_name=" Team-1 ", id=1, meta=SimpleNamespace(resource_type="Group"))]

    from backend.services import auth
    monkeypatch.setattr(auth, "get_service_principal_client", lambda: SimpleNamespace(groups=Groups()))
    names = [f"team-{i}" for i in range(45)]
    out = asking.production_lookup(names)

    assert len(calls) == 3 and calls[0].count(" or ") == 19 and calls[0].startswith('displayName eq "team-0"')
    assert out[0] == asking.GroupRef(name="Team-1", group_id="1", workspace_local=False)


def test_the_route_lists_the_person_s_groups_and_the_default(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(asking, "production_lookup", _lookup([]))
    monkeypatch.setenv("G1E_DEFAULT_ASK_GROUP", "eval-readers")

    response = g1e.client.get(ROUTE, headers=PERSON)

    assert response.status_code == 200, response.text
    body = MyGroups.model_validate(response.json())
    assert [g.name for g in body.groups] == ["eval-readers", "Finance-Analysts"]
    assert body.default == "eval-readers"


def test_with_no_default_the_default_is_null(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(asking, "production_lookup", _lookup([]))
    monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP", raising=False)

    assert g1e.client.get(ROUTE, headers=PERSON).json()["default"] is None


def test_a_failed_directory_read_is_a_502_in_words(g1e, monkeypatch):  # noqa: F811
    def down(names):
        raise RuntimeError("directory down")
    monkeypatch.setattr(asking, "production_lookup", down)

    response = g1e.client.get(ROUTE, headers=PERSON)

    assert response.status_code == 502
    assert "Reading your groups" in response.text


@pytest.mark.parametrize("path", [ROUTE])
def test_the_route_is_in_the_contract(path):
    from backend.tests.test_wi_m2_28_genie_one_eval_m2_contracts import contract
    assert "get" in contract("api/openapi.yaml")["paths"][path]
