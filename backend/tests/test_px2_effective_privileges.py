"""One reader of a principal's effective privileges (scopes.effective_privileges), used by the persona Setup probe
and the access and persona-access reads, with fakes shaped as the live effective-permissions API answers: a principal
holding no privilege on a securable is answered ``{}`` (privilege_assignments omitted), one holding some is answered its
assignments. And the start says why a persona's access is unknown (uc 1.81). Synthetic names only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from databricks.sdk.errors import PermissionDenied, TooManyRequests

from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes

CATALOG, SCHEMA = "demo_catalog", "demo_catalog.demo_schema"
TABLE_A, TABLE_B = f"{SCHEMA}.table_a", f"{SCHEMA}.table_b"
ANALYST, EXEC = "demo-analysts", "demo-execs"
CHAIN_USE = {("catalog", CATALOG): ["USE_CATALOG"], ("schema", SCHEMA): ["USE_SCHEMA"]}
HELD = {
    # the analyst's group lacks SELECT on table_b: its read of table_b is answered {}
    ANALYST: {**CHAIN_USE, ("table", TABLE_A): ["SELECT"]},
    EXEC: {**CHAIN_USE, ("table", TABLE_A): ["SELECT"], ("table", TABLE_B): ["SELECT"]},
}


class LiveGrants:
    """GET /api/2.1/unity-catalog/effective-permissions/<type>/<name>, as the live API answers it. ``held`` maps
    principal -> {(type, name): privileges}; ``visible`` is what an unfiltered read lists (the app's view of every
    principal's grants; {} when it can't see them); a principal in ``refused`` is answered PermissionDenied."""

    def __init__(self, held=None, visible=None, refused=(), pages=None):
        self.held, self.visible, self.refused = held or {}, visible or {}, set(refused)
        self.pages = pages or {}
        self.calls: list[tuple] = []
        self.api_client = SimpleNamespace(do=self.do)

    def do(self, method, path, query=None, **kwargs):
        assert method == "GET" and path.startswith(scopes.EFFECTIVE_PERMISSIONS + "/"), path
        securable_type, full_name = path[len(scopes.EFFECTIVE_PERMISSIONS) + 1:].split("/", 1)
        query = query or {}
        principal = query.get("principal")
        self.calls.append((securable_type, full_name, principal, query.get("page_token"), query.get("max_results")))
        if (securable_type, full_name) in self.pages:
            answer = self.pages[(securable_type, full_name)][query.get("page_token") or ""]
            if isinstance(answer, Exception):
                raise answer
            return answer
        if principal in self.refused:
            raise PermissionDenied("synthetic: not allowed")
        if principal is None:
            listed = self.visible.get((securable_type, full_name), {})
            return {"privilege_assignments": [{"principal": p, "privileges": [{"privilege": v} for v in privs]}
                                              for p, privs in listed.items()]} if listed else {}
        privs = self.held.get(principal, {}).get((securable_type, full_name))
        if not privs:
            return {}  # the live answer for a principal holding nothing here
        return {"privilege_assignments": [{"principal": principal, "privileges": [
            {"privilege": p, "inherited_from_type": None, "inherited_from_name": None} for p in privs]}]}


def _no_sleep(monkeypatch):
    monkeypatch.setattr(scopes, "_pause", lambda seconds: None)


# --- the one reader ---------------------------------------------------------------------------------------------------

def test_px2_an_answer_without_privilege_assignments_is_no_privileges():
    client = LiveGrants(HELD)
    assert scopes.effective_privileges(client, "table", TABLE_B, ANALYST) == frozenset()
    assert scopes.effective_privileges(client, "TABLE", TABLE_A, ANALYST) == frozenset({"SELECT"})
    # the paginated form, every call: max_results 0
    assert {c[4] for c in client.calls} == {0}
    assert {c[0] for c in client.calls} == {"table"}  # the type is sent as the REST path names it


def test_px2_every_page_is_read_and_only_the_principals_own_assignments_count():
    client = LiveGrants(pages={("table", TABLE_A): {
        "": {"privilege_assignments": [{"principal": ANALYST, "privileges": [{"privilege": "MODIFY"}]}],
             "next_page_token": "p2"},
        "p2": {"privilege_assignments": [{"principal": "someone-else", "privileges": [{"privilege": "SELECT"}]}]}}})
    assert scopes.effective_privileges(client, "table", TABLE_A, ANALYST) == frozenset({"MODIFY"})
    assert [c[3] for c in client.calls] == [None, "p2"]


def test_px2_a_throttled_page_is_retried(monkeypatch):
    _no_sleep(monkeypatch)
    answers = iter([TooManyRequests("synthetic throttle"), {}])

    def do(method, path, query=None, **kwargs):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    client = SimpleNamespace(api_client=SimpleNamespace(do=do))
    assert scopes.effective_privileges(client, "table", TABLE_A, ANALYST) == frozenset()
    assert next(answers, "read") == "read"  # read twice: the throttled attempt, then the answer


@pytest.mark.parametrize("page", [
    {"privilege_assignments": None},
    {"privilege_assignments": [{"principal": ANALYST}]},
    {"privilege_assignments": [{"privileges": [{"privilege": "SELECT"}]}]},
    {"privilege_assignments": [], "next_page_token": 7},
    None,
], ids=["null-assignments", "no-privileges", "no-principal", "int-token", "null-page"])
def test_px2_a_malformed_answer_is_incomplete_never_none(page):
    client = LiveGrants(pages={("table", TABLE_A): {"": page}})
    with pytest.raises(scopes.IncompleteAnswer):
        scopes.effective_privileges(client, "table", TABLE_A, ANALYST)


# --- the persona Setup probe reads through it ---------------------------------------------------------------------------

def _resolution(*refs):
    return SimpleNamespace(assets=[SimpleNamespace(ref=ref, kind="table") for ref in refs])


def test_px2_the_probe_reads_the_live_empty_answer_as_a_missing_grant_not_incomplete():
    # live: the analyst's data_grant step read lookup_incomplete, because {} raised Incomplete
    client = LiveGrants(HELD)
    step = personas._data_grant_step(client, ANALYST, _resolution(TABLE_A, TABLE_B))
    assert (step.status, step.reason) == ("missing", None)
    assert "GRANT USE SCHEMA, SELECT ON SCHEMA `demo_catalog`.`demo_schema` TO `demo-analysts`;" in step.sql
    assert personas._data_grant_step(client, EXEC, _resolution(TABLE_A, TABLE_B)).status == "ok"


# --- the persona-access read at start reads through it, and says why ----------------------------------------------------

def _patch(monkeypatch, client, rows, resolution_refs=(TABLE_A, TABLE_B)):
    _no_sleep(monkeypatch)
    assets = [{"ref": ref, "kind": "table", "status": "ok"} for ref in resolution_refs]
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(
        version=2, resolution={"scope_version": 2, "assets": assets}))
    monkeypatch.setattr(scopes, "_sp", lambda: client)
    monkeypatch.setattr(personas, "_rows", lambda settings, scope_id: rows)


ROWS = [{"persona_id": "analyst", "role_group": ANALYST}, {"persona_id": "exec", "role_group": EXEC}]


def test_px2_the_live_shape_gives_the_exec_readable_and_the_analyst_missing_even_when_the_app_sees_no_grants(
        monkeypatch):
    # the app can't see any securable's grants (visible {}): the exec's non-empty reads and the analyst's non-empty
    # catalog and schema reads still settle each chain (rule B needs visibility only for an all-empty chain)
    client = LiveGrants(HELD, visible={})
    _patch(monkeypatch, client, ROWS)
    got, reason = scopes.persona_access(SimpleNamespace(), "demo-scope", None)
    assert reason is None
    assert got["exec"] == {"role_group": EXEC, "assets": {TABLE_A: "readable", TABLE_B: "readable"},
                           "reason": None, "cant_tell": {}}
    assert got["analyst"]["assets"] == {TABLE_A: "readable", TABLE_B: "missing"}


def test_px2_a_group_with_nothing_on_the_chain_and_unseen_grants_is_cant_tell_grants_unreadable(monkeypatch):
    client = LiveGrants({"demo-outsiders": {}}, visible={})
    _patch(monkeypatch, client, [{"persona_id": "outsider", "role_group": "demo-outsiders"}])
    got, _ = scopes.persona_access(SimpleNamespace(), "demo-scope", None)
    assert got["outsider"]["assets"] == {TABLE_A: "cant_tell", TABLE_B: "cant_tell"}
    assert got["outsider"]["cant_tell"] == {TABLE_A: "grants_unreadable", TABLE_B: "grants_unreadable"}
    # the same group, where the app can see the grants: a confirmed missing grant
    client.visible = {("table", TABLE_A): {"someone-else": ["SELECT"]}, ("table", TABLE_B): {"someone-else": ["SELECT"]}}
    got, _ = scopes.persona_access(SimpleNamespace(), "demo-scope", None)
    assert got["outsider"]["assets"] == {TABLE_A: "missing", TABLE_B: "missing"}


def test_px2_a_refused_grants_read_is_cant_tell_with_its_class(monkeypatch):
    client = LiveGrants(HELD, refused={EXEC})
    _patch(monkeypatch, client, ROWS)
    got, _ = scopes.persona_access(SimpleNamespace(), "demo-scope", None)
    assert got["exec"]["assets"] == {TABLE_A: "cant_tell", TABLE_B: "cant_tell"}
    assert got["exec"]["cant_tell"] == {TABLE_A: "read_failed:PermissionDenied", TABLE_B: "read_failed:PermissionDenied"}
    assert got["analyst"]["assets"] == {TABLE_A: "readable", TABLE_B: "missing"}  # one group's refusal is its own


def test_px2_a_group_the_allow_list_refuses_has_an_entry_that_says_so(monkeypatch):
    client = LiveGrants(HELD)
    _patch(monkeypatch, client, [*ROWS, {"persona_id": "odd", "role_group": "demo`; DROP"}])
    got, _ = scopes.persona_access(SimpleNamespace(), "demo-scope", None)
    assert got["odd"] == {"role_group": None, "assets": {}, "reason": "group_refused", "cant_tell": {}}
    assert not [c for c in client.calls if c[2] == "demo`; DROP"]  # never read, never put in a request


def test_px2_the_start_names_why_it_recorded_no_entry(monkeypatch):
    settings = SimpleNamespace(configured=True)
    monkeypatch.setattr(router.asking, "scope_of", lambda s, ref: "demo-scope")
    monkeypatch.setattr(router, "_pinned_scope_version", lambda s, scope, ref: (False, None))
    assert router._persona_access_of_set(settings, "demo-set") == ({}, "scope_unpinned")
    monkeypatch.setattr(router, "_pinned_scope_version", lambda s, scope, ref: (True, 2))
    monkeypatch.setattr(scopes, "version_row", lambda s, scope_id, version: SimpleNamespace(version=2, resolution=None))
    assert router._persona_access_of_set(settings, "demo-set") == ({}, "scope_unresolved")
