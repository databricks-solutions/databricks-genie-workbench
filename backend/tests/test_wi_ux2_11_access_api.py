"""'s backend half (1.7g, api 1.41): GET /scopes/{scope_id}/access.

The access design : the scope's asking group is checked by its display name, before any run. Tables,
views and metric views are read live by the app service principal with grants.get_effective for that name. identity
says what the group's runs have observed: observed (the newest finished group run that asked as it recorded its group
ID, which keys its snapshot), not_yet_observed (no finished run recorded one yet) or unknown (no asking group yet, or
its runs can't be read). A read that fails or shows nothing is cant_tell, never readable; a scope with no asking group
reads every data asset not_confirmed. Nothing is granted, written or stored, and no upstream message reaches a reply
or a log.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from backend.models import AskingGroupRef
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    APP_ID,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    AGENT,
    IDENTITY,
    MV,
    ORDERS,
    SCOPE,
    SECRET,
    rig,
)

EVAL_ID = "e7a1e7a1-2222-4222-8333-444455556666"  # the asking group's recorded group ID (synthetic; never the app's ID)

API = "api/openapi.yaml"
# A Genie Agent is never named on create; the table it reads is named and the agent is
# found from it (the reverse reach). The guarded access reads are unchanged.
SOURCES = [{"kind": "metric_view", "ref": MV}, {"kind": "table", "ref": ORDERS}]
EVERY = {"USE_CATALOG", "USE_SCHEMA", "SELECT"}
OWNER = "dana.okafor@corp.example"  # synthetic: owner addresses are runtime data
GROUP = "finance-askers"  # synthetic: the asking group's display name
QUESTION_SET = "main.genie_one_eval.benchmark_finance_revenue__b1"  # a generated scope's benchmark dataset
STARTED = "2026-12-01T10:00:00+00:00"
OLD = "2026-11-22T07:00:00+00:00"


def _privileges(*names):
    return SimpleNamespace(privilege_assignments=[SimpleNamespace(
        principal="evaluators", privileges=[SimpleNamespace(privilege=SimpleNamespace(value=n)) for n in names])])


def _config(group_id=EVAL_ID, *, name=GROUP):
    """A run's config_json: it asked as ``name`` and recorded ``group_id`` for it (None: it recorded none)."""
    return {"question_set_ref": QUESTION_SET,
            "asking_groups": [{"group_name": name, "group_id": group_id, "source": "default"}]}


def _runs(identity):
    """(the last-used runs, newest first, and the finished group runs) that make ``identity`` what it is."""
    if identity == "unknown":
        return [], []
    finished = [("run-1", STARTED, _config())] if identity == "observed" else []
    return [_config()], finished


def observe_group(rig, identity="observed"):  # noqa: F811
    """Fake the store's readers of the asking group's runs so the scope's identity is ``identity``."""
    recent, finished = _runs(identity)
    # The scope's last-used group reads (started_at, config) pairs; these fake runs have no start time, in order.
    rig.monkeypatch.setattr(store, "recent_run_starts", lambda settings, limit=200: [(None, c) for c in recent])
    rig.monkeypatch.setattr(store, "group_run_configs", lambda settings, limit=0: list(finished))


def _setup(rig, *, identity="observed", held=None, owners=None, visible=None):  # noqa: F811
    """Resolve [MV, AGENT] (AGENT brings ORDERS), then fake the asking group's runs, the grants reads and the owners read.
    ``held`` is the group's own read per securable; ``visible`` is what an unfiltered read (no principal: every
    principal's grants on the securable) lists, which is how the app shows it can see the grants there (Bug B)."""
    rig.resolved(assets=SOURCES)
    observe_group(rig, identity)
    reads: list[tuple[str, str, str]] = []

    def get_effective(securable_type, full_name, principal=None):
        reads.append((securable_type, full_name, principal))
        if principal is None:
            return _privileges(*sorted((visible or {}).get((securable_type, full_name), set())))
        got = (held or {}).get((securable_type, full_name), set())
        if isinstance(got, Exception):
            raise got
        return _privileges(*sorted(got))

    rig.ws._grants_get_effective = get_effective
    sql_seen: list[str] = []

    def rows(settings, sql, params):
        sql_seen.append(sql)
        if isinstance(owners, Exception):
            raise owners
        return [{"ref": ref.lower(), "table_owner": o} for ref, o in (owners or {}).items()]

    rig.monkeypatch.setattr(scopes, "_system_rows", rows)
    rig.ws.calls.clear()
    rig.user.calls.clear()
    return reads, sql_seen


def _access(rig):  # noqa: F811
    response = rig.get(f"/scopes/{SCOPE}/access")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract(API), "ScopeAccess", body)
    return body, {a["ref"]: a for a in body["assets"]}


def test_wi_ux2_11_access_reads_each_securable_once_for_the_asking_group(rig):  # noqa: F811
    held = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
            ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): set()}
    reads, _ = _setup(rig, held=held, owners={MV: "finance-owners", ORDERS: OWNER})
    body, by_ref = _access(rig)
    assert (body["scope_id"], body["scope_version"], body["identity"]) == (SCOPE, 1, "observed")  #
    assert body["asking_group"] == {"name": GROUP, "group_id": EVAL_ID}
    assert by_ref[MV] == {"kind": "metric_view", "ref": MV, "owner": "finance-owners", "owner_kind": "group",
                          "status": "readable", "missing": [], "grant_sql": [], "app_read": None,
                         "recorded_at": None}
    assert by_ref[ORDERS]["status"] == "missing" and by_ref[ORDERS]["missing"] == ["SELECT"]
    assert by_ref[ORDERS]["grant_sql"] == [f"GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `{GROUP}`;"]
    assert (by_ref[ORDERS]["owner"], by_ref[ORDERS]["owner_kind"]) == (OWNER, "user")
    assert sorted(reads) == sorted({(t, n, GROUP) for t, n in held})  # the shared catalog and schema once, by name
    assert rig.user.calls == []  # never as the viewer


def test_wi_ux2_11_before_any_run_the_asking_group_is_read_by_its_name(rig):  # noqa: F811
    held = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
            ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): set()}
    reads, _ = _setup(rig, identity="not_yet_observed", held=held)
    body, by_ref = _access(rig)
    assert body["identity"] == "not_yet_observed"
    assert body["asking_group"] == {"name": GROUP, "group_id": EVAL_ID}
    assert sorted(reads) == sorted({(t, n, GROUP) for t, n in held})  # read as the group's name, no run needed
    assert by_ref[MV]["status"] == "readable"
    assert by_ref[ORDERS]["status"] == "missing" and by_ref[ORDERS]["missing"] == ["SELECT"]
    assert by_ref[ORDERS]["grant_sql"] == [f"GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `{GROUP}`;"]


def test_wi_ux2_11_a_genie_agent_is_not_confirmed_with_the_apps_own_definition_read(rig):  # noqa: F811
    _setup(rig)
    _, by_ref = _access(rig)
    assert by_ref[AGENT] == {"kind": "genie_agent", "ref": AGENT, "owner": None, "owner_kind": None,
                             "status": "not_confirmed", "missing": [], "grant_sql": [], "app_read": "ok",
                            "recorded_at": None}  # api 1.68: no snapshot yet


def test_wi_ux2_11_all_privileges_counts_and_a_partial_chain_names_what_it_lacks(rig):  # noqa: F811
    held = {("CATALOG", "main"): {"ALL_PRIVILEGES"}, ("SCHEMA", "main.demo"): set(),
            ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): {"ALL_PRIVILEGES"}}
    _setup(rig, held=held)
    _, by_ref = _access(rig)
    assert by_ref[MV]["status"] == by_ref[ORDERS]["status"] == "missing"
    assert by_ref[MV]["missing"] == by_ref[ORDERS]["missing"] == ["USE_SCHEMA"]
    assert by_ref[MV]["grant_sql"] == [f"GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `{GROUP}`;"]


def test_wi_ux2_11_a_failed_or_empty_read_is_cant_tell_with_every_grant(rig, caplog):  # noqa: F811
    held = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
            ("TABLE", MV): RuntimeError(SECRET)}  # ORDERS' own read shows nothing, but its chain does
    _setup(rig, held=held)
    with caplog.at_level(logging.DEBUG):
        response = rig.get(f"/scopes/{SCOPE}/access")
    by_ref = {a["ref"]: a for a in response.json()["assets"]}
    assert by_ref[MV]["status"] == "cant_tell" and set(by_ref[MV]["missing"]) == EVERY
    assert by_ref[MV]["grant_sql"] == [
        f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;",
        f"GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `{GROUP}`;",
        f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{GROUP}`;"]
    assert by_ref[ORDERS]["status"] == "missing"  # some privileges show, so the read can see
    assert SECRET not in response.text and SECRET not in caplog.text


def test_wi_ux2_11_reads_that_show_no_privilege_at_all_are_cant_tell(rig):  # noqa: F811
    """L2 Bug B, case 1: the group's reads are all empty and the app can't see the securables' grants (the unfiltered
    read lists nothing either), so an empty read can't be told from the app not seeing: cant_tell, never missing."""
    _setup(rig, held={}, visible={})
    _, by_ref = _access(rig)
    assert {by_ref[r]["status"] for r in (MV, ORDERS)} == {"cant_tell"}
    assert by_ref[MV]["grant_sql"] and set(by_ref[MV]["missing"]) == EVERY


def test_wi_ux2_11_empty_reads_the_app_can_see_are_missing_with_the_whole_chain(rig):  # noqa: F811
    """L2 Bug B, case 2: the group's reads are all empty, but the unfiltered read lists other principals' grants on the
    chain (the app can see the grants), so the group is confirmed missing every privilege, with the full chain's GRANTs."""
    visible = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
               ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): {"SELECT"}}
    reads, _ = _setup(rig, held={}, visible=visible)
    _, by_ref = _access(rig)
    assert by_ref[MV]["status"] == by_ref[ORDERS]["status"] == "missing"
    assert set(by_ref[MV]["missing"]) == set(by_ref[ORDERS]["missing"]) == EVERY
    assert by_ref[MV]["grant_sql"] == [
        f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;",
        f"GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `{GROUP}`;",
        f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{GROUP}`;"]
    assert (("TABLE", MV, None) in reads) and (("CATALOG", "main", None) in reads)  # the visibility read ran


def test_wi_ux2_11_with_no_asking_group_yet_nothing_is_read_and_data_is_not_confirmed(rig):  # noqa: F811
    rig.monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP")  # With a default set, Access checks the default by name
    reads, _ = _setup(rig, identity="unknown", owners={MV: "finance-owners"})
    body, by_ref = _access(rig)
    assert body["identity"] == "unknown" and "asking_group" not in body and reads == []
    assert by_ref[MV]["status"] == "not_confirmed" and set(by_ref[MV]["missing"]) == EVERY
    assert by_ref[MV]["grant_sql"] == [
        f"GRANT USE CATALOG ON CATALOG `main` TO {scopes.ASKING_GROUP_PLACEHOLDER};",
        f"GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO {scopes.ASKING_GROUP_PLACEHOLDER};",
        f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO {scopes.ASKING_GROUP_PLACEHOLDER};"]
    assert by_ref[MV]["owner"] == "finance-owners"


def test_wi_ux2_11_the_snapshot_is_read_as_the_app_principal_whether_or_not_a_group_run_was_observed(rig):  # noqa: F811
    # uc 1.79: the listing is keyed by the app service principal, the job's identity; the group's observation
    # no longer selects the snapshot, so the agent's status reads the same listing before and after a group run.
    rig.warehouse.create_contract_tables("eval_identity_snapshots", "eval_identity_assets")
    rig.warehouse.insert("eval_identity_snapshots", snapshot_id="s-1", principal=APP_ID, recorded_by="prepare",
                         run_ref="run-1", recorded_at=OLD, complete=1, error_class=None)
    rig.warehouse.insert("eval_identity_assets", snapshot_id="s-1", kind="genie_agent", ref=AGENT,
                         title="Finance agent")
    _setup(rig, identity="not_yet_observed")
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "readable" and by_ref[AGENT]["recorded_at"] is not None
    read_cache.clear_all()  # the answer above is kept per caller and version; this one is a new observation
    observe_group(rig, "observed")
    _, by_ref = _access(rig)
    assert by_ref[AGENT]["status"] == "readable" and by_ref[AGENT]["recorded_at"] is not None


def test_wi_ux2_11_owner_kinds_and_an_unread_owner(rig):  # noqa: F811
    sp_owner = APP_ID.upper()  # the app service principal, an application ID (service_principal kind)
    _setup(rig, owners={MV: sp_owner})
    _, by_ref = _access(rig)
    assert (by_ref[MV]["owner"], by_ref[MV]["owner_kind"]) == (sp_owner, "service_principal")
    assert (by_ref[ORDERS]["owner"], by_ref[ORDERS]["owner_kind"]) == (None, None)


def test_wi_ux2_11_a_failed_owners_read_leaves_owners_null_and_still_answers(rig, caplog):  # noqa: F811
    _setup(rig, owners=RuntimeError(SECRET))
    with caplog.at_level(logging.DEBUG):
        body, _ = _access(rig)
    assert {(a["owner"], a["owner_kind"]) for a in body["assets"]} == {(None, None)}
    assert SECRET not in caplog.text


def test_wi_ux2_11_grant_sql_quotes_every_identifier():
    assert scopes._grant_sql(["ma`in", "de mo", "t"], ["USE_CATALOG", "SELECT"], None) == [
        f"GRANT USE CATALOG ON CATALOG `ma``in` TO {scopes.ASKING_GROUP_PLACEHOLDER};",
        f"GRANT SELECT ON TABLE `ma``in`.`de mo`.`t` TO {scopes.ASKING_GROUP_PLACEHOLDER};"]
    assert scopes._data_access("not.three", GROUP, {}) == ("cant_tell", [])
    assert scopes._data_access(MV, None, {}) == ("not_confirmed", ["USE_CATALOG", "USE_SCHEMA", "SELECT"])


def test_wi_ux2_11_grant_sql_is_granted_to_the_group_name_quoted():
    assert scopes._grant_sql(["main", "demo", "t"], ["SELECT"], "ask`ing group") == [
        "GRANT SELECT ON TABLE `main`.`demo`.`t` TO `ask``ing group`;"]


def test_wi_ux2_11_the_identity_is_the_newest_group_run_that_asked_as_the_last_used_group(rig):  # noqa: F811
    rig.monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP")  # With a default set, a scope with no runs checks the default
    settings = scopes.EvalSettings(enabled=True, group="", catalog="main", schema="g1e", job_id=None,
                                   warehouse_id="w")
    ref = AskingGroupRef(name=GROUP, group_id=EVAL_ID)
    other = ("run-3", "2026-12-02T10:00:00+00:00", _config(name="someone-else"))
    unrecorded = ("run-2", STARTED, _config(None))
    older = ("run-1", "2026-11-30T10:00:00+00:00", _config())

    def identity(recent, finished):
        rig.monkeypatch.setattr(store, "recent_run_starts", lambda *a, **k: [(None, c) for c in recent])
        rig.monkeypatch.setattr(store, "group_run_configs", lambda *a, **k: list(finished))
        return scopes._asking_identity(settings, SCOPE)

    assert identity([], []) == ("unknown", None, None)  # no asking group yet
    assert identity([_config()], []) == ("not_yet_observed", ref, None)
    assert identity([_config()], [other, older]) == ("observed", ref, EVAL_ID)  # another group's newer run never counts
    assert identity([_config()], [other, unrecorded, older]) == ("unknown", ref, None)  # the newest that asked recorded none

    def unreadable(*args, **kwargs):
        raise RuntimeError(SECRET)

    rig.monkeypatch.setattr(store, "recent_run_starts", lambda *a, **k: [(None, _config())])
    rig.monkeypatch.setattr(store, "group_run_configs", unreadable)
    assert scopes._asking_identity(settings, SCOPE) == ("unknown", ref, None)  # an unread record is unknown, never not yet observed


def test_wi_ux2_11_an_unresolved_scope_is_409_and_reads_nothing(rig):  # noqa: F811
    assert rig.create().status_code == 201
    rig.ws.calls.clear()
    response = rig.get(f"/scopes/{SCOPE}/access")
    assert response.status_code == 409
    assert response.json() == {"detail": scopes.ACCESS_NOT_RESOLVED_DETAIL, "code": "scope_not_resolved"}
    assert not any(c.startswith("grants.") for c in rig.ws.calls)
    assert rig.get("/scopes/no-such-scope/access").status_code == 404
