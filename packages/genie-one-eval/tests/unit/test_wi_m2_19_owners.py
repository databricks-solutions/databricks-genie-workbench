"""Each recommendation's owner, or the platform admin with the reason.

Synthetic principals, assets and audit rows only. The SDK's own classes and exceptions stand in
for its answers (databricks-python-sdk-notes).
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.iam import AccessControlResponse, ObjectPermissions, Permission, PermissionLevel

import genie_one_eval.pipeline as pipeline
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.recommend import NO_OWNER, recommend
from genie_one_eval.recommend import owners as owners_mod
from genie_one_eval.recommend.owners import (
    FALLBACK_REASONS,
    Owners,
    SdkAgentManagers,
    SdkTableOwners,
    direct_managers,
)
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.store.sql import SqlResult
from genie_one_eval.tracing.gateway_join import FakeSystemTables, SqlSystemTables

from .test_s004_wiring import RUN_1, _obs, _prepared
from .test_s005_wiring import _recommendations, _result
from .test_wi_m1_08_job_phases import _config, _workspace
from .test_wi_m2_01_gateway_join import RecordingExecutor, _sdk_executor
from .test_wi_m2_10_recommend import d, obs, q

CONTRACT = Path(__file__).resolve().parents[4] / "contracts/package/recommendation.yaml"
MV = "main.finance.mv_revenue"
TBL = "main.finance.orders"
PAGE = "00000000-0000-4000-8000-000000000101"
AGENT = "0123456789abcdef0123456789abcdef"
AUDIT = "system.access.audit"


class Tables:
    def __init__(self, owners=None, raises=None):
        self.owners, self.raises, self.calls = dict(owners or {}), raises, []

    def owner(self, full_name):
        self.calls.append(full_name)
        if self.raises is not None:
            raise self.raises
        return self.owners.get(full_name)


class Agents:
    def __init__(self, managers=None, raises=None):
        self.m, self.raises, self.calls = dict(managers or {}), raises, []

    def managers(self, space_id):
        self.calls.append(space_id)
        if self.raises is not None:
            raise self.raises
        return self.m.get(space_id, [])


class Curators:
    def __init__(self, curators=None, raises=None):
        self.c, self.raises = dict(curators or {}), raises

    def curators(self, domain):
        if self.raises is not None:
            raise self.raises
        return self.c.get(domain, [])


def owner_of(target, lookup, owner="source_owner"):
    """The lookup's owner_ref; an exception out of it is a failed check, never an error of the test."""
    try:
        return lookup.owner_ref(d(asset=target, owner=owner), target)
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"the owner lookup raised {type(exc).__name__}: a lookup error must never fail the run") from None


# --- AC-WI-M2-19.1: tables and metric views -----------------------------------------------


@pytest.mark.parametrize("target, name", [(f"table:{TBL}", TBL), (f"metric_view:{MV}", MV),
                                          (f"column:{TBL}.region", TBL)], ids=["table", "metric_view", "column"])
def test_wi_m2_19_a_table_or_metric_view_is_owned_by_its_unity_catalog_owner(target, name):
    tables = Tables({name: "data-owners"})
    assert owner_of(target, Owners(tables=tables)) == "data-owners"
    assert tables.calls == [name]  # a column's owner is its table's


@pytest.mark.parametrize("value", [None, "", "   ", 7, ["data-owners"]], ids=["none", "empty", "blank", "int", "list"])
def test_wi_m2_19_a_table_with_no_owner_shown_falls_back(value):
    assert owner_of(f"table:{TBL}", Owners(tables=Tables({TBL: value}))) == "platform_admin:no_owner_visible"


def test_wi_m2_19_a_column_ref_without_its_table_falls_back():
    tables = Tables({"main.finance": "x"})
    assert owner_of("column:main.finance.orders", Owners(tables=tables)) == "platform_admin:no_owner_visible"
    assert tables.calls == []


def test_wi_m2_19_the_sdk_reads_the_owner_and_not_found_is_none():
    info = SimpleNamespace(owner="data-owners")
    seen = []

    def get(full_name, include_browse):
        seen.append((full_name, include_browse))
        if full_name == "main.gone.t":
            raise NotFound("Table 'main.gone.t' does not exist.")
        return info

    reader = SdkTableOwners(SimpleNamespace(tables=SimpleNamespace(get=get)))
    assert reader.owner(TBL) == "data-owners" and reader.owner("main.gone.t") is None
    assert seen == [(TBL, True), ("main.gone.t", True)]
    assert owner_of("table:main.gone.t", Owners(tables=reader)) == "platform_admin:no_owner_visible"


# --- AC-WI-M2-19.2: Pages -------------------------------------------------------------------


def test_wi_m2_19_a_page_is_owned_by_the_user_on_its_latest_create_or_update():
    pages = FakeSystemTables(authors={PAGE: "author@example.com"})
    assert owner_of(f"page:{PAGE}", Owners(pages=pages)) == "author@example.com"
    assert pages.calls == [("page_author", PAGE)]


def test_wi_m2_19_a_page_with_no_event_is_owned_by_its_domains_curators():
    lookup = Owners(pages=FakeSystemTables(), domain_of={f"page:{PAGE}": "domain:Finance"}.get,
                    curators=Curators({"Finance": ["finance-curators", "ana@example.com", "finance-curators"]}))
    assert owner_of(f"page:{PAGE}", lookup) == "ana@example.com, finance-curators"


@pytest.mark.parametrize("pages, reason", [
    (FakeSystemTables(), "no_domain"),
    (FakeSystemTables(denied={AUDIT}), "no_audit_access"),
    (FakeSystemTables(failing={AUDIT}), "lookup_error"),
    (None, "no_audit_access"),
], ids=["no_event", "audit_denied", "audit_failed", "no_reader"])
def test_wi_m2_19_a_page_with_no_author_and_no_domain_records_why(pages, reason):
    assert owner_of(f"page:{PAGE}", Owners(pages=pages)) == f"platform_admin:{reason}"


@pytest.mark.parametrize("pages", [FakeSystemTables(denied={AUDIT}), FakeSystemTables(failing={AUDIT}), None],
                         ids=["audit_denied", "audit_failed", "no_reader"])
def test_wi_m2_19_a_page_whose_audit_cant_be_read_falls_to_its_domains_curators(pages):
    lookup = Owners(pages=pages, domain_of=lambda ref: "domain:Finance", curators=Curators({"Finance": ["fc"]}))
    assert owner_of(f"page:{PAGE}", lookup) == "fc"


@pytest.mark.parametrize("pages, reason", [(FakeSystemTables(), "no_manage_discover_holder"),
                                           (FakeSystemTables(denied={AUDIT}), "no_audit_access")],
                         ids=["no_event", "audit_denied"])
@pytest.mark.parametrize("domain", ["domain:Finance", "domain:", "Finance", None, 3], ids=str)
def test_wi_m2_19_a_page_whose_domain_shows_no_curator_records_why(pages, reason, domain):
    lookup = Owners(pages=pages, domain_of=lambda ref: domain, curators=Curators({"Finance": []}))
    want = reason if domain == "domain:Finance" else (reason if reason != "no_manage_discover_holder" else "no_domain")
    assert owner_of(f"page:{PAGE}", lookup) == f"platform_admin:{want}"


def test_wi_m2_19_page_author_reads_the_latest_create_or_update_with_the_response_page_id():
    ex = RecordingExecutor({AUDIT: SqlResult([{"name": "author"}], [["author@example.com"]])})
    assert SqlSystemTables(ex).page_author(PAGE) == "author@example.com"
    sql, params = ex.statements[0]
    values = {p.value for p in params}
    assert {"createPage", "updatePage", PAGE} <= values and not values & {"deletePage", "createPageAssetLink"}
    assert "service_name = 'pages'" in sql and "user_identity.email" in sql
    assert "get_json_object(response.result, '$.page_id')" in sql  # createPage names the Page only there
    assert "request_params['page_id']" in sql and "get_json_object(request_params['page'], '$.page_id')" in sql
    assert "max(event_time)" in sql and "status_code = 200" in sql


@pytest.mark.parametrize("rows", [[], [[None]], [["  "]], [["a@example.com"], ["b@example.com"]], [[5]]],
                         ids=["no_event", "null", "blank", "tie", "not_text"])
def test_wi_m2_19_page_author_is_none_unless_one_user_is_on_the_latest_event(rows):
    ex = RecordingExecutor({AUDIT: SqlResult([{"name": "author"}], rows)})
    assert SqlSystemTables(ex).page_author(PAGE) is None


@pytest.mark.parametrize("why", ["truncated", "short of its declared count"])
def test_wi_m2_19_a_page_author_read_not_shown_complete_is_a_lookup_error(why):
    """A partial read is never the latest event: even a row naming a user is refused."""
    ex = RecordingExecutor({AUDIT: SqlResult([{"name": "author"}], [["author@example.com"]], incomplete=why)})
    with pytest.raises(OSError):
        SqlSystemTables(ex).page_author(PAGE)
    assert owner_of(f"page:{PAGE}", Owners(pages=SqlSystemTables(ex))) == "platform_admin:lookup_error"


def test_wi_m2_19_page_author_unreadable_audit_is_permission_error():
    with pytest.raises(PermissionError):
        SqlSystemTables(_sdk_executor(PermissionDenied("no"))).page_author(PAGE)


# --- AC-WI-M2-19.3: Genie Agents and domains ---------------------------------------------------


def _acl(*entries):
    return ObjectPermissions(object_id=f"/genie/{AGENT}", object_type="genie", access_control_list=list(entries))


def _entry(level="CAN_MANAGE", inherited=False, **who):
    return AccessControlResponse(all_permissions=[Permission(permission_level=PermissionLevel(level), inherited=inherited)],
                                 **who)


def test_wi_m2_19_an_agent_is_owned_by_its_direct_manage_holders():
    acl = _acl(_entry(user_name="ana@example.com"), _entry(group_name="agent-authors"),
               _entry(service_principal_name="11111111-2222-3333-4444-555555555555"),
               _entry(group_name="admins", inherited=True), _entry("CAN_RUN", user_name="viewer@example.com"))
    seen = []

    def get(object_type, object_id):
        seen.append((object_type, object_id))
        return acl

    reader = SdkAgentManagers(SimpleNamespace(permissions=SimpleNamespace(get=get)))
    assert owner_of(f"agent:{AGENT}", Owners(agents=reader), owner="agent_author") == (
        "11111111-2222-3333-4444-555555555555, agent-authors, ana@example.com")
    assert seen == [("genie", AGENT)]


@pytest.mark.parametrize("entry", [_entry(inherited=None, user_name="ana@example.com"), _entry(), _entry(user_name="  ")],
                         ids=["inheritance_unstated", "no_principal", "blank_principal"])
def test_wi_m2_19_an_acl_entry_not_in_the_listed_shape_makes_the_permissions_unreadable(entry):
    with pytest.raises(PermissionError):
        direct_managers([_entry(user_name="ok@example.com"), entry])


def test_wi_m2_19_only_the_sdks_can_manage_level_is_a_manage_grant():
    raw = AccessControlResponse(user_name="raw@example.com",
                                all_permissions=[Permission(permission_level="CAN_MANAGE", inherited=False)])
    assert direct_managers([raw, _entry(user_name="ok@example.com")]) == ["ok@example.com"]


@pytest.mark.parametrize("exc", [PermissionDenied("no CAN_MANAGE"), NotFound("no such space")], ids=["denied", "not_found"])
def test_wi_m2_19_an_agent_whose_permissions_cant_be_read_falls_back(exc):
    def get(object_type, object_id):
        raise exc

    reader = SdkAgentManagers(SimpleNamespace(permissions=SimpleNamespace(get=get)))
    assert owner_of(f"agent:{AGENT}", Owners(agents=reader), "agent_author") == "platform_admin:agent_permissions_unreadable"


@pytest.mark.parametrize("agents, reason", [
    (None, "agent_permissions_unreadable"),
    (Agents(raises=PermissionError("genie")), "agent_permissions_unreadable"),
    (Agents({AGENT: []}), "no_owner_visible"),
    (Agents({AGENT: ["ok", ""]}), "no_owner_visible"),
    (Agents({AGENT: "ana@example.com"}), "no_owner_visible"),
    (Agents(raises=OSError("timeout")), "lookup_error"),
], ids=["no_reader", "unreadable", "none", "a_blank", "not_a_list", "failed"])
def test_wi_m2_19_an_agent_with_no_manage_holder_shown_records_why(agents, reason):
    assert owner_of(f"agent:{AGENT}", Owners(agents=agents), "agent_author") == f"platform_admin:{reason}"


class DomainOwners:
    def __init__(self, owners: dict | None = None, raises: Exception | None = None):
        self.by_key, self.raises = owners or {}, raises

    def owners(self, tag_key):
        if self.raises is not None:
            raise self.raises
        return self.by_key[tag_key]


def test_wi_m2_19_a_domain_is_owned_by_its_business_owner_then_its_technical_owner():
    # Lane Q26j (recommendation 1.10): the domain's own owner fields, never its curators' list.
    both = Owners(curators=Curators({"Finance": ["fc"]}), domain_owners=DomainOwners({"Finance": (["b2", "b1"], ["t1"])}))
    assert owner_of("domain:Finance", both, "domain_curator") == "b1, b2"
    technical = Owners(domain_owners=DomainOwners({"Finance": ([], ["t1"])}))
    assert owner_of("domain:Finance", technical, "domain_curator") == "t1"


@pytest.mark.parametrize("domain_owners, reason", [
    (None, "domain_owners_unreadable"),
    (DomainOwners({"Finance": ([], [])}), "no_domain_owner"),
    (DomainOwners({"Finance": ([None], [])}), "domain_owners_unreadable"),
], ids=["no_reader", "none", "a_null"])
def test_wi_m2_19_a_domain_with_no_owner_set_says_so_never_a_curator(domain_owners, reason):
    lookup = Owners(curators=Curators({"Finance": ["fc"]}), domain_owners=domain_owners)
    assert owner_of("domain:Finance", lookup, "domain_curator") == f"platform_admin:{reason}"


# --- AC-WI-M2-19.4: the platform admin, the reason, and no lookup fails the run ------------


def test_wi_m2_19_the_fallback_reasons_are_the_contracts():
    contract = load_yaml(CONTRACT)
    assert tuple(contract["owner_fallback_reasons"]) == FALLBACK_REASONS
    assert NO_OWNER == owners_mod.fallback("no_owner_visible") and owners_mod.fallback("other") == "platform_admin:lookup_error"


ERRORS = [RuntimeError("boom"), ValueError("bad"), KeyError("k"), TypeError("t"), AttributeError("a"),
          NotFound("gone"), PermissionDenied("denied at https://dbc-1.cloud.databricks.com")]


@pytest.mark.parametrize("exc", ERRORS, ids=lambda e: type(e).__name__)
@pytest.mark.parametrize("target, role, reason", [
    (f"table:{TBL}", "source_owner", "lookup_error"), (f"column:{TBL}.c", "source_owner", "lookup_error"),
    ("domain:Finance", "domain_curator", "domain_owners_unreadable"),  # Unreadable, said so
], ids=["table", "column", "domain"])
def test_wi_m2_19_any_lookup_error_is_the_platform_admin_and_never_raises(exc, target, role, reason):
    lookup = Owners(tables=Tables(raises=exc), curators=Curators(raises=exc), domain_owners=DomainOwners(raises=exc))
    assert owner_of(target, lookup, role) == f"platform_admin:{reason}"


@pytest.mark.parametrize("exc", ERRORS[:5], ids=lambda e: type(e).__name__)
def test_wi_m2_19_any_page_or_agent_lookup_error_never_raises(exc):
    class Pages:
        def page_author(self, page_id):
            raise exc

    assert owner_of(f"page:{PAGE}", Owners(pages=Pages(), domain_of=lambda r: (_ for _ in ()).throw(exc))) == (
        "platform_admin:lookup_error")
    assert owner_of(f"agent:{AGENT}", Owners(agents=Agents(raises=exc)), "agent_author") == "platform_admin:lookup_error"


@pytest.mark.parametrize("role", ["platform_admin", "question_set_author"])
def test_wi_m2_19_the_admins_and_the_question_set_authors_recommendations_are_not_looked_up(role):
    tables = Tables({TBL: "data-owners"})
    assert owner_of(f"table:{TBL}", Owners(tables=tables), role) == "platform_admin:no_owner_visible"
    assert tables.calls == []


@pytest.mark.parametrize("target", ["question:q-1", "connector:x", "nokind"])
def test_wi_m2_19_a_target_of_no_known_kind_falls_back(target):
    assert Owners(tables=Tables({TBL: "x"})).owner_ref(d(asset=None), target) == "platform_admin:no_owner_visible"


def test_wi_m2_19_the_log_names_no_principal_asset_or_error_text(caplog):
    caplog.set_level(logging.DEBUG, logger="genie_one_eval")
    lookup = Owners(tables=Tables(raises=PermissionDenied("secret-token at https://dbc-1.cloud.databricks.com")),
                    agents=Agents({AGENT: ["ana@example.com"]}))
    owner_of(f"table:{TBL}", lookup)
    owner_of(f"agent:{AGENT}", lookup, "agent_author")
    owner_of("domain:Finance", lookup, "domain_curator")
    text = caplog.text
    for leaked in (TBL, AGENT, "ana@example.com", "Finance", "secret-token", "dbc-1"):
        assert leaked not in text


def test_wi_m2_19_every_owner_ref_is_a_valid_recommendation():
    lookup = Owners(tables=Tables({TBL: "data-owners"}))
    recs, _ = recommend([d(), d("q-2", asset=f"metric_view:{MV}")], [q(), q("q-2", "Which region sold most in Q3?")],
                        [obs(), obs("q-2")], owner=lookup.owner_ref)
    assert sorted(r.owner_ref for r in recs) == ["data-owners", "platform_admin:no_owner_visible"]
    for r in recs:
        Recommendation.model_validate(r.model_dump())
        assert r.owner_ref == "data-owners" or re.fullmatch(r"platform_admin:[a-z_]+", r.owner_ref)


# --- the wiring: grade reads owners as the app service principal ----------------------------


def test_wi_m2_19_services_read_owners_as_the_app_service_principal():
    s = pipeline.services_from_workspace(_workspace(), _config())
    assert isinstance(s.owners, Owners)
    assert isinstance(s.owners.tables, SdkTableOwners) and isinstance(s.owners.agents, SdkAgentManagers)
    assert s.owners.pages is s.system_tables


def _stale_on(asset):
    return Diagnosis(run_id=RUN_1, question_id="q13", step=2, category="stale_context", owner_role="source_owner",
                     asset_ref=asset, reason="A synthetic reason.", confidence="exact", provisional=True,
                     inconsistent=False, secondary=[])


@pytest.mark.parametrize("owners, want", [
    (Owners(tables=Tables({TBL: "data-owners"})), "data-owners"),
    (Owners(tables=Tables(raises=RuntimeError("boom"))), "platform_admin:lookup_error"),
], ids=["owner", "lookup_error"])
def test_wi_m2_19_grade_stores_each_recommendations_owner(owners, want, monkeypatch):
    import genie_one_eval.attribution.rules as rules

    w = _workspace()
    config, s = _prepared(w)
    s.owners = owners
    question = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    stored = _obs(agent=False, result=[_result("i1", "north")])
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([_stale_on(f"table:{TBL}")], {}))
    pipeline._read_the_run([question], [question], [stored], [stored], [], SlotContext(run_id=RUN_1), s)
    assert not _recommendations(w)  # only one of the two planned attempts
    complete = [stored, stored.model_copy(update={"repeat": 2})]
    pipeline._read_the_run([question], [question], complete, complete, [], SlotContext(run_id=RUN_1), s)
    assert [r.owner_ref for r in _recommendations(w)] == [want]
