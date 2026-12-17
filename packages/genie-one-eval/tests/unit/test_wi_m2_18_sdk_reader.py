"""The real metadata reader, SdkMetadataReader, at the SDK boundary.

A recording stand-in for the WorkspaceClient answers with the SDK's own response types and raises
its own error classes, so the adapter's reads, its visibility classification and its sanitized
failures are what's tested, not the protocol fake. No network.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.catalog import (
    EffectivePermissionsList,
    EffectivePrivilege,
    EffectivePrivilegeAssignment,
    Privilege,
    TableInfo,
    TableType,
)

from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.pipeline import _app_principal
from genie_one_eval.scorers.context import (
    MetadataAccessError,
    SdkMetadataReader,
    SlotContext,
    SourceUnreadable,
    missing_privilege,
)
from genie_one_eval.scorers.exists import source_exists

EVAL = "6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b"
REVENUE = "main.finance.revenue"
MV = "main.finance.mv_churn"
PAGE = "00000000-0000-4000-8000-000000000101"
RAW = "PERMISSION_DENIED: User sp-xyz@host.example lacks BROWSE on main"  # what the SDK says; never kept


def _perms(*names):
    return EffectivePermissionsList(privilege_assignments=[
        EffectivePrivilegeAssignment(principal=EVAL, privileges=[EffectivePrivilege(privilege=Privilege[n]) for n in names])
    ])


class RecordingSdk:
    """``tables.get`` and ``grants.get_effective`` answer from dicts; an Exception value is raised."""

    def __init__(self, tables=None, grants=None):
        self.table_answers, self.grant_answers, self.calls = tables or {}, grants or {}, []
        self.tables = SimpleNamespace(get=self._get)
        self.grants = SimpleNamespace(get_effective=self._effective)

    def _get(self, full_name, *, include_browse=None, **kw):
        self.calls.append(("tables.get", full_name, {"include_browse": include_browse, **kw}))
        answer = self.table_answers.get(full_name, NotFound(f"Table '{full_name}' does not exist."))
        if isinstance(answer, Exception):
            raise answer
        return answer

    def _effective(self, securable_type, full_name, *, principal=None, **kw):
        self.calls.append(("grants.get_effective", f"{securable_type}:{full_name}", {"principal": principal, **kw}))
        answer = self.grant_answers.get((securable_type, full_name), _perms())
        if isinstance(answer, Exception):
            raise answer
        return answer


def _readable(*levels_missing):
    held = {("catalog", "main"): ("USE_CATALOG",), ("schema", "main.finance"): ("USE_SCHEMA",),
            ("table", REVENUE): ("SELECT",), ("table", MV): ("SELECT",)}
    return {k: _perms(*v) for k, v in held.items() if k[0] not in levels_missing}


# --- reads -------------------------------------------------------------------------------


def test_wi_m2_18_sdk_reader_reads_tables_with_browse_and_classifies_metric_views():
    sdk = RecordingSdk(tables={
        REVENUE: TableInfo(full_name=REVENUE, table_type=TableType.MANAGED, comment="Orders net of refunds"),
        MV: TableInfo(full_name=MV, table_type=TableType.METRIC_VIEW, comment=None),
    })
    reader = SdkMetadataReader(sdk)
    t, mv = reader.table(REVENUE), reader.table(MV)
    assert (t.kind, t.comment, mv.kind, mv.comment) == ("table", "Orders net of refunds", "metric_view", None)
    assert reader.table("main.finance.nope") is None  # NotFound means it doesn't exist
    assert [(c[0], c[1], c[2]["include_browse"]) for c in sdk.calls] == [
        ("tables.get", REVENUE, True), ("tables.get", MV, True), ("tables.get", "main.finance.nope", True)]


def test_wi_m2_18_sdk_reader_reads_effective_privileges_for_the_principal():
    sdk = RecordingSdk(grants={("table", REVENUE): _perms("SELECT", "MODIFY")})
    assert SdkMetadataReader(sdk).privileges("table", REVENUE, EVAL) == frozenset({"SELECT", "MODIFY"})
    assert sdk.calls == [("grants.get_effective", f"table:{REVENUE}", {"principal": EVAL})]


# --- visibility --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "missing_level, privilege",
    [(None, None), ("catalog", "USE CATALOG"), ("schema", "USE SCHEMA"), ("table", "SELECT")],
)
def test_wi_m2_18_sdk_reader_reports_the_first_missing_privilege(missing_level, privilege):
    sdk = RecordingSdk(grants=_readable(missing_level) if missing_level else _readable())
    assert missing_privilege(SdkMetadataReader(sdk), REVENUE, EVAL) == privilege


def test_wi_m2_18_all_privileges_counts_as_every_privilege():
    sdk = RecordingSdk(grants={("catalog", "main"): _perms("ALL_PRIVILEGES"), ("schema", "main.finance"): _perms("ALL_PRIVILEGES"),
                               ("table", REVENUE): _perms("ALL_PRIVILEGES")})
    assert missing_privilege(SdkMetadataReader(sdk), REVENUE, EVAL) is None


# --- sanitized failures ---------------------------------------------------------------------


@pytest.mark.parametrize("error", [PermissionDenied(RAW), TimeoutError(RAW), ConnectionError(RAW)])
def test_wi_m2_18_a_table_lookup_that_cant_look_is_a_browse_request_without_raw_text(error):
    with pytest.raises(MetadataAccessError) as e:
        SdkMetadataReader(RecordingSdk(tables={REVENUE: error})).table(REVENUE)
    assert (e.value.grant_id, e.value.object) == ("app_sp.scope_catalog.browse", REVENUE)
    assert "host.example" not in str(e.value) and "sp-xyz" not in str(e.value)


@pytest.mark.parametrize("error", [PermissionDenied(RAW), TimeoutError(RAW)])
def test_wi_m2_18_a_refused_privileges_call_is_a_read_metadata_request_without_raw_text(error):
    with pytest.raises(MetadataAccessError) as e:
        SdkMetadataReader(RecordingSdk(grants={("table", REVENUE): error})).privileges("table", REVENUE, EVAL)
    assert (e.value.grant_id, e.value.object) == ("app_sp.effective_permissions.read_metadata", REVENUE)
    assert "host.example" not in str(e.value)


def test_wi_m2_18_the_sdk_reader_cant_read_pages_and_asks_for_no_grant():
    sdk = RecordingSdk()
    with pytest.raises(SourceUnreadable) as e:
        SdkMetadataReader(sdk).page(PAGE)
    assert not isinstance(e.value, MetadataAccessError)
    assert e.value.object == f"page:{PAGE}"
    assert sdk.calls == []


# --- source_exists through the real adapter ------------------------------------------------------


def _obs(repeat=1):
    return Observation(run_id="r", question_id="q1", repeat=repeat, identity="app", status="completed",
                       asked_at=datetime(2026, 11, 5, tzinfo=timezone.utc), polls=1,
                       citations=[Citation(kind="table_or_metric_view", ref=REVENUE, label="r", url="https://x/y")])


def _run(sdk):
    q = Question(id="q1", question="?", expected_sources=[{"kind": "table_or_metric_view", "ref": REVENUE}])
    ctx = SlotContext(run_id="r", metadata=SdkMetadataReader(sdk), eval_principal=EVAL, run_observations=(_obs(),))
    (s,) = source_exists(q, [_obs()], ctx)
    return s


def test_wi_m2_18_source_exists_through_the_sdk_reader_classifies_found_hidden_and_missing():
    found = {REVENUE: TableInfo(full_name=REVENUE, table_type=TableType.MANAGED, comment="Orders")}
    assert _run(RecordingSdk(tables=found, grants=_readable())).outcome == "pass"
    hidden = _run(RecordingSdk(tables=found, grants=_readable("schema")))
    assert (hidden.outcome, hidden.reason) == ("fail", "hidden_from_identity")
    assert hidden.evidence["findings"][0]["missing_privilege"] == "USE SCHEMA"
    missing = _run(RecordingSdk(tables={}, grants=_readable()))
    assert (missing.outcome, missing.reason) == ("fail", "missing_context")


def test_wi_m2_18_source_exists_through_the_sdk_reader_reports_no_access_and_only_reads():
    found = {REVENUE: TableInfo(full_name=REVENUE, table_type=TableType.MANAGED, comment="Orders")}
    sdk = RecordingSdk(tables=found, grants={**_readable(), ("schema", "main.finance"): PermissionDenied(RAW)})
    s = _run(sdk)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    assert s.evidence["access_request"] == {"grant_id": "app_sp.effective_permissions.read_metadata", "object": "main.finance"}
    assert "host.example" not in str(s.evidence)
    assert {c[0] for c in sdk.calls} <= {"tables.get", "grants.get_effective"}  # reads only
    assert all(c[2]["principal"] == EVAL for c in sdk.calls if c[0] == "grants.get_effective")


def test_wi_m2_18_source_exists_through_the_sdk_reader_decides_the_tables_beside_a_cited_page():
    # Every question cites a Page somewhere in the run; that must not void the check for every question.
    cited = Observation(run_id="r", question_id="q9", repeat=1, identity="app", status="completed",
                        asked_at=_obs().asked_at, polls=1,
                        citations=[Citation(kind="page", ref=PAGE, label="p", url="https://x/p")])
    sdk = RecordingSdk(tables={REVENUE: TableInfo(full_name=REVENUE, table_type=TableType.MANAGED, comment="Orders")},
                       grants=_readable())
    ctx = SlotContext(run_id="r", metadata=SdkMetadataReader(sdk), eval_principal=EVAL, run_observations=(cited, _obs()))
    q = Question(id="q1", question="?", key_terms=["orders"],
                 expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.gone"}])
    (s,) = source_exists(q, [_obs()], ctx)
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [
        {"ref": "main.finance.gone", "kind": "table_or_metric_view", "outcome": "missing_context"}]
    assert s.evidence["checked"][-1] == {"term": "orders", "mentioned_by": [REVENUE]}
    assert "access_request" not in s.evidence


def test_wi_m2_18_the_eval_principal_comes_from_the_job_identity_or_is_none():
    me = SimpleNamespace(me=lambda: SimpleNamespace(user_name=EVAL))
    assert _app_principal(SimpleNamespace(current_user=me)) == EVAL

    def refused():
        raise PermissionDenied(RAW)

    assert _app_principal(SimpleNamespace(current_user=SimpleNamespace(me=refused))) is None
    assert _app_principal(SimpleNamespace()) is None
