"""L2 step 3 (backend half): a question is access_blocked when every evaluable repeat is a denial the engine graded
(rows_match not_evaluable, reason access_blocked, evidence denied_assets), and the scope's Access result reads a denied
asset as missing for the run's asking group. The AccessBlock is built from that evidence and the Access result's own
GRANT (one source: scopes._grant_sql). A row without the evidence, or any other evaluable repeat, reads as before."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from backend.models import AskingGroupRef, AssetAccess, ScopeAccess
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_scopes as scopes

GROUP = "finance-askers"  # synthetic
MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
NOW = datetime(2026, 12, 10, tzinfo=UTC)


def _repeat(repeat, outcome, reason=None, denied=None):
    evidence = {"denied_assets": denied} if denied is not None else {}
    return {"check_id": "rows_match", "repeat": repeat, "outcome": outcome, "reason": reason,
            "evidence_json": json.dumps(evidence)}


def _access(*assets, group=GROUP):
    extra = {"asking_group": AskingGroupRef(name=group)} if group else {}  # absent when the scope has no group
    return ScopeAccess(scope_id="finance", scope_version=1, identity="observed", checked_at=NOW,
                       assets=list(assets), **extra)


def _mv(status="missing", missing=("SELECT",)):
    parts = scopes._parts(MV)
    grant_sql = scopes._grant_sql(parts, list(missing), GROUP) if status == "missing" else []
    return AssetAccess(kind="metric_view", ref=MV, owner=None, owner_kind=None, status=status,
                       missing=list(missing) if status == "missing" else [], grant_sql=grant_sql, app_read=None)


def test_l2_3_a_denied_question_whose_asset_is_missing_for_the_group_is_blocked_with_its_grant():
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV]), _repeat(2, "not_evaluable", "access_blocked", [MV])]
    block = results.access_block_of(rows, _access(_mv()), GROUP)
    assert block is not None and block.kind == "sql" and block.asset == MV
    assert block.missing == ["SELECT"]
    assert block.grant_sql == [f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{GROUP}`;"]


def test_l2_3_one_evaluable_repeat_that_is_not_a_denial_means_not_blocked():
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV]), _repeat(2, "fail", "rows_differ")]
    assert results.access_block_of(rows, _access(_mv()), GROUP) is None


def test_l2_3_a_row_without_evidence_or_an_asset_the_access_read_does_not_show_missing_is_not_blocked():
    assert results.access_block_of([_repeat(1, "not_evaluable", "access_blocked")], _access(_mv()), GROUP) is None
    readable = _access(_mv(status="readable", missing=()))
    assert results.access_block_of([_repeat(1, "not_evaluable", "access_blocked", [MV])], readable, GROUP) is None


def test_l2_3_the_access_read_must_be_for_the_runs_asking_group():
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV])]
    assert results.access_block_of(rows, _access(_mv(), group="someone-else"), GROUP) is None
    assert results.access_block_of(rows, _access(_mv(), group=None), GROUP) is None


def test_l2_3_an_errored_repeat_is_not_evaluable_and_does_not_count_against_the_block():
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV]), _repeat(2, "not_evaluable", "repeat_error")]
    assert results.access_block_of(rows, _access(_mv()), GROUP) is not None
