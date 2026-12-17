"""G13 (the lead's sandbox generate run; benchmark 1.57, scope 1.44): (a) a failed statement's closed detail (condition, SQLSTATE,
and for a permission error the privilege and securable it names) and a refused field, counted as excluded_detail beside the
class; never a message or a data value; (b) one identity decides unread: the route's own read as the app SP, beside the
metadata read, and an unread asset's grant is the route's. Synthetic names and values only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.generate import route as R
from genie_one_eval.generate import scope_check as SC
from genie_one_eval.generate.plan import without_unread
from genie_one_eval.generate.semantics_read import route_refused_reads
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.jobs.generate_entry import _excluded_detail
from genie_one_eval.store.sql import SqlError, sql_error_detail

PERMISSION = ("[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE CATALOG on Catalog 'main_x'. "
              "SQLSTATE: 42501")
NOT_FOUND = "[TABLE_OR_VIEW_NOT_FOUND] The table or view `orders_secret_9` cannot be found. SQLSTATE: 42P01"


# --- (a) the closed detail of a statement error -------------------------------------------------------------------------

def test_a_permission_refusal_names_its_condition_state_privilege_and_securable():
    assert sql_error_detail(PERMISSION) == {"condition": "INSUFFICIENT_PERMISSIONS", "sqlstate": "42501",
                                            "privilege": "USE CATALOG", "securable_kind": "catalog",
                                            "securable_name": "main_x"}


def test_a_missing_table_names_its_condition_and_state_and_no_privilege():
    detail = sql_error_detail(NOT_FOUND)
    assert detail == {"condition": "TABLE_OR_VIEW_NOT_FOUND", "sqlstate": "42P01"}


def test_the_detail_never_carries_the_message_or_the_value_it_names():
    assert "orders_secret_9" not in repr(sql_error_detail(NOT_FOUND))  # the asset named in free text is not copied
    assert "secret" not in repr(sql_error_detail("[DATA_ERROR] value 'secret-value-7' is bad. SQLSTATE: 22000"))


def test_a_message_with_no_bracketed_condition_gives_no_detail():
    assert sql_error_detail("something went wrong") == {}


def test_an_access_denied_error_is_a_permission_condition_without_a_message():
    assert sql_error_detail("PermissionDenied: x", access_denied=True)["condition"] == "PERMISSION_DENIED"


def test_the_sql_error_carries_its_detail_and_still_keeps_its_message_on_the_exception():
    exc = SqlError(PERMISSION)
    assert exc.detail["privilege"] == "USE CATALOG" and str(exc) == PERMISSION


def test_a_route_refusal_of_a_field_the_view_lacks_carries_the_field_beside_the_code():
    sem = as_asset_semantics(table_semantics("main_x.sales.orders", [{"name": "region", "type": "STRING"},
                                                                    {"name": "amount", "type": "DECIMAL(18,2)"}]))
    cell = SimpleNamespace(measure="amount", shape="aggregation")
    with pytest.raises(R._Stop) as err:
        R._names(cell, sem, ["carrier_alliance"], [])
    assert R.route_error_reason(err.value) == "RouteRefused:group_or_filter_not_in_view"
    assert R._stop_detail(err.value) == {"field": "carrier_alliance"}


def test_a_route_stop_with_a_statement_detail_carries_it_into_the_outcome_detail():
    exc = R._stop("SqlError", detail=sql_error_detail(PERMISSION))
    assert R.route_error_reason(exc) == "SqlError"  # the class, never the message
    assert R._stop_detail(exc)["securable_name"] == "main_x"


def test_the_summary_counts_each_set_aside_detail_by_its_target():
    routes = [SimpleNamespace(cell_id="c1", excluded="route_error:SqlError", excluded_detail=sql_error_detail(PERMISSION)),
              SimpleNamespace(cell_id="c2", excluded="route_error:SqlError", excluded_detail=sql_error_detail(PERMISSION)),
              SimpleNamespace(cell_id="c3", excluded="route_error:RouteRefused", excluded_detail={"field": "x"}),
              SimpleNamespace(cell_id="c4", excluded=None, excluded_detail=None)]
    cells = [SimpleNamespace(cell_id=c, target_count=n) for c, n in (("c1", 3), ("c2", 2), ("c3", 1), ("c4", 4))]
    run = SimpleNamespace(plan=SimpleNamespace(cells=cells), routes=routes, qualified=None)
    rows = _excluded_detail(run)
    assert [(r["reason"], r["count"]) for r in rows] == [("route_error:SqlError", 5), ("route_error:RouteRefused", 1)]
    assert rows[0]["privilege"] == "USE CATALOG" and rows[0]["securable_name"] == "main_x"
    assert rows[1]["field"] == "x" and "condition" not in rows[1]


# --- (b) one identity decides unread -------------------------------------------------------------------------------------

class _Executor:
    """The app SP's statement executor, refusing each statement the way the warehouse would, by table name."""

    def __init__(self, refusals):
        self.refusals = refusals
        self.statements: list[str] = []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        for name, message in self.refusals.items():
            if f"`{name.split('.')[-1]}`" in sql:
                raise SqlError(message)
        return None


def _resolution():
    return {"assets": [
        {"ref": "main_x.sales.orders", "kind": "table", "status": "ok"},
        {"ref": "main_x.sales.returns", "kind": "table", "status": "ok"},
        {"ref": "main_x.sales.mv_total", "kind": "metric_view", "status": "ok"},
        {"ref": "main_x.sales.gone", "kind": "table", "status": "ok"},
    ]}


def test_the_route_read_refused_for_a_permission_makes_the_asset_unread_and_only_that_one():
    executor = _Executor({"orders": PERMISSION, "gone": NOT_FOUND})
    refused = route_refused_reads(executor, _resolution())
    assert set(refused) == {"main_x.sales.orders"}  # a missing table is no read refusal; the others read
    assert refused["main_x.sales.orders"]["privilege"] == "USE CATALOG"
    assert all(s.startswith("SELECT 1 FROM ") and s.endswith(" LIMIT 0") for s in executor.statements)


def test_a_refused_asset_is_listed_unread_and_not_planned():
    refused = route_refused_reads(_Executor({"orders": PERMISSION}), _resolution())
    returns = as_asset_semantics(table_semantics("main_x.sales.returns", [{"name": "amount", "type": "DECIMAL(18,2)"}]))
    out = without_unread(_resolution(), [returns], route_refused=refused)  # the metadata read has the returns table
    status = {a["ref"]: a["status"] for a in out["assets"]}
    assert status["main_x.sales.orders"] == "no_metadata_access"
    assert status["main_x.sales.returns"] == "ok"


def test_the_unread_row_grants_what_the_route_reads_the_app_sp():
    grant = SC._grant("main_x.sales.orders")
    assert "GRANT USE CATALOG ON CATALOG `main_x`" in grant
    assert "GRANT USE SCHEMA ON SCHEMA `main_x`.`sales`" in grant
    assert "GRANT SELECT ON TABLE `main_x`.`sales`.`orders`" in grant
    assert "GRANT BROWSE" not in grant  # scope 1.45: BROWSE is the planner's read, its own row (app_sp.scope_catalog.browse)
