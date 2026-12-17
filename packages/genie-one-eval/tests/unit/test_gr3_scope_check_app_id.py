"""Lane GR3 (the human's 2026-12-12 walk, request 3; scope 1.60): the scope check's request_access GRANTs name the app's
own service principal by its application ID when the app knows it. Only when it can't is the placeholder kept, and then
a comment line first says what to replace. Synthetic data only."""

from __future__ import annotations

from genie_one_eval.generate import scope_check as sc

APP = "11111111-2222-4333-8444-555555555555"  # synthetic application ID
MV = "main.demo.mv_revenue"


def _asset(ref, kind="table", status="no_metadata_access"):
    return {"ref": ref, "kind": kind, "status": status, "certification": {"status": "certified", "source": None}}


def _unread_grants(check):
    return [a["grant"] for r in check["reasons"] if r["code"] == "assets_unread" for a in r["actions"]]


def _cells(n):
    return [{"asset_ref": MV, "route_type": "metric_view", "forecast_strength": "governed", "target_count": 1}
            for _ in range(n)]


def test_gr3_a_known_app_id_is_named_in_every_grant_and_no_placeholder_is_left():
    res = {"assets": [_asset(MV, "metric_view", "ok"), _asset("main.sales.orders"),
                      _asset("main.sales.lines")],
           "excluded": [{"kind": "catalog", "ref": "locked", "reason": "no_metadata_access"}]}
    grants = _unread_grants(sc.scope_check(res, _cells(25), app_id=APP))
    assert grants[0] == "\n".join([
        f"GRANT USE CATALOG ON CATALOG `main` TO `{APP}`;",
        f"GRANT USE SCHEMA ON SCHEMA `main`.`sales` TO `{APP}`;",
        f"GRANT SELECT ON TABLE `main`.`sales`.`orders` TO `{APP}`;"])
    assert grants[2] == f"GRANT BROWSE ON CATALOG `locked` TO `{APP}`;"
    assert all(sc.APP_SP not in g for g in grants)


def test_gr3_an_unknown_app_id_keeps_the_placeholder_with_a_comment_saying_what_to_replace():
    res = {"assets": [_asset(MV, "metric_view", "ok"), _asset("main.sales.orders")]}
    for app_id in (None, "", "not-an-id"):
        (grant,) = _unread_grants(sc.scope_check(res, _cells(25), app_id=app_id))
        lines = grant.split("\n")
        assert lines[0] == sc.REPLACE_APP_SP_COMMENT
        assert lines[0].startswith("-- Replace <app-sp-application-id>")
        assert all(sc.APP_SP in line for line in lines[1:])
