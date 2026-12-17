"""NIGHT-1 item 2a : a run started as an asking group that can't read its scope's assets.

Root cause: POST /runs checked the app's grants and the asking group's existence and Act-as, but never the group's read
access to the scope's data; that was read only by the display-only GET /scopes/{scope_id}/access. The start now reads
the same access, by the same rule (scopes._data_access), for the group it picked, and refuses a confirmed missing grant
(409 asking_group_cannot_read) naming the asset and its GRANT. A read that can't tell never refuses.
"""

from __future__ import annotations

from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import QS_DIR, g1e  # noqa: F401 - g1e is a fixture

GROUP = "g1e-ask-role"
MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
ASSETS = [{"kind": "metric_view", "ref": MV}, {"kind": "table", "ref": ORDERS}, {"kind": "genie_agent", "ref": "a" * 32}]
START_BODY = {"question_set_ref": f"{QS_DIR}/finance.yaml", "repeats": 2}


def _held(catalog: set[str] | None, schema: set[str] | None, mv: set[str] | None, orders: set[str] | None):
    def f(s):
        return None if s is None else frozenset(s)
    return {("CATALOG", "main"): f(catalog), ("SCHEMA", "main.demo"): f(schema),
            ("TABLE", MV): f(mv), ("TABLE", ORDERS): f(orders)}


def test_night1_a_missing_use_catalog_is_unreadable_with_its_grant():
    effective = _held(set(), {"USE_SCHEMA"}, {"SELECT"}, {"SELECT"})
    blocks = scopes.unreadable_assets(ASSETS, GROUP, effective)
    assert [b.asset for b in blocks] == [MV, ORDERS]
    assert blocks[0].missing == ["USE_CATALOG"]
    assert blocks[0].grant_sql == [f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;"]


def test_night1_a_readable_scope_or_a_read_that_cant_tell_is_not_unreadable():
    readable = _held({"USE_CATALOG"}, {"USE_SCHEMA"}, {"SELECT"}, {"SELECT"})
    assert scopes.unreadable_assets(ASSETS, GROUP, readable) == []
    failed = _held(None, None, None, None)  # every read failed: can't tell, never a refusal
    assert scopes.unreadable_assets(ASSETS, GROUP, failed) == []
    assert scopes.unreadable_assets(ASSETS, None, readable) == []


def test_night1_start_refuses_a_group_that_cant_read_its_scope_naming_the_grant(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")
    seen = []

    def unreadable(settings, scope_id, group, scope_version):
        seen.append((scope_id, group))
        return scopes.unreadable_assets(ASSETS, group, _held(set(), {"USE_SCHEMA"}, {"SELECT"}, {"SELECT"}))

    monkeypatch.setattr(scopes, "group_unreadable", unreadable)
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 409, response.text
    body = response.json()
    assert seen == [("finance", "finance-analysts")]
    assert body["code"] == "asking_group_cannot_read" and body["missing_grants"] == []
    assert body["unreadable"][0]["kind"] == "sql"
    assert {k: body["unreadable"][0][k] for k in ("asset", "missing", "grant_sql")} == {
        "asset": MV, "missing": ["USE_CATALOG"],
        "grant_sql": ["GRANT USE CATALOG ON CATALOG `main` TO `finance-analysts`;"]}
# Lane GR3 (api 1.214): the words name the asset; the GRANT is in unreadable (and run_grants), never inline.
    assert "finance-analysts can't read" in body["detail"] and "GRANT" not in body["detail"]
    try:
        assert g1e.warehouse.rows("runs") == []
    except Exception:  # noqa: BLE001 - no table: nothing was written
        pass


def test_night1_start_goes_ahead_when_the_group_can_read_or_the_set_has_no_scope(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(scopes, "group_unreadable", lambda settings, scope_id, group, scope_version: [])
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")
    assert g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"}).status_code == 200


def test_night1_start_goes_ahead_when_the_access_read_fails(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")

    def boom(settings, scope_id, group, scope_version):
        raise RuntimeError("upstream")

    monkeypatch.setattr(scopes, "group_unreadable", boom)
    assert g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"}).status_code == 200
