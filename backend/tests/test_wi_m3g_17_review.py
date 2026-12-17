"""Review by pattern and the decision ledger.

GET /scopes/{scope_id}/patterns gives one card per pattern of a benchmark
version's runnable items, with a representative item's question, restatement, key preview and
expected path, the pattern's item count and its decision. AC-WI-M3G-17.2: PUT .../decision
writes benchmark_decisions as the calling user, one row per (scope_id, pattern_id) updated in
place, and nothing else: benchmark_items rows are never updated (uc 1.17). An item's review on
the items route is derived from the scope's current decisions: reviewed while exactly covered,
else auto_qualified. AC-WI-M3G-17.3's backend half: a rejection is stored (the
engine's ``rejected_patterns`` reads it).

The warehouse is SQLite (``_g1e_fakes.FakeWarehouse``), which has no MERGE: ``Merging`` applies
the decision MERGE as an update-else-insert, and one test pins the MERGE's exact text. Every
stored row or upstream failure off the contract is a 502 naming the step and a class, never
its text. The access checks are F-095's tests over every filled route (test_wi_m3g_19_reads.py).
"""

from __future__ import annotations

import copy
import json
import logging
from datetime import UTC, datetime

import pytest
from genie_one_eval.datasets import mlflow_uc

from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CATALOG,
    MEMBER,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import CALLER, SCOPE, SECRET, rig  # noqa: F401

API = "api/openapi.yaml"
ITEM = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]
CREATED = "2026-11-04T09:00:00+00:00"
NOW = datetime(2026, 11, 5, 10, 15, tzinfo=UTC)
LATER = datetime(2026, 11, 5, 11, 40, tzinfo=UTC)
NOW_TEXT = NOW.isoformat()
REVENUE = "revenue.net_revenue:comparison"
MV_REF = "main.demo.mv_revenue"
MARGIN = "revenue.margin:top_n"
ORDERS = "orders.order_count:aggregation"
PREFIX = f"`{CATALOG}`.`{SCHEMA}`."
MERGE = (
    f"MERGE INTO {PREFIX}benchmark_decisions AS t USING (SELECT :scope_id AS scope_id, "
    ":pattern_id AS pattern_id, :decision AS decision, :reason AS reason, "
    ":decided_by AS decided_by, :decided_at AS decided_at, :coverage_json AS coverage_json) AS s "
    "ON t.scope_id = s.scope_id AND t.pattern_id = s.pattern_id "
    "WHEN MATCHED AND t.decision <> 'reject' THEN UPDATE SET t.decision = s.decision, t.reason = s.reason, "
    "t.decided_by = s.decided_by, t.decided_at = s.decided_at, t.coverage_json = s.coverage_json "
    "WHEN NOT MATCHED THEN INSERT (scope_id, pattern_id, decision, reason, decided_by, decided_at, coverage_json) "
    "VALUES (s.scope_id, s.pattern_id, s.decision, s.reason, s.decided_by, s.decided_at, s.coverage_json)")


def _iid(n: int) -> str:
    return f"g-{n:016x}"


def _key(rows: int) -> dict:
    key = copy.deepcopy(ITEM["qualification"]["key_at_generate"])
    key["rows_sample"] = [["EMEA", f"2026-Q{i % 4 + 1}", f"{i}.00"] for i in range(rows)]
    key["row_count"] = rows
    return key


def _row(n, pattern_id=REVENUE, *, version=1, state="qualified", retired=None, holdout=False,
         scope_id=SCOPE, question=None, key=..., route=..., strength="governed", review_state="auto_qualified",
         scope_version=2):
    item = copy.deepcopy(ITEM)
    item["qualification"]["state"] = state
    if state != "qualified":
        item["qualification"]["reasons"] = ["round_trip:key_not_reproduced"]
    if state == "ambiguity_test":  # the gate's conversion (benchmark.yaml §4)
        item.update(item_kind="ambiguous", expect="clarify")
        strength = "draft"
    if key is not ...:
        item["qualification"]["key_at_generate"] = key
    golden_route = item["golden_route"] if route is ... else route
    if strength == "inferred" and golden_route and golden_route["kind"] == "metric_view":
        # Approval now parses the same stored row as prepare. A metric view cannot be inferred.
        golden_route = {**golden_route, "kind": "corroborated_sql",
                        "corroboration": {"models": ["model-a", "model-b"], "agreed": True}}
    return {
        "scope_id": scope_id, "benchmark_version": version, "item_id": _iid(n), "scope_version": scope_version,
        "question": question or f"Question {n} about net revenue?", "restatement": f"Restatement {n}",
        "item_kind": item["item_kind"], "expect": item["expect"],
        "golden_route_json": json.dumps(golden_route) if golden_route is not None else None,
        "key_strength": strength, "provenance": json.dumps(item["provenance"]), "pattern_id": pattern_id,
        "qualification_json": json.dumps(item["qualification"]), "holdout": holdout,
        "review": review_state, "retired_reason": retired, "created_at": CREATED, "turns_json": None}


def _seed(rig, *rows):  # noqa: F811
    for row in rows:
        rig.warehouse.insert("benchmark_items", **row)


def _decision_row(pattern_id, decision="reject", *, scope_id=SCOPE, reason=None, decided_by=CALLER,
                  decided_at=NOW_TEXT):
    return {"scope_id": scope_id, "pattern_id": pattern_id, "decision": decision, "reason": reason,
            "decided_by": decided_by, "decided_at": decided_at, "coverage_json": None}


def _decisions_table(rig, *rows):  # noqa: F811
    rig.warehouse.create_contract_tables("benchmark_decisions")
    for row in rows:
        rig.warehouse.insert("benchmark_decisions", **row)


class Merging:
    """The fake warehouse, with the decision MERGE applied as SQLite's update-else-insert and
    optional faults: ``fail`` (a statement prefix that raises an upstream message) and
    ``after_merge`` (runs after the MERGE, as another writer would)."""

    def __init__(self, warehouse):
        self.warehouse, self.fail, self.after_merge = warehouse, None, None
        self.before_merge = None
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, settings, sql, params=None):
        self.calls.append((sql, dict(params or {})))
        if self.fail and sql.startswith(self.fail):
            raise store.StatementError(f"FAILED: {SECRET}")
        if not sql.startswith("MERGE INTO "):
            return self.warehouse(settings, sql, params)
        values = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in params.items()}
        w = self.warehouse
        if self.before_merge:
            self.before_merge(w)
        with w.lock:
            plain = sql.replace(PREFIX, "")
            w.statements.append(plain)
            source = plain.split(" USING (", 1)[1].split(") AS s ON ", 1)[0]
            if not w.db.execute(source, values).fetchone():
                return []
            if "WHEN MATCHED AND t.decision <> 'reject'" in plain and w.db.execute(
                    "SELECT 1 FROM benchmark_decisions WHERE scope_id = :scope_id AND pattern_id = :pattern_id "
                    "AND decision = 'reject'", values).fetchone():
                return []
            updated = w.db.execute(
                "UPDATE benchmark_decisions SET decision = :decision, reason = :reason, "
                "decided_by = :decided_by, decided_at = :decided_at, coverage_json = :coverage_json "
                "WHERE scope_id = :scope_id AND pattern_id = :pattern_id", values).rowcount
            if not updated:
                w.db.execute(
                    "INSERT INTO benchmark_decisions (scope_id, pattern_id, decision, reason, decided_by, "
                    "decided_at, coverage_json) VALUES (:scope_id, :pattern_id, :decision, :reason, :decided_by, "
                    ":decided_at, :coverage_json)",
                    values)
            w.db.commit()
        if self.after_merge:
            self.after_merge(w)
        return []


@pytest.fixture
def merging(rig, monkeypatch) -> Merging:  # noqa: F811
    fake = Merging(rig.warehouse)
    monkeypatch.setattr(store, "execute", fake)
    monkeypatch.setattr(scopes, "_now", lambda: NOW)
    # The ledger tests assume a complete version. The publication cases supply the actual records.
    monkeypatch.setattr(mlflow_uc, "benchmark_state", lambda name, wanted: "same")
    assert rig.create().status_code == 201
    fake.calls.clear()
    return fake


def _items(rig):  # noqa: F811
    return {(r["scope_id"], r["item_id"]): r["review"] for r in rig.warehouse.rows("benchmark_items")}


def _decisions(rig):  # noqa: F811
    return sorted(rig.warehouse.rows("benchmark_decisions"), key=lambda r: r["pattern_id"])


ALL_CHECKS = ("deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key",
              "quality", "duplicate", "leaks_context")  # package/benchmark.yaml qualification_checks, in order


def _passed() -> list[dict]:
    return [{"check": check, "outcome": "pass", "reason": None} for check in ALL_CHECKS]


def _qualified(row: dict, *, repair=None, reasons=None, checks=None) -> dict:
    """The row with its qualification JSON changed: a repair pass's record, reasons, or checks."""
    qualification = json.loads(row["qualification_json"])
    if repair is not None:
        qualification["repair"] = repair
    if reasons is not None:
        qualification["reasons"] = reasons
    if checks is not None:
        qualification["checks"] = checks
    return {**row, "qualification_json": json.dumps(qualification)}


def _card(n, pattern_id, *, count, question=None, key=None, path=None, strength="governed", decision=None,
          inventory=None, section="ready", approval_reasons=(), domains=(), cross_asset=False):
    """The card a representative item of the example route gives; ``inventory`` (api 1.56) is the
    example's expected inventory unless a test's key differs (its fact line is then the key's)."""
    fact = [] if key is None else [{"kind": "fact", "ref": None, "asset_kind": None,
                                    "columns": ["region", "fiscal_quarter", "net_revenue"],
                                    "row_count": key["row_count"], "sql": None, "measure": None,
                                    "group_by": [], "time_grain": None, "behaviour": None, "values": []}]
    if inventory is None:
        inventory = fact + [
            {"kind": "read", "ref": "main.demo.mv_revenue", "asset_kind": "metric_view", "columns": [],
             "row_count": None, "sql": None, "measure": None, "group_by": [], "time_grain": None,
             "behaviour": None, "values": []},
            {"kind": "query", "ref": None, "asset_kind": None, "columns": [], "row_count": None,
             "sql": ITEM["golden_route"]["sql"], "measure": "net_revenue", "group_by": ["region"],
             "time_grain": "quarter", "behaviour": None, "values": []},
            {"kind": "behaviour", "ref": None, "asset_kind": None, "columns": [], "row_count": None,
             "sql": None, "measure": None, "group_by": [], "time_grain": None, "behaviour": "answer", "values": []},
        ]
    return {"pattern_id": pattern_id, "question": question or f"Question {n} about net revenue?",
            "restatement": f"Restatement {n}", "key_preview": key,
            "expected_path": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}] if path is None else path,
            "item_count": count, "key_strength": strength, "decision": decision,
            "expected_inventory": inventory, "section": section, "approval_reasons": list(approval_reasons),
            "checks": _passed(), "domains": list(domains), "cross_asset": cross_asset,
            "waiting_count": 0, "approval_blocked": False}


def _preview(rows: int) -> dict:
    key = _key(rows)
    key["executed_at"] = "2026-10-15T14:02:11Z"
    return key


# ── AC-WI-M3G-17.1: the cards ──────────────────────────────────────────────────────

def test_wi_m3g_17_one_card_per_pattern_of_the_versions_runnable_items(rig, merging):  # noqa: F811
    _seed(rig,
          _row(1, REVENUE),
          _row(2, REVENUE, state="ambiguity_test", holdout=True),
          _row(3, REVENUE, state="excluded"),
          _row(4, REVENUE, retired="stale"),
          _row(5, MARGIN, strength="draft", key=_key(2)),
          _row(6, ORDERS, state="excluded"),  # a pattern with no runnable item: no card
          _row(7, ORDERS, version=2),
          _row(8, REVENUE, scope_id="other-scope"))
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body == {"scope_id": SCOPE, "benchmark_version": 1, "patterns": [
        _card(5, MARGIN, count=1, key=_preview(2), strength="draft"),
        _card(1, REVENUE, count=2, key=_preview_of_example()),
    ], "set_aside": [
        _set_aside(3, "Question 3 about net revenue?"),
        _set_aside(6, "Question 6 about net revenue?"),
    ]}
    validate_against(contract(API), "PatternList", body)
    assert rig.user.calls == []


def test_pattern_previews_follow_the_same_viewer_rule_as_the_version_items(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    def read(headers):
        response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1}, headers=headers)
        assert response.status_code == 200
        body = response.json()
        validate_against(contract(API), "PatternList", body)
        return body

    before = read(ADMIN)
    visible, = before["patterns"]
    assert visible["key_preview"] and visible["restatement"]
    assert any(line["sql"] for line in visible["expected_inventory"])
    limited = read(MEMBER)
    assert limited.get("viewer_is_owner") is False
    hidden, = limited["patterns"]
    assert hidden["question"] == visible["question"] and hidden["item_count"] == visible["item_count"]
    assert hidden["key_preview"] is None and hidden["restatement"] == ""
    assert all(line["sql"] is None and not line["values"] for line in hidden["expected_inventory"])
    assert read(ADMIN) == before


def _set_aside(n, question, *, reason="round_trip:key_not_reproduced", refs=(MV_REF,)) -> dict:
    """The set-aside entry of item ``n``: its first reason and the assets its route reads, sorted. api 1.66: each with
    its kind, the metric view the rig's routes read or a table, and the card's one cross-asset rule."""
    assets = [{"kind": "metric_view" if r == MV_REF else "table", "ref": r} for r in sorted(refs)]
    return {"item_id": _iid(n), "question": question, "reason": reason, "assets": assets,
            "cross_asset": len(assets) > 1}


def _preview_of_example() -> dict:
    return copy.deepcopy(ITEM["qualification"]["key_at_generate"])


def test_wi_m3g_17_the_representative_is_the_lowest_item_id_outside_the_holdout(rig, merging):  # noqa: F811
    _seed(rig,
          _row(1, REVENUE, holdout=True, question="Held-out revenue question?"),
          _row(3, REVENUE, question="Open revenue question?"),
          _row(2, REVENUE, question="Second open revenue question?"),
          _row(4, MARGIN, holdout=True, question="Only held-out margin question?"),
          _row(5, MARGIN, holdout=True, question="Later held-out margin question?"))
    cards = {c["pattern_id"]: c for c in rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]}
    assert (cards[REVENUE]["question"], cards[REVENUE]["restatement"], cards[REVENUE]["item_count"]) == (
        "Second open revenue question?", "Restatement 2", 3)
    assert (cards[MARGIN]["question"], cards[MARGIN]["item_count"]) == ("Held-out question", 2)
    assert not cards[MARGIN]["key_preview"] and not cards[MARGIN]["expected_inventory"]


def test_wi_m3g_17_the_key_preview_is_the_first_five_rows_and_null_without_a_key(rig, merging):  # noqa: F811
    seven = _key(7)
    _seed(rig, _row(1, REVENUE, key=seven), _row(2, MARGIN, key=None, route=None))
    cards = {c["pattern_id"]: c for c in rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]}
    expected = _preview(7)
    expected["rows_sample"] = expected["rows_sample"][:5]
    assert cards[REVENUE]["key_preview"] == expected  # row_count stays the key's, 7
    assert (cards[MARGIN]["key_preview"], cards[MARGIN]["expected_path"]) == (None, [])


def test_wi_m3g_17_an_absent_version_is_the_newest_with_a_dataset(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, version=1), _row(2, MARGIN, version=2), _row(3, ORDERS, version=3, state="excluded"))
    body = rig.get(f"/scopes/{SCOPE}/patterns").json()
    assert (body["benchmark_version"], [c["pattern_id"] for c in body["patterns"]]) == (2, [MARGIN])
    explicit = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 3})
    assert (explicit.status_code, explicit.json()) == (200, {"scope_id": SCOPE, "benchmark_version": 3, "patterns": [],
                                                             "set_aside": [_set_aside(3, "Question 3 about net revenue?")]})


@pytest.mark.parametrize("target", [f"/scopes/{SCOPE}/patterns?benchmark_version=9", "/scopes/nope/patterns",
                                    "/scopes/nope/patterns?benchmark_version=1"])
def test_wi_m3g_17_an_unknown_version_or_scope_is_404(rig, merging, target):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    response = rig.get(target)
    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})


def test_wi_m3g_17_a_scope_with_no_dataset_has_no_latest_version(rig, merging):  # noqa: F811
    assert rig.get(f"/scopes/{SCOPE}/patterns").status_code == 404
    _seed(rig, _row(1, REVENUE, state="excluded"), _row(2, REVENUE, retired="rotated"))
    assert rig.get(f"/scopes/{SCOPE}/patterns").status_code == 404


def test_wi_m3g_17_an_over_target_item_gets_no_card(rig, merging):  # noqa: F811
    """benchmark 1.3's over_target retires an item like the others (the F-095 items model doesn't
    take it yet: requirements-f093.md)."""
    _seed(rig, _row(1, REVENUE, retired="over_target"), _row(2, MARGIN))
    response = rig.get(f"/scopes/{SCOPE}/patterns")
    assert response.status_code == 200, response.text
    assert [c["pattern_id"] for c in response.json()["patterns"]] == [MARGIN]


def test_wi_m3g_17_a_card_carries_its_patterns_decision_only(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE), _row(2, MARGIN))
    _decisions_table(rig,
                     _decision_row(REVENUE, "reject", reason="Not how this team reads revenue"),
                     _decision_row(MARGIN, "approve", scope_id="other-scope"),
                     _decision_row(ORDERS, "approve"))  # a pattern this version doesn't hold
    cards = {c["pattern_id"]: c for c in rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"]}
    assert cards[REVENUE]["decision"] == {
        "scope_id": SCOPE, "pattern_id": REVENUE, "decision": "reject",
        "reason": "Not how this team reads revenue", "decided_by": CALLER, "decided_at": "2026-11-05T10:15:00Z"}
    assert cards[MARGIN]["decision"] is None


def test_wi_m3g_17_no_decision_table_yet_reads_as_no_decisions(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    response = rig.get(f"/scopes/{SCOPE}/patterns")
    assert response.status_code == 200
    assert response.json()["patterns"][0]["decision"] is None


def _bad_item_state(r):
    row = _row(1, REVENUE)
    qualification = json.loads(row["qualification_json"])
    qualification["state"] = SECRET
    _seed(r, {**row, "qualification_json": json.dumps(qualification)})


def _with_reasons(r, state, reasons):
    row = _row(1, REVENUE, state=state)
    qualification = json.loads(row["qualification_json"])
    qualification["reasons"] = reasons
    _seed(r, {**row, "qualification_json": json.dumps(qualification)})


@pytest.mark.parametrize("plant", [
    pytest.param(_bad_item_state, id="item-state"),
    pytest.param(lambda r: _seed(r, {**_row(1, REVENUE, state="ambiguity_test"), "item_kind": "keyed",
                                     "expect": "answer", "key_strength": "governed"}), id="keyed-ambiguity-test"),
    pytest.param(lambda r: _with_reasons(r, "ambiguity_test", ["quality:hints_answer"]), id="ambiguity-test-reason"),
    pytest.param(lambda r: _with_reasons(r, "qualified", ["round_trip:key_not_reproduced"]), id="qualified-reason"),
    pytest.param(lambda r: _seed(r, _row(1, REVENUE, state="excluded", retired=SECRET)), id="retired-reason"),
    pytest.param(lambda r: _seed(r, {**_row(1, REVENUE), "qualification_json": SECRET}), id="item-json"),
    pytest.param(lambda r: _seed(r, {**_row(1, REVENUE), "key_strength": SECRET}), id="item-model"),
    pytest.param(lambda r: (_seed(r, _row(1, REVENUE)), _decisions_table(r, _decision_row(REVENUE, SECRET))),
                 id="decision-kind"),
    pytest.param(lambda r: (_seed(r, _row(1, REVENUE)),
                              _decisions_table(r, _decision_row(REVENUE, "approve"), _decision_row(REVENUE))),
                 id="two-decisions"),
    pytest.param(lambda r: (_seed(r, _row(1, REVENUE)), _decisions_table(r, _decision_row(REVENUE, decided_by=""))),
                 id="no-decider"),
    pytest.param(lambda r: (_seed(r, _row(1, REVENUE)), _decisions_table(r, _decision_row(f"{SECRET}:lookup"))),
                 id="decision-pattern"),
    pytest.param(lambda r: (_seed(r, _row(1, REVENUE)), _decisions_table(r, _decision_row(REVENUE, decided_at=SECRET))),
                 id="decision-time"),
])
def test_wi_m3g_17_a_stored_row_off_the_contract_is_502_without_its_text(rig, merging, plant, caplog):  # noqa: F811
    plant(rig)
    with caplog.at_level(logging.DEBUG):
        response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the patterns failed: ValueError"})
    assert SECRET not in caplog.text


def test_wi_m3g_17_a_row_of_another_scope_is_502(rig, merging, monkeypatch):  # noqa: F811
    _seed(rig, _row(1, REVENUE))

    def wrong_owner(settings, sql, params=None):
        rows = merging(settings, sql, params)
        return [{**r, "scope_id": "other-scope"} if "item_id" in r else r for r in rows]

    monkeypatch.setattr(store, "execute", wrong_owner)
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the patterns failed: ValueError"})


@pytest.mark.parametrize("fail", [f"SELECT {', '.join(scopes._columns(scopes.BENCHMARK_ITEMS))}",
                                  "SELECT * FROM " + PREFIX + "benchmark_decisions"])
def test_wi_m3g_17_a_failed_read_is_502_without_its_message(rig, merging, fail, caplog):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    _decisions_table(rig)
    merging.fail = fail
    with caplog.at_level(logging.DEBUG):
        response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the patterns failed: RuntimeError"})
    assert SECRET not in caplog.text and SECRET not in response.text


# ── AC-WI-M3G-17.2: the decision ledger ────────────────────────────────────────────

def _decide(rig, pattern_id, decision, reason=None, headers=ADMIN, **extra):  # noqa: F811
    if decision == "approve":
        extra.setdefault("benchmark_version", 1)
    return rig.put(f"/scopes/{SCOPE}/patterns/{pattern_id}/decision", headers=headers,
                   json={"decision": decision, "reason": reason, **extra})


def test_wi_m3g_17_a_decision_is_stored_as_the_calling_user(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    response = _decide(rig, REVENUE, "reject", "Not how this team reads revenue", decided_by="someone-else@example.com",
                       decided_at="2020-01-01T00:00:00Z")
    assert response.status_code == 200, response.text
    expected = {"scope_id": SCOPE, "pattern_id": REVENUE, "decision": "reject",
                "reason": "Not how this team reads revenue", "decided_by": CALLER,
                "decided_at": "2026-11-05T10:15:00Z"}
    assert response.json() == expected
    validate_against(contract(API), "PatternDecision", response.json())
    assert _decisions(rig) == [{**expected, "decided_at": NOW.isoformat(), "coverage_json": None}]


def test_wi_m3g_17_a_caller_who_cant_be_named_decides_nothing(rig, merging):  # noqa: F811
    """api 1.30: no forwarded user header, no decision, never one by "unknown"."""
    _seed(rig, _row(1, REVENUE))
    _decisions_table(rig)
    response = _decide(rig, REVENUE, "reject", headers={"X-Forwarded-Groups": "admins,users"})
    assert response.status_code == 403, response.text
    assert "unknown" not in response.text
    assert not [sql for sql, _ in merging.calls if sql.startswith("MERGE")]
    assert _decisions(rig) == []


def test_wi_m3g_17_the_decision_is_one_merge_keyed_by_scope_and_pattern(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    _decide(rig, REVENUE, "edit")
    merges = [(sql, params) for sql, params in merging.calls if sql.startswith("MERGE")]
    assert merges == [(MERGE, {"scope_id": SCOPE, "pattern_id": REVENUE, "decision": "edit", "reason": None,
                               "decided_by": CALLER, "decided_at": NOW, "coverage_json": None})]


@pytest.mark.parametrize("race", ["new_version", "rejected"])
def test_approval_rechecks_the_version_and_rejection_at_merge(rig, merging, race):  # noqa: F811
    _seed(rig, _row(1))
    if race == "new_version":
        merging.before_merge = lambda w: w.insert("benchmark_items", **_row(1, version=2))
    else:
        merging.before_merge = lambda w: w.insert("benchmark_decisions", **_decision_row(REVENUE, "reject"))
    response = _decide(rig, REVENUE, "approve", benchmark_version=1)
    assert response.status_code == 409
    assert _decisions(rig) == ([] if race == "new_version" else [_decision_row(REVENUE, "reject")])


def test_wi_m3g_17_re_deciding_updates_the_row_in_place(rig, merging, monkeypatch):  # noqa: F811
    _seed(rig, _row(1, REVENUE), _row(2, MARGIN))
    assert _decide(rig, REVENUE, "approve").status_code == 200
    assert _decide(rig, MARGIN, "edit").status_code == 200
    monkeypatch.setattr(scopes, "_now", lambda: LATER)
    response = _decide(rig, REVENUE, "reject", "Fiscal quarters aren't how this team reads revenue")
    assert response.json()["decided_at"] == "2026-11-05T11:40:00Z"
    assert _decisions(rig) == [
        _decision_row(MARGIN, "edit"),
        _decision_row(REVENUE, "reject", reason="Fiscal quarters aren't how this team reads revenue",
                      decided_at=LATER.isoformat())]


@pytest.mark.parametrize("decision", ["approve", "reject", "edit"])
def test_wi_m3g_17_no_decision_writes_benchmark_items(rig, merging, decision):  # noqa: F811
    _seed(rig, _row(1, REVENUE), _row(2, MARGIN, review_state="reviewed"))
    assert _decide(rig, REVENUE, decision).status_code == 200
    assert _decide(rig, MARGIN, decision).status_code == 200
    assert _items(rig) == {(SCOPE, _iid(1)): "auto_qualified", (SCOPE, _iid(2)): "reviewed"}
    touching = [sql for sql, _ in merging.calls if "benchmark_items" in sql]
    assert touching and all(sql.startswith(("SELECT ", "MERGE INTO " + PREFIX + "benchmark_decisions"))
                            for sql in touching), touching


# ── an item's review, derived from the current decisions ───────────────────────────

def _reviews(rig, version):  # noqa: F811
    response = rig.get(f"/scopes/{SCOPE}/benchmarks/{version}/items")
    assert response.status_code == 200, response.text
    return {item["item_id"]: item["review"] for item in response.json()}


def test_wi_m3g_17_approval_never_marks_unseen_or_excluded_members_reviewed(rig, merging):  # noqa: F811
    _seed(rig,
          _row(1, REVENUE), _row(2, REVENUE, state="excluded"), _row(4, MARGIN),
          _row(5, REVENUE, scope_id="other-scope"))
    assert _decide(rig, REVENUE, "approve").status_code == 200
    _seed(rig, _row(3, REVENUE, version=2, holdout=True), _row(6, MARGIN, version=2))
    assert _reviews(rig, 1) == {_iid(1): "reviewed", _iid(2): "auto_qualified", _iid(4): "auto_qualified"}
    assert _reviews(rig, 2) == {_iid(3): "auto_qualified", _iid(6): "auto_qualified"}
    assert set(_items(rig).values()) == {"auto_qualified"}


def test_wi_m3g_17_approve_then_reject_reads_auto_qualified(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE), _row(2, MARGIN))
    assert _decide(rig, REVENUE, "approve").status_code == 200
    assert _decide(rig, MARGIN, "approve").status_code == 200
    assert _reviews(rig, 1) == {_iid(1): "reviewed", _iid(2): "reviewed"}
    assert _decide(rig, REVENUE, "reject").status_code == 200
    assert _decide(rig, MARGIN, "edit").status_code == 200
    assert _reviews(rig, 1) == {_iid(1): "auto_qualified", _iid(2): "auto_qualified"}


def test_wi_m3g_17_the_stored_review_column_isnt_read(rig, merging):  # noqa: F811
    """No decisions table yet is no decisions, whatever generate wrote in the column."""
    _seed(rig, _row(1, REVENUE, review_state="reviewed"), _row(2, MARGIN))
    assert _reviews(rig, 1) == {_iid(1): "auto_qualified", _iid(2): "auto_qualified"}


def _failing_decisions_read(r, m):
    _decisions_table(r)
    m.fail = "SELECT * FROM " + PREFIX + "benchmark_decisions"


@pytest.mark.parametrize(("plant", "error"), [
    pytest.param(lambda r, m: _decisions_table(r, _decision_row(REVENUE, SECRET)), "ValueError", id="decision-kind"),
    pytest.param(lambda r, m: _decisions_table(r, _decision_row(REVENUE, "approve"), _decision_row(REVENUE)),
                 "ValueError", id="two-decisions"),
    pytest.param(lambda r, m: _decisions_table(r, _decision_row(MARGIN, "approve", decided_at=SECRET)),
                 "ValueError", id="decision-time"),
    pytest.param(_failing_decisions_read, "RuntimeError", id="read-fails"),
])
def test_wi_m3g_17_malformed_decisions_fail_the_items_read(rig, merging, plant, error, caplog):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    plant(rig, merging)
    with caplog.at_level(logging.DEBUG):
        response = rig.get(f"/scopes/{SCOPE}/benchmarks/1/items")
    assert (response.status_code, response.json()) == (502, {"detail": f"Listing the benchmark items failed: {error}"})
    assert SECRET not in caplog.text and SECRET not in response.text


@pytest.mark.parametrize(("scope_id", "pattern_id"), [(SCOPE, ORDERS), ("nope", REVENUE), (SCOPE, "revenue.net_revenue:lookup")])
def test_wi_m3g_17_an_unknown_pattern_or_scope_is_404_and_writes_nothing(rig, merging, scope_id, pattern_id):  # noqa: F811
    _seed(rig, _row(1, REVENUE), _row(2, ORDERS, scope_id="other-scope"))
    response = rig.put(f"/scopes/{scope_id}/patterns/{pattern_id}/decision", json={"decision": "reject"})
    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})
    assert [sql for sql, _ in merging.calls if not sql.startswith("SELECT")] == []


def test_wi_m3g_17_a_pattern_held_only_by_excluded_items_can_be_decided(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE, state="excluded"))
    assert _decide(rig, REVENUE, "reject").status_code == 200


@pytest.mark.parametrize("fail", ["MERGE INTO", "CREATE TABLE"])
def test_wi_m3g_17_a_failed_write_is_502_without_its_message(rig, merging, fail, caplog):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    merging.fail = fail
    with caplog.at_level(logging.DEBUG):
        response = _decide(rig, REVENUE, "approve")
    assert (response.status_code, response.json()) == (502, {"detail": "Saving the decision failed: RuntimeError"})
    assert SECRET not in caplog.text and SECRET not in response.text


def _overwrite(column, value):
    def after(warehouse):
        with warehouse.lock:
            warehouse.db.execute(f"UPDATE benchmark_decisions SET {column} = :value", {"value": value})
            warehouse.db.commit()
    return after


def _duplicate(warehouse):
    with warehouse.lock:
        warehouse.db.execute("INSERT INTO benchmark_decisions SELECT * FROM benchmark_decisions")
        warehouse.db.commit()


def _drop(warehouse):
    with warehouse.lock:
        warehouse.db.execute("DELETE FROM benchmark_decisions")
        warehouse.db.commit()


@pytest.mark.parametrize("after", [
    pytest.param(_overwrite("decided_by", "another@example.com"), id="decider"),
    pytest.param(_overwrite("decision", "approve"), id="decision"),
    pytest.param(_overwrite("reason", "Another reason"), id="reason"),
    pytest.param(_overwrite("coverage_json", "{}"), id="coverage"),
    pytest.param(_duplicate, id="two-rows"),
    pytest.param(_drop, id="no-row"),
])
def test_wi_m3g_17_a_read_back_that_isnt_the_row_written_is_a_version_conflict(rig, merging, after):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    merging.after_merge = after
    response = _decide(rig, REVENUE, "reject", "Mine")
    assert (response.status_code, response.json()) == (502, {"detail": "Saving the decision failed: version_conflict"})


def test_wi_m3g_17_the_stored_decision_is_what_the_next_read_shows(rig, merging):  # noqa: F811
    _seed(rig, _row(1, REVENUE))
    stored = _decide(rig, REVENUE, "approve").json()
    card = rig.get(f"/scopes/{SCOPE}/patterns").json()["patterns"][0]
    assert card["decision"] == stored


# ── containment and the restated contract lists ────────────────────────────────────

def test_wi_m3g_17_both_entry_points_are_contained():
    for name in ("list_patterns", "decide_pattern"):
        wrapped = getattr(getattr(review, name), "__wrapped__", None)
        assert wrapped is not None and wrapped.__name__ == name, name


def test_wi_m3g_17_the_states_and_retired_reasons_are_the_engines():
    from genie_one_eval.contracts import benchmark

    assert review.QUALIFICATION_STATES == benchmark.ITEM_STATES
    assert review.RETIRED_REASONS == benchmark.RETIRED_REASONS
    assert set(scopes.RUNNABLE_STATES) < set(review.QUALIFICATION_STATES)
