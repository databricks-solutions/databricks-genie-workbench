"""WI-M3G-17, the engine's part: ``rejected_patterns`` reads the scope's rejected patterns from the decision
ledger, ``benchmark_decisions`` (uc 1.16), for the next generation to leave out.

Fail closed, as the store's ``benchmark_items`` read: a failed read (a missing table included), an incomplete one, or
any row off the contract refuses the whole read with StoreError, never "no rejections". Rows are fictional."""

from datetime import UTC, datetime

import pytest
from genie_one_eval.generate import store as gs
from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import Param, SqlError, SqlResult

CAT, SCH, SCOPE = "main", "genie_one_eval", "finance-revenue"
SECRET = "kestrel.vanmeer@corp.example secret-token-7f3a"
SELECT = "SELECT * FROM `main`.`genie_one_eval`.`benchmark_decisions` WHERE `scope_id` = :scope_id"
AT = datetime(2026, 11, 5, 10, 15, tzinfo=UTC)


@pytest.fixture
def engine():
    e = FakeSqlEngine()
    Store(e, CAT, SCH).ensure_tables()
    e.statements.clear()
    return e


def _decision(pattern_id, decision, scope_id=SCOPE, **over):
    row = {"scope_id": scope_id, "pattern_id": pattern_id, "decision": decision, "reason": None,
           "decided_by": "reviewer@example.com", "decided_at": AT}
    row.update(over)
    return row


def _seed(engine, *rows):
    engine.table("benchmark_decisions").rows.extend(dict(r) for r in rows)


def _rejected(executor):
    return gs.rejected_patterns(Store(executor, CAT, SCH), SCOPE)


def _refused(executor) -> gs.StoreError:
    with pytest.raises(Exception) as err:
        _rejected(executor)
    assert type(err.value) is gs.StoreError, f"{type(err.value).__name__}, not StoreError"
    return err.value


def test_wi_m3g_17_rejected_patterns_are_the_scopes_reject_decisions_only(engine):
    _seed(engine,
          _decision("revenue.net_revenue:comparison", "reject", reason="Not how this team reads revenue"),
          _decision("revenue.net_revenue:lookup", "approve"),
          _decision("revenue.margin:top_n", "edit"),
          _decision("orders.count:aggregation", "reject"),
          _decision("revenue.net_revenue:time_filter", "reject", scope_id="other-scope"))
    out = _rejected(engine)
    assert out == frozenset({"revenue.net_revenue:comparison", "orders.count:aggregation"})
    assert type(out) is frozenset
    assert engine.statements == [(SELECT, [Param("scope_id", SCOPE)])]


def test_wi_m3g_17_no_decision_reads_as_no_rejection(engine):
    assert _rejected(engine) == frozenset()


def test_wi_m3g_17_a_missing_table_refuses_as_every_store_read_does():
    err = _refused(FakeSqlEngine())  # no ensure_tables: TABLE_OR_VIEW_NOT_FOUND
    assert str(err) == "benchmark_decisions: read failed"


class Answering:
    """The fake engine, with the SELECT's answer replaced."""

    def __init__(self, engine, answer):
        self.engine, self.answer = engine, answer

    def execute(self, sql, params=()):
        result = self.engine.execute(sql, params)
        return self.answer(result) if sql.startswith("SELECT ") else result


def _raise(result):
    raise SqlError(f"PERMISSION_DENIED {SECRET}", access_denied=True)


def _without(result, column):
    names = [c["name"] for c in result.columns]
    keep = [i for i, n in enumerate(names) if n != column]
    return SqlResult([result.columns[i] for i in keep], [[r[i] for i in keep] for r in result.rows])


@pytest.mark.parametrize(("rows", "answer", "message"), [
    ([_decision("a.b:lookup", "reject")], _raise, "benchmark_decisions: read failed"),
    ([_decision("a.b:lookup", "reject")], lambda r: SqlResult(r.columns, r.rows, "truncated"),
     "benchmark_decisions: read incomplete"),
    ([_decision("a.b:lookup", "reject")], lambda r: _without(r, "decided_by"),
     "benchmark_decisions: a row of another scope or shape came back"),
    ([_decision("a.b:lookup", "reject")],
     lambda r: SqlResult(r.columns, [[("other-scope" if c["name"] == "scope_id" else v)
                                      for c, v in zip(r.columns, row)] for row in r.rows]),
     "benchmark_decisions: a row of another scope or shape came back"),
    ([_decision("a.b:lookup", "maybe")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "Reject")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:pivot", "reject")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("A.B:lookup", "approve")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "reject", decided_by="")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "reject", decided_by=None)], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "reject", decided_at=None)], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "reject", decided_at="yesterday")], None, "benchmark_decisions: a row doesn't parse"),
    ([_decision("a.b:lookup", "approve"), _decision("a.b:lookup", "reject")], None,
     "benchmark_decisions: two rows for one pattern"),
], ids=["error", "truncated", "missing-column", "wrong-owner", "unknown-decision", "decision-case", "off-pattern",
        "upper-case-pattern", "empty-decider", "null-decider", "null-time", "bad-time", "two-rows"])
def test_wi_m3g_17_reads_fail_closed(engine, rows, answer, message):
    """A malformed row refuses even when its decision isn't a rejection: the read is whole or nothing."""
    _seed(engine, *rows)
    err = _refused(Answering(engine, answer) if answer else engine)
    assert str(err) == message
    assert SECRET not in str(err) and err.__cause__ is None


def test_wi_m3g_17_the_sdk_diagnostics_are_withheld_before_the_read(engine, monkeypatch):
    order = []
    monkeypatch.setattr(gs.diagnostics, "install", lambda: order.append("install"))

    class Recording:
        def execute(self, sql, params=()):
            order.append("execute")
            return engine.execute(sql, params)

    _rejected(Recording())
    assert order == ["install", "execute"]
