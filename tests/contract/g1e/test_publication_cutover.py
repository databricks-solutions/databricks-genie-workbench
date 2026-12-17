"""Offline-only rehearsal for correction-era and pre-correction Delta schemas.

Use the engine's exact DDL, never a deployed executor. This is a review packet,
not a migration entry point or proof of access, isolation or managed SQL parity.
"""

import sqlite3
from copy import deepcopy
from types import SimpleNamespace

import pytest
import sqlglot
from genie_one_eval.store import ddl
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.publication import (
    PublicationSchemaIncompatibleError,
    check_publication_schema_compatibility,
)
from genie_one_eval.store.publication_sql import logical_views
from sqlglot import exp

from . import test_published_results as flight

CATALOG = "fixture"
SCHEMA = "genie_one_eval"
CORRECTIONS = {"benchmark_decisions": "coverage_json", "fix_applications": "proposal_hash"}
RESULTS = {"question_evaluation_results", "run_evaluation_results"}
ADDITIONS = {
    **{name: {column} for name, column in CORRECTIONS.items()},
    "verifications": {"publication_id"},
    "runs": {"publication_required_version", "publication_id", "publication_meta_json"},
}


def _legacy(*, corrected):
    engine = FakeSqlEngine()
    ddl.ensure_tables(engine, CATALOG, SCHEMA, ddl.RUNTIME_TABLES)
    if not corrected:
        for name, column in CORRECTIONS.items():
            table = engine.table(name)
            table.columns = [c for c in table.columns if c.name != column]
    engine.table("runs").rows.append({"run_id": "historical", "status": "succeeded"})
    engine.table("verifications").rows.append({"recommendation_id": "previous", "result": "verified"})
    return engine


@pytest.mark.parametrize("corrected", [False, True])
def test_cutover_uses_only_the_reviewed_delta_and_preserves_history(corrected):
    engine = _legacy(corrected=corrected)
    store = SimpleNamespace(executor=engine, catalog=CATALOG, schema=SCHEMA)
    with pytest.raises(PublicationSchemaIncompatibleError, match="runs_missing_publication_columns"):
        check_publication_schema_compatibility(store)
    before = engine.snapshot()
    statements = _preview(engine)
    assert engine.snapshot() == before
    assert len(statements) == (4 if corrected else 6)
    for sql in statements:
        engine.execute(sql)
    check_publication_schema_compatibility(store)
    assert _preview(engine) == []
    assert engine.table("runs").rows == [{"run_id": "historical", "status": "succeeded"}]
    assert engine.table("verifications").rows == [{"recommendation_id": "previous", "result": "verified"}]
    assert all(not engine.table(name).rows for name in RESULTS)


def _preview(engine: FakeSqlEngine) -> list[str]:
    """Extract just the outstanding changes. Recompute from observed state after any interruption."""
    if type(engine) is not FakeSqlEngine:
        raise TypeError("offline schema only")
    copy = deepcopy(engine)
    copy.statements.clear()
    missing = {t.name for t in ddl.TABLES if ddl.table_name(CATALOG, SCHEMA, t.name) not in copy.tables}
    if missing - RESULTS:
        raise ValueError("missing legacy table")
    added = ddl.ensure_tables(copy, CATALOG, SCHEMA)
    if set(added) - {f"{t}.{c}" for t, cols in ADDITIONS.items() for c in cols}:
        raise ValueError("unexpected schema delta")
    creates = {f"CREATE TABLE IF NOT EXISTS {ddl.table_name(CATALOG, SCHEMA, t)} " for t in missing}
    pending = [sql for sql, _ in copy.statements if sql.startswith(("ALTER TABLE ", *creates))]
    # The correction prerequisites come first. Append the marker fields last.
    order = [*CORRECTIONS, *sorted(RESULTS), "verifications", "runs"]
    return sorted(pending, key=lambda sql: order.index(sqlglot.parse_one(sql, read="databricks").find(exp.Table).name))


def test_cutover_refuses_unrelated_drift_and_does_not_emit_a_partial_plan():
    engine = _legacy(corrected=False)
    engine.table("runs").columns.pop()
    with pytest.raises(ValueError, match="unexpected schema delta"):
        _preview(engine)
    engine = _legacy(corrected=True)
    engine.table("verifications").columns[0].type = "INT"
    with pytest.raises(ddl.DdlError):
        _preview(engine)
    engine.tables.pop(ddl.table_name(CATALOG, SCHEMA, "verifications"))
    with pytest.raises(ValueError, match="missing legacy table"):
        _preview(engine)


@pytest.mark.parametrize("corrected", [False, True])
def test_every_interrupted_prefix_resumes_and_all_four_queries_resolve_after_cutover(corrected):
    engine = _legacy(corrected=corrected)
    plan = _preview(engine)
    for index, sql in enumerate(plan):
        assert _preview(engine) == plan[index:]
        with pytest.raises(PublicationSchemaIncompatibleError):
            check_publication_schema_compatibility(SimpleNamespace(executor=engine, catalog=CATALOG, schema=SCHEMA))
        engine.execute(sql)

    # Resolve against the migrated columns (including appended verification ID),
    # not a fresh schema generated from today's destination contract.
    conn = sqlite3.connect(":memory:")
    flight.sql_adapter.register(conn)
    for spec in ddl.TABLES:
        table = engine.table(spec.name)
        cols = ", ".join(f'"{c.name}" {flight.SQLITE_TYPES[c.type]}' for c in table.columns)
        conn.execute(f'CREATE TABLE "{spec.name}" ({cols})')
        for row in table.rows:
            flight.sql_adapter.insert(conn, spec.name, row)
    views = logical_views()
    assert set(views) == set(flight.REQUIRED_VIEWS)
    for name, query in views.items():
        conn.execute(f'CREATE VIEW "{name}" AS {flight.sql_adapter.sqlite_select(query)}')
        assert conn.execute(f'SELECT count(*) FROM "{name}"').fetchone() == (0,)
    run, publication = flight._flight_publication()
    flight._commit(conn, run, publication)
    assert conn.execute(
        "SELECT question_ref, answer_outcome, counts_in_accuracy FROM eval_question_results ORDER BY question_ref"
    ).fetchall() == [("q-flight-y1", "fail", 1), ("q-flight-y2", None, 0)]
    assert conn.execute(
        "SELECT numerator, denominator, total FROM eval_run_measures "
        "WHERE cohort='overall' AND measure_id='answer_accuracy' AND asker_ref='base'"
    ).fetchall() == [(0, 1, 2)]
    assert conn.execute("SELECT count(DISTINCT question_ref) FROM eval_review_findings").fetchone() == (2,)
    assert conn.execute("SELECT count(*) FROM eval_fix_outcomes").fetchone() == (0,)
    conn.close()
