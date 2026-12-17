"""(the MVP journeys' seam 2): the app's fake warehouse runs Databricks SQL's MERGE, both shapes the app
sends, so the paths that write by MERGE are tested end to end on it:

- the engine Store's (``MERGE ... USING (SELECT * FROM VALUES ...) ... UPDATE SET * ... INSERT *``, and its run-scoped
  replace), which the app runs through ``AppExecutor``: the live ask's observation, the curated version;
- the app's own one-row MERGEs (``USING (SELECT :col AS col, ...) ... UPDATE SET t.c = s.c ... INSERT VALUES``):
  review decisions, personas.

Each is an upsert by the MERGE's own ON keys, as Delta runs it. Synthetic data only."""

from __future__ import annotations

from datetime import UTC, datetime

from backend.services import genie_one_eval_review as review
from backend.services.genie_one_eval_schema import AppExecutor
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the rig, a fixture
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import SCORES

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
AT = datetime(2026, 12, 5, 9, tzinfo=UTC)


def _obs(answer: str, repeat: int = 1) -> Observation:
    return Observation(run_id=RUN, question_id="q1", repeat=repeat, identity="caller", status="completed", error=None,
                       asked_at=AT, completed_at=AT, error_at=None, polls=1, final_answer=answer, run_as="user",
                       persona="base")


def test_the_engine_stores_merge_upserts_through_the_apps_executor(g1e):
    g1e.warehouse.create_contract_tables("observations")
    settings = load_settings()
    writer = Store(AppExecutor(settings), settings.catalog, settings.schema)
    writer.upsert_observation(_obs("first"), created_at=AT)
    writer.upsert_observation(_obs("second"), created_at=AT)  # the same key: the row is replaced
    writer.upsert_observation(_obs("other repeat", repeat=2), created_at=AT)
    rows = [dict(r) for r in g1e.warehouse.db.execute("SELECT repeat, observation FROM observations ORDER BY repeat")]
    assert [r["repeat"] for r in rows] == [1, 2]
    assert Observation.from_json(rows[0]["observation"]).final_answer == "second"


def test_the_engine_stores_run_scoped_replace_drops_the_runs_rows_it_no_longer_holds(g1e):
    g1e.warehouse.create_contract_tables("scores")
    settings = load_settings()
    writer = Store(AppExecutor(settings), settings.catalog, settings.schema)

    def score(qid):
        return {"run_id": RUN, "question_id": qid, "repeat": 0, "check_id": "recommendation", "persona": "base",
                "outcome": "pass", "reason": None, "grader_kind": "exact", "grader_ref": None, "evidence_json": None,
                "created_at": AT}

    writer.replace_for_run(SCORES, RUN, [score("q1"), score("q2")])
    writer.replace_for_run(SCORES, RUN, [score("q2")])
    assert [r[0] for r in g1e.warehouse.db.execute("SELECT question_id FROM scores")] == ["q2"]


def test_the_apps_one_row_merge_replaces_a_decision_in_place(g1e):
    g1e.warehouse.create_contract_tables("benchmark_decisions")
    db = g1e.warehouse.db
    db.execute("CREATE TABLE benchmark_items (scope_id TEXT, benchmark_version INTEGER)")
    db.execute("INSERT INTO benchmark_items (scope_id, benchmark_version) VALUES ('finance-revenue', 2)")
    settings = load_settings()
    row = {"scope_id": "finance-revenue", "pattern_id": "revenue.net:lookup", "decision": "approve", "reason": None,
           "decided_by": "reviewer", "decided_at": AT, "coverage_json": "[]", "benchmark_version": 2}
    review._write_decision(settings, {**row, "benchmark_version": 1})
    assert db.execute("SELECT COUNT(*) FROM benchmark_decisions").fetchone()[0] == 0
    review._write_decision(settings, row)
    assert db.execute("SELECT decision FROM benchmark_decisions").fetchone()[0] == "approve"
    review._write_decision(settings, {**row, "decision": "reject", "reason": "duplicate"})
    review._write_decision(settings, row)  # an approval retry cannot undo a rejection
    rows = [dict(r) for r in g1e.warehouse.db.execute("SELECT decision, reason FROM benchmark_decisions")]
    assert rows == [{"decision": "reject", "reason": "duplicate"}]
