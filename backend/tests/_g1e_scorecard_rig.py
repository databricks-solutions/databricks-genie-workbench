"""Seeding for the by-level scorecard tests: a benchmark run in SQLite (_g1e_fakes).

Each item answers on rows_match (``answers``: its combined verdict, else not_evaluable); ``extra`` adds
other checks (item, check_id, outcome, reason, grader_kind). Items are BenchmarkItem rows built from
package/benchmark.yaml's example.
"""

from __future__ import annotations

import copy
import hashlib
import json

from backend.tests._g1e_fakes import RUN_A, contract

SCOPE = "finance-revenue"
VERSION = 1
CREATED = "2026-11-20T09:00:00+00:00"
EXAMPLE = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]
TABLES = ("runs", "questions", "scores", "benchmark_items", "generate_runs")
GENERATE_RUN = "44444444-4444-4444-8444-444444444444"


def iid(name: str) -> str:
    """A readable item name as the contract's item ID (package/benchmark.yaml: g- and 16 hex)."""
    return "g-" + hashlib.sha256(name.encode()).hexdigest()[:16]


def item_row(item_id: str, key_strength: str, *, holdout: bool = False, item_kind: str = "keyed",
             pattern_id: str = "revenue.net_revenue:comparison", review: str = "auto_qualified") -> dict:
    item = copy.deepcopy(EXAMPLE)
    return {
        "scope_id": SCOPE, "benchmark_version": VERSION, "item_id": iid(item_id), "scope_version": 3,
        "question": f"Question {item_id}?", "restatement": f"Restatement {item_id}",
        "item_kind": item_kind, "expect": "answer" if item_kind == "keyed" else item["expect"],
        "golden_route_json": json.dumps(item["golden_route"]), "key_strength": key_strength,
        "provenance": json.dumps(item["provenance"]), "pattern_id": pattern_id,
        "qualification_json": json.dumps(item["qualification"]), "holdout": holdout,
        "review": review, "retired_reason": None, "created_at": CREATED, "turns_json": None,
    }


def seed_run(warehouse, items: list[dict], answers: dict[str, str], *, status: str = "succeeded",
             benchmark_version: int | None = VERSION, extra: tuple = (), summary: dict | None = None,
             config: dict | None = None) -> None:
    """A run over ``items`` (question_id = item_id). ``extra`` rows are (item, check_id, outcome,
    reason, grader_kind) on repeat 0; a generate run's summary is stored when given. Names are the items'
    readable names (``iid``)."""
    answers = {iid(k): v for k, v in answers.items()}
    extra = tuple((iid(q), *rest) for q, *rest in extra)
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"main.genie_one_eval.benchmark_finance_revenue__b{VERSION}",
        status=status, phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=2,
        started_at="2026-11-20T10:00:00+00:00", finished_at="2026-11-20T10:09:00+00:00",
        scope_id=SCOPE, scope_version=3, benchmark_version=benchmark_version,
        **({"config_json": json.dumps(config)} if config is not None else {}))
    for row in items:
        warehouse.insert("benchmark_items", **row)
        qid = row["item_id"]
        # CD2f: each item is a reference-SQL question, so its one answer check is rows_match.
        warehouse.insert("questions", run_id=RUN_A, question_id=qid, kind="target",
                         question=row["question"], persona="default",
                         expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
        outcome = answers.get(qid, "not_evaluable")
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id="rows_match",
                         outcome=outcome, reason=None if outcome in ("pass", "fail") else "reference_failed",
                         grader_kind="exact")
        # A per-repeat row never counts: only the combined verdict (repeat 0) does.
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=1, check_id="rows_match",
                         outcome="pass", grader_kind="exact")
    for qid, check_id, outcome, reason, grader_kind in extra:
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id=check_id,
                         outcome=outcome, reason=reason, grader_kind=grader_kind)
    if summary is not None:
        warehouse.insert("generate_runs", generate_run_id=GENERATE_RUN, scope_id=SCOPE, scope_version=3,
                         plan_version=1, benchmark_version=VERSION, status="succeeded",
                         triggered_by="admin@example.com", started_at=CREATED, summary_json=json.dumps(summary))
