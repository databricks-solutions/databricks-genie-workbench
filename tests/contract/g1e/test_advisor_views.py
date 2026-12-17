"""Task 6A.1 + Section 5 (P0): Executable schema-resolution and query tests for ALL FOUR Advisor SQL views.

Distinction of validation scope:
- OFFLINE validation (this suite):
  1. Parses all four ACTUAL generated `CREATE OR REPLACE VIEW` statements in Databricks SQL dialect
     using `sqlglot`, resolving every table alias and column reference against the real engine schema
     in `store/ddl.py` (`TABLES`) and the UC contract (`contracts/uc/genie_one_eval.yaml`).
  2. Mechanically translates the exact generated Databricks view ASTs into SQLite (rewriting only
     Databricks built-in SQL functions/LATERAL VIEW constructs to SQLite UDFs/`json_each`) and executes
     all four actual generated views over tables created directly from `ddl.py` and rows produced by
     `build_publication`.
- LIVE Databricks qualification (NOT performed here; separately M9-gated):
  Executing these DDLs against a real Unity Catalog workspace/SQL warehouse with real `current_user()`
  and `is_account_group_member` enforcement requires separate data-owner provisioning approval.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime
from functools import cache
from importlib import import_module
from pathlib import Path
from typing import Any

import pytest
import sqlglot
import yaml
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import (
    Column,
    Observation,
    ObservationError,
    QueryResult,
    rows_hash,
)
from genie_one_eval.contracts.recommendation import (
    Evidence,
    ExpectedEffect,
    Prerequisites,
    Recommendation,
)
from genie_one_eval.contracts.recommendation import (
    recommendation_id as make_recommendation_id,
)
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.rules import published_results as results
from genie_one_eval.rules.published_results import PublishedRun, build_publication
from genie_one_eval.rules.review import REVIEW_HASH, REVIEW_REF
from genie_one_eval.store import ddl as engine_ddl
from genie_one_eval.store.advisor_views import (
    ADVISOR_VIEW_NAMES,
    FORBIDDEN_ADVISOR_COLUMNS,
    VIEW_COLUMNS,
    build_advisor_view_ddls,
)
from sqlglot import exp
from sqlglot.optimizer.scope import build_scope

sql_adapter = import_module("packages.genie-one-eval.tests.unit._advisor_sql")
_databricks_view_to_sqlite_select = sql_adapter.sqlite_select
_insert_row = sql_adapter.insert

REPO_ROOT = Path(__file__).resolve().parents[3]
UC_CONTRACT = REPO_ROOT / "contracts" / "uc" / "genie_one_eval.yaml"
T0 = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 14, 13, 0, tzinfo=UTC)

ENTITLEMENT_COLUMNS: frozenset[str] = frozenset({
    "principal",
    "run_id",
    "question_id",
    "proposal_id",
    "all_cited_assets_readable",
    "all_merged_members_readable",
    "retest_run_readable",
    "ownership_resolved",
})


def _load_uc_contract() -> dict[str, Any]:
    return yaml.safe_load(UC_CONTRACT.read_text(encoding="utf-8"))


def _engine_schema_map() -> dict[str, frozenset[str]]:
    """Exact table -> column-name set from `store/ddl.py` plus the governed entitlement table."""
    schema: dict[str, frozenset[str]] = {
        tbl.name: frozenset(col.name for col in tbl.columns)
        for tbl in engine_ddl.TABLES
    }
    schema["caller_entitlements"] = ENTITLEMENT_COLUMNS
    return schema


def _validate_view_schema_resolution(view_name: str, view_ddl: str, schema_map: dict[str, frozenset[str]]) -> tuple[str, ...]:
    """Parse Databricks SQL DDL and validate EVERY table and column reference against `ddl.py`."""
    parsed = sqlglot.parse_one(view_ddl, read="databricks")
    assert isinstance(parsed, exp.Create), f"{view_name}: expected CREATE VIEW statement"
    select_expr = parsed.expression
    assert isinstance(select_expr, exp.Select), f"{view_name}: expected SELECT body"

    root_scope = build_scope(select_expr)
    assert root_scope is not None
    # Post-order: resolve each CTE once. scope.sources also includes every *unused*
    # prior CTE, which must neither grant columns nor trigger recursive revisits.
    outputs = {}
    for scope in root_scope.traverse():
        body = scope.expression
        if isinstance(body, exp.Lateral):
            # Its input columns are validated by the containing SELECT below.
            outputs[scope] = tuple(scope.outer_columns)
            continue
        if isinstance(body, exp.Union):
            left, right = scope.union_scopes
            assert len(outputs[left]) == len(outputs[right])
            outputs[scope] = outputs[left]
            continue
        assert isinstance(body, exp.Select)
        sources = {}
        structs = {}
        for alias, (_, source) in scope.selected_sources.items():
            if isinstance(source, exp.Table):
                assert source.name in schema_map, f"{view_name}: unknown source table {source.name}"
                sources[alias] = schema_map[source.name]
                continue
            sources[alias] = outputs[source]
            if isinstance(source.expression, exp.Lateral):
                func = source.expression.this.this
                assert isinstance(func, exp.Anonymous) and func.name.upper() == "FROM_JSON"
                schema = exp.DataType.build(func.expressions[1].this, dialect="databricks")
                element, = schema.expressions
                if element.is_type("STRUCT"):
                    structs[source.outer_columns[-1]] = {field.name for field in element.expressions}

        for col in scope.columns:
            lam = col.find_ancestor(exp.Lambda)
            if lam and col.table in {param.name for param in lam.expressions}:
                continue
            if col.table:
                fields = sources.get(col.table, structs.get(col.table))
                assert fields is not None, f"{view_name}: unresolved table alias {col.table}"
                assert col.name in fields, f"{view_name}: column {col.sql()} does NOT exist in engine DDL"
            else:
                assert sum(col.name in fields for fields in sources.values()) == 1, (
                    f"{view_name}: unresolved or ambiguous unqualified column {col.name}"
                )

        projected = []
        for proj in body.expressions:
            if proj.is_star:
                assert proj.table in sources
                projected.extend(sources[proj.table])
            else:
                projected.append(proj.alias_or_name)
        outputs[scope] = tuple(projected)
    return outputs[root_scope]


ADMIN = "fixture-admin"
ANALYST = "fixture-analyst"
UNRESOLVED = "fixture-unresolved"


def _build_sqlite_warehouse_from_ddl() -> tuple[sqlite3.Connection, dict[str, Any]]:
    """Create every engine table directly from `store/ddl.py::TABLES` plus `caller_entitlements`."""
    conn, state = sql_adapter.warehouse()
    state.update(user=ADMIN, groups={"admins", "eval_users"})
    return conn, state


def _legacy_publication(pub: PublishedRun, *, edit_question=None) -> PublishedRun:
    """Encode historical V1 fixtures with the reader's real canonicalization and both digests.

    Apply the contradictory holdout/dispute signals *before* sealing. An edit to
    a committed row would only test digest rejection, not the redaction policy.
    """
    questions = []
    for source in pub.question_rows:
        row = dict(source)
        evidence = json.loads(row["evidence_refs_json"])
        del evidence["proposal_proofs"]
        evidence["schema_version"] = 1
        if edit_question:
            edit_question(row, evidence)
        row["evidence_refs_json"] = json.dumps(evidence, sort_keys=True)
        questions.append(row)
    address = results._publication_id(pub.policy_version, pub.input_digest, questions, pub.measure_rows, 1, [])
    qs = tuple(dict(row, publication_id=address) for row in questions)
    ms = tuple(dict(row, publication_id=address) for row in pub.measure_rows)
    digest = results._integrity_digest(
        [results._canonical_question_row(q) for q in qs], [results._canonical_measure_row(m) for m in ms], 1, [],
    )
    meta = json.loads(pub.meta_json)
    assert meta.pop("verification_proofs") == []
    meta.update(schema_version=1, integrity_digest=digest)
    return replace(pub, schema_version=1, publication_id=address, integrity_digest=digest,
                   question_rows=qs, measure_rows=ms, meta_json=json.dumps(meta, sort_keys=True))


def _seed_comprehensive_world(
    conn: sqlite3.Connection, *, publish_diagnosis: bool = True, publish_proposals: bool = True,
    edit_question=None,
) -> dict[str, str]:
    """Seed the historical V1 matrix, including a real commit with an unbound verification."""
    run_id = "11111111-1111-4111-8111-111111111111"
    retest_ok_id = "22222222-2222-4222-8222-222222222222"
    retest_uncommitted_id = "33333333-3333-4333-8333-333333333333"
    run_uncommitted_id = "44444444-4444-4444-8444-444444444444"

    rec_valid_id = make_recommendation_id(run_id, "page", "page:main.flights.defs", "missing_context")
    rec_pending_id = make_recommendation_id(run_id, "comment", "table:main.flights.ops", "missing_context")
    rec_disputed_id = make_recommendation_id(run_id, "page", "page:main.flights.q_disputed", "missing_context")
    rec_holdout_id = make_recommendation_id(run_id, "page", "page:main.flights.q_holdout_inv", "missing_context")
    rec_bm_id = make_recommendation_id(run_id, "benchmark_fix", "question:q_holdout_bm", "benchmark_fix")
    rec_orphan_id = make_recommendation_id(run_id, "page", "page:main.flights.q_main_fail", "missing_context")

    q_rows = [
        {
            "run_id": run_id,
            "question_id": "q_main_fail",
            "kind": "target",
            "question": "Total operated flights in Year 1?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 10", "expected_sources": ["table:main.flights.ops"]}),
        },
        {
            "run_id": run_id,
            "question_id": "q_secret",
            "kind": "target",
            "question": "How many restricted HR flights were operated?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 5"}),
        },
        {
            "run_id": run_id,
            "question_id": "q_incomplete",
            "kind": "target",
            "question": "Flights with errored ask?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 7"}),
        },
        {
            "run_id": run_id,
            "question_id": "q_disputed",
            "kind": "target",
            "question": "Disputed reference calculation?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 99"}),
        },
        {
            "run_id": run_id,
            "question_id": "q_holdout_bm",
            "kind": "target",
            "question": "Holdout missing ground truth?",
            "persona": "base",
            "expectations_json": json.dumps({"holdout": True}),
        },
        {
            "run_id": run_id,
            "question_id": "q_holdout_inv",
            "kind": "target",
            "question": "Holdout failed answer?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 3", "holdout": True}),
        },
        {
            "run_id": run_id,
            "question_id": "q_unreadable",
            "kind": "target",
            "question": "Unreadable pinned expectations?",
            "persona": "base",
            "expectations_json": "{invalid",
        },
    ]

    scores = [
        # q_main_fail (base): answer fail + citation fail + multi-turn conversation fail (turn=2 -> proves turn -> turn_num)
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, check_id="citation_match", outcome="fail", reason="missing_source", grader_kind="exact"),
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, check_id="conversation", outcome="fail", reason="wrong_turn", grader_kind="ai", evidence={"verdict": "fail", "wrong_turns": [2]}),
        Score(run_id=run_id, question_id="q_main_fail", repeat=1, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
        # q_main_fail (persona:exec): PASS (proves persona separation!)
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, persona="exec", check_id="persona_outcome", outcome="pass", grader_kind="exact"),
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, persona="exec", check_id="rows_match", outcome="pass", grader_kind="exact"),
        Score(run_id=run_id, question_id="q_main_fail", repeat=0, persona="exec", check_id="citation_match", outcome="pass", grader_kind="exact"),
        # q_secret (base): pass
        Score(run_id=run_id, question_id="q_secret", repeat=0, check_id="rows_match", outcome="pass", grader_kind="exact"),
        # q_incomplete (base): not_evaluable due to ask failure
        Score(run_id=run_id, question_id="q_incomplete", repeat=0, check_id="rows_match", outcome="not_evaluable", reason="ask_failed", grader_kind="exact"),
        # q_disputed (base): rows_match fail + verified reference_wrong@5 (genie_one_correct -> review_expectation dispute!)
        Score(run_id=run_id, question_id="q_disputed", repeat=0, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
        Score(
            run_id=run_id,
            question_id="q_disputed",
            repeat=1,
            check_id="rows_match",
            outcome="fail",
            reason="rows_differ",
            grader_kind="exact",
            trace_id="trace-disp-1",
        ),
        Score(
            run_id=run_id,
            question_id="q_disputed",
            repeat=1,
            check_id="reference_wrong",
            outcome=judged_outcome("reference_wrong", pick="genie_one_correct"),
            grader_kind="ai",
            grader_ref=REVIEW_REF,
            trace_id="trace-disp-1",
            evidence={
                "pick": "genie_one_correct",
                "prompt": REVIEW_REF,
                "prompt_hash": REVIEW_HASH,
                "rows_match": "rows_differ",
                "schema_version": 1,
            },
        ),
        # q_holdout_bm (base): missing ground truth (improve_benchmark) + groundedness fail (investigate)
        Score(run_id=run_id, question_id="q_holdout_bm", repeat=0, check_id="groundedness", outcome="fail", reason="unsupported_claim", grader_kind="ai"),
        # q_holdout_inv (base): failed answer (investigate only)
        Score(run_id=run_id, question_id="q_holdout_inv", repeat=0, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
    ]

    sec_cols = [Column(name="cnt", type_text="BIGINT")]
    observations = [
        Observation(run_id=run_id, question_id="q_main_fail", repeat=1, identity="app", status="completed", polls=1, final_answer="12", asked_at=T0),
        Observation(run_id=run_id, question_id="q_main_fail", repeat=1, persona="exec", identity="app", status="completed", polls=1, final_answer="10", asked_at=T0),
        # q_secret (base): pass + headline mismatch on repeat 1 (proves repeat -> repeat_num and answer_passed -> 1!)
        Observation(
            run_id=run_id,
            question_id="q_secret",
            repeat=1,
            identity="app",
            status="completed",
            polls=1,
            trace_id="trace-sec-1",
            trace_status="ok",
            final_answer="999",
            result=[
                QueryResult(
                    item_id="qr-1",
                    columns=sec_cols,
                    row_count=1,
                    rows_sample=[[5]],
                    rows_hash=rows_hash([c.model_dump() for c in sec_cols], [[5]]),
                )
            ],
            asked_at=T0,
        ),
        Observation(
            run_id=run_id,
            question_id="q_incomplete",
            repeat=1,
            identity="app",
            status="failed",
            polls=1,
            error=ObservationError(code="timeout", message="timed out", retryable=True),
            asked_at=T0,
        ),
        Observation(
            run_id=run_id,
            question_id="q_disputed",
            repeat=1,
            identity="app",
            status="completed",
            polls=1,
            final_answer="100",
            trace_id="trace-disp-1",
            trace_status="ok",
            asked_at=T0,
        ),
        Observation(run_id=run_id, question_id="q_holdout_bm", repeat=1, identity="app", status="completed", polls=1, final_answer="42", asked_at=T0),
        Observation(run_id=run_id, question_id="q_holdout_inv", repeat=1, identity="app", status="completed", polls=1, final_answer="9", asked_at=T0),
    ]

    diagnoses = [
        Diagnosis(
            run_id=run_id,
            question_id="q_main_fail",
            step=2,
            category="missing_context",
            asset_ref="table:main.flights.ops",
            owner_role="curator",
            reason="missing_table_context",
            confidence="exact",
            provisional=False,
            inconsistent=False,
            secondary=[],
        ),
    ]

    recs = [
        Recommendation(
            recommendation_id=rec_valid_id,
            run_id=run_id,
            lever="page",
            action="update_page",
            category="missing_context",
            target_ref="page:main.flights.defs",
            owner_role="curator",
            owner_ref="data-curators",
            proposed_content="# Clarify Year 1 flights",
            evidence=Evidence(category="missing_context", step=2, question_ids=["q_main_fail"], items=[]),
            expected_effect=ExpectedEffect(question_ids=["q_main_fail"], summary="Fixes Year 1 flight count."),
            prerequisites=Prerequisites(items=[]),
            reach="asset",
            confidence="Likely",
            verification_status="pending",
        ),
        Recommendation(
            recommendation_id=rec_pending_id,
            run_id=run_id,
            lever="comment",
            action="add_comment",
            category="missing_context",
            target_ref="table:main.flights.ops",
            owner_role="source_owner",
            owner_ref="flights-owners",
            proposed_content="COMMENT ON TABLE main.flights.ops IS 'Operated flights exclude cancellations.';",
            evidence=Evidence(category="missing_context", step=2, question_ids=["q_main_fail"], items=[]),
            expected_effect=ExpectedEffect(question_ids=["q_main_fail"], summary="Clarifies operated flights."),
            prerequisites=Prerequisites(items=[]),
            reach="asset",
            confidence="Possible",
            verification_status="pending",
        ),
        Recommendation(
            recommendation_id=rec_bm_id,
            run_id=run_id,
            lever="benchmark_fix",
            action="fix_reference",
            category="benchmark_fix",
            target_ref="question:q_holdout_bm",
            owner_role="question_set_author",
            owner_ref="eval-owners",
            proposed_content="Add reference SQL.",
            evidence=Evidence(category="benchmark_fix", step=1, question_ids=["q_holdout_bm"], items=[]),
            expected_effect=ExpectedEffect(question_ids=["q_holdout_bm"], summary="Fixes benchmark item."),
            prerequisites=Prerequisites(items=[]),
            reach="asset",
            confidence="Likely",
            verification_status="pending",
        ),
    ]

    run = {
        "run_id": run_id,
        "scope": "flights",
        "question_set_ref": "flights_set",
        "question_set_version": "3",
        "status": "partial",
        "phase": "publish",
        "triggered_by": "owner@example.com",
        "eval_identity": "app",
        "repeats": 1,
        "config_json": json.dumps({}),
        "started_at": T0,
        "finished_at": T0,
        "scope_id": "flights-scope",
        "scope_version": 2,
        "benchmark_version": 3,
        "publication_required_version": 1,
    }
    pub = _legacy_publication(build_publication(
        run=run, questions=q_rows, scores=scores, observations=observations,
        diagnoses=diagnoses if publish_diagnosis else [],
        recommendations=recs if publish_proposals else [],
        published_at=T0, status="partial",
    ), edit_question=edit_question)

    retest = dict(run, run_id=retest_ok_id, started_at=T1, finished_at=T1, status="succeeded")
    after = _legacy_publication(build_publication(
        run=retest, questions=[dict(q_rows[0], run_id=retest_ok_id)],
        observations=[Observation(run_id=retest_ok_id, question_id="q_main_fail", repeat=1,
                                  identity="app", status="completed", polls=1, final_answer="10", asked_at=T1)],
        scores=[Score(run_id=retest_ok_id, question_id="q_main_fail", repeat=0,
                      check_id="rows_match", outcome="pass", grader_kind="exact")],
        diagnoses=[], recommendations=[], published_at=T1, status="succeeded",
    ))
    for header, batch in ((run, pub), (retest, after)):
        marker = dict(header, publication_id=batch.publication_id, publication_meta_json=batch.meta_json)
        assert results.verify_publication_integrity(marker, batch.question_rows, batch.measure_rows) == (True, None)
        _insert_row(conn, "runs", marker)
        for row in batch.question_rows:
            _insert_row(conn, "question_evaluation_results", row)
        for row in batch.measure_rows:
            _insert_row(conn, "run_evaluation_results", row)

    # Uncommitted retest run (publication_id IS NULL!)
    _insert_row(conn, "runs", {
        "run_id": retest_uncommitted_id,
        "scope": "flights",
        "question_set_ref": "flights_set",
        "question_set_version": "3",
        "status": "succeeded",
        "phase": "publish",
        "triggered_by": "owner@example.com",
        "eval_identity": "app",
        "repeats": 1,
        "config_json": json.dumps({}),
        "started_at": T1,
        "finished_at": T1,
        "scope_id": "flights-scope",
        "scope_version": 2,
        "benchmark_version": 3,
        "publication_required_version": 1,
        "publication_id": None,
        "publication_meta_json": None,
    })

    # Uncommitted regular run (publication_id IS NULL -> MUST NEVER appear in any view!)
    _insert_row(conn, "runs", {
        "run_id": run_uncommitted_id,
        "scope": "flights",
        "question_set_ref": "flights_set",
        "question_set_version": "3",
        "status": "succeeded",
        "phase": "publish",
        "triggered_by": "owner@example.com",
        "eval_identity": "app",
        "repeats": 1,
        "config_json": json.dumps({}),
        "started_at": T0,
        "finished_at": T0,
        "scope_id": "flights-scope",
        "scope_version": 2,
        "benchmark_version": 3,
        "publication_required_version": 1,
        "publication_id": None,
        "publication_meta_json": None,
    })

    # Stage superseded and uncommitted rows alongside both commits.
    for qr in pub.question_rows:
        _insert_row(conn, "question_evaluation_results", dict(qr) | {"publication_id": "stale-pub-999"})
        _insert_row(conn, "question_evaluation_results", dict(qr) | {"run_id": run_uncommitted_id, "publication_id": "uncommitted-pub"})

    for mr in pub.measure_rows:
        _insert_row(conn, "run_evaluation_results", dict(mr) | {"publication_id": "stale-pub-999"})
        _insert_row(conn, "run_evaluation_results", dict(mr) | {"run_id": run_uncommitted_id, "publication_id": "uncommitted-pub"})

    # Insert recommendations: valid, pending, benchmark_fix, PLUS disputed/holdout/orphan traps!
    for rec in recs:
        _insert_row(conn, "recommendations", rec.to_row())
    for trap_id, target_q in (
        (rec_disputed_id, "q_disputed"),
        (rec_holdout_id, "q_holdout_inv"),
        (rec_orphan_id, "q_main_fail"),
    ):
        _insert_row(
            conn,
            "recommendations",
            Recommendation(
                recommendation_id=trap_id,
                run_id=run_id,
                lever="page",
                action="update_page",
                category="missing_context",
                target_ref=f"page:main.flights.{target_q}",
                owner_role="curator",
                owner_ref="data-curators",
                proposed_content="# Should be excluded",
                evidence=Evidence(category="missing_context", step=2, question_ids=[target_q], items=[]),
                expected_effect=ExpectedEffect(question_ids=[target_q], summary="Excluded proposal."),
                prerequisites=Prerequisites(items=[]),
                reach="asset",
                confidence="Likely",
                verification_status="pending",
            ).to_row(),
        )

    # Fix applications & verifications
    _insert_row(conn, "fix_applications", {
        "recommendation_id": rec_valid_id,
        "applied_by": "owner@example.com",
        "applied_at": T0,
        "before_run_id": run_id,
        "proposal_hash": "hash-1",
    })
    _insert_row(conn, "fix_applications", {
        "recommendation_id": rec_pending_id,
        "applied_by": "owner@example.com",
        "applied_at": T0,
        "before_run_id": run_id,
        "proposal_hash": "hash-2",
    })
    # The retest has a pointer but the verification itself is not revision-bound.
    _insert_row(conn, "verifications", {
        "recommendation_id": rec_valid_id,
        "retest_run_id": retest_ok_id,
        "before_run_id": run_id,
        "improved": 1,
        "regressed": 0,
        "changed": 1,
        "p_value": 0.03,
        "must_never_break_breaks": json.dumps({"schema_version": 1, "question_ids": [], "status": "checked", "unproven_ids": []}),
        "result": "verified",
        "verified_at": T1,
        "detail_json": None,
    })
    # Uncommitted verification for rec_pending_id -> MUST NOT leak as verified!
    _insert_row(conn, "verifications", {
        "recommendation_id": rec_pending_id,
        "retest_run_id": retest_uncommitted_id,
        "before_run_id": run_id,
        "improved": 1,
        "regressed": 0,
        "changed": 1,
        "p_value": 0.01,
        "must_never_break_breaks": json.dumps({"schema_version": 1, "question_ids": [], "status": "checked", "unproven_ids": []}),
        "result": "verified",
        "verified_at": T1,
        "detail_json": None,
    })

    # Entitlements for three distinct principals:
    # 1. Full entitlements across all questions, proposals, and retests
    _insert_row(conn, "caller_entitlements", {
        "principal": ADMIN, "run_id": retest_ok_id, "question_id": "q_main_fail",
        "all_cited_assets_readable": 1, "all_merged_members_readable": 1,
        "retest_run_readable": 1, "ownership_resolved": 1,
    })
    all_qids = [q["question_id"] for q in q_rows]
    for qid in all_qids:
        _insert_row(conn, "caller_entitlements", {
            "principal": ADMIN,
            "run_id": run_id,
            "question_id": qid,
            "proposal_id": None,
            "all_cited_assets_readable": 1,
            "all_merged_members_readable": 1,
            "retest_run_readable": 1,
            "ownership_resolved": 1,
        })
    for pid in (rec_valid_id, rec_pending_id, rec_disputed_id, rec_holdout_id, rec_bm_id, rec_orphan_id):
        _insert_row(conn, "caller_entitlements", {
            "principal": ADMIN,
            "run_id": run_id,
            "question_id": None,
            "proposal_id": pid,
            "all_cited_assets_readable": 1,
            "all_merged_members_readable": 1,
            "retest_run_readable": 1,
            "ownership_resolved": 1,
        })

    # 2. The analyst cannot read `q_secret` or `retest_ok_id`.
    for qid in all_qids:
        if qid == "q_secret":
            continue
        _insert_row(conn, "caller_entitlements", {
            "principal": ANALYST,
            "run_id": run_id,
            "question_id": qid,
            "proposal_id": None,
            "all_cited_assets_readable": 1,
            "all_merged_members_readable": 1,
            "retest_run_readable": 0,
            "ownership_resolved": 1,
        })
    _insert_row(conn, "caller_entitlements", {
        "principal": ANALYST,
        "run_id": run_id,
        "question_id": None,
        "proposal_id": rec_valid_id,
        "all_cited_assets_readable": 1,
        "all_merged_members_readable": 1,
        "retest_run_readable": 0,  # denied retest run -> comparison pair MUST be hidden!
        "ownership_resolved": 1,
    })
    _insert_row(conn, "caller_entitlements", {
        "principal": ANALYST,
        "run_id": run_id,
        "question_id": None,
        "proposal_id": rec_pending_id,
        "all_cited_assets_readable": 1,
        "all_merged_members_readable": 1,
        "retest_run_readable": 0,  # no committed retest -> applied_pending_retest IS visible!
        "ownership_resolved": 1,
    })

    # 3. Unresolved ownership (fail closed)
    for qid in all_qids:
        _insert_row(conn, "caller_entitlements", {
            "principal": UNRESOLVED,
            "run_id": run_id,
            "question_id": qid,
            "proposal_id": None,
            "all_cited_assets_readable": 1,
            "all_merged_members_readable": 1,
            "retest_run_readable": 1,
            "ownership_resolved": 0,
        })

    conn.commit()
    return {
        "run_id": run_id,
        "pub_id": pub.publication_id,
        "retest_ok_id": retest_ok_id,
        "retest_pub_id": after.publication_id,
        "rec_valid_id": rec_valid_id,
        "rec_pending_id": rec_pending_id,
        "rec_disputed_id": rec_disputed_id,
        "rec_holdout_id": rec_holdout_id,
        "rec_bm_id": rec_bm_id,
        "rec_orphan_id": rec_orphan_id,
    }


def _query_view(conn: sqlite3.Connection, select_sql: str) -> list[dict[str, Any]]:
    cur = conn.execute(select_sql)
    return [dict(r) for r in cur.fetchall()]


# ---------------------------------------------------------------------------
# 1. Contract & Guardrail Tests
# ---------------------------------------------------------------------------


def test_uc_contract_declares_separate_advisor_serving_schema() -> None:
    uc = _load_uc_contract()
    assert uc["version"] == "1.94"
    verdicts = next(t for t in uc["tables"] if t["name"] == "verifications")
    assert verdicts["primary_key"] == ["recommendation_id", "retest_run_id", "publication_id"]
    assert verdicts["key_nulls"] == {"publication_id": "legacy"}
    assert uc["publication_v2"]["run_metadata"]["output_version"] == 1
    assert uc["publication_v2"]["schema_version"] == 2
    evidence = uc["publication_v2"]["question_evidence"]
    assert evidence["column"] == "question_evaluation_results.evidence_refs_json"
    assert evidence["asker_hash"]
    srv = uc["advisor_serving_schema"]
    assert srv["separate_from_engine"] is True
    assert srv["default_schema"] != "genie_one_eval"
    assert srv["caller_identity_mode"] == "viewer_obo_only"

    contract_forbidden = set(srv["forbidden_columns"])
    assert contract_forbidden == set(FORBIDDEN_ADVISOR_COLUMNS)

    views = {v["name"]: v for v in srv["views"]}
    assert tuple(views.keys()) == ADVISOR_VIEW_NAMES
    for name, expected_cols in VIEW_COLUMNS.items():
        assert tuple(views[name]["columns"]) == expected_cols
        assert "asker_hash" not in expected_cols
        assert set(expected_cols).isdisjoint(FORBIDDEN_ADVISOR_COLUMNS)


def test_ddl_builder_enforces_separate_serving_schema_and_safe_identifiers() -> None:
    with pytest.raises(ValueError, match="separate_serving_schema_required"):
        build_advisor_view_ddls(
            engine_catalog="main",
            engine_schema="genie_one_eval",
            serving_catalog="main",
            serving_schema="genie_one_eval",
        )

    with pytest.raises(ValueError, match="unsafe_identifier"):
        build_advisor_view_ddls(
            engine_catalog="main; DROP TABLE runs",
            engine_schema="genie_one_eval",
            serving_catalog="main",
            serving_schema="genie_one_eval_advisor",
        )


# ---------------------------------------------------------------------------
# 2. Strict Databricks-Dialect AST Schema-Resolution Tests Against real ddl.py
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "entitlement_table",
    [None, "main.genie_one_eval_advisor.caller_entitlements"],
)
def test_all_four_advisor_views_resolve_every_table_and_column_against_real_engine_ddl(
    entitlement_table: str | None,
) -> None:
    """Every source table & column referenced by all 4 generated views MUST exist in `store/ddl.py`."""
    schema_map = _engine_schema_map()
    ddls = build_advisor_view_ddls(
        engine_catalog="main",
        engine_schema="genie_one_eval",
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        access_group="eval_users",
        entitlement_table=entitlement_table,
    )
    assert tuple(ddls.keys()) == ADVISOR_VIEW_NAMES
    for name, sql in ddls.items():
        out_cols = _validate_view_schema_resolution(name, sql, schema_map)
        assert out_cols == VIEW_COLUMNS[name], f"{name}: projected columns drifted from contract"
        assert set(out_cols).isdisjoint(FORBIDDEN_ADVISOR_COLUMNS)


def test_schema_resolution_validator_rejects_nonexistent_columns_non_vacuously() -> None:
    """Prove the AST validator catches the exact nonexistent columns from the independent review."""
    schema_map = _engine_schema_map()
    bad_ddl = (
        "CREATE OR REPLACE VIEW `main`.`genie_one_eval_advisor`.`advisor_run_measures` AS "
        "SELECT m.total_questions, m.value_ratio, m.incomplete_count "
        "FROM `main`.`genie_one_eval`.`run_evaluation_results` m"
    )
    with pytest.raises(AssertionError, match="does NOT exist in engine DDL"):
        _validate_view_schema_resolution("advisor_run_measures", bad_ddl, schema_map)
    # A CTE star cannot supply a missing input column, and exploded struct
    # members must resolve against their own FROM_JSON schema.
    bad_nested = (
        "CREATE VIEW bad AS WITH base AS (SELECT q.* FROM question_evaluation_results q) "
        "SELECT b.question_id, f.missing FROM base b "
        "LATERAL VIEW POSEXPLODE(FROM_JSON(b.findings_json, 'ARRAY<STRUCT<code:STRING>>')) t AS pos, f"
    )
    for sql in (bad_nested, bad_nested.replace("f.missing", "b.missing")):
        with pytest.raises(AssertionError, match="missing does NOT exist in engine DDL"):
            _validate_view_schema_resolution("bad", sql, schema_map)


# ---------------------------------------------------------------------------
# 3. Executable Query Tests of ALL FOUR ACTUAL GENERATED VIEWS in SQLite
# ---------------------------------------------------------------------------


@cache
def _advisor_query(view: str) -> str:
    ddls = build_advisor_view_ddls(
        engine_catalog="main", engine_schema="genie_one_eval", serving_catalog="main",
        access_group="eval_users", entitlement_table="main.genie_one_eval_advisor.caller_entitlements",
    )
    return _databricks_view_to_sqlite_select(ddls[view])


@pytest.mark.parametrize(("status", "version"), [("running", 1), ("cancelled", 1), ("succeeded", 2)])
def test_advisor_views_do_not_promote_an_unfinished_or_unsupported_batch(status, version):
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    queries = [_advisor_query(view) for view in ("advisor_run_measures", "advisor_question_results",
                                                  "advisor_review_findings", "advisor_fix_outcomes")]
    assert all(_query_view(conn, sql) for sql in queries)
    conn.execute("UPDATE runs SET status=?, publication_required_version=? WHERE run_id IN (?, ?)",
                 (status, version, ids["run_id"], ids["retest_ok_id"]))
    assert [len(_query_view(conn, sql)) for sql in queries] == [0, 0, 0, 0]
    if version == 2:
        # 2 on a V1 batch is a mismatched marker; 3 is an unknown version.
        conn.execute("UPDATE runs SET publication_required_version=3")
        assert [len(_query_view(conn, sql)) for sql in queries] == [0, 0, 0, 0]


def test_excluded_holdout_marker_alone_still_hides_answer_and_investigation():
    def clear_flag(row, evidence):
        if row["question_id"] == "q_holdout_inv":
            assert row["inclusion_reason"] == "excluded_holdout"
            row["held_out"] = False

    conn, _ = _build_sqlite_warehouse_from_ddl()
    _seed_comprehensive_world(conn, edit_question=clear_flag)
    question = next(r for r in _query_view(conn, _advisor_query("advisor_question_results"))
                    if r["question_ref"] == "q_holdout_inv")
    assert question["is_holdout"] and question["answer_verdict"] is None and question["review_reason_count"] is None
    assert not any(r["question_ref"] == "q_holdout_inv"
                   for r in _query_view(conn, _advisor_query("advisor_review_findings")))


@pytest.mark.parametrize(("diagnosed", "proposed"), [(True, False), (False, True)])
def test_placed_diagnosis_is_published_per_asker_independently_of_proposals(diagnosed, proposed):
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn, publish_diagnosis=diagnosed, publish_proposals=proposed)
    evidence, proposals = conn.execute(
        "SELECT evidence_refs_json, proposal_ids_json FROM question_evaluation_results "
        "WHERE publication_id=? AND question_id='q_main_fail' AND asker_ref='base'", (ids["pub_id"],),
    ).fetchone()
    assert json.loads(evidence)["diagnosis_category"] == ("missing_context" if diagnosed else None)
    assert bool(json.loads(proposals)) is proposed

    rows = _query_view(conn, _advisor_query("advisor_question_results"))
    flags = [(r["asker_ref"], r["has_placed_diagnosis"]) for r in rows
             if r["question_ref"] == "q_main_fail" and r["run_ref"] == ids["run_id"]]
    assert sorted(flags) == [("base", diagnosed), ("persona:exec", False)]


def test_placed_diagnosis_requires_a_known_category_and_no_holdout_or_dispute():
    # Supply positive diagnosis evidence even on protected rows. Test each dispute signal alone.
    def protected_evidence(row, evidence):
        if row["question_id"] in ("q_holdout_inv", "q_disputed"):
            evidence["diagnosis_category"] = "missing_context"
            row["no_proposal_reason"] = None
        if row["question_id"] == "q_main_fail" and row["asker_ref"] == "base":
            assert evidence["diagnosis_category"] == "missing_context"
            row["no_proposal_reason"] = "disputed_reference"

    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn, edit_question=protected_evidence)
    query = _advisor_query("advisor_question_results")
    protected = {"q_main_fail", "q_holdout_inv", "q_disputed"}
    flags = {
        r["question_ref"]: r["has_placed_diagnosis"] for r in _query_view(conn, query)
        if r["run_ref"] == ids["run_id"] and r["asker_ref"] == "base" and r["question_ref"] in protected
    }
    assert flags == dict.fromkeys(protected, 0)

    def unknown_category(row, evidence):
        protected_evidence(row, evidence)
        if row["question_id"] == "q_main_fail" and row["asker_ref"] == "base":
            row["no_proposal_reason"] = None
            evidence["diagnosis_category"] = "unknown_category"

    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn, edit_question=unknown_category)
    rows = _query_view(conn, query)
    assert any(r["run_ref"] == ids["run_id"] and r["question_ref"] == "q_main_fail" and r["asker_ref"] == "base" for r in rows)
    assert all(r["has_placed_diagnosis"] == 0 for r in rows)


def test_unreadable_input_is_visible_but_not_an_overall_member():
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    (members_json,) = conn.execute(
        "SELECT member_question_ids_json FROM run_evaluation_results WHERE publication_id=? "
        "AND cohort='overall' AND measure_id='answer_accuracy' AND asker_ref='base'", (ids["pub_id"],),
    ).fetchone()
    members = json.loads(members_json)
    rows = [r for r in _query_view(conn, _advisor_query("advisor_question_results")) if r["run_ref"] == ids["run_id"]]
    (unreadable,) = [r for r in rows if r["question_ref"] == "q_unreadable"]
    assert unreadable["not_evaluable_reason"] == "unreadable_input"
    assert "q_unreadable" not in members
    assert sorted(r["question_ref"] for r in rows if r["cohort"] == "overall") == sorted(members)
    assert unreadable["cohort"] is None


@pytest.mark.parametrize("other_baseline", ["run_id", "retest_ok_id", None])
def test_latest_application_ties_require_one_unambiguous_baseline(other_baseline):
    conn, state = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    state.update(user=ANALYST, groups={"eval_users"})
    query = _advisor_query("advisor_fix_outcomes")
    (pending,) = _query_view(conn, query)
    assert pending["proposal_ref"] == ids["rec_pending_id"]
    assert pending["outcome_status"] == "applied_pending_retest"
    application = {
        "recommendation_id": ids["rec_pending_id"], "applied_by": ANALYST,
        "applied_at": T0, "before_run_id": ids[other_baseline] if other_baseline else None,
    }
    _insert_row(conn, "fix_applications", application)
    assert _query_view(conn, query) == ([pending] if other_baseline == "run_id" else [])

    # Superseded conflicts don't veto the next unambiguous application. Access still applies.
    _insert_row(conn, "fix_applications", application | {"applied_at": T1, "before_run_id": ids["run_id"]})
    assert _query_view(conn, query) == [pending]
    conn.execute("UPDATE caller_entitlements SET all_merged_members_readable=0 WHERE principal=?", (state["user"],))
    assert _query_view(conn, query) == []


@pytest.mark.parametrize("status", ["succeeded", "partial", "queued", "running", "failed", "cancelled", "complete", None])
def test_fix_outcomes_require_a_finished_baseline_and_never_relabel_a_committed_retest(status):
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    query = _advisor_query("advisor_fix_outcomes")
    conn.execute("UPDATE runs SET status=? WHERE run_id=?", (status, ids["retest_ok_id"]))
    (pending,) = _query_view(conn, query)
    assert pending["proposal_ref"] == ids["rec_pending_id"]
    assert pending["outcome_status"] == "applied_pending_retest"
    assert pending["retest_run_ref"] is None and pending["retest_publication_ref"] is None

    conn.execute("UPDATE runs SET status=? WHERE run_id=?", (status, ids["run_id"]))
    eligible = status in ("succeeded", "partial")
    assert _query_view(conn, query) == ([pending] if eligible else [])
    conn.execute("DELETE FROM fix_applications WHERE recommendation_id=?", (ids["rec_pending_id"],))
    assert _query_view(conn, query) == ([pending | {"outcome_status": "proposed"}] if eligible else [])


@pytest.mark.parametrize("replacement", [False, True])
def test_unbound_verification_never_inherits_the_current_retest_revision(replacement):
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    ddl = build_advisor_view_ddls(
        engine_catalog="main", engine_schema="genie_one_eval",
        serving_catalog="main", serving_schema="genie_one_eval_advisor", access_group="eval_users",
        entitlement_table="main.genie_one_eval_advisor.caller_entitlements",
    )["advisor_fix_outcomes"]
    if replacement:
        conn.execute("UPDATE runs SET publication_id=? WHERE run_id=?", ("unrelated-revision", ids["retest_ok_id"]))
    (verified,) = conn.execute(
        "SELECT result FROM verifications WHERE retest_run_id=?", (ids["retest_ok_id"],),
    ).fetchone()
    assert verified == "verified"
    rows = _query_view(conn, _databricks_view_to_sqlite_select(ddl))
    assert [r["proposal_ref"] for r in rows] == [ids["rec_pending_id"]]
    assert all(r["retest_run_ref"] is None and r["improved"] is None for r in rows)
    for view in _load_uc_contract()["views"]:
        conn.execute(f'CREATE VIEW "{view["name"]}" AS {sql_adapter.sqlite_select(view["sql"])}')
    logical, = _query_view(conn, "SELECT * FROM eval_fix_outcomes")
    assert logical["proposal_ref"] == ids["rec_pending_id"]
    assert logical["outcome_status"] == "applied_pending_retest"
    assert all(logical[k] is None for k in (
        "retest_run_ref", "retest_publication_ref", "improved", "regressed", "changed", "p_value",
        "verified_at", "detail_json", "proposal_hash", "action", "owner_role", "target_ref",
    ))


@pytest.mark.parametrize("baseline", ["retest_ok_id", None])
def test_pending_application_cannot_borrow_another_baseline(baseline):
    conn, _ = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)
    ddl = build_advisor_view_ddls(
        engine_catalog="main", engine_schema="genie_one_eval",
        serving_catalog="main", serving_schema="genie_one_eval_advisor", access_group="eval_users",
    )["advisor_fix_outcomes"]
    query = _databricks_view_to_sqlite_select(ddl)
    assert ids["rec_pending_id"] in {r["proposal_ref"] for r in _query_view(conn, query)}
    before = _query_view(conn, query)
    conn.execute("UPDATE recommendations SET action='late substitution', owner_role='late owner' "
                 "WHERE recommendation_id=?", (ids["rec_pending_id"],))
    assert _query_view(conn, query) == before
    conn.execute("UPDATE fix_applications SET before_run_id=? WHERE recommendation_id=?",
                 (ids[baseline] if baseline else None, ids["rec_pending_id"]))
    assert ids["rec_pending_id"] not in {r["proposal_ref"] for r in _query_view(conn, query)}


def test_executable_all_four_advisor_views_visibility_holdout_disputes_incomplete_persona_and_retest() -> None:
    """Execute the ACTUAL generated SQL of all 4 views against real `ddl.py` schemas & `build_publication` rows."""
    conn, state = _build_sqlite_warehouse_from_ddl()
    ids = _seed_comprehensive_world(conn)

    ddls = build_advisor_view_ddls(
        engine_catalog="main",
        engine_schema="genie_one_eval",
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        access_group="eval_users",
        entitlement_table="main.genie_one_eval_advisor.caller_entitlements",
    )
    queries = {name: _databricks_view_to_sqlite_select(sql) for name, sql in ddls.items()}

    # ── A. Admin / full entitlement viewer ────────────────────────────────────
    state["user"] = ADMIN
    state["groups"] = {"admins", "eval_users"}

    measures = _query_view(conn, queries["advisor_run_measures"])
    questions = _query_view(conn, queries["advisor_question_results"])
    findings = _query_view(conn, queries["advisor_review_findings"])
    fixes = _query_view(conn, queries["advisor_fix_outcomes"])

    # Only committed run & committed publication_id appear across all 4 views (zero stale or uncommitted rows!)
    committed = {(ids["run_id"], ids["pub_id"]), (ids["retest_ok_id"], ids["retest_pub_id"])}
    for rows in (measures, questions):
        assert {(r["run_ref"], r["publication_ref"]) for r in rows} == committed
    assert [(q["question_ref"], q["answer_verdict"]) for q in questions if q["run_ref"] == ids["retest_ok_id"]] == [
        ("q_main_fail", "pass"),
    ]
    measures = [r for r in measures if r["run_ref"] == ids["run_id"]]
    questions = [r for r in questions if r["run_ref"] == ids["run_id"]]
    assert {r["run_ref"] for r in findings} == {ids["run_id"]}
    assert {r["publication_ref"] for r in findings} == {ids["pub_id"]}

    # 1. advisor_run_measures: base overall accuracy + known_incomplete_count + persona separation!
    base_overall = next(
        m for m in measures
        if m["asker_ref"] == "base" and m["cohort"] == "overall" and m["measure_id"] == "answer_accuracy"
    )
    # Main non-holdout base questions: q_main_fail (fail), q_secret (pass), q_incomplete (incomplete/null), q_disputed (fail)
    # -> numerator=1, denominator=3, total_questions=4, known_incomplete_count=1
    assert base_overall["restricted_member_present"] == 0
    assert base_overall["status"] == "computed"
    assert base_overall["numerator"] == 1
    assert base_overall["denominator"] == 3
    assert base_overall["total_questions"] == 4
    assert abs(base_overall["value_ratio"] - (1 / 3)) < 1e-9
    assert base_overall["known_incomplete_count"] == 1

    # Persona separation: persona:exec measure has its OWN isolated 1/1 = 1.0 count, known_incomplete_count = 0!
    exec_acc = next(
        m for m in measures
        if m["asker_ref"] == "persona:exec" and m["measure_id"] == "answer_accuracy"
    )
    assert exec_acc["status"] == "computed"
    assert exec_acc["numerator"] == 1
    assert exec_acc["denominator"] == 1
    assert exec_acc["total_questions"] == 1
    assert exec_acc["value_ratio"] == 1.0
    assert exec_acc["known_incomplete_count"] == 0

    # 2. advisor_question_results: holdout redaction, dispute detection, incomplete evidence, placed diagnosis, persona!
    q_by_key = {(q["question_ref"], q["asker_ref"]): q for q in questions}
    assert ("q_main_fail", "base") in q_by_key
    assert ("q_main_fail", "persona:exec") in q_by_key
    assert q_by_key[("q_main_fail", "base")]["answer_verdict"] == "fail"
    assert q_by_key[("q_main_fail", "base")]["has_placed_diagnosis"] == 1
    assert q_by_key[("q_main_fail", "base")]["is_disputed"] == 0
    assert q_by_key[("q_main_fail", "base")]["cohort"] == "overall"
    assert q_by_key[("q_main_fail", "persona:exec")]["answer_verdict"] == "pass"
    assert q_by_key[("q_main_fail", "persona:exec")]["cohort"] == "persona:exec"

    # Incomplete question: NULL answer_verdict, explicit not_evaluable_reason
    q_inc = q_by_key[("q_incomplete", "base")]
    assert q_inc["answer_verdict"] is None
    assert q_inc["not_evaluable_reason"] == "ask_failed"

    # Disputed question: derived from findings_json / no_proposal_reason -> is_disputed=1, has_placed_diagnosis=0
    q_disp = q_by_key[("q_disputed", "base")]
    assert q_disp["is_disputed"] == 1
    assert q_disp["has_placed_diagnosis"] == 0

    # Holdout isolation: NO answer_verdict / verdict_source / not_evaluable_reason / review_reason_count;
    # review_direction is 'improve_benchmark' ONLY when primary_review == 'improve_benchmark', else NULL!
    q_h_bm = q_by_key[("q_holdout_bm", "base")]
    assert q_h_bm["cohort"] == "holdout"
    assert q_h_bm["is_holdout"] == 1
    assert q_h_bm["answer_verdict"] is None
    assert q_h_bm["verdict_source"] is None
    assert q_h_bm["not_evaluable_reason"] is None
    assert q_h_bm["has_placed_diagnosis"] == 0
    assert q_h_bm["review_direction"] == "improve_benchmark"
    assert q_h_bm["review_reason_count"] is None

    q_h_inv = q_by_key[("q_holdout_inv", "base")]
    assert q_h_inv["is_holdout"] == 1
    assert q_h_inv["answer_verdict"] is None
    assert q_h_inv["review_direction"] is None
    assert q_h_inv["review_reason_count"] is None

    # 3. advisor_review_findings: exploded JSON keys (`repeat` -> `repeat_num`, `turn` -> `turn_num`),
    #    holdout & dispute filtering to `improve_benchmark` only!
    h_bm_findings = [f for f in findings if f["question_ref"] == "q_holdout_bm"]
    assert len(h_bm_findings) >= 1
    assert all(f["direction"] == "improve_benchmark" for f in h_bm_findings)
    assert all(f["check_id"] is None and f["repeat_num"] is None and f["turn_num"] is None and f["answer_passed"] is None for f in h_bm_findings)
    # q_holdout_inv has ONLY investigate findings -> ZERO rows in advisor_review_findings!
    assert [f for f in findings if f["question_ref"] == "q_holdout_inv"] == []
    # q_disputed emits ONLY improve_benchmark findings (review_expectation), NEVER investigate!
    disp_findings = [f for f in findings if f["question_ref"] == "q_disputed"]
    assert len(disp_findings) >= 1
    assert all(f["direction"] == "improve_benchmark" for f in disp_findings)
    assert any(f["code"] == "review_expectation" and f["check_id"] == "rows_match" for f in disp_findings)
    # Prove JSON key mapping `repeat` -> `repeat_num` (q_secret headline mismatch) and `turn` -> `turn_num` (q_main_fail turn 2)
    assert any(
        f["question_ref"] == "q_secret" and f["code"] == "check_headline_mismatch" and f["repeat_num"] == 1 and f["answer_passed"] == 1
        for f in findings
    )
    assert any(
        f["question_ref"] == "q_main_fail" and f["check_id"] == "conversation" and f["turn_num"] == 2
        for f in findings
    )

    # 4. advisor_fix_outcomes: proposal membership, disputed/holdout/benchmark_fix/orphan exclusion, retest commit!
    fix_by_id = {fx["proposal_ref"]: fx for fx in fixes}
    assert set(fix_by_id) == {ids["rec_pending_id"]}
    assert ids["rec_disputed_id"] not in fix_by_id
    assert ids["rec_holdout_id"] not in fix_by_id
    assert ids["rec_bm_id"] not in fix_by_id
    assert ids["rec_orphan_id"] not in fix_by_id

    # The committed run pointer cannot prove which revision was compared.
    # Without a committed comparison the application alone remains visible.
    conn.execute("SAVEPOINT staging")
    conn.execute("UPDATE runs SET publication_id=NULL WHERE run_id=?", (ids["retest_ok_id"],))
    # A torn marker is still a comparison claim; only a wholly uncommitted retest is staging.
    assert _query_view(conn, queries["advisor_fix_outcomes"]) == fixes
    conn.execute("UPDATE runs SET publication_meta_json=NULL WHERE run_id=?", (ids["retest_ok_id"],))
    staged = {r["proposal_ref"]: r for r in _query_view(conn, queries["advisor_fix_outcomes"])}
    assert set(staged) == {ids["rec_valid_id"], ids["rec_pending_id"]}
    fx_ok = staged[ids["rec_valid_id"]]
    for proposal, action in ((ids["rec_valid_id"], "update_page"), (ids["rec_pending_id"], "add_comment")):
        assert conn.execute("SELECT action FROM recommendations WHERE recommendation_id=?", (proposal,)).fetchone()[0] == action
        assert all(staged[proposal][k] is None for k in ("lever", "action_code", "owner_role", "confidence", "reach"))
    assert fx_ok["outcome_status"] == "applied_pending_retest"
    assert fx_ok["before_run_ref"] == ids["run_id"]
    assert fx_ok["before_publication_ref"] == ids["pub_id"]
    assert all(fx_ok[key] is None for key in (
        "retest_run_ref", "retest_publication_ref", "improved", "regressed", "changed", "p_value", "verified_at",
    ))
    conn.execute("ROLLBACK TO staging")
    conn.execute("RELEASE staging")

    # Uncommitted retest verification MUST NOT surface! Stays applied_pending_retest with NULL retest fields.
    fx_pend = fix_by_id[ids["rec_pending_id"]]
    assert fx_pend["action_code"] is None
    assert fx_pend["outcome_status"] == "applied_pending_retest"
    assert fx_pend["retest_run_ref"] is None
    assert fx_pend["retest_publication_ref"] is None
    assert fx_pend["improved"] is None

    # ── B. Restricted analyst: missing `q_secret` AND denied `retest_ok_id` ──
    state["user"] = ANALYST
    state["groups"] = {"eval_users"}

    a_measures = _query_view(conn, queries["advisor_run_measures"])
    a_questions = _query_view(conn, queries["advisor_question_results"])
    a_findings = _query_view(conn, queries["advisor_review_findings"])
    a_fixes = _query_view(conn, queries["advisor_fix_outcomes"])

    # q_secret is hidden from questions & findings
    assert all(q["question_ref"] != "q_secret" for q in a_questions)
    assert all(f["question_ref"] != "q_secret" for f in a_findings)

    # Base overall measure MUST emit NULLs + 'unknown_restricted' (zero subtraction leak!)
    a_base_overall = next(
        m for m in a_measures
        if m["run_ref"] == ids["run_id"] and m["asker_ref"] == "base"
        and m["cohort"] == "overall" and m["measure_id"] == "answer_accuracy"
    )
    assert a_base_overall["restricted_member_present"] == 1
    assert a_base_overall["status"] == "unknown_restricted"
    assert a_base_overall["numerator"] is None
    assert a_base_overall["denominator"] is None
    assert a_base_overall["total_questions"] is None
    assert a_base_overall["value_ratio"] is None
    assert a_base_overall["known_incomplete_count"] is None

    # persona:exec only includes q_main_fail (which analyst CAN read) -> stays computed 1/1!
    a_exec_acc = next(
        m for m in a_measures
        if m["asker_ref"] == "persona:exec" and m["measure_id"] == "answer_accuracy"
    )
    assert a_exec_acc["restricted_member_present"] == 0
    assert a_exec_acc["status"] == "computed"
    assert a_exec_acc["numerator"] == 1

    # Fix comparison pair where retest_run_readable=0 MUST be hidden; pending fix without committed retest stays visible!
    a_fix_ids = {fx["proposal_ref"] for fx in a_fixes}
    assert ids["rec_valid_id"] not in a_fix_ids
    assert a_fix_ids == {ids["rec_pending_id"]}

    # ── C. Unresolved ownership -> fail closed! ───────────────────────────────
    state["user"] = UNRESOLVED
    state["groups"] = {"eval_users"}
    assert _query_view(conn, queries["advisor_question_results"]) == []
    assert _query_view(conn, queries["advisor_review_findings"]) == []
    assert _query_view(conn, queries["advisor_fix_outcomes"]) == []
    u_measures = _query_view(conn, queries["advisor_run_measures"])
    assert all(m["status"] == "unknown_restricted" and m["numerator"] is None for m in u_measures)

    # ── D. Non-member -> zero rows across ALL FOUR views! ─────────────────────
    state["user"] = "fixture-outsider"
    state["groups"] = set()
    for name, qsql in queries.items():
        assert _query_view(conn, qsql) == [], f"{name} leaked rows to non-member"

    # ── E. Fail-closed default mode (entitlement_table=None): admin-only ──────
    default_ddls = build_advisor_view_ddls(
        engine_catalog="main",
        engine_schema="genie_one_eval",
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        access_group="eval_users",
        entitlement_table=None,
    )
    default_queries = {name: _databricks_view_to_sqlite_select(sql) for name, sql in default_ddls.items()}
    state["user"] = ANALYST
    state["groups"] = {"eval_users"}  # member, NOT admin
    assert _query_view(conn, default_queries["advisor_question_results"]) == []
    assert _query_view(conn, default_queries["advisor_review_findings"]) == []
    assert _query_view(conn, default_queries["advisor_fix_outcomes"]) == []
    assert all(m["status"] == "unknown_restricted" for m in _query_view(conn, default_queries["advisor_run_measures"]))
