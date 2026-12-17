"""Contract and SQLite logical-views parity tests for uc/genie_one_eval.yaml (Task 2A).

Verifies:
- Additive schema contract on `runs`, `question_evaluation_results`, `run_evaluation_results`
- Exact 1:1 parity between `uc/genie_one_eval.yaml` and `genie_one_eval.store.ddl`
- All 4 logical views (`eval_question_results`, `eval_run_measures`, `eval_review_findings`, `eval_fix_outcomes`)
  translated via the shared dialect adapter and executed on real `build_publication` output
- Task 2A.3 SQL acceptance query returns the exact Flight Year 1 + Year 2 authoritative decisions
- Uncommitted / orphan staged rows and uncommitted retests NEVER leak through any view
- Multiple `fix_applications` rows never cause Cartesian multiplication in `eval_fix_outcomes`
- Zero raw judge text, personal feedback, or hidden examples in published rows or views
"""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import UTC, datetime, timedelta
from importlib import import_module

import pytest
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.recommendation import (
    Evidence,
    ExpectedEffect,
    Prerequisites,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.proposal import proposal_hash
from genie_one_eval.rules.publication_proofs import (
    matches_verification,
    verification_proof,
)
from genie_one_eval.rules.published_results import (
    POLICY_VERSION,
    PUBLICATION_SCHEMA_VERSION,
    bind_verifications,
    build_publication,
    verify_publication_integrity,
)
from genie_one_eval.store.advisor_views import build_advisor_view_ddls
from genie_one_eval.store.ddl import (
    QUESTION_EVALUATION_RESULTS,
    RUN_EVALUATION_RESULTS,
    RUNS,
    TABLES,
)

from ._contracts import G1E_SRC, load_contract

sql_adapter = import_module("packages.genie-one-eval.tests.unit._advisor_sql")
_insert_row = sql_adapter.insert
REL = "uc/genie_one_eval.yaml"
PUBLISHED_AT = datetime(2026, 12, 14, 15, 30, 0, tzinfo=UTC)
REQUIRED_VIEWS = (
    "eval_question_results",
    "eval_run_measures",
    "eval_review_findings",
    "eval_fix_outcomes",
)
SQLITE_TYPES = {
    "STRING": "TEXT",
    "INT": "INTEGER",
    "BIGINT": "INTEGER",
    "DOUBLE": "REAL",
    "BOOLEAN": "INTEGER",
    "TIMESTAMP": "TEXT",
    "DATE": "TEXT",
}


@pytest.fixture(scope="module")
def contract() -> dict:
    return load_contract(REL)


def _table(contract: dict, name: str) -> dict:
    return next(t for t in contract["tables"] if t["name"] == name)


def _view(contract: dict, name: str) -> dict:
    return next(v for v in contract["views"] if v["name"] == name)


def _create_sqlite_schema(conn: sqlite3.Connection, contract: dict, table_names: tuple[str, ...]) -> None:
    sql_adapter.register(conn)
    for name in table_names:
        spec = _table(contract, name)
        cols = []
        for col in spec["columns"]:
            sqlt = SQLITE_TYPES[col["type"]]
            nn = "" if col["nullable"] else " NOT NULL"
            cols.append(f'"{col["name"]}" {sqlt}{nn}')
        pk = ", ".join(f'"{k}"' for k in spec["primary_key"])
        conn.execute(f'CREATE TABLE "{name}" ({", ".join(cols)}, PRIMARY KEY ({pk}))')
    for vname in REQUIRED_VIEWS:
        v = _view(contract, vname)
        sql = sql_adapter.sqlite_select(v["sql"])
        if "sqlite_sql" in v:
            assert v["sqlite_sql"] == sql
        conn.execute(f'CREATE VIEW "{vname}" AS {sql}')
    for name in REQUIRED_VIEWS:
        cols = conn.execute(f'SELECT * FROM "{name}" LIMIT 0').description
        assert [c[0] for c in cols] == _view(contract, name)["columns"]


def _commit(conn, run, publication):
    marker = dict(run, publication_required_version=publication.schema_version,
                  publication_id=publication.publication_id, publication_meta_json=publication.meta_json)
    assert verify_publication_integrity(marker, publication.question_rows, publication.measure_rows) == (True, None)
    _insert_row(conn, "runs", marker)
    for row in publication.question_rows:
        _insert_row(conn, "question_evaluation_results", row)
    for row in publication.measure_rows:
        _insert_row(conn, "run_evaluation_results", row)
    return marker


def _proposal(run_id, qid):
    target = f"table:main.airline.{qid}"
    diagnosis = Diagnosis(
        run_id=run_id, question_id=qid, step=2, category="missing_context", asset_ref=target,
        owner_role="source_owner", reason="missing_table_context", confidence="exact",
        provisional=False, inconsistent=False, secondary=[],
    )
    rec = Recommendation(
        recommendation_id=recommendation_id(run_id, "comment", target, diagnosis.category),
        run_id=run_id, lever="comment", action="add_comment", category=diagnosis.category,
        target_ref=target, owner_role="source_owner", owner_ref="private-fixture-owner",
        proposed_content="PRIVATE_CONTENT",
        evidence=Evidence(category=diagnosis.category, step=2, question_ids=[qid], items=[]),
        expected_effect=ExpectedEffect(question_ids=[qid], summary="Clarify flight counts."),
        prerequisites=Prerequisites(items=[]), reach="asset", confidence="Likely", verification_status="pending",
    )
    return diagnosis, rec


GROUP_CONFIG = json.dumps({
    "schema_version": 1, "eval_principal": "group:testers", "eval_principal_name": "testers",
    "asking_groups": [{"group_id": "group:testers", "group_name": "testers", "source": "chosen"}],
})


def _batch(run, qids, *, proposals=(), outcome="fail"):
    rid = run["run_id"]
    return build_publication(
        run=run, status=run["status"], published_at=run["finished_at"],
        questions=[{"run_id": rid, "question_id": q, "kind": "target", "question": "Flight count?",
                    "expectations_json": json.dumps({"reference_sql": "SELECT 1"})} for q in qids],
        scores=[Score(run_id=rid, question_id=q, repeat=0, check_id="rows_match",
                      outcome=outcome, grader_kind="exact") for q in qids],
        observations=[
            Observation(run_id=rid, question_id=q, repeat=i, identity="group:testers", run_as="testers", status="completed",
                        trace_status="ok", trace_id=f"{rid}-{q}-{i}",
                        polls=1, final_answer="1" if outcome == "pass" else "0", asked_at=run["started_at"])
            for q in qids for i in range(1, run["repeats"] + 1)
        ],
        diagnoses=[d for d, _ in proposals], recommendations=[rec for _, rec in proposals],
    )


def _baseline(conn, template, qids):
    # Separate from the acceptance run: its no-rule / absent-expectation
    # decisions cannot authorize proposals, nor can a missing base attempt.
    run = dict(template, run_id=template["run_id"] + "-fixes", eval_identity="group",
               config_json=GROUP_CONFIG,
               started_at=PUBLISHED_AT - timedelta(minutes=5), finished_at=PUBLISHED_AT)
    proposals = [_proposal(run["run_id"], q) for q in qids]
    pub = _batch(run, qids, proposals=proposals)
    header = _commit(conn, run, pub)
    records = [rec.to_row() for _, rec in proposals]
    for row in records:
        _insert_row(conn, "recommendations", row)
    return header, records


def _apply(conn, rec, minutes, actor="first-fixture-actor"):
    app = {
        "recommendation_id": rec["recommendation_id"], "before_run_id": rec["run_id"],
        "applied_at": PUBLISHED_AT + timedelta(minutes=minutes), "applied_by": actor, "proposal_hash": proposal_hash(rec),
    }
    _insert_row(conn, "fix_applications", app)
    return app


def _retest(conn, before, app, qid, rid, result, minutes, *, staged=False):
    start = PUBLISHED_AT + timedelta(minutes=minutes)
    at = start + timedelta(minutes=5)
    run = dict(before, run_id=rid, status="succeeded", started_at=start, finished_at=at,
               publication_id=None, publication_meta_json=None)
    candidate = _batch(run, [qid], outcome="pass" if result == "verified" else "fail")
    improved, regressed = int(result == "verified"), int(result == "regressed")
    row = {
        "recommendation_id": app["recommendation_id"], "before_run_id": before["run_id"], "retest_run_id": rid,
        "improved": improved, "regressed": regressed, "changed": improved + regressed, "p_value": 0.5,
        "must_never_break_breaks": '{"schema_version":1,"status":"no_set","question_ids":[],"unproven_ids":[]}',
        "result": result,
        "verified_at": at, "detail_json": '{"schema_version":1}',
    }
    proof = verification_proof(row, app, before["publication_id"])
    pub = bind_verifications(candidate, [proof])
    _insert_row(conn, "verifications", row)
    if staged:
        _insert_row(conn, "runs", dict(run, status="running", finished_at=None))
        for question in pub.question_rows:
            _insert_row(conn, "question_evaluation_results", question)
        for measure in pub.measure_rows:
            _insert_row(conn, "run_evaluation_results", measure)
    else:
        after = _commit(conn, run, pub)
        assert matches_verification(row, app, before, after)
    return pub.publication_id


# --- Schema & DDL contract checks -------------------------------------------


def test_runs_appends_nullable_publication_columns_and_matches_ddl(contract):
    runs_spec = _table(contract, "runs")
    tail = runs_spec["columns"][-3:]
    assert [(c["name"], c["type"], c["nullable"]) for c in tail] == [
        ("publication_required_version", "INT", True),
        ("publication_id", "STRING", True),
        ("publication_meta_json", "STRING", True),
    ]
    assert [(c.name, c.type, c.nullable) for c in RUNS.columns] == [
        (c["name"], c["type"], c["nullable"]) for c in runs_spec["columns"]
    ]


@pytest.mark.parametrize(
    ("name", "ddl_table", "expected_pk"),
    [
        (
            "question_evaluation_results",
            QUESTION_EVALUATION_RESULTS,
            ["run_id", "publication_id", "question_id", "asker_ref"],
        ),
        (
            "run_evaluation_results",
            RUN_EVALUATION_RESULTS,
            ["run_id", "publication_id", "cohort", "asker_ref", "measure_id"],
        ),
    ],
)
def test_publication_tables_match_contract_and_ddl(contract, name, ddl_table, expected_pk):
    spec = _table(contract, name)
    assert spec["primary_key"] == expected_pk
    assert list(ddl_table.primary_key) == expected_pk
    assert [(c.name, c.type, c.nullable) for c in ddl_table.columns] == [
        (c["name"], c["type"], c["nullable"]) for c in spec["columns"]
    ]
    assert ddl_table in TABLES


def test_logical_views_contract_declares_all_four_committed_only_views(contract):
    views = contract.get("views")
    assert isinstance(views, list)
    assert [v["name"] for v in views] == list(REQUIRED_VIEWS)
    for v in views:
        assert v["kind"] == "view"
        assert v["committed_only"] is True
        assert "publication_id IS NOT NULL" in v["sql"]
        assert len(v["columns"]) >= 10


def test_store_files_contain_zero_destructive_ddl_keywords():
    store_dir = G1E_SRC / "store"
    source = "\n".join(p.read_text() for p in store_dir.rglob("*.py"))
    # Strict check: no DROP, RENAME, TRUNCATE, or CREATE OR REPLACE TABLE anywhere in P/store/*.py
    bad = re.findall(
        r"\b(DROP\s+(?:TABLE|COLUMN|SCHEMA|VOLUME)|RENAME\s+(?:TO|COLUMN)|TRUNCATE\s+TABLE|"
        r"CREATE\s+OR\s+REPLACE\s+TABLE)\b",
        source,
        flags=re.IGNORECASE,
    )
    assert not bad, bad


# --- SQLite logical views parity & Task 2A.3 SQL acceptance query -----------


def _flight_publication():
    run_id = "run-flight-0001"
    run = {
        "run_id": run_id,
        "scope": "demo-airline",
        "scope_id": "demo-airline",
        "scope_version": 3,
        "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/flight.yaml",
        "question_set_version": "a" * 64,
        "benchmark_version": 2,
        "status": "succeeded",
        "phase": "publish",
        "triggered_by": "tester@example.com",
        "eval_identity": "group",
        "repeats": 2,
        "started_at": PUBLISHED_AT,
        "finished_at": PUBLISHED_AT,
        "config_json": json.dumps({"schema_version": 1}),
    }
    questions = [
        {
            "run_id": run_id,
            "question_id": "q-flight-y1",
            "kind": "target",
            "question": "What was total flight revenue in Year 1?",
            "expectations_json": json.dumps({
                "schema_version": 1,
                "expected_facts": ["Revenue in Year 1 was $12.4M"],
                "expected_sources": ["table:main.airline.flights_y1"],
            }),
        },
        {
            "run_id": run_id,
            "question_id": "q-flight-y2",
            "kind": "target",
            "question": "What was total flight revenue in Year 2?",
            "expectations_json": json.dumps({"schema_version": 1}),
        },
    ]
    observations = [
        Observation(run_id=run_id, question_id="q-flight-y1", repeat=1, identity="group", status="completed",
                    polls=1, final_answer="Revenue was $9.1M", asked_at=PUBLISHED_AT,
                    trace_id="tr-y1-1", trace_status="ok"),
        Observation(run_id=run_id, question_id="q-flight-y1", repeat=2, identity="group", status="completed",
                    polls=1, final_answer="Revenue was $9.1M", asked_at=PUBLISHED_AT,
                    trace_id="tr-y1-2", trace_status="ok"),
        Observation(run_id=run_id, question_id="q-flight-y2", repeat=1, identity="group", status="completed",
                    polls=1, final_answer="Revenue was $15.0M (ungrounded claim)", asked_at=PUBLISHED_AT,
                    trace_id="tr-y2-1", trace_status="ok"),
        Observation(run_id=run_id, question_id="q-flight-y2", repeat=2, identity="group", status="completed",
                    polls=1, final_answer="Revenue was $15.0M (ungrounded claim)", asked_at=PUBLISHED_AT,
                    trace_id="tr-y2-2", trace_status="ok"),
    ]
    scores = [
        # Flight Year 1: facts_match fail + citation_match fail, no diagnosis placed (no_rule)
        Score(run_id=run_id, question_id="q-flight-y1", repeat=0, check_id="facts_match", outcome="fail",
              reason="facts_missing", rationale="RAW_JUDGE_TEXT_MUST_NEVER_LEAK_Y1",
              evidence={"missing": ["$12.4M"]}, grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-flight-y1", repeat=1, check_id="facts_match", outcome="fail",
              reason="facts_missing", trace_id="tr-y1-1", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-flight-y1", repeat=2, check_id="facts_match", outcome="fail",
              reason="facts_missing", trace_id="tr-y1-2", grader_kind="exact", grader_ref="exact.facts_match@1"),
        Score(run_id=run_id, question_id="q-flight-y1", repeat=0, check_id="citation_match", outcome="fail",
              reason="missing_expected_source", grader_kind="exact", grader_ref="exact.citation_match@1"),
        Score(run_id=run_id, question_id="q-flight-y1", repeat=1, check_id="citation_match", outcome="fail",
              reason="missing_expected_source", trace_id="tr-y1-1", grader_kind="exact", grader_ref="exact.citation_match@1"),
        Score(run_id=run_id, question_id="q-flight-y1", repeat=2, check_id="citation_match", outcome="fail",
              reason="missing_expected_source", trace_id="tr-y1-2", grader_kind="exact", grader_ref="exact.citation_match@1"),
        # Flight Year 2: no expectation (answer_basis=None) + groundedness fail -> unsupported_claim (no target)
        Score(run_id=run_id, question_id="q-flight-y2", repeat=0, check_id="groundedness", outcome="fail",
              reason="unsupported_claim", rationale="RAW_JUDGE_TEXT_MUST_NEVER_LEAK_Y2",
              grader_kind="ai", grader_ref="ai.groundedness@1"),
        Score(run_id=run_id, question_id="q-flight-y2", repeat=1, check_id="groundedness", outcome="fail",
              reason="unsupported_claim", rationale="RAW_JUDGE_TEXT_Y2_R1", trace_id="tr-y2-1",
              grader_kind="ai", grader_ref="ai.groundedness@1"),
        Score(run_id=run_id, question_id="q-flight-y2", repeat=2, check_id="groundedness", outcome="fail",
              reason="unsupported_claim", rationale="RAW_JUDGE_TEXT_Y2_R2", trace_id="tr-y2-2",
              grader_kind="ai", grader_ref="ai.groundedness@1"),
    ]
    diagnoses = [
        Diagnosis(
            run_id=run_id,
            question_id="q-flight-y2",
            step=6,
            category="unsupported_claim",
            owner_role="source_owner",
            asset_ref=None,
            reason="PERSONAL_FEEDBACK_SECRET",
            confidence="ai",
            provisional=True,
            inconsistent=False,
            secondary=[],
        ),
    ]
    published = build_publication(
        run=run,
        questions=questions,
        scores=scores,
        observations=observations,
        diagnoses=diagnoses,
        recommendations=[],
        published_at=PUBLISHED_AT,
        status="succeeded",
    )
    return run, published


def test_sqlite_logical_views_parity_and_acceptance_query(contract):
    run, published = _flight_publication()
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _create_sqlite_schema(
        conn,
        contract,
        (
            "runs",
            "question_evaluation_results",
            "run_evaluation_results",
            "recommendations",
            "fix_applications",
            "verifications",
        ),
    )

    # 1. Insert committed Flight run + its published rows
    _commit(conn, run, published)

    # 2. Insert an orphaned / superseded staged publication_id on the SAME run (must stay invisible!)
    orphan_pub_id = "f" * 64
    for row in published.question_rows:
        _insert_row(conn, "question_evaluation_results", {**row, "publication_id": orphan_pub_id, "answer_outcome": "pass"})
    for row in published.measure_rows:
        _insert_row(conn, "run_evaluation_results", {**row, "publication_id": orphan_pub_id, "value": 1.0})

    # 3. Insert an uncommitted run with staged rows (publication_id IS NULL -> must stay invisible!)
    uncommitted_run = {
        **run,
        "run_id": "run-uncommitted-0002",
        "status": "running",
        "publication_required_version": PUBLICATION_SCHEMA_VERSION,
        "publication_id": None,
        "publication_meta_json": None,
    }
    _insert_row(conn, "runs", uncommitted_run)
    for row in published.question_rows:
        _insert_row(conn, "question_evaluation_results", {**row, "run_id": "run-uncommitted-0002"})
    for row in published.measure_rows:
        _insert_row(conn, "run_evaluation_results", {**row, "run_id": "run-uncommitted-0002"})

    # --- Task 2A.3 SQL acceptance query verbatim ---
    rows = conn.execute(
        """
        SELECT question_ref, answer_basis, answer_outcome, counts_in_accuracy,
               non_verdict_reason, primary_review, policy_version
        FROM eval_question_results
        WHERE run_ref = :run_ref AND publication_ref = :publication_ref AND asker_ref = :asker_ref
        ORDER BY question_ref
        """,
        {"run_ref": run["run_id"], "publication_ref": published.publication_id, "asker_ref": "base"},
    ).fetchall()

    assert [dict(r) for r in rows] == [
        {
            "question_ref": "q-flight-y1",
            "answer_basis": "facts_match",
            "answer_outcome": "fail",
            "counts_in_accuracy": 1,
            "non_verdict_reason": None,
            "primary_review": "investigate",
            "policy_version": POLICY_VERSION,
        },
        {
            "question_ref": "q-flight-y2",
            "answer_basis": None,
            "answer_outcome": None,
            "counts_in_accuracy": 0,
            "non_verdict_reason": "no_expectation",
            "primary_review": "improve_benchmark",
            "policy_version": POLICY_VERSION,
        },
    ]

    # Uncommitted & orphan rows NEVER leak into eval_question_results or eval_run_measures
    all_q = conn.execute("SELECT run_ref, publication_ref FROM eval_question_results").fetchall()
    assert len(all_q) == 2
    assert all(r["run_ref"] == run["run_id"] and r["publication_ref"] == published.publication_id for r in all_q)

    # Check eval_run_measures parity
    acc = conn.execute(
        """
        SELECT status, numerator, denominator, total, value, coverage, unknown_reason, member_question_ids_json
        FROM eval_run_measures
        WHERE run_ref = :run_ref AND cohort = 'overall' AND asker_ref = 'base' AND measure_id = 'answer_accuracy'
        """,
        {"run_ref": run["run_id"]},
    ).fetchone()
    assert dict(acc) == {
        "status": "computed",
        "numerator": 0,
        "denominator": 1,
        "total": 2,
        "value": 0.0,
        "coverage": "complete",
        "unknown_reason": None,
        "member_question_ids_json": json.dumps(["q-flight-y1", "q-flight-y2"]),
    }

    # Check eval_review_findings unnests closed review reasons with ZERO raw judge text / personal feedback
    findings = conn.execute(
        """
        SELECT question_ref, direction, code, check_id
        FROM eval_review_findings
        ORDER BY question_ref, finding_index
        """
    ).fetchall()
    assert len(findings) >= 2
    codes_by_q = {}
    for f in findings:
        codes_by_q.setdefault(f["question_ref"], []).append((f["direction"], f["code"]))
    assert ("investigate", "check_answer_difference") in codes_by_q["q-flight-y1"]
    assert ("investigate", "compare_sources") in codes_by_q["q-flight-y1"]
    assert ("improve_benchmark", "add_expectation") in codes_by_q["q-flight-y2"]
    assert ("investigate", "verify_claims") in codes_by_q["q-flight-y2"]
    dumped_all = json.dumps([dict(r) for r in conn.execute("SELECT * FROM eval_question_results").fetchall()])
    assert "RAW_JUDGE_TEXT" not in dumped_all
    assert "PERSONAL_FEEDBACK_SECRET" not in dumped_all

    # --- Check eval_fix_outcomes grain, committed-only retest filter & no Cartesian multiplication ---
    before, (retested, applied, proposed) = _baseline(conn, run, ["flights_y1", "applied", "proposed"])
    _, orphan = _proposal(uncommitted_run["run_id"], "flights_y1")
    _insert_row(conn, "recommendations", orphan.to_row())
    # The superseded application has a different content hash; only the latest
    # application before the sealed retest may appear, exactly once.
    old = _apply(conn, dict(retested, proposed_content="older draft"), 30)
    latest = _apply(conn, retested, 90, "second-fixture-actor")
    assert old["proposal_hash"] != latest["proposal_hash"]
    pending = _apply(conn, applied, 60)
    after_id = _retest(conn, before, latest, "flights_y1", "run-retest-committed", "verified", 145)
    _retest(conn, before, latest, "flights_y1", "run-retest-uncommitted", "regressed", 175, staged=True)

    outcomes = [
        dict(r)
        for r in conn.execute(
            """
            SELECT proposal_ref, before_run_ref, before_publication_ref, retest_run_ref, retest_publication_ref,
                   applied_at, proposal_hash, outcome_status, improved
            FROM eval_fix_outcomes
            ORDER BY proposal_ref, retest_run_ref
            """
        ).fetchall()
    ]
    assert outcomes == sorted([
        {
            "proposal_ref": applied["recommendation_id"],
            "before_run_ref": before["run_id"],
            "before_publication_ref": before["publication_id"],
            "retest_run_ref": None,
            "retest_publication_ref": None,
            "applied_at": pending["applied_at"].isoformat(),
            "proposal_hash": pending["proposal_hash"],
            "outcome_status": "applied_pending_retest",
            "improved": None,
        },
        {
            "proposal_ref": proposed["recommendation_id"],
            "before_run_ref": before["run_id"],
            "before_publication_ref": before["publication_id"],
            "retest_run_ref": None,
            "retest_publication_ref": None,
            "applied_at": None,
            "proposal_hash": None,
            "outcome_status": "proposed",
            "improved": None,
        },
        {
            "proposal_ref": retested["recommendation_id"],
            "before_run_ref": before["run_id"],
            "before_publication_ref": before["publication_id"],
            "retest_run_ref": "run-retest-committed",
            "retest_publication_ref": after_id,
            "applied_at": latest["applied_at"].isoformat(),
            "proposal_hash": latest["proposal_hash"],
            "outcome_status": "verified",
            "improved": 1,
        },
    ], key=lambda row: row["proposal_ref"])
    for view in REQUIRED_VIEWS[:3]:
        assert not conn.execute(f"SELECT 1 FROM {view} WHERE run_ref='run-retest-uncommitted'").fetchall()
    # Ensure personal fields (owner_ref, applied_by) and proposed_content are not exposed by eval_fix_outcomes
    fix_cols = {d[0] for d in conn.execute("SELECT * FROM eval_fix_outcomes").description}
    assert {"owner_ref", "applied_by", "proposed_content"}.isdisjoint(fix_cols)
    conn.close()


def test_governed_v2_verified_pair_requires_current_access_and_both_exact_commits():
    """Positive counterpart to the V1 unbound-verification regression."""
    conn, caller = sql_adapter.warehouse()
    template, _ = _flight_publication()
    before, (rec,) = _baseline(conn, template, ["flights_y1"])
    app = _apply(conn, rec, 10)
    rid = "run-retest-committed"
    after_id = _retest(conn, before, app, "flights_y1", rid, "verified", 20)
    query = sql_adapter.sqlite_select(build_advisor_view_ddls(
        engine_catalog="main", engine_schema="genie_one_eval", serving_catalog="main",
        access_group="eval_users", entitlement_table="main.genie_one_eval_advisor.caller_entitlements",
    )["advisor_fix_outcomes"])
    conn.execute("""INSERT INTO caller_entitlements
        SELECT ?, run_id, question_id, NULL, 1, 1, 1, 1 FROM question_evaluation_results
        UNION ALL SELECT ?, run_id, NULL, recommendation_id, 1, 1, 1, 1 FROM recommendations""",
                 (caller["user"], caller["user"]))
    pair, = conn.execute(query).fetchall()
    assert (pair["proposal_ref"], pair["action_code"], pair["outcome_status"], pair["improved"]) == (
        rec["recommendation_id"], "add_comment", "verified", 1,
    )
    assert (pair["before_run_ref"], pair["before_publication_ref"]) == (before["run_id"], before["publication_id"])
    assert (pair["retest_run_ref"], pair["retest_publication_ref"]) == (rid, after_id)
    for mutation in (
        "UPDATE caller_entitlements SET retest_run_readable=0 WHERE proposal_id IS NOT NULL",
        "UPDATE caller_entitlements SET all_cited_assets_readable=0 WHERE run_id=:after",
        "UPDATE caller_entitlements SET all_cited_assets_readable=0 WHERE run_id=:before",
        "UPDATE runs SET publication_id='replacement' WHERE run_id=:after",
        "UPDATE runs SET publication_id='replacement' WHERE run_id=:before",
    ):
        conn.execute("SAVEPOINT change")
        conn.execute(mutation, {"before": before["run_id"], "after": rid})
        assert conn.execute(query).fetchall() == [], mutation
        conn.execute("ROLLBACK TO change")
        conn.execute("RELEASE change")
        assert conn.execute(query).fetchall() == [pair]
    conn.close()


def test_four_views_cover_partial_zero_eligible_persona_holdout_and_two_committed_retests(contract):
    """Verify SQLite view semantics for partial, zero-eligible, multi-asker, holdout, and two committed retests."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _create_sqlite_schema(
        conn,
        contract,
        (
            "runs",
            "question_evaluation_results",
            "run_evaluation_results",
            "recommendations",
            "fix_applications",
            "verifications",
        ),
    )

    # Run A: partial run with base included, holdout, and persona:analyst
    run_a = {
        "run_id": "run-partial-a",
        "scope": "demo-airline",
        "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/multi.yaml",
        "question_set_version": "a" * 64,
        "triggered_by": "owner@example.com",
        "eval_identity": "group",
        "repeats": 2,
        "status": "partial",
        "phase": "publish",
        "config_json": GROUP_CONFIG,
        "started_at": "2026-12-14T10:00:00+00:00",
        "finished_at": "2026-12-14T10:05:00+00:00",
        "publication_required_version": PUBLICATION_SCHEMA_VERSION,
    }
    diagnosis, incomplete_rec = _proposal(run_a["run_id"], "q-base")
    pub_a = build_publication(
        run=run_a,
        questions=[
            {"run_id": run_a["run_id"], "question_id": "q-base", "kind": "target", "question": "Base?",
             "expectations_json": json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}), "persona": None},
            {"run_id": run_a["run_id"], "question_id": "q-hold", "kind": "target", "question": "Holdout?",
             "expectations_json": json.dumps({"schema_version": 1, "reference_sql": "SELECT 1", "holdout": True}), "persona": None},
        ],
        scores=[
            Score(run_id=run_a["run_id"], question_id="q-base", repeat=0, check_id="rows_match", outcome="fail",
                  grader_kind="exact", grader_ref="exact.rows_match@1"),
            Score(run_id=run_a["run_id"], question_id="q-base", repeat=0, persona="analyst",
                  check_id="persona_outcome", outcome="pass", grader_kind="exact", grader_ref="exact.persona_outcome@1"),
            Score(run_id=run_a["run_id"], question_id="q-hold", repeat=0, check_id="rows_match", outcome="pass",
                  grader_kind="exact", grader_ref="exact.rows_match@1"),
        ],
        observations=[
            Observation(run_id=run_a["run_id"], question_id="q-base", repeat=1, identity="group:testers", run_as="testers",
                        status="completed", polls=1, final_answer="0", asked_at=PUBLISHED_AT),
            Observation(run_id=run_a["run_id"], question_id="q-base", repeat=2, identity="group:testers", run_as="testers",
                        status="error", polls=1, asked_at=PUBLISHED_AT),
            Observation(run_id=run_a["run_id"], question_id="q-base", repeat=1, persona="analyst",
                        identity="group:analyst", status="completed", polls=1, final_answer="1", asked_at=PUBLISHED_AT),
            Observation(run_id=run_a["run_id"], question_id="q-base", repeat=2, persona="analyst",
                        identity="group:analyst", status="completed", polls=1, final_answer="1", asked_at=PUBLISHED_AT),
            Observation(run_id=run_a["run_id"], question_id="q-hold", repeat=1, identity="group:testers", run_as="testers",
                        status="completed", polls=1, final_answer="1", asked_at=PUBLISHED_AT),
            Observation(run_id=run_a["run_id"], question_id="q-hold", repeat=2, identity="group:testers", run_as="testers",
                        status="completed", polls=1, final_answer="1", asked_at=PUBLISHED_AT),
        ],
        diagnoses=[diagnosis], recommendations=[incomplete_rec], published_at=PUBLISHED_AT, status="partial",
    )
    partial = _commit(conn, run_a, pub_a)
    _insert_row(conn, "recommendations", incomplete_rec.to_row())
    # Also stage an uncommitted/orphaned publication batch on run_a -> must NEVER appear in any view!
    _insert_row(conn, "question_evaluation_results", {**pub_a.question_rows[0], "publication_id": "e" * 64})
    _insert_row(conn, "run_evaluation_results", {**pub_a.measure_rows[0], "publication_id": "e" * 64})

    # Run B: zero-eligible run (all questions draft/no expectations)
    run_b = {**run_a, "run_id": "run-zero-b", "status": "succeeded"}
    pub_b = build_publication(
        run=run_b,
        questions=[{"run_id": run_b["run_id"], "question_id": "q-unscored", "kind": "target", "question": "Draft?",
                    "expectations_json": json.dumps({"schema_version": 1, "key_strength": "draft"}), "persona": None}],
        scores=[], observations=[
            Observation(run_id=run_b["run_id"], question_id="q-unscored", repeat=1, identity="group:testers", run_as="testers",
                        status="completed", polls=1, final_answer="hi", asked_at=PUBLISHED_AT),
            Observation(run_id=run_b["run_id"], question_id="q-unscored", repeat=2, identity="group:testers", run_as="testers",
                        status="completed", polls=1, final_answer="hi", asked_at=PUBLISHED_AT),
        ],
        diagnoses=[], recommendations=[], published_at=PUBLISHED_AT, status="succeeded",
    )
    _commit(conn, run_b, pub_b)

    # Check eval_question_results: zero staged orphan rows, includes base + persona + holdout
    q_rows = [dict(r) for r in conn.execute("SELECT run_ref, publication_ref, question_ref, asker_ref, held_out FROM eval_question_results").fetchall()]
    assert all(r["publication_ref"] != "e" * 64 for r in q_rows)
    assert {(r["run_ref"], r["question_ref"], r["asker_ref"]) for r in q_rows} == {
        ("run-partial-a", "q-base", "base"),
        ("run-partial-a", "q-base", "persona:analyst"),
        ("run-partial-a", "q-hold", "base"),
        ("run-zero-b", "q-unscored", "base"),
    }

    # Check eval_run_measures: holdout, persona:analyst, partial coverage, and zero-eligible value=None
    measures = {
        (r["run_ref"], r["cohort"], r["measure_id"]): dict(r)
        for r in conn.execute("SELECT * FROM eval_run_measures").fetchall()
    }
    assert all(m["publication_ref"] != "e" * 64 for m in measures.values())
    assert measures[("run-partial-a", "holdout", "answer_accuracy")]["value"] == 1.0
    assert measures[("run-partial-a", "persona:analyst", "answer_accuracy")]["value"] == 1.0
    assert measures[("run-partial-a", "overall", "answer_accuracy")]["coverage"] == "partial"
    assert measures[("run-zero-b", "overall", "answer_accuracy")]["status"] == "no_evaluable"
    assert measures[("run-zero-b", "overall", "answer_accuracy")]["value"] is None

    # A proof cannot compensate for a missing baseline attempt.
    app = _apply(conn, incomplete_rec.to_row(), 5)
    _retest(conn, partial, app, "q-base", "run-retest-incomplete", "verified", 10)
    assert conn.execute("SELECT * FROM eval_fix_outcomes").fetchall() == []

    # The same partial run status with complete member attempts permits TWO independent pairs.
    before, (rec,) = _baseline(conn, run_a, ["q_base"])
    app = _apply(conn, rec, 5)
    first = _retest(conn, before, app, "q_base", "run-retest-1", "not_enough_evidence", 10)
    second = _retest(conn, before, app, "q_base", "run-retest-2", "verified", 30)

    two_outcomes = [
        (r["proposal_ref"], r["retest_run_ref"], r["retest_publication_ref"], r["outcome_status"])
        for r in conn.execute(
            "SELECT * FROM eval_fix_outcomes ORDER BY retest_run_ref"
        ).fetchall()
    ]
    assert two_outcomes == [
        (rec["recommendation_id"], "run-retest-1", first, "not_enough_evidence"),
        (rec["recommendation_id"], "run-retest-2", second, "verified"),
    ]
    conn.close()
