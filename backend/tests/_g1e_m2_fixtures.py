"""fixture rows in the uc/genie_one_eval.yaml 1.5 table shapes.

RUN_A is a finished run of five questions, built so that each measure rule decides a
number: a check outside every measure, an not-run measure with rows, an uncalibrated
result, a Benchmark fix (no layer), and Likely and Possible recommendations. RUN_B is an
earlier run of the same question set and version, for compare.
"""

from __future__ import annotations

import hashlib
import json

from backend.tests._g1e_fakes import CATALOG, RUN_A, RUN_B, SCHEMA

REF = f"{CATALOG}.{SCHEMA}.dataset_finance_revenue"
VERSION = "b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c"
COST = {"schema_version": 1, "genie_calls": 20, "warehouse_statements": 12,
        "grader_calls": {"exact": 30, "ai": 4},
        "actual": {"status": "pending", "reason": "billing rows haven't landed", "dbus": None,
                   "list_cost_usd": None}}


def rec_id(run_id: str, lever: str, target_ref: str, category: str) -> str:
    """recommendation_id per package/recommendation.yaml."""
    return hashlib.sha256(f"{run_id}|{lever}|{target_ref}|{category}".encode()).hexdigest()


def insert_run(wh, run_id: str, *, status: str = "succeeded", ref: str = REF,
               version: str | None = VERSION, started_at: str = "2026-10-30T10:00:00+00:00",
               config: dict | None = None, cost: dict | None = None) -> None:
    wh.insert("runs", run_id=run_id, scope="finance-revenue", question_set_ref=ref,
              question_set_version=version, status=status, phase="publish",
              triggered_by="admin@example.com", eval_identity="app", repeats=2,
              config_json=json.dumps(config or {"schema_version": 1}),
              job_run_id=None, started_at=started_at, finished_at=None,
              cost_json=json.dumps(cost) if cost else None, error=None)


# CD2f: these fixture questions are reference-SQL questions (their scores are rows_match), so each one's one answer
# check, by the rule (genie_one_eval.rules.answer), is rows_match.
REFERENCE_SQL_EXPECTATIONS = json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"})


def insert_questions(wh, run_id: str, ids: list[str], kind: str = "target",
                     expectations_json: str | None = REFERENCE_SQL_EXPECTATIONS) -> None:
    for qid in ids:
        wh.insert("questions", run_id=run_id, question_id=qid, kind=kind,
                  question=f"Question {qid}?", expectations_json=expectations_json, persona="default")


def insert_score(wh, run_id: str, qid: str, check_id: str, outcome: str, *, repeat: int = 0,
                 reason: str | None = None, grader_kind: str = "exact",
                 evidence: dict | None = None, trace_id: str | None = None) -> None:
    wh.insert("scores", run_id=run_id, question_id=qid, repeat=repeat, check_id=check_id,
              outcome=outcome, reason=reason, grader_kind=grader_kind, probability=None,
              grader_ref=f"{grader_kind}.{check_id}@1",
              evidence_json=json.dumps(evidence) if evidence is not None else None,
              trace_id=trace_id)


def insert_diagnosis(wh, run_id: str, qid: str, category: str, asset_ref: str | None, *,
                     step: int = 2, owner_role: str = "curator", inconsistent: bool = False,
                     secondary: dict | None = None) -> None:
    wh.insert("diagnoses", run_id=run_id, question_id=qid, step=step, category=category,
              owner_role=owner_role, asset_ref=asset_ref, reason=f"Why {qid} missed.",
              confidence="exact", provisional=True, inconsistent=inconsistent,
              secondary_json=json.dumps(secondary) if secondary else None)


def insert_recommendation(wh, run_id: str, *, lever: str, action: str, target_ref: str,
                          category: str, owner_role: str, owner_ref: str,
                          question_ids: list[str], confidence: str = "Likely",
                          content: str = "content", **overrides) -> str:
    rid = rec_id(run_id, lever, target_ref, category)
    row = dict(
        recommendation_id=rid, run_id=run_id, theme_id=None, lever=lever, action=action,
        target_ref=target_ref, owner_role=owner_role, owner_ref=owner_ref,
        proposed_content=content,
        evidence_json=json.dumps({"schema_version": 1, "category": category, "step": 2,
                                  "question_ids": question_ids, "items": []}),
        expected_effect_json=json.dumps({"schema_version": 1, "question_ids": question_ids}),
        reach="asset", prerequisites_json=json.dumps({"schema_version": 1, "items": []}),
        confidence=confidence, verification_status="pending", rank_score=None)
    row.update(overrides)
    wh.insert("recommendations", **row)
    return rid


OBSERVATION_M2 = {
    "schema_version": 1, "run_id": RUN_A, "question_id": "q3", "repeat": 1, "identity": "app",
    "status": "completed", "asked_at": "2026-10-30T10:01:00Z", "polls": 3,
    "final_answer": "Net revenue was 3.9M.",
    "citations": [{"kind": "page", "ref": "p1", "label": "Revenue Page",
                   "url": "https://workspace.example.com/one/pages/p1"}],
    "progress_steps": [], "result": [],
    "query_items": [{"item_id": "i1", "sql": "SELECT 1", "source": "mcp", "statement_id": None},
                    {"item_id": "i2", "sql": "SELECT 2", "source": "elsewhere"}],  # malformed
    "deep_link": "https://workspace.example.com/one/chat/threads/t1",
    "handoff": {"status": "matched", "agent_id": "a1", "agent_conversation_id": "c1",
                "message_id": "m1", "question_as_handed_off": "Net revenue?", "sql": "SELECT 2",
                "statement_id": "s1"},
    "path": [{"seq": 1, "kind": "step", "ref": None, "label": "Searching", "at": None},
             {"seq": 2, "kind": "citation", "ref": "page:p1", "label": "Revenue Page",
              "at": "2026-10-30T10:01:20Z"},
             {"seq": "x", "kind": "step", "ref": None, "label": "bad", "at": None}],  # malformed
    "missing": [{"ref": "metric_view:main.finance.mv_revenue", "label": "mv_revenue",
                 "reason": "uncited", "domain_ref": None}],
    "path_reasons": ["no_access:app_sp.system_table_lineage.select"],
    "trace_id": "tr-1", "trace_status": "ok",
}
OBSERVATION_V1 = {  # an M1-shaped document: no path, missing, trace
    "schema_version": 1, "run_id": RUN_A, "question_id": "q3", "repeat": 2, "identity": "app",
    "status": "error", "asked_at": "2026-10-30T10:02:00Z", "polls": 9, "citations": [],
    "progress_steps": [], "query_items": [], "result": [], "deep_link": None,
    "error": {"code": "timeout", "message": "No final status", "retryable": True},
}


def seed_run_a(wh) -> dict[str, str]:
    """RUN_A, finished; returns the recommendation IDs by question."""
    insert_run(wh, RUN_A, cost=COST)
    insert_questions(wh, RUN_A, ["q1", "q2", "q3", "q4", "q5", "q7"])
    combined = {
        "q1": [("rows_match", "pass"), ("citation_match", "pass"), ("consistency", "pass"),
               ("route_match", "fail"), ("context_sufficiency", "fail"),  # in no measure
               ("source_exists", "fail")],  # context_readiness: not run
        "q2": [("rows_match", "fail"), ("citation_match", "pass"),
               ("defined_term_cited", "fail"), ("consistency", "pass")],
        # facts_match never passes (diagnosis 1.2): its fail is a miss, in no measure
        "q3": [("rows_match", "not_evaluable"), ("facts_match", "fail"),
               ("citation_match", "fail"), ("consistency", "fail")],
        "q4": [("rows_match", "not_evaluable"), ("citation_match", "not_evaluable"),
               ("correctness", "uncalibrated"), ("consistency", "not_evaluable"),
               ("defined_term_cited", "uncalibrated")],  # a measure check, still no count
        "q5": [("rows_match", "fail"), ("citation_match", "pass"), ("consistency", "pass")],
        "q7": [("rows_match", "pass"), ("citation_match", "pass"), ("consistency", "pass")],
    }
    reasons = {("q3", "rows_match"): "reference_failed",
               ("q3", "facts_match"): "expected_value_missing", ("q4", "rows_match"): "repeat_error",
               ("q4", "citation_match"): "repeat_error"}
    for qid, checks in combined.items():
        for check_id, outcome in checks:
            kind = "ai" if check_id in ("context_sufficiency", "correctness") else "exact"
            insert_score(wh, RUN_A, qid, check_id, outcome, reason=reasons.get((qid, check_id)),
                         grader_kind=kind,
                         evidence={"schema_version": 1, "inconsistent": qid == "q3"})
    # Per-repeat rows: never counted in a measure.
    insert_score(wh, RUN_A, "q3", "citation_match", "fail", repeat=1, trace_id="tr-1",
                 evidence={"schema_version": 1, "cited": ["page:p1"],
                           "expected": ["metric_view:main.finance.mv_revenue"]})
    insert_score(wh, RUN_A, "q3", "citation_match", "pass", repeat=2)
    insert_score(wh, RUN_A, "q4", "rows_match", "pass", repeat=1)
    insert_diagnosis(wh, RUN_A, "q2", "wrong_query_in_agent", "agent:a1", step=4,
                     owner_role="agent_author")
    insert_diagnosis(wh, RUN_A, "q3", "conflicting_definitions", "page:p1", inconsistent=True,
                     secondary={"schema_version": 1, "items": [
                         {"step": 4, "category": "wrong_query_in_agent", "check_id": "rows_match",
                          "repeat": 2},
                         {"step": "bad"}]})
    insert_diagnosis(wh, RUN_A, "q5", "benchmark_fix", "question:q5", step=4,
                     owner_role="question_set_author")
    ids = {
        "q2": insert_recommendation(
            wh, RUN_A, lever="auto_optimize_seeds", action="seed_benchmark",
            target_ref="agent:a1", category="wrong_query_in_agent", owner_role="agent_author",
            # q33 is no question here: it mustn't attach to q3 by a substring match.
            owner_ref="agent-team", question_ids=["q2", "q33"], confidence="Possible",
            content='[{"question": "q2"}]'),
        "q3": insert_recommendation(
            wh, RUN_A, lever="page", action="consolidate_pages", target_ref="page:p1",
            category="conflicting_definitions", owner_role="curator",
            owner_ref="finance-curators", question_ids=["q3"], content="# Net revenue\n"),
        "q3-comment": insert_recommendation(
            wh, RUN_A, lever="comment", action="extend_comment",
            target_ref="table:main.finance.orders", category="vague_context",
            owner_role="curator", owner_ref="finance-curators", question_ids=["q3"],
            confidence="Possible", content="COMMENT ON TABLE main.finance.orders IS 'x';"),
        "q5": insert_recommendation(
            wh, RUN_A, lever="benchmark_fix", action="fix_reference", target_ref="question:q5",
            category="benchmark_fix", owner_role="question_set_author", owner_ref="qs-authors",
            question_ids=["q5"]),
    }
    wh.insert("observations", run_id=RUN_A, question_id="q3", repeat=1, status="completed",
              latency_ms=38000, observation=json.dumps(OBSERVATION_M2),
              created_at="2026-10-30T10:01:40+00:00")
    wh.insert("observations", run_id=RUN_A, question_id="q3", repeat=2, status="error",
              latency_ms=None, observation=json.dumps(OBSERVATION_V1),
              created_at="2026-10-30T10:02:40+00:00")
    return ids


def seed_run_b(wh, *, ref: str = REF, version: str | None = VERSION, run_id: str = RUN_B,
               status: str = "succeeded") -> None:
    """An earlier run of the same set: q7 fail -> pass, q2 pass -> fail, q1/q3/q4 unchanged,
    q5 only in RUN_A, q6 only here. Only rows_match, so only accuracy is evaluable."""
    insert_run(wh, run_id, ref=ref, version=version, status=status,
               started_at="2026-10-29T10:00:00+00:00")
    insert_questions(wh, run_id, ["q1", "q2", "q3", "q4", "q6", "q7"])
    for qid, outcome in (("q1", "fail"), ("q2", "pass"), ("q3", "fail"), ("q4", "not_evaluable"),
                         ("q6", "fail"), ("q7", "fail")):
        insert_score(wh, run_id, qid, "rows_match", outcome)
