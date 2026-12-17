"""Task 6A.1: Governed serving schema views for the Genie One Eval Advisor.

Pure parameterized DDL builder + deterministic reference visibility evaluator.
NEVER executes DDL automatically and NEVER touches live workspace tables.

Security & governance invariants:
1. Separate serving schema: ``serving_catalog.serving_schema`` MUST NOT equal
   ``engine_catalog.engine_schema``. The Advisor never queries raw engine tables.
2. Every view inlines the logical commit gate, including the publication
   and integrity digests. Only a V2 pair can establish a comparison.
3. Caller-aware UC access enforced inside the views themselves via ``current_user()``,
   ``is_member`` and ``is_account_group_member`` — never app SP fallback, never asking-group
   escalation, never trusting a prompt filter or post-processing.
4. Holdout & dispute enforcement inside the views themselves:
   - Held-out items expose NO answer examples or investigative Genie-optimization details;
     only approved aggregate/benchmark-quality (`improve_benchmark`) directions pass.
   - Disputed benchmark items NEVER appear as proposed Genie changes (`advisor_fix_outcomes`).
5. Zero count-subtraction leakage: when ANY member in a run/cohort is restricted for the
   caller, `advisor_run_measures` emits NULL (`unknown`) for aggregate numerator/denominator/
   total/ratio rather than a partial public score that could reveal hidden items by subtraction.
6. Explicit column denylist (`FORBIDDEN_ADVISOR_COLUMNS`): zero raw answers, traces, SQL,
   judge rationales, artifacts, proposed content, or owner emails ever enter any serving view.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, get_args

from genie_one_eval.contracts.diagnosis import Category
from genie_one_eval.store.publication_sql import (
    disputed,
    logical_views,
    selected_verifications_sql,
)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_GROUP_RE = re.compile(r"^[A-Za-z0-9_ .@-]{1,128}$")

ADVISOR_VIEW_NAMES: tuple[str, ...] = (
    "advisor_run_measures",
    "advisor_question_results",
    "advisor_review_findings",
    "advisor_fix_outcomes",
)

FORBIDDEN_ADVISOR_COLUMNS: frozenset[str] = frozenset({
    "final_answer",
    "raw_ref",
    "rationale",
    "evidence_json",
    "proposed_content",
    "artifact",
    "reference_sql",
    "owner_ref",
    "email",
    "trace_id",
    "expected_answer",
    "expected_facts",
})

VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    "advisor_run_measures": (
        "run_ref",
        "publication_ref",
        "scope_ref",
        "benchmark_version",
        "asker_ref",
        "cohort",
        "measure_id",
        "policy_version",
        "numerator",
        "denominator",
        "total_questions",
        "value_ratio",
        "status",
        "restricted_member_present",
        "known_incomplete_count",
    ),
    "advisor_question_results": (
        "run_ref",
        "publication_ref",
        "question_ref",
        "asker_ref",
        "cohort",
        "answer_verdict",
        "verdict_source",
        "not_evaluable_reason",
        "is_holdout",
        "is_disputed",
        "has_placed_diagnosis",
        "review_direction",
        "review_reason_count",
    ),
    "advisor_review_findings": (
        "run_ref",
        "publication_ref",
        "question_ref",
        "asker_ref",
        "direction",
        "code",
        "check_id",
        "repeat_num",
        "turn_num",
        "answer_passed",
        "is_holdout",
    ),
    "advisor_fix_outcomes": (
        "proposal_ref",
        "before_run_ref",
        "before_publication_ref",
        "retest_run_ref",
        "retest_publication_ref",
        "lever",
        "action_code",
        "owner_role",
        "confidence",
        "reach",
        "outcome_status",
        "improved",
        "regressed",
        "changed",
        "p_value",
        "verified_at",
    ),
}


def _check_ident(name: str, label: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError(f"unsafe_identifier:{label}")
    return name


def _sql_literal(value: str) -> str:
    if not isinstance(value, str) or not _GROUP_RE.fullmatch(value):
        raise ValueError("unsafe_group_name")
    return "'" + value.replace("'", "''") + "'"


def _caller_gate_sql(access_group: str | None, admin_group: str = "admins") -> str:
    """The app checks workspace admins. An optional account group must be assigned here too."""
    admin_check = f"is_member({_sql_literal(admin_group)})"
    if access_group:
        group = _sql_literal(access_group)
        return f"({admin_check} OR (is_member({group}) AND is_account_group_member({group})))"
    return admin_check


def _holdout_sql(alias: str) -> str:
    return f"(COALESCE({alias}.held_out, TRUE) OR COALESCE({alias}.inclusion_reason, 'excluded_holdout') = 'excluded_holdout')"


def build_advisor_view_ddls(
    *,
    engine_catalog: str,
    engine_schema: str,
    serving_catalog: str,
    serving_schema: str = "genie_one_eval_advisor",
    access_group: str | None = None,
    admin_group: str = "admins",
    entitlement_table: str | None = None,
) -> dict[str, str]:
    """Build parameterized `CREATE OR REPLACE VIEW` SQL statements for the separate Advisor serving schema.

    Every source table and column reference strictly matches `store/ddl.py` (`runs`,
    `run_evaluation_results`, `question_evaluation_results`, `recommendations`,
    `fix_applications`, `verifications`) — zero invented columns or redundant persistence.

    Pure function: returns SQL strings for data-owner review and provisioning handoff.
    Never opens connections or executes DDL.
    """
    ec = _check_ident(engine_catalog, "engine_catalog")
    es = _check_ident(engine_schema, "engine_schema")
    sc = _check_ident(serving_catalog, "serving_catalog")
    ss = _check_ident(serving_schema, "serving_schema")

    if ec.casefold() == sc.casefold() and es.casefold() == ss.casefold():
        raise ValueError("separate_serving_schema_required")

    gate = f"TRIM(current_user()) <> '' AND {_caller_gate_sql(access_group, admin_group)}"
    eng = f"`{ec}`.`{es}`"
    srv = f"`{sc}`.`{ss}`"
    logical = logical_views(f"{eng}.")
    disputed_q = disputed("q")
    holdout = _holdout_sql("q")

    # An entitlement is current caller policy, not a historical eligibility pin.
    # Conflicting or unknown rows cannot be resolved by picking the favorable one.
    if entitlement_table is not None:
        et_parts = entitlement_table.split(".")
        if len(et_parts) != 3:
            raise ValueError("unsafe_identifier:entitlement_table")
        ent = ".".join(f"`{_check_ident(p, 'entitlement_table')}`" for p in et_parts)
        allowed = f"""SELECT run_id, question_id FROM {ent}
  WHERE principal = current_user() AND question_id IS NOT NULL
  GROUP BY run_id, question_id
  HAVING MIN(CASE WHEN ownership_resolved AND all_cited_assets_readable THEN 1 ELSE 0 END) = 1"""
        fix_access = f"""INNER JOIN (
    SELECT run_id, proposal_id, MIN(CASE WHEN retest_run_readable THEN 1 ELSE 0 END) AS pair_allowed
    FROM {ent} WHERE principal = current_user() AND proposal_id IS NOT NULL
    GROUP BY run_id, proposal_id
    HAVING MIN(CASE WHEN ownership_resolved AND all_merged_members_readable THEN 1 ELSE 0 END) = 1
  ) e ON e.run_id = x.before_run_ref AND e.proposal_id = x.proposal_ref
     AND (x.retest_run_ref IS NULL OR e.pair_allowed = 1)"""
    else:
        allowed = f"""SELECT DISTINCT q.run_ref AS run_id, q.question_ref AS question_id
  FROM eval_question_results q INNER JOIN {eng}.runs r ON r.run_id = q.run_ref
  WHERE {_caller_gate_sql(None, admin_group)} AND r.triggered_by IS NOT NULL"""
        fix_access = ""

    common = f"""WITH eval_run_measures AS (
{logical["eval_run_measures"]}
), eval_question_results AS (
{logical["eval_question_results"]}
), allowed AS (
  {allowed}
)"""
    readable = "INNER JOIN allowed aq ON aq.run_id = q.run_ref AND aq.question_id = q.question_ref"

    ddl_run_measures = f"""CREATE OR REPLACE VIEW {srv}.`advisor_run_measures` AS
{common}, visibility AS (
  SELECT m.run_ref, m.publication_ref, m.asker_ref, m.cohort, m.measure_id,
    MAX(CASE WHEN aq.question_id IS NULL THEN 1 ELSE 0 END) = 1 AS restricted,
    SUM(CASE WHEN q.incomplete AND ARRAY_CONTAINS(FROM_JSON(m.member_question_ids_json, 'ARRAY<STRING>'),
      q.question_ref) THEN 1 ELSE 0 END) AS incomplete_count
  FROM eval_run_measures m
  LEFT JOIN eval_question_results q ON q.run_ref = m.run_ref AND q.publication_ref = m.publication_ref
    AND q.asker_ref = m.asker_ref
  LEFT JOIN allowed aq ON aq.run_id = q.run_ref AND aq.question_id = q.question_ref
  GROUP BY m.run_ref, m.publication_ref, m.asker_ref, m.cohort, m.measure_id
)
SELECT
  m.run_ref,
  m.publication_ref,
  m.scope_id AS scope_ref,
  m.benchmark_version,
  m.asker_ref AS asker_ref,
  m.cohort AS cohort,
  m.measure_id AS measure_id,
  m.policy_version AS policy_version,
  CASE WHEN NOT v.restricted THEN m.numerator END AS numerator,
  CASE WHEN NOT v.restricted THEN m.denominator END AS denominator,
  CASE WHEN NOT v.restricted THEN m.total END AS total_questions,
  CASE WHEN NOT v.restricted THEN m.value END AS value_ratio,
  CASE WHEN v.restricted THEN 'unknown_restricted' ELSE m.status END AS status,
  v.restricted AS restricted_member_present,
  CASE WHEN NOT v.restricted THEN v.incomplete_count END AS known_incomplete_count
FROM eval_run_measures m
INNER JOIN visibility v ON v.run_ref = m.run_ref AND v.publication_ref = m.publication_ref
  AND v.asker_ref = m.asker_ref AND v.cohort = m.cohort AND v.measure_id = m.measure_id
WHERE {gate}"""

    # A placed diagnosis need not lead to a proposal, and a proposal is not evidence of placement.
    diagnosis_categories = ", ".join(_sql_literal(category) for category in get_args(Category))
    ddl_question_results = f"""CREATE OR REPLACE VIEW {srv}.`advisor_question_results` AS
{common}
SELECT
  q.run_ref,
  q.publication_ref,
  q.question_ref,
  q.asker_ref AS asker_ref,
  CASE
    WHEN {holdout} THEN 'holdout'
    WHEN q.asker_ref <> 'base' THEN q.asker_ref
    WHEN q.inclusion_reason = 'excluded_must_never_break' THEN 'must_never_break'
    WHEN q.inclusion_reason = 'excluded_not_scored' THEN 'level:not_scored'
    WHEN q.inclusion_reason = 'excluded_contaminated' THEN 'contaminated'
    WHEN q.asker_ref = 'base' AND q.inclusion_reason = 'included' THEN 'overall'
    ELSE NULL
  END AS cohort,
  CASE WHEN {holdout} THEN NULL ELSE q.answer_outcome END AS answer_verdict,
  CASE WHEN {holdout} THEN NULL ELSE q.answer_basis END AS verdict_source,
  CASE WHEN {holdout} THEN NULL ELSE q.non_verdict_reason END AS not_evaluable_reason,
  {holdout} AS is_holdout,
  {disputed_q} AS is_disputed,
  CASE
    WHEN {holdout} OR {disputed_q} THEN FALSE
    WHEN FROM_JSON(q.evidence_refs_json, 'STRUCT<diagnosis_category:STRING>').diagnosis_category
         IN ({diagnosis_categories}) THEN TRUE
    ELSE FALSE
  END AS has_placed_diagnosis,
  CASE
    WHEN q.primary_review = 'improve_benchmark' THEN 'improve_benchmark'
    WHEN NOT {holdout} AND NOT {disputed_q} AND q.primary_review = 'investigate' THEN 'investigate'
  END AS review_direction,
  CASE
    WHEN {holdout} THEN NULL
    ELSE SIZE(FROM_JSON(q.findings_json, 'ARRAY<STRUCT<direction:STRING,code:STRING>>'))
  END AS review_reason_count
FROM eval_question_results q
{readable}
WHERE {gate}"""

    ddl_review_findings = f"""CREATE OR REPLACE VIEW {srv}.`advisor_review_findings` AS
{common}, eval_review_findings AS (
{logical["eval_review_findings"]}
)
SELECT
  q.run_ref,
  q.publication_ref,
  q.question_ref,
  q.asker_ref AS asker_ref,
  f.direction AS direction,
  f.code AS code,
  CASE WHEN {holdout} THEN NULL ELSE f.check_id END AS check_id,
  CASE WHEN {holdout} THEN NULL ELSE f.repeat END AS repeat_num,
  CASE WHEN {holdout} THEN NULL ELSE f.turn END AS turn_num,
  CASE WHEN {holdout} THEN NULL ELSE f.answer_passed END AS answer_passed,
  {holdout} AS is_holdout
FROM eval_question_results q
INNER JOIN eval_review_findings f ON f.run_ref = q.run_ref AND f.publication_ref = q.publication_ref
  AND f.question_ref = q.question_ref AND f.asker_ref = q.asker_ref
{readable}
WHERE {gate}
  AND (NOT {holdout} OR COALESCE(f.direction, '') = 'improve_benchmark')
  AND (NOT {disputed_q} OR COALESCE(f.direction, '') = 'improve_benchmark')"""

    # A comparison also depends on control selection, held-out and guard
    # questions. A proposal entitlement alone cannot authorize either population.
    # V2 seals the guard result but not the earlier run used by a checked guard.
    # Pair access therefore only suffices when no guard comparison was made.
    ddl_fix_outcomes = f"""CREATE OR REPLACE VIEW {srv}.`advisor_fix_outcomes` AS
{common}, eval_fix_outcomes AS (
{logical["eval_fix_outcomes"]}
), visible_populations AS (
  SELECT q.run_ref, q.publication_ref
  FROM eval_question_results q
  LEFT JOIN allowed aq ON aq.run_id = q.run_ref AND aq.question_id = q.question_ref
  GROUP BY q.run_ref, q.publication_ref
  HAVING COUNT(*) = COUNT(aq.question_id)
), pair_only AS (
  SELECT recommendation_id, before_run_id, retest_run_id
  FROM ({selected_verifications_sql(eng + ".")}) selected_guard
  WHERE FROM_JSON(must_never_break_breaks, 'STRUCT<schema_version:INT>').schema_version = 1
    AND FROM_JSON(must_never_break_breaks, 'STRUCT<status:STRING>').status IN ('no_set', 'not_read')
    AND SIZE(FROM_JSON(must_never_break_breaks, 'STRUCT<question_ids:ARRAY<STRING>>').question_ids) = 0
    AND SIZE(FROM_JSON(must_never_break_breaks, 'STRUCT<unproven_ids:ARRAY<STRING>>').unproven_ids) = 0
), checked AS (
  SELECT x.*, MIN(CASE WHEN b.question_id IS NOT NULL
    AND (x.retest_run_ref IS NULL OR (vb.run_ref IS NOT NULL AND va.run_ref IS NOT NULL
      AND po.retest_run_id IS NOT NULL)) THEN 1 ELSE 0 END)
    OVER (PARTITION BY x.proposal_ref, x.before_run_ref, x.retest_run_ref) AS all_visible
  FROM eval_fix_outcomes x
  INNER JOIN eval_question_results q ON q.run_ref = x.before_run_ref AND q.publication_ref = x.before_publication_ref
    AND ARRAY_CONTAINS(FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>'), x.proposal_ref)
  LEFT JOIN allowed b ON b.run_id = x.before_run_ref AND b.question_id = q.question_ref
  LEFT JOIN visible_populations vb ON vb.run_ref = x.before_run_ref AND vb.publication_ref = x.before_publication_ref
  LEFT JOIN visible_populations va ON va.run_ref = x.retest_run_ref AND va.publication_ref = x.retest_publication_ref
  LEFT JOIN pair_only po ON po.before_run_id = x.before_run_ref AND po.retest_run_id = x.retest_run_ref
    AND po.recommendation_id = x.proposal_ref
  {fix_access}
)
SELECT DISTINCT x.proposal_ref, x.before_run_ref, x.before_publication_ref, x.retest_run_ref,
  x.retest_publication_ref, x.lever, x.action AS action_code, x.owner_role, x.confidence, x.reach,
  x.outcome_status, x.improved, x.regressed, x.changed, x.p_value, x.verified_at
FROM checked x
WHERE {gate} AND x.all_visible = 1"""

    return {
        "advisor_run_measures": ddl_run_measures,
        "advisor_question_results": ddl_question_results,
        "advisor_review_findings": ddl_review_findings,
        "advisor_fix_outcomes": ddl_fix_outcomes,
    }


# ---------------------------------------------------------------------------
# Pure Python reference visibility evaluator (oracle for Task 6A.1 matrix)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AdvisorViewer:
    """Caller identity evaluated under viewer-OBO-only access rules."""

    principal: str | None
    has_genie_scope: bool = True
    in_access_group: bool = True
    is_admin: bool = False
    owned_scopes: frozenset[str] = field(default_factory=frozenset)
    readable_assets: frozenset[str] = field(default_factory=frozenset)
    readable_runs: frozenset[str] = field(default_factory=frozenset)
    has_volume_access: bool = True
    ownership_resolved: bool = True


@dataclass(frozen=True)
class AdvisorVisibilityResult:
    available: bool
    unavailable_reason: str | None
    measures: tuple[dict[str, Any], ...] = ()
    questions: tuple[dict[str, Any], ...] = ()
    findings: tuple[dict[str, Any], ...] = ()
    fix_outcomes: tuple[dict[str, Any], ...] = ()
    guidance_available: bool = False


def evaluate_advisor_visibility(
    *,
    viewer: AdvisorViewer,
    run_id: str,
    publication_id: str | None,
    scope_id: str | None,
    questions: Sequence[Mapping[str, Any]],
    findings: Sequence[Mapping[str, Any]],
    fix_outcomes: Sequence[Mapping[str, Any]],
    known_incomplete_count: int = 0,
    policy_version: str = "1.0.0",
) -> AdvisorVisibilityResult:
    """Deterministic reference projection matching the UC governed serving views.

    Guarantees exact parity between direct governed SQL views, authorized API,
    and Advisor-visible fields across all cohorts:
    - Missing principal, missing `genie` scope, non-member, or unresolved ownership -> unavailable.
    - Uncommitted publication -> unavailable.
    - Non-owner viewer must hold read access to EVERY cited asset across ALL attempts/turns of a question.
    - Any restricted question hides aggregate totals (NULL / `unknown_restricted`), preventing subtraction leaks.
    - Held-out questions emit NO investigative details or answer verdicts; only `improve_benchmark` findings pass.
    - Disputed benchmark items NEVER appear as Genie-change fix proposals.
    - Fix outcomes require caller access to ALL merged member questions AND BOTH before & retest runs.
    - Denied volume keeps structured run facts available while marking `guidance_available=False`.
    """
    if not viewer.principal:
        return AdvisorVisibilityResult(available=False, unavailable_reason="missing_caller")
    if not viewer.has_genie_scope:
        return AdvisorVisibilityResult(available=False, unavailable_reason="missing_genie_scope")
    if not (viewer.is_admin or viewer.in_access_group):
        return AdvisorVisibilityResult(available=False, unavailable_reason="not_a_member")
    if not viewer.ownership_resolved:
        return AdvisorVisibilityResult(available=False, unavailable_reason="ownership_unresolved")
    if not publication_id:
        return AdvisorVisibilityResult(available=False, unavailable_reason="uncommitted_publication")

    is_scope_owner = viewer.is_admin or (scope_id is not None and scope_id in viewer.owned_scopes)

    visible_question_keys: set[tuple[str, str]] = set()
    disputed_question_ids: set[str] = set()
    restricted_present_by_asker: dict[str, bool] = {}
    visible_questions: list[dict[str, Any]] = []

    for q in questions:
        qid = str(q["question_id"])
        asker = str(q.get("asker_ref") or "base")
        cited_assets = set(q.get("cited_assets") or ())
        is_holdout = bool(q.get("is_holdout", False))
        is_disputed = bool(q.get("is_disputed", False))
        if is_disputed:
            disputed_question_ids.add(qid)

        can_see = is_scope_owner or cited_assets.issubset(viewer.readable_assets)
        if not can_see:
            restricted_present_by_asker[asker] = True
            continue

        restricted_present_by_asker.setdefault(asker, False)
        visible_question_keys.add((qid, asker))
        q_direction = q.get("review_direction")
        if is_holdout:
            q_direction = "improve_benchmark" if q_direction == "improve_benchmark" else None

        row = {
            "run_ref": run_id,
            "publication_ref": publication_id,
            "question_ref": qid,
            "asker_ref": asker,
            "cohort": str(q.get("cohort") or "main"),
            "answer_verdict": None if is_holdout else q.get("answer_verdict"),
            "verdict_source": None if is_holdout else q.get("verdict_source"),
            "not_evaluable_reason": None if is_holdout else q.get("not_evaluable_reason"),
            "is_holdout": is_holdout,
            "is_disputed": is_disputed,
            "has_placed_diagnosis": False if (is_holdout or is_disputed) else bool(q.get("has_placed_diagnosis", False)),
            "review_direction": q_direction,
            "review_reason_count": None if is_holdout else int(q.get("review_reason_count") or 0),
        }
        visible_questions.append(row)

    # Exploded findings: strictly bound to visible (question, asker), enforcing holdout & dispute rules
    holdout_keys = {(r["question_ref"], r["asker_ref"]) for r in visible_questions if r["is_holdout"]}
    disputed_keys = {(r["question_ref"], r["asker_ref"]) for r in visible_questions if r["is_disputed"]}
    visible_findings: list[dict[str, Any]] = []
    for f in findings:
        key = (str(f["question_id"]), str(f.get("asker_ref") or "base"))
        if key not in visible_question_keys:
            continue
        direction = str(f["direction"])
        is_holdout = key in holdout_keys
        is_disputed = key in disputed_keys
        if (is_holdout or is_disputed) and direction != "improve_benchmark":
            continue
        visible_findings.append({
            "run_ref": run_id,
            "publication_ref": publication_id,
            "question_ref": key[0],
            "asker_ref": key[1],
            "direction": direction,
            "code": str(f["code"]),
            "check_id": None if is_holdout else f.get("check_id"),
            "repeat_num": None if is_holdout else f.get("repeat_num"),
            "turn_num": None if is_holdout else f.get("turn_num"),
            "answer_passed": None if is_holdout else f.get("answer_passed"),
            "is_holdout": is_holdout,
        })

    # Per-asker measures: NULL totals whenever ANY member in that asker is restricted (no subtraction leak!)
    askers = sorted({str(q.get("asker_ref") or "base") for q in questions} or {"base"})
    measures: list[dict[str, Any]] = []
    for asker in askers:
        has_restricted = restricted_present_by_asker.get(asker, False)
        asker_qs = [q for q in questions if str(q.get("asker_ref") or "base") == asker and not q.get("is_holdout")]
        if has_restricted:
            measures.append({
                "run_ref": run_id,
                "publication_ref": publication_id,
                "scope_ref": scope_id,
                "benchmark_version": None,
                "asker_ref": asker,
                "cohort": "main",
                "measure_id": "answer_accuracy",
                "policy_version": policy_version,
                "numerator": None,
                "denominator": None,
                "total_questions": None,
                "value_ratio": None,
                "status": "unknown_restricted",
                "restricted_member_present": True,
                "known_incomplete_count": None,
            })
        else:
            evaluable = [q for q in asker_qs if q.get("answer_verdict") in ("pass", "fail")]
            passed = [q for q in evaluable if q.get("answer_verdict") == "pass"]
            denom = len(evaluable)
            num = len(passed)
            measures.append({
                "run_ref": run_id,
                "publication_ref": publication_id,
                "scope_ref": scope_id,
                "benchmark_version": None,
                "asker_ref": asker,
                "cohort": "main",
                "measure_id": "answer_accuracy",
                "policy_version": policy_version,
                "numerator": num,
                "denominator": denom,
                "total_questions": len(asker_qs),
                "value_ratio": (num / denom) if denom > 0 else None,
                "status": "computed" if denom > 0 else "no_evaluable",
                "restricted_member_present": False,
                "known_incomplete_count": known_incomplete_count,
            })

    # Fix outcomes: require ALL merged member questions visible, NOT disputed, NOT benchmark_fix,
    # and BOTH sides of any retest comparison authorized for this viewer!
    visible_qids_base = {qid for (qid, asker) in visible_question_keys if asker == "base"}
    visible_fixes: list[dict[str, Any]] = []
    for fx in fix_outcomes:
        if fx.get("lever") == "benchmark_fix":
            continue
        member_qids = set(fx.get("member_question_ids") or ())
        if not member_qids:
            continue
        if member_qids & disputed_question_ids:
            continue
        if not member_qids.issubset(visible_qids_base):
            continue
        before_run = str(fx.get("before_run_ref") or run_id)
        retest_run = fx.get("retest_run_ref")
        if not is_scope_owner:
            if before_run not in viewer.readable_runs:
                continue
            if retest_run is not None and str(retest_run) not in viewer.readable_runs:
                continue
        if retest_run is not None and not fx.get("retest_publication_ref"):
            continue
        visible_fixes.append({
            "proposal_ref": str(fx["proposal_ref"]),
            "before_run_ref": before_run,
            "before_publication_ref": str(fx.get("before_publication_ref") or publication_id),
            "retest_run_ref": str(retest_run) if retest_run is not None else None,
            "retest_publication_ref": str(fx["retest_publication_ref"]) if fx.get("retest_publication_ref") else None,
            "lever": str(fx["lever"]),
            "action_code": str(fx["action_code"]),
            "owner_role": str(fx["owner_role"]),
            "confidence": str(fx["confidence"]),
            "reach": str(fx["reach"]),
            "outcome_status": str(fx["outcome_status"]),
            "improved": fx.get("improved"),
            "regressed": fx.get("regressed"),
            "changed": fx.get("changed"),
            "p_value": fx.get("p_value"),
            "verified_at": fx.get("verified_at"),
        })

    return AdvisorVisibilityResult(
        available=True,
        unavailable_reason=None,
        measures=tuple(measures),
        questions=tuple(visible_questions),
        findings=tuple(visible_findings),
        fix_outcomes=tuple(visible_fixes),
        guidance_available=viewer.has_volume_access,
    )
