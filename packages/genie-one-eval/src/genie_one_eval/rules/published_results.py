"""Pure projection and integrity verification for authoritative evaluation publication (Task 2A, uc 1.86).

Single source of truth for per-question evaluation decisions (`question_evaluation_results`),
run-level cohort measures (`run_evaluation_results`), content-derived `publication_id`, and
read-back `verify_publication_integrity`.

Purity rules (`test_rules_imports.py`):
- Imports only stdlib allowlist, `genie_one_eval.contracts.*`, and `genie_one_eval.rules.*`.
- No I/O, no wall-clock access (`published_at` is passed explicitly), no side effects.
- Never emits raw judge text, personal feedback, or hidden examples into published rows.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH, NOT_LEVELS
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.run import KIND_GROUP
from genie_one_eval.contracts.score import Score, counted_outcome
from genie_one_eval.rules.answer import NOT_SCORED, answer_check, answer_verdict
from genie_one_eval.rules.contamination import excluded_questions
from genie_one_eval.rules.publication_proofs import (
    asker_hash,
    base_group,
    proposal_proof,
    recorded_asker_hash,
    recorded_confidence,
    report_file,
    unique_fields,
    validate_members,
    validate_question_proofs,
    verification_payload,
)
from genie_one_eval.rules.review import ADVISORY_NON_MISS_CHECKS, review_findings

POLICY_VERSION = "1.0"
PUBLICATION_SCHEMA_VERSION = 2
PUBLICATION_STATUSES: frozenset[str] = frozenset({"complete", "partial", "failed"})

NO_PROPOSAL_REASONS: frozenset[str] = frozenset({
    "no_miss",
    "refused_unsupported_target",
    "disputed_reference",
    "no_rule",
    "incomplete_evidence",
    "held_out",
    "benchmark_fix_only",
    "reason_unavailable",
})

INCLUSION_REASONS: frozenset[str] = frozenset({
    "included",
    "excluded_contaminated",
    "excluded_holdout",
    "excluded_must_never_break",
    "excluded_not_scored",
    "excluded_persona",
    "excluded_unreadable_input",
})

_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_MEASURES_ORDER: tuple[tuple[str, str], ...] = (
    ("answer_accuracy", "computed"),
    ("source_quality", "computed"),
    ("consistency", "computed"),
    ("conversation_quality", "not_run"),
    ("fix_confidence", "computed"),
    ("context_readiness", "not_run"),
)
_MEASURE_CHECKS: dict[str, tuple[str, ...]] = {
    "source_quality": ("citation_match", "defined_term_cited", "freshness"),
    "consistency": ("consistency",),
}
_LEVEL_COHORT_ORDER: tuple[str, ...] = (
    "level:certified",
    "level:defined",
    "level:inferred",
    "level:routing",
    "level:not_scored",
)
_SUPPORTED_REF_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")


def report_heading(run_id: str, publication_id: str | None = None) -> str:
    """Bind the report body to the run and exact committed revision."""
    heading = f"# Genie One Eval report: run {run_id}"
    if publication_id is not None:
        heading += f"\n\nPublication: `{publication_id}`"
    return heading


@dataclass(frozen=True)
class PublishedRun:
    run_id: str
    publication_id: str
    policy_version: str
    schema_version: int
    published_at: datetime
    input_digest: str
    integrity_digest: str
    question_rows: tuple[dict[str, Any], ...]
    measure_rows: tuple[dict[str, Any], ...]
    meta_json: str


def _utc_iso(ts: datetime) -> str:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).isoformat()


def _sha256_json(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _asker_ref(persona: str | None) -> str:
    p = (persona or "").strip()
    if not p or p in ("base", "default"):
        return "base"
    if p.startswith("persona:"):
        return p
    return f"persona:{p}"


def _coerce_score(raw: Score | Mapping[str, Any]) -> Score:
    if isinstance(raw, Score):
        return raw
    data = dict(raw)
    if data.get("turn") in (0, "0"):
        data["turn"] = None
    if "evidence" not in data and isinstance(data.get("evidence_json"), str):
        try:
            parsed = json.loads(data["evidence_json"])
        except ValueError:
            parsed = {}
        data["evidence"] = parsed if isinstance(parsed, dict) else {}
    return Score.model_validate(data)


def _coerce_observation(raw: Observation | Mapping[str, Any]) -> Observation:
    if isinstance(raw, Observation):
        return raw
    if isinstance(raw.get("observation"), str):
        obs = Observation.from_json(raw["observation"])
        updates: dict[str, Any] = {}
        if obs.persona is None and raw.get("persona") is not None:
            updates["persona"] = raw["persona"]
        raw_turn = raw.get("turn")
        if obs.turn is None and raw_turn not in (None, 0, "0"):
            updates["turn"] = raw_turn
        return obs.model_copy(update=updates) if updates else obs
    data = dict(raw)
    if data.get("turn") in (0, "0"):
        data["turn"] = None
    return Observation.model_validate(data)


def _parse_expectations(q_row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Safely parse a questions row's expectations_json; return None on unreadable/non-dict input."""
    raw = q_row.get("expectations_json")
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str):
        if not raw.strip():
            return {}
        try:
            loaded = json.loads(raw)
        except ValueError:
            return None
        return dict(loaded) if isinstance(loaded, dict) else None
    return None


def _coerce_diagnosis(raw: Diagnosis | Mapping[str, Any]) -> Diagnosis:
    if isinstance(raw, Diagnosis):
        return raw
    if "evidence_json" in raw or "secondary_json" in raw:
        return Diagnosis.from_row(dict(raw))
    return Diagnosis.model_validate(dict(raw))


def _coerce_recommendation(raw: Recommendation | Mapping[str, Any]) -> Recommendation:
    if isinstance(raw, Recommendation):
        return raw
    if "expected_effect_json" in raw:
        return Recommendation.from_row(dict(raw))
    return Recommendation.model_validate(dict(raw))


def _parse_config(run: Mapping[str, Any]) -> dict[str, Any]:
    raw = run.get("config_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _parts(name: str, count: int) -> tuple[str, ...] | None:
    """Mirror recommend/levers/refs.py::parts: exactly `count` non-empty dot-separated parts."""
    pieces = tuple(name.split("."))
    if len(pieces) != count or any(not p for p in pieces):
        return None
    return pieces


def _supported_target(d: Diagnosis) -> bool:
    """Pure mirror of recommend/evidence.py::supported_target without importing recommend/."""
    effective_ref = (d.asset_ref or f"question:{d.question_id}").strip()
    kind, _, name = effective_ref.partition(":")
    if not name.strip() or d.category == "unsupported_claim":
        return False
    table = kind in ("table", "metric_view") and _parts(name, 3) is not None
    comment = table or (kind == "column" and _parts(name, 4) is not None)
    if d.category in ("vague_context", "hidden_from_identity", "too_much_access"):
        return table
    if d.category == "conflicting_definitions":
        return kind == "page"
    if d.category == "missing_context":
        return d.asset_ref is None or table or kind == "page"
    if d.category == "stale_context":
        return comment or kind == "page"
    if d.category == "out_of_scope_source":
        return comment or kind == "domain"
    if d.category == "out_of_scope_agent":
        return kind in ("agent", "domain")
    return True


def _retest_fix_question_ids(config: Mapping[str, Any]) -> set[str] | None:
    retest = config.get("retest")
    if not isinstance(retest, dict):
        return None
    qids = retest.get("question_ids")
    if not isinstance(qids, list):
        return None
    return {str(q) for q in qids if isinstance(q, str) and q}


def _level_cohort_of(expectations: Mapping[str, Any] | None) -> str | None:
    if expectations is None:
        return None
    strength = expectations.get("key_strength")
    if not isinstance(strength, str) or not strength:
        return None
    if NOT_LEVELS.get(strength) == NOT_SCORED:
        return "level:not_scored"
    if strength == "routing":
        return "level:routing"
    level = LEVEL_OF_STRENGTH.get(strength)
    return f"level:{level}" if level else None


def _score_counted(s: Score) -> str:
    return counted_outcome(s.check_id, s.outcome, s.evidence)


def _score_row_dict(s: Score) -> dict[str, Any]:
    return {
        "check_id": s.check_id,
        "outcome": s.outcome,
        "reason": s.reason,
        "evidence": s.evidence,
    }


def is_miss_check(check_id: str, reason: str | None) -> bool:
    """Checks that can establish a missed answer or requirement, not advisory or reference signals."""
    # diagnosis 1.32: a route miss (off_route too) is a miss: the route is a requirement.
    return check_id not in ADVISORY_NON_MISS_CHECKS and check_id != "reference_wrong"


def _all_checks_outcome(combined_scores: Sequence[Score], *, unreadable: bool) -> str | None:
    if unreadable:
        return None
    decided: list[str] = []
    for s in combined_scores:
        if not is_miss_check(s.check_id, s.reason):
            continue
        out = _score_counted(s)
        if out in ("pass", "fail"):
            decided.append(out)
    if "fail" in decided:
        return "fail"
    if "pass" in decided:
        return "pass"
    return "not_evaluable"


def _derive_non_verdict_reason(
    *,
    expectations: Mapping[str, Any] | None,
    is_not_scored: bool,
    is_contaminated: bool,
    held_out: bool,
    answer_basis: str | None,
    answer_outcome: str | None,
    counts_in_accuracy: bool,
    combined_by_check: Mapping[str, Score],
    obs_for_pair: Sequence[Observation],
    planned_repeats: int | None,
) -> str | None:
    if expectations is None:
        return "unreadable_input"
    if is_not_scored:
        return "not_scored_draft"
    if answer_outcome in ("pass", "fail"):
        if counts_in_accuracy:
            return None
        if is_contaminated:
            return "contaminated"
        if held_out:
            return "held_out"
        return None

    # answer_outcome is None -> explain why there is no answer verdict
    if is_contaminated:
        return "contaminated"
    if answer_basis is None:
        return "no_expectation"
    if answer_basis == "persona_outcome":
        po = combined_by_check.get("persona_outcome")
        if po is not None and po.reason:
            return po.reason
    elif answer_basis == "facts_match":
        fm = combined_by_check.get("facts_match")
        if fm is not None:
            if fm.reason == "values_found":
                corr = combined_by_check.get("correctness")
                if corr is not None and corr.reason:
                    return corr.reason
                return "judge_no_verdict"
            if fm.reason:
                return fm.reason
    else:
        primary = combined_by_check.get(answer_basis)
        if primary is not None and primary.reason:
            return primary.reason

    # Fallback from observations (errored / missing repeats)
    errored = [o for o in obs_for_pair if o.status != "completed" or o.error is not None]
    if errored:
        if any(o.error is not None and o.error.code == "guardrail_refused" for o in errored):
            return "guardrail_refused"
        if any(o.error is not None and o.error.code == "persona_unavailable" for o in errored):
            return "persona_unavailable"
        return "repeat_error"
    completed_repeats = {o.repeat for o in obs_for_pair if o.status == "completed" and o.error is None}
    if not completed_repeats or (planned_repeats is not None and len(completed_repeats) < planned_repeats):
        return "incomplete_ask"
    return "not_evaluable"


def _derive_no_proposal_reason(
    *,
    proposal_ids: Sequence[str],
    diagnosis: Diagnosis | None,
    has_refusal: bool,
    held_out: bool,
    is_contaminated: bool,
    disputed_reference: bool,
    incomplete: bool,
    coverage: str,
    answer_outcome: str | None,
    all_checks_outcome: str | None,
    has_investigate: bool,
    has_improve_benchmark: bool = False,
    non_verdict_reason: str | None = None,
    run_status: str = "succeeded",
    unplaced_reason: str | None = None,
) -> str | None:
    if proposal_ids:
        return None
    if diagnosis is not None:
        if diagnosis.category == "unsupported_claim" or not _supported_target(diagnosis):
            return "refused_unsupported_target"
        if has_refusal:
            return "refused_unsupported_target"
        if held_out and diagnosis.category != "benchmark_fix":
            return "held_out"
        if disputed_reference:
            return "disputed_reference"
        if incomplete or coverage != "complete" or is_contaminated:
            return "incomplete_evidence"
        if diagnosis.category in ("vague_context", "conflicting_definitions", "hidden_from_identity"):
            return "incomplete_evidence"
        return "reason_unavailable"

    if has_refusal:
        return "refused_unsupported_target"
    if disputed_reference:
        return "disputed_reference"
    has_miss = answer_outcome == "fail" or all_checks_outcome == "fail" or has_investigate
    if incomplete or coverage != "complete" or is_contaminated or run_status in ("partial", "failed"):
        return "incomplete_evidence"
    if has_miss:
        if held_out:
            return "held_out"
        return "no_rule" if unplaced_reason == "no_rule" else "reason_unavailable"
    if has_improve_benchmark or non_verdict_reason == "no_expectation":
        return "benchmark_fix_only"
    if answer_outcome == "pass" or all_checks_outcome == "pass":
        return "no_miss" if unplaced_reason == "no_miss" else "reason_unavailable"
    if non_verdict_reason == "not_scored_draft":
        return "reason_unavailable"
    return "incomplete_evidence"


def _publication_status(status: str, rows: Sequence[Mapping[str, Any]]) -> str:
    if status == "failed":
        return "failed"
    if status == "partial" or any(
        r["incomplete"] or r["coverage"] != "complete" for r in rows if r["asker_ref"] == "base"
    ):
        return "partial"
    return "complete"


def _cohort_coverage(run_status: str, member_rows: Sequence[Mapping[str, Any]]) -> str:
    if not member_rows or run_status == "failed":
        return "unavailable"
    if any(r["coverage"] == "unavailable" for r in member_rows):
        return "unavailable"
    if run_status == "partial" or any(r["incomplete"] or r["coverage"] == "partial" for r in member_rows):
        return "partial"
    return "complete"


def _zero_denominator_reason(
    *,
    measure_id: str,
    run_status: str,
    member_rows: Sequence[Mapping[str, Any]],
    cohort: str,
) -> str:
    if cohort == "level:not_scored":
        return "not_scored_draft"
    if measure_id == "fix_confidence":
        return "no_diagnosed_misses"
    if not member_rows:
        return "no_eligible_questions"
    if run_status == "failed":
        return "all_repeats_errored"
    if all(r.get("non_verdict_reason") == "no_expectation" for r in member_rows) and measure_id == "answer_accuracy":
        return "no_expectations"
    return "no_evaluable_questions"


def _coverage_from_checks(
    member_qids: Sequence[str],
    combined_by_q: Mapping[str, Sequence[Score]],
    check_ids: tuple[str, ...],
) -> tuple[int, int]:
    """Question-level pass/evaluable counts matching report/scorecard.py::coverage."""
    evaluable = 0
    passed = 0
    for qid in member_qids:
        outcomes = [
            _score_counted(s)
            for s in combined_by_q.get(qid, ())
            if s.check_id in check_ids and _score_counted(s) in ("pass", "fail")
        ]
        if not outcomes:
            continue
        evaluable += 1
        if all(o == "pass" for o in outcomes):
            passed += 1
    return evaluable, passed


def published_diagnostics(rows: Sequence[Mapping[str, Any]]) -> tuple[dict[str, str], int]:
    """Main scorecard and report: only recorded categories and distinct base answers, never turn checks."""
    diagnoses = {}
    earlier = set()
    for row in rows:
        if row["asker_ref"] != "base" or row["inclusion_reason"] != "included":
            continue
        qid = row["question_id"]
        evidence = json.loads(row["evidence_refs_json"])
        if category := evidence.get("diagnosis_category"):
            diagnoses[qid] = category
        for check in evidence["checks"]:
            if (check["check_id"] == "earlier_conversation" and not check.get("turn")
                    and check["repeat"] > 0 and check["outcome"] == "fail"):
                earlier.add((qid, check["repeat"]))
    return diagnoses, len(earlier)


def published_failures(measure: Mapping[str, Any], questions: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """Question links supported by one committed measure, within its own asker and cohort."""
    if measure.get("status") != "computed":
        return []
    members = sorted(set(json.loads(measure["member_question_ids_json"])))
    mid = measure["measure_id"]
    if mid == "answer_accuracy":
        return [qid for qid in members if questions[qid].get("answer_outcome") == "fail"]
    if mid == "fix_confidence":
        evidence = {q: json.loads(questions[q]["evidence_refs_json"]) for q in members}
        if all(e.get("schema_version") == 2 for e in evidence.values()):
            return [q for q in members if recorded_confidence(evidence[q]) != "Likely"]
        # Every member is a diagnosed miss. Zero Likely proves *all* failed,
        # even those with Possible proposals. V1 otherwise only proves failure
        # for misses without proposals: it does not pin each proposal's confidence.
        if measure.get("numerator") == 0:
            return members
        return [qid for qid in members if json.loads(questions[qid]["proposal_ids_json"]) == []]
    checks = _MEASURE_CHECKS.get(mid, ())
    return [
        qid for qid in members
        if any(
            not check.get("turn") and check.get("repeat") == 0
            and check.get("check_id") in checks and check.get("outcome") == "fail"
            for check in json.loads(questions[qid]["evidence_refs_json"]).get("checks", ())
        )
    ]


def _canonical_question_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "run_id": str(row["run_id"]),
        "publication_id": str(row["publication_id"]),
        "question_id": str(row["question_id"]),
        "asker_ref": str(row["asker_ref"]),
        "policy_version": str(row["policy_version"]),
        "answer_basis": row.get("answer_basis"),
        "answer_outcome": row.get("answer_outcome"),
        "counts_in_accuracy": bool(row["counts_in_accuracy"]),
        "non_verdict_reason": row.get("non_verdict_reason"),
        "inclusion_reason": row.get("inclusion_reason"),
        "all_checks_outcome": row.get("all_checks_outcome"),
        "coverage": str(row["coverage"]),
        "incomplete": bool(row["incomplete"]),
        "blocked": bool(row["blocked"]),
        "held_out": bool(row["held_out"]),
        "primary_review": row.get("primary_review"),
        "findings_json": str(row["findings_json"]),
        "proposal_ids_json": str(row["proposal_ids_json"]),
        "no_proposal_reason": row.get("no_proposal_reason"),
        "evidence_refs_json": str(row["evidence_refs_json"]),
    }


def _canonical_measure_row(row: Mapping[str, Any]) -> dict[str, Any]:
    val = row.get("value")
    return {
        "run_id": str(row["run_id"]),
        "publication_id": str(row["publication_id"]),
        "cohort": str(row["cohort"]),
        "asker_ref": str(row["asker_ref"]),
        "measure_id": str(row["measure_id"]),
        "policy_version": str(row["policy_version"]),
        "status": str(row["status"]),
        "numerator": None if row.get("numerator") is None else int(row["numerator"]),
        "denominator": int(row["denominator"]),
        "total": int(row["total"]),
        "value": None if val is None else float(val),
        "coverage": str(row["coverage"]),
        "unknown_reason": row.get("unknown_reason"),
        "member_question_ids_json": str(row["member_question_ids_json"]),
    }


def _publication_id(
    policy_version: str, input_digest: str, questions: Sequence[Mapping[str, Any]], measures: Sequence[Mapping[str, Any]],
    version: int, proofs: list[dict],
) -> str:
    """Same content address before staging and after reading back the typed rows."""
    def decisions(row):
        return {k: v for k, v in row.items() if k not in ("published_at", "publication_id")}

    return _sha256_json({
        "schema_version": version,
        **({"verification_proofs": proofs} if version == 2 else {}),
        "policy_version": policy_version,
        "input_digest": input_digest,
        "question_rows": sorted(map(decisions, questions), key=lambda r: (r["question_id"], r["asker_ref"])),
        "measure_rows": sorted(map(decisions, measures), key=lambda r: (r["cohort"], r["asker_ref"], r["measure_id"])),
    })


def _integrity_digest(
    question_rows: Sequence[Mapping[str, Any]],
    measure_rows: Sequence[Mapping[str, Any]],
    version: int, proofs: list[dict],
) -> str:
    """Canonical rows including the publication ID but not the staging timestamp."""
    return _sha256_json({
        "schema_version": version,
        **({"verification_proofs": proofs} if version == 2 else {}),
        "question_rows": sorted(question_rows, key=lambda r: (r["question_id"], r["asker_ref"])),
        "measure_rows": sorted(measure_rows, key=lambda r: (r["cohort"], r["asker_ref"], r["measure_id"])),
    })


def _contaminated_ids(run: Mapping[str, Any]) -> set[str]:
    raw = run.get("config_json")
    if isinstance(raw, dict):
        qids, _ = excluded_questions({"config_json": json.dumps(raw)})
        return qids
    qids, _ = excluded_questions(dict(run))
    return qids


def _compute_input_digest(
    *,
    run: Mapping[str, Any],
    status: str,
    config: Mapping[str, Any],
    questions: Sequence[Mapping[str, Any]],
    scores: Sequence[Score],
    observations: Sequence[Observation],
    diagnoses: Sequence[Diagnosis],
    proposals: Mapping[str, dict],
    refusals: Sequence[Score],
) -> str:
    """Hash canonical pinned evaluation inputs only (excluding volatile timestamps, cost, job_run_id, principal)."""
    contaminated = sorted(_contaminated_ids(run))
    retest_qids = sorted(_retest_fix_question_ids(config) or ())
    q_inputs = sorted(
        (
            {
                "question_id": str(q["question_id"]),
                "kind": str(q.get("kind") or "target"),
                "question": str(q.get("question") or ""),
                "expectations_json": q.get("expectations_json"),
            }
            for q in questions
        ),
        key=lambda r: r["question_id"],
    )
    s_inputs = sorted(
        (
            {
                "question_id": s.question_id,
                "repeat": s.repeat,
                "persona": _asker_ref(s.persona),
                "turn": s.turn,
                "check_id": s.check_id,
                "outcome": s.outcome,
                "reason": s.reason,
                "grader_kind": s.grader_kind,
                "grader_ref": s.grader_ref,
                "trace_id": s.trace_id,
                "counted_outcome": _score_counted(s),
            }
            for s in (*scores, *refusals)
        ),
        key=lambda r: (r["question_id"], r["persona"], r["repeat"], r["turn"] or 0, r["check_id"], r["outcome"]),
    )
    o_inputs = sorted(
        (
            {
                "question_id": o.question_id,
                "repeat": o.repeat,
                "persona": _asker_ref(o.persona),
                "turn": o.turn,
                "status": o.status,
                "error_code": o.error.code if o.error else None,
                "trace_id": o.trace_id,
                "trace_status": o.trace_status,
            }
            for o in observations
        ),
        key=lambda r: (r["question_id"], r["persona"], r["repeat"], r["turn"] or 0),
    )
    d_inputs = sorted(
        (
            {
                "question_id": d.question_id,
                "persona": _asker_ref(d.persona),
                "category": d.category,
                "asset_ref": d.asset_ref,
                "confidence": d.confidence,
            }
            for d in diagnoses
        ),
        key=lambda r: (r["question_id"], r["persona"]),
    )
    return _sha256_json({
        "schema_version": PUBLICATION_SCHEMA_VERSION,
        "policy_version": POLICY_VERSION,
        "run_id": str(run["run_id"]),
        "status": str(status),
        "question_set_ref": run.get("question_set_ref"),
        "question_set_version": run.get("question_set_version"),
        "scope_id": run.get("scope_id"),
        "scope_version": run.get("scope_version"),
        "benchmark_version": run.get("benchmark_version"),
        "repeats": run.get("repeats"),
        "contaminated": contaminated,
        "retest_question_ids": retest_qids,
        "questions": q_inputs,
        "scores": s_inputs,
        "observations": o_inputs,
        "diagnoses": d_inputs,
        "recommendations": proposals,
    })


def build_publication(
    *,
    run: Mapping[str, Any],
    questions: Sequence[Mapping[str, Any]],
    scores: Sequence[Score | Mapping[str, Any]],
    observations: Sequence[Observation | Mapping[str, Any]],
    diagnoses: Sequence[Diagnosis | Mapping[str, Any]],
    recommendations: Sequence[Recommendation | Mapping[str, Any]],
    published_at: datetime,
    status: str,
    refusals: Sequence[Score | Mapping[str, Any]] | None = None,
    unplaced: Mapping[tuple[str, str, str], str] | None = None,
) -> PublishedRun:
    """Build from pinned evidence. Only a recorded attribution decision for the
    exact (run, question, asker) can establish no_rule or no_miss. The legacy
    grade phase logs aggregate reasons, so those are unavailable at publish."""
    run_id = str(run["run_id"])
    config = _parse_config(run)
    contaminated_ids = _contaminated_ids(run)
    retest_fix_qids = _retest_fix_question_ids(config)
    raw_repeats = run.get("repeats")
    planned_repeats = int(raw_repeats) if isinstance(raw_repeats, int) and not isinstance(raw_repeats, bool) and raw_repeats > 0 else None

    raw_scores = [_coerce_score(s) for s in scores]
    norm_scores = [s for s in raw_scores if s.run_id == run_id]
    raw_refusals = [_coerce_score(s) for s in (refusals or ())]
    norm_refusals = [s for s in raw_refusals if s.run_id == run_id]
    raw_obs = [_coerce_observation(o) for o in observations]
    norm_obs = [o for o in raw_obs if o.run_id == run_id]
    raw_diags = [_coerce_diagnosis(d) for d in diagnoses]
    norm_diags = [d for d in raw_diags if d.run_id == run_id]
    run_questions = [
        q for q in questions if q.get("run_id") in (None, run_id)
    ]
    known = {q["question_id"] for q in run_questions}
    proposals: dict[str, dict] = {}
    norm_recs = []
    for raw in recommendations:
        rec = _coerce_recommendation(raw)
        if rec.run_id != run_id:
            continue
        if rec.recommendation_id in proposals or not validate_members(rec) <= known:
            raise ValueError("proposal_members_ambiguous")
        stored = dict(raw) if isinstance(raw, Mapping) and "expected_effect_json" in raw else rec.to_row()
        proposals[rec.recommendation_id] = proposal_proof(stored)
        norm_recs.append(rec)

    input_digest = _compute_input_digest(
        run=run,
        status=status,
        config=config,
        questions=run_questions,
        scores=norm_scores,
        observations=norm_obs,
        diagnoses=norm_diags,
        proposals=proposals,
        refusals=norm_refusals,
    )

    # Index evidence by (question_id, asker_ref)
    combined_by_pair: dict[tuple[str, str], list[Score]] = {}
    attempts_by_pair: dict[tuple[str, str], list[Score]] = {}
    refusal_by_pair: dict[tuple[str, str], list[str]] = {}
    persona_askers_by_q: dict[str, set[str]] = {}

    for s in norm_scores:
        asker = _asker_ref(s.persona)
        if asker != "base":
            persona_askers_by_q.setdefault(s.question_id, set()).add(asker)
        if s.repeat == 0 and s.turn is None:
            combined_by_pair.setdefault((s.question_id, asker), []).append(s)
        else:
            attempts_by_pair.setdefault((s.question_id, asker), []).append(s)
    for s in (*norm_scores, *norm_refusals):
        if s.check_id != "recommendation":
            continue
        asker = _asker_ref(s.persona)
        if asker != "base":
            persona_askers_by_q.setdefault(s.question_id, set()).add(asker)
        refusal_by_pair.setdefault((s.question_id, asker), []).append(s.reason or "refused")

    obs_by_pair: dict[tuple[str, str], list[Observation]] = {}
    for o in norm_obs:
        asker = _asker_ref(o.persona)
        if asker != "base":
            persona_askers_by_q.setdefault(o.question_id, set()).add(asker)
        obs_by_pair.setdefault((o.question_id, asker), []).append(o)

    diag_by_pair: dict[tuple[str, str], Diagnosis] = {}
    for d in norm_diags:
        asker = _asker_ref(d.persona)
        if asker != "base":
            persona_askers_by_q.setdefault(d.question_id, set()).add(asker)
        if (d.question_id, asker) in diag_by_pair:
            raise ValueError("ambiguous_diagnosis")
        diag_by_pair[(d.question_id, asker)] = d

    # Grade emits ordinary proposals only for base. An access-removal ID does
    # not encode a persona; never borrow an asker's eligibility on a tie.
    recs_by_pair: dict[tuple[str, str], list[Recommendation]] = {}
    for rec in norm_recs:
        for qid in rec.expected_effect.question_ids:
            asker = "base"
            if rec.lever == "access_removal":
                matches = [a for (q, a), d in diag_by_pair.items() if q == qid and a != "base"
                           and d.category == "too_much_access" and d.asset_ref == rec.target_ref]
                if len(matches) != 1:
                    raise ValueError("proposal_asker_unproven")
                asker, = matches
            recs_by_pair.setdefault((qid, asker), []).append(rec)

    sorted_questions = sorted(run_questions, key=lambda q: str(q["question_id"]))
    # Seal crossed attempts as unreadable now. A later replacement observation
    # cannot turn them into an authorized baseline for a future comparison.
    bind_group = run.get("eval_identity") == KIND_GROUP and (
        run.get("publication_required_version") == PUBLICATION_SCHEMA_VERSION or "asking_groups" in config
    )
    group = base_group(config) if bind_group else None
    group_hash = asker_hash(group.group_id, group.group_name) if group else None
    q_expectations: dict[str, dict[str, Any] | None] = {}
    q_kinds: dict[str, str] = {}
    draft_question_rows: list[dict[str, Any]] = []

    for q_row in sorted_questions:
        qid = str(q_row["question_id"])
        q_kind = str(q_row.get("kind") or "target")
        q_kinds[qid] = q_kind
        expected = _parse_expectations(q_row)
        q_expectations[qid] = expected

        askers = ["base", *sorted(persona_askers_by_q.get(qid, ()))]
        is_contaminated = qid in contaminated_ids
        is_not_scored = bool(expected is not None and NOT_LEVELS.get(expected.get("key_strength")) == NOT_SCORED)
        held_out = bool(expected is not None and expected.get("holdout") is True)

        for asker in askers:
            pair_combined = combined_by_pair.get((qid, asker), [])
            pair_attempts = attempts_by_pair.get((qid, asker), [])
            pair_obs = obs_by_pair.get((qid, asker), [])
            crossed = group is not None and asker == "base" and any(
                o.identity != group.group_id or o.run_as != group.group_name for o in pair_obs
            )
            exp = None if crossed else expected
            combined_by_check = {s.check_id: s for s in pair_combined}
            diag = diag_by_pair.get((qid, asker))

            # Answer basis & verdict
            pair_combined_dicts = [_score_row_dict(s) for s in pair_combined]
            if exp is None or is_not_scored:
                answer_basis: str | None = None
                answer_outcome: str | None = None
            elif asker == "base":
                answer_basis = answer_check(exp)
                answer_outcome = answer_verdict(answer_basis, pair_combined_dicts, trusted=True)
            else:
                answer_basis = "persona_outcome"
                po = combined_by_check.get("persona_outcome")
                if po is not None:
                    po_out = _score_counted(po)
                    answer_outcome = po_out if po_out in ("pass", "fail") else None
                else:
                    answer_outcome = None

            # Cohort inclusion reason & counts_in_accuracy
            if exp is None:
                inclusion_reason = "excluded_unreadable_input"
            elif asker != "base":
                inclusion_reason = "excluded_persona"
            elif is_contaminated:
                inclusion_reason = "excluded_contaminated"
            elif is_not_scored:
                inclusion_reason = "excluded_not_scored"
            elif q_kind == "must_never_break":
                inclusion_reason = "excluded_must_never_break"
            elif held_out:
                inclusion_reason = "excluded_holdout"
            else:
                inclusion_reason = "included"

            counts_in_accuracy = inclusion_reason == "included" and answer_outcome in ("pass", "fail")

            non_verdict_reason = _derive_non_verdict_reason(
                expectations=exp,
                is_not_scored=is_not_scored,
                is_contaminated=is_contaminated,
                held_out=held_out,
                answer_basis=answer_basis,
                answer_outcome=answer_outcome,
                counts_in_accuracy=counts_in_accuracy,
                combined_by_check=combined_by_check,
                obs_for_pair=pair_obs,
                planned_repeats=planned_repeats,
            )

            all_checks_outcome = _all_checks_outcome(pair_combined, unreadable=(exp is None))

            non_turn_obs = [o for o in pair_obs if o.turn is None]
            has_non_turn_traces = bool(non_turn_obs) and (
                any(o.trace_id is not None or o.trace_status is not None for o in non_turn_obs)
                or any(s.trace_id is not None for s in pair_attempts if s.check_id == "reference_wrong")
            )
            observed_traces = (
                {o.repeat: o.trace_id for o in non_turn_obs}
                if has_non_turn_traces
                else None
            )

            review = review_findings(
                question_id=qid,
                asker_ref=asker,
                expectations=exp,
                combined_scores=pair_combined,
                attempt_scores=pair_attempts,
                observations=pair_obs,
                question_text=q_row.get("question"),
                answer_basis=answer_basis,
                answer_outcome=answer_outcome,
                held_out=held_out,
                planned_repeats=planned_repeats,
                observed_traces=observed_traces,
                run_id=run_id,
            )

            findings_dicts = [r.to_dict() for r in review.reasons]
            disputed_reference = any(r.code in ("review_expectation", "clarify_question") for r in review.reasons)
            has_investigate = any(r.direction == "investigate" for r in review.reasons)
            has_improve_benchmark = any(r.direction == "improve_benchmark" for r in review.reasons)

            refusal_reasons = sorted(set(refusal_by_pair.get((qid, asker), ())))
            eligible = (
                status in ("succeeded", "partial") and diag is not None and _supported_target(diag)
                and q_row.get("kind") == "target" and _asker_ref(q_row.get("persona")) == asker
                and len(combined_by_check) == len(pair_combined)
                and (answer_outcome == "fail" or all_checks_outcome == "fail")
                and not (held_out or is_contaminated or is_not_scored or disputed_reference or refusal_reasons)
                and exp is not None and not review.blocked and not review.incomplete and review.coverage == "complete"
                and planned_repeats is not None and len(pair_obs) == planned_repeats
                and all(not o.turn and o.status == "completed" and o.error is None for o in pair_obs)
                and sorted(o.repeat for o in pair_obs) == list(range(1, planned_repeats + 1))
            )
            members = sorted(recs_by_pair.get((qid, asker), ()), key=lambda r: r.recommendation_id)
            proposal_ids = [r.recommendation_id for r in members]
            proposal_proofs = [
                dict(proposals[r.recommendation_id], eligible=bool(
                    eligible and diag and diag.category == r.category
                    and (diag.asset_ref or f"question:{qid}") == r.target_ref
                ))
                for r in members
            ]

            no_proposal_reason = _derive_no_proposal_reason(
                proposal_ids=proposal_ids,
                diagnosis=diag,
                has_refusal=bool(refusal_reasons),
                held_out=held_out,
                is_contaminated=is_contaminated,
                disputed_reference=disputed_reference,
                incomplete=review.incomplete,
                coverage=review.coverage,
                answer_outcome=answer_outcome,
                all_checks_outcome=all_checks_outcome,
                has_investigate=has_investigate,
                has_improve_benchmark=has_improve_benchmark,
                non_verdict_reason=non_verdict_reason,
                run_status=status,
                unplaced_reason=(unplaced or {}).get((run_id, qid, asker)),
            )

            # Pinned reference IDs & closed codes ONLY (never raw judge text, answers, or personal feedback)
            check_refs = sorted(
                (
                    {
                        "check_id": s.check_id,
                        "repeat": s.repeat,
                        "turn": s.turn,
                        "outcome": s.outcome,
                        "reason": s.reason,
                        "grader_kind": s.grader_kind,
                        "grader_ref": s.grader_ref,
                        "trace_id": s.trace_id,
                    }
                    for s in (*pair_combined, *pair_attempts)
                ),
                key=lambda c: (c["check_id"], c["repeat"], c["turn"] or 0),
            )
            attempt_refs = sorted(
                (
                    {
                        "repeat": o.repeat,
                        "turn": o.turn,
                        "status": o.status,
                        "trace_id": o.trace_id,
                        "trace_status": o.trace_status,
                        "error_code": o.error.code if o.error else None,
                    }
                    for o in pair_obs
                ),
                key=lambda a: (a["repeat"], a["turn"] or 0),
            )
            trace_ids = sorted({
                t for t in (
                    *(o.trace_id for o in pair_obs),
                    *(s.trace_id for s in (*pair_combined, *pair_attempts)),
                )
                if isinstance(t, str) and t.strip()
            })
            turns = sorted({
                t for t in (
                    *(o.turn for o in pair_obs if o.turn is not None),
                    *(s.turn for s in pair_attempts if s.turn is not None),
                )
            })
            evidence_refs = {
                "schema_version": PUBLICATION_SCHEMA_VERSION,
                **({"asker_hash": group_hash} if group_hash and asker == "base" else {}),
                "proposal_proofs": proposal_proofs,
                "checks": check_refs,
                "traces": trace_ids,
                "attempts": attempt_refs,
                "turns": turns,
                "incomplete_reasons": list(review.incomplete_reasons),
                "diagnosis_category": diag.category if diag is not None else None,
                "refusal_reasons": refusal_reasons,
            }

            draft_question_rows.append({
                "run_id": run_id,
                "question_id": qid,
                "asker_ref": asker,
                "policy_version": POLICY_VERSION,
                "answer_basis": answer_basis,
                "answer_outcome": answer_outcome,
                "counts_in_accuracy": counts_in_accuracy,
                "non_verdict_reason": non_verdict_reason,
                "inclusion_reason": inclusion_reason,
                "all_checks_outcome": all_checks_outcome,
                "coverage": review.coverage,
                "incomplete": review.incomplete,
                "blocked": review.blocked,
                "held_out": held_out,
                "primary_review": review.primary,
                "findings_json": json.dumps(findings_dicts, sort_keys=True),
                "proposal_ids_json": json.dumps(proposal_ids),
                "no_proposal_reason": no_proposal_reason,
                "evidence_refs_json": json.dumps(evidence_refs, sort_keys=True),
                "published_at": published_at,
            })

    # --- Build run_evaluation_results cohort measures -----------------------
    base_rows = [r for r in draft_question_rows if r["asker_ref"] == "base"]
    base_combined_by_q = {
        qid: combined_by_pair.get((qid, "base"), ())
        for qid in (r["question_id"] for r in base_rows)
    }
    likely_rec_qids = {r["question_id"] for r in base_rows
                       if recorded_confidence(json.loads(r["evidence_refs_json"])) == "Likely"}
    base_diag_qids = {d.question_id for d in norm_diags if _asker_ref(d.persona) == "base"}

    draft_measure_rows: list[dict[str, Any]] = []

    def _add_accuracy_measure(cohort: str, asker_ref: str, member_rows: Sequence[Mapping[str, Any]]) -> None:
        member_ids = sorted(r["question_id"] for r in member_rows)
        cov = _cohort_coverage(status, member_rows)
        if cohort == "level:not_scored":
            decided: list[Mapping[str, Any]] = []
        else:
            decided = [r for r in member_rows if r["answer_outcome"] in ("pass", "fail")]
        denom = len(decided)
        total = len(member_ids)
        if denom > 0:
            num: int | None = sum(1 for r in decided if r["answer_outcome"] == "pass")
            val: float | None = num / denom
            m_status = "computed"
            unknown_reason: str | None = None
        else:
            num = None
            val = None
            m_status = "no_evaluable"
            unknown_reason = _zero_denominator_reason(
                measure_id="answer_accuracy", run_status=status, member_rows=member_rows, cohort=cohort,
            )
        draft_measure_rows.append({
            "run_id": run_id,
            "cohort": cohort,
            "asker_ref": asker_ref,
            "measure_id": "answer_accuracy",
            "policy_version": POLICY_VERSION,
            "status": m_status,
            "numerator": num,
            "denominator": denom,
            "total": total,
            "value": val,
            "coverage": cov,
            "unknown_reason": unknown_reason,
            "member_question_ids_json": json.dumps(member_ids),
            "published_at": published_at,
        })

    # 1. Overall cohort (all base `included` questions — never mixes contaminated/holdout/mnb/draft/persona)
    overall_rows = [r for r in base_rows if r["inclusion_reason"] == "included"]
    overall_ids = sorted(r["question_id"] for r in overall_rows)
    overall_cov = _cohort_coverage(status, overall_rows)

    for measure_id, mode in _MEASURES_ORDER:
        if measure_id == "answer_accuracy":
            _add_accuracy_measure("overall", "base", overall_rows)
        elif mode == "not_run":
            draft_measure_rows.append({
                "run_id": run_id,
                "cohort": "overall",
                "asker_ref": "base",
                "measure_id": measure_id,
                "policy_version": POLICY_VERSION,
                "status": "not_run",
                "numerator": None,
                "denominator": 0,
                "total": len(overall_ids),
                "value": None,
                "coverage": overall_cov,
                "unknown_reason": "not_run",
                "member_question_ids_json": json.dumps(overall_ids),
                "published_at": published_at,
            })
        elif measure_id == "fix_confidence":
            miss_ids = sorted(qid for qid in overall_ids if qid in base_diag_qids)
            denom = len(miss_ids)
            if denom > 0:
                num = sum(1 for qid in miss_ids if qid in likely_rec_qids)
                val = num / denom
                m_status = "computed"
                unknown_reason = None
            else:
                num = None
                val = None
                m_status = "no_evaluable"
                unknown_reason = "no_diagnosed_misses"
            draft_measure_rows.append({
                "run_id": run_id,
                "cohort": "overall",
                "asker_ref": "base",
                "measure_id": "fix_confidence",
                "policy_version": POLICY_VERSION,
                "status": m_status,
                "numerator": num,
                "denominator": denom,
                "total": denom,
                "value": val,
                "coverage": overall_cov,
                "unknown_reason": unknown_reason,
                "member_question_ids_json": json.dumps(miss_ids),
                "published_at": published_at,
            })
        else:
            denom, passed = _coverage_from_checks(overall_ids, base_combined_by_q, _MEASURE_CHECKS[measure_id])
            if denom > 0:
                num = passed
                val = passed / denom
                m_status = "computed"
                unknown_reason = None
            else:
                num = None
                val = None
                m_status = "no_evaluable"
                unknown_reason = _zero_denominator_reason(
                    measure_id=measure_id, run_status=status, member_rows=overall_rows, cohort="overall",
                )
            draft_measure_rows.append({
                "run_id": run_id,
                "cohort": "overall",
                "asker_ref": "base",
                "measure_id": measure_id,
                "policy_version": POLICY_VERSION,
                "status": m_status,
                "numerator": num,
                "denominator": denom,
                "total": len(overall_ids),
                "value": val,
                "coverage": overall_cov,
                "unknown_reason": unknown_reason,
                "member_question_ids_json": json.dumps(overall_ids),
                "published_at": published_at,
            })

    # 2. By-level cohorts (base, non-contaminated, non-holdout, non-must_never_break)
    level_buckets: dict[str, list[dict[str, Any]]] = {}
    for r in base_rows:
        if r["inclusion_reason"] not in ("included", "excluded_not_scored"):
            continue
        cohort = _level_cohort_of(q_expectations.get(r["question_id"]))
        if cohort is not None:
            level_buckets.setdefault(cohort, []).append(r)
    for cohort in _LEVEL_COHORT_ORDER:
        if cohort in level_buckets:
            _add_accuracy_measure(cohort, "base", level_buckets[cohort])

    # 3. Holdout cohort (base non-contaminated held-out questions)
    holdout_rows = [r for r in base_rows if r["inclusion_reason"] == "excluded_holdout"]
    if holdout_rows:
        _add_accuracy_measure("holdout", "base", holdout_rows)

    # 4. Must-never-break cohort (base non-contaminated must_never_break questions)
    mnb_rows = [r for r in base_rows if r["inclusion_reason"] == "excluded_must_never_break"]
    if mnb_rows:
        _add_accuracy_measure("must_never_break", "base", mnb_rows)

    # 5. Control cohort (retest companion target/conversation questions outside retest.question_ids)
    if retest_fix_qids is not None:
        control_rows = [
            r for r in overall_rows
            if q_kinds.get(r["question_id"]) in ("target", "conversation")
            and r["question_id"] not in retest_fix_qids
        ]
        if control_rows:
            _add_accuracy_measure("control", "base", control_rows)

    # 6. Persona cohorts (one cohort per persona asker, non-contaminated, non-holdout)
    persona_buckets: dict[str, list[dict[str, Any]]] = {}
    for r in draft_question_rows:
        if r["asker_ref"] != "base" and r["question_id"] not in contaminated_ids and not r["held_out"]:
            persona_buckets.setdefault(r["asker_ref"], []).append(r)
    for asker in sorted(persona_buckets):
        _add_accuracy_measure(asker, asker, persona_buckets[asker])

    return _seal(run_id, published_at, input_digest, draft_question_rows, draft_measure_rows,
                 _publication_status(status, draft_question_rows), [])


def bind_verifications(candidate: PublishedRun, proofs: Sequence[dict]) -> PublishedRun:
    """Seal a *candidate* once RT-1 has read its answers, before any staged write."""
    meta = json.loads(candidate.meta_json)
    if (candidate.schema_version != PUBLICATION_SCHEMA_VERSION or candidate.policy_version != POLICY_VERSION
            or meta["verification_proofs"]):
        raise ValueError("verification_candidate_invalid")
    payload = verification_payload(sorted(proofs, key=lambda p: p["recommendation_id"]), candidate.run_id)
    return _seal(candidate.run_id, candidate.published_at, candidate.input_digest, candidate.question_rows,
                 candidate.measure_rows, meta["publication_status"], payload)


def _seal(run_id: str, published_at: datetime, input_digest: str, draft_question_rows: Sequence[dict],
          draft_measure_rows: Sequence[dict], publication_status: str, proofs: list[dict]) -> PublishedRun:
    publication_id = _publication_id(POLICY_VERSION, input_digest, draft_question_rows, draft_measure_rows,
                                     PUBLICATION_SCHEMA_VERSION, proofs)

    final_question_rows = tuple(
        sorted(
            ({**r, "publication_id": publication_id} for r in draft_question_rows),
            key=lambda r: (r["question_id"], r["asker_ref"]),
        )
    )
    final_measure_rows = tuple(
        sorted(
            ({**r, "publication_id": publication_id} for r in draft_measure_rows),
            key=lambda r: (r["cohort"], r["asker_ref"], r["measure_id"]),
        )
    )
    integrity_digest = _integrity_digest([_canonical_question_row(r) for r in final_question_rows],
                                         [_canonical_measure_row(r) for r in final_measure_rows],
                                         PUBLICATION_SCHEMA_VERSION, proofs)

    meta = {
        "schema_version": PUBLICATION_SCHEMA_VERSION,
        "policy_version": POLICY_VERSION,
        "publication_status": publication_status,
        "verification_proofs": [dict(p, retest_publication_id=publication_id) for p in proofs],
        "published_at": _utc_iso(published_at),
        "expected_question_rows": len(final_question_rows),
        "expected_measure_rows": len(final_measure_rows),
        "input_digest": input_digest,
        "integrity_digest": integrity_digest,
    }
    meta_json = json.dumps(meta, sort_keys=True)

    return PublishedRun(
        run_id=run_id,
        publication_id=publication_id,
        policy_version=POLICY_VERSION,
        schema_version=PUBLICATION_SCHEMA_VERSION,
        published_at=published_at,
        input_digest=input_digest,
        integrity_digest=integrity_digest,
        question_rows=final_question_rows,
        measure_rows=final_measure_rows,
        meta_json=meta_json,
    )


def verify_publication_integrity(
    run: Mapping[str, Any],
    question_rows: Sequence[Mapping[str, Any]],
    measure_rows: Sequence[Mapping[str, Any]],
    *,
    staged: bool = False,
) -> tuple[bool, str | None]:
    """Only the pre-commit read-back can validate a batch without its final run status."""
    if not isinstance(run, Mapping) or not isinstance(run.get("run_id"), str) or not run["run_id"]:
        return False, "run_invalid"
    run_id = run["run_id"]
    pub_id = run.get("publication_id")
    if not pub_id:
        return False, "publication_id_missing"
    if not isinstance(pub_id, str) or not _HEX64.fullmatch(pub_id):
        return False, "publication_id_invalid"

    raw_meta = run.get("publication_meta_json")
    if not isinstance(raw_meta, str) or not raw_meta.strip():
        return False, "publication_meta_invalid"
    try:
        meta = json.loads(raw_meta, object_pairs_hook=unique_fields)
    except ValueError:
        return False, "publication_meta_invalid"
    if not isinstance(meta, dict):
        return False, "publication_meta_invalid"
    try:
        report_file(meta)
    except ValueError:
        return False, "publication_meta_invalid"

    schema_ver = meta.get("schema_version")
    if type(schema_ver) is not int or schema_ver not in (1, PUBLICATION_SCHEMA_VERSION):
        return False, "unsupported_schema_version"
    required = run.get("publication_required_version")
    if type(required) is not int or required != schema_ver:
        return False, "unsupported_schema_version"

    policy_ver = meta.get("policy_version")
    if not isinstance(policy_ver, str) or not policy_ver.strip():
        return False, "publication_meta_invalid"

    pub_status = meta.get("publication_status")
    if not isinstance(pub_status, str) or pub_status not in PUBLICATION_STATUSES:
        return False, "publication_meta_invalid"

    published_at_meta = meta.get("published_at")
    if not isinstance(published_at_meta, str) or not published_at_meta.strip():
        return False, "publication_meta_invalid"

    exp_q = meta.get("expected_question_rows")
    exp_m = meta.get("expected_measure_rows")
    exp_input = meta.get("input_digest")
    exp_digest = meta.get("integrity_digest")
    if (
        type(exp_q) is not int or exp_q < 0
        or type(exp_m) is not int or exp_m < 0
        or not isinstance(exp_input, str) or not _HEX64.match(exp_input)
        or not isinstance(exp_digest, str) or not _HEX64.match(exp_digest)
    ):
        return False, "publication_meta_invalid"

    if len(question_rows) != exp_q:
        return False, "question_row_count_mismatch"
    if len(measure_rows) != exp_m:
        return False, "measure_row_count_mismatch"

    try:
        if schema_ver == 1 and "verification_proofs" in meta:
            return False, "publication_meta_invalid"
        proofs = verification_payload(meta["verification_proofs"], run_id, pub_id) if schema_ver == 2 else []
        group_hash = recorded_asker_hash(run) if schema_ver == 2 else None
        seen_q: set[tuple[str, str, str, str]] = set()
        for row in question_rows:
            if not isinstance(row, Mapping):
                return False, "malformed_question_row"
            if row.get("run_id") != run_id or row.get("publication_id") != pub_id:
                return False, "question_parent_mismatch"
            if row.get("policy_version") != policy_ver:
                return False, "question_policy_version_mismatch"
            if row.get("published_at") is None:
                return False, "question_published_at_missing"
            if any(type(row.get(k)) is not bool for k in ("counts_in_accuracy", "incomplete", "blocked", "held_out")):
                return False, "malformed_question_row"
            q_key = (row["run_id"], row["publication_id"], str(row["question_id"]), str(row["asker_ref"]))
            if q_key in seen_q:
                return False, "duplicate_question_key"
            seen_q.add(q_key)
            validate_question_proofs(row, schema_ver, group_hash=group_hash)

        seen_m: set[tuple[str, str, str, str, str]] = set()
        for row in measure_rows:
            if not isinstance(row, Mapping):
                return False, "malformed_measure_row"
            if row.get("run_id") != run_id or row.get("publication_id") != pub_id:
                return False, "measure_parent_mismatch"
            if row.get("policy_version") != policy_ver:
                return False, "measure_policy_version_mismatch"
            if row.get("published_at") is None:
                return False, "measure_published_at_missing"
            m_key = (
                row["run_id"],
                row["publication_id"],
                str(row["cohort"]),
                str(row["asker_ref"]),
                str(row["measure_id"]),
            )
            if m_key in seen_m:
                return False, "duplicate_measure_key"
            seen_m.add(m_key)
            denom = row.get("denominator")
            if type(denom) is not int or denom < 0:
                return False, "invalid_measure_denominator"
            if denom == 0 and row.get("value") is not None:
                return False, "invalid_zero_denominator_value"
            if type(row.get("total")) is not int or row["total"] < denom:
                return False, "invalid_measure_total"
            if denom > 0 and (type(row.get("numerator")) is not int or not 0 <= row["numerator"] <= denom):
                return False, "invalid_measure_numerator"

        canonical_questions = [_canonical_question_row(r) for r in question_rows]
        canonical_measures = [_canonical_measure_row(r) for r in measure_rows]
        actual_digest = _integrity_digest(canonical_questions, canonical_measures, schema_ver, proofs)
    except (KeyError, TypeError, ValueError, OverflowError):
        return False, "malformed_row"

    if actual_digest != exp_digest:
        return False, "integrity_digest_mismatch"
    if _publication_id(policy_ver, exp_input, canonical_questions, canonical_measures, schema_ver, proofs) != pub_id:
        return False, "publication_id_mismatch"
    if not staged:
        status = run.get("status")
        if status not in ("succeeded", "partial", "failed"):
            return False, "publication_not_final"
        if pub_status != _publication_status(status, question_rows):
            return False, "publication_status_mismatch"
    return True, None
