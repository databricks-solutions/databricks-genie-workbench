"""Task 6A.2: Portable, deterministic Genie One Eval Advisor Agent definition.

This offline review specification is neither a workspace export nor a serialized_space
payload. Its capability requirements do not prove the effective settings of a live Agent.
Binding and live qualification require separate approval.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from genie_one_eval.rules.published_results import POLICY_VERSION
from genie_one_eval.store.advisor_views import ADVISOR_VIEW_NAMES, VIEW_COLUMNS

ADVISOR_DEFINITION_VERSION = "1.0.0"

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_VOLUME_RE = re.compile(r"^/Volumes/([A-Za-z_][A-Za-z0-9_]{0,127})/([A-Za-z_][A-Za-z0-9_]{0,127})/([A-Za-z_][A-Za-z0-9_]{0,127})$")

REQUIRED_CAPABILITY_LOCKS: dict[str, bool] = {
    "workspace_wide_tools": False,
    "external_connectors": False,
    "delegated_agents": False,
    "action_tools": False,
    "live_target_calls": False,
    "enable_viz": False,
}

# Disallowed runtime identifiers or workspace URLs inside a portable definition
_FORBIDDEN_RUNTIME_RE = re.compile(
    r"(?i)(https?://|cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|dapi[0-9a-f]{16,})"
)


def _check_ident(value: str, name: str) -> str:
    if not isinstance(value, str) or not _IDENT_RE.fullmatch(value):
        raise ValueError(f"unsafe_identifier:{name}")
    return value


def _check_volume(path: str) -> str:
    if not isinstance(path, str) or not _VOLUME_RE.fullmatch(path):
        raise ValueError("invalid_knowledge_volume_path")
    return path


def build_advisor_definition(
    *,
    serving_catalog: str,
    serving_schema: str = "genie_one_eval_advisor",
    knowledge_volume_path: str = "/Volumes/main/genie_one_eval_advisor/advisor_guide",
    policy_version: str = POLICY_VERSION,
) -> dict[str, Any]:
    """Build the portable Genie One Eval Advisor definition over approved serving views + managed volume."""
    sc = _check_ident(serving_catalog, "serving_catalog")
    ss = _check_ident(serving_schema, "serving_schema")
    vol = _check_volume(knowledge_volume_path)

    if ss == "genie_one_eval":
        raise ValueError("separate_serving_schema_required")

    tables = [
        {
            "identifier": f"{sc}.{ss}.{view}",
            "columns": list(VIEW_COLUMNS[view]),
        }
        for view in ADVISOR_VIEW_NAMES
    ]

    v_measures = f"{sc}.{ss}.advisor_run_measures"
    v_questions = f"{sc}.{ss}.advisor_question_results"
    v_findings = f"{sc}.{ss}.advisor_review_findings"
    v_fixes = f"{sc}.{ss}.advisor_fix_outcomes"

    glossary = {
        "correct_vs_checked": "For answer_accuracy, checked is the published denominator and correct is the numerator. A missing verdict is neither a pass nor a failure.",
        "blocked_vs_wrong": "A blocked check could not complete. Only a recorded answer failure means wrong. A missing citation does not establish an access problem.",
        "review_vs_fix": "A suggested fix is a rule-placed change proposal targeting a specific asset or benchmark item. A review finding signals a question that needs human inspection and does NOT authorize an asset change.",
        "known_incomplete_vs_withheld": "Incomplete counts describe gaps in evaluation. Restricted totals are withheld. Never infer hidden counts by subtraction or treat NULL as zero.",
    }

    instructions = [
        "Audience: business analysts and benchmark authors reviewing a saved Genie One Eval run.",
        "Select evidence for Workbench to explain. Never grade, invent fixes, edit ground truth or rerun Genie One.",
        "Never query business data or take actions.",
        "Return only one JSON object with intent, publication_id, evidence_refs and guide_refs, and optionally note.",
        "Choose one intent from required_output_schema.intent. Copy required_output_schema.publication_id exactly.",
        "No summary, SQL, links or Markdown. The server renders facts, wording and destinations.",
        ("note: one or two plain sentences on how the cited evidence fits together, for a business reader. Use only "
         "the packet's counts and Question N numbers; name no table, column, code or ID. The server checks it."),
        "For evidence_refs use a nonempty array of exact handles from this turn's evidence_packet, never history.",
        "Respect the selected question, repeat, turn, proposal and retest. Never invent handles from SQL results.",
        "For guide_refs use IDs from allowed_guide_sections retrieved this turn from the approved volume, or [].",
        "Only select explain_policy_guidance with a retrieved guide. Guidance explains checks, never what happened.",
        "Use only approved serving views. Filter measures and questions by run_ref, publication_ref, asker_ref and cohort.",
        "Never guess missing parameters or compare incompatible versions or askers.",
        "For explain_run_summary, advisor_run_measures has one row per measure in that selection.",
        "Never average ratios or infer totals from visible rows. If restricted_member_present is true, totals are unknown.",
        "Join advisor_question_results to advisor_review_findings on run, publication, asker and question.",
        "For explain_question_finding cite one question. A combined verdict does not grade a repeat or turn.",
        "For explain_retest_outcome require a selected fix with verification. Never default to the latest retest.",
        "Use advisor_fix_outcomes only for the exact proposal and both run/publication pairs.",
        "Never provide optimization hints or answer examples for held-out items or suggest Genie changes for disputes.",
        "Use ask_clarification for ambiguity, not for a measure already specified.",
        "Use suggest_question_wording only for one non-held-out question.",
    ]

    example_questions = [
        "Why no fixes? Did the benchmark pass?",
        "Which answer needs ground truth?",
        "Why did the number pass but the source fail?",
        "What evidence would confirm this change?",
        "Does a missing citation prove the table wasn't accessible?",
    ]

    # Findings have no cohort column; bind them to the exact question row.
    findings = (
        f"FROM {v_questions} q JOIN {v_findings} f "
        "ON f.run_ref = q.run_ref AND f.publication_ref = q.publication_ref "
        "AND f.question_ref = q.question_ref AND f.asker_ref = q.asker_ref "
        "WHERE q.run_ref = :run_ref AND q.publication_ref = :publication_ref "
        "AND q.asker_ref = :asker_ref AND q.cohort = :cohort"
    )
    sql_snippets = [
        {
            "id": "run_headline_measures",
            "description": "Read the published counts and coverage for one asker and cohort, separately by measure.",
            "sql": (
                "SELECT m.run_ref, m.publication_ref, m.asker_ref, m.cohort, m.measure_id, m.numerator, m.denominator, "
                "m.total_questions, m.value_ratio, m.status, m.restricted_member_present, m.known_incomplete_count "
                f"FROM {v_measures} m "
                "WHERE m.run_ref = :run_ref AND m.publication_ref = :publication_ref "
                "AND m.asker_ref = :asker_ref AND m.cohort = :cohort"
            ),
        },
        {
            "id": "question_review_reasons",
            "description": "List the saved findings for one selected question, retaining repeat and turn coordinates.",
            "sql": (
                "SELECT q.question_ref, q.answer_verdict, q.review_direction, f.code, f.check_id, "
                "f.repeat_num, f.turn_num, f.answer_passed "
                f"{findings} AND q.question_ref = :question_ref"
            ),
        },
        {
            "id": "missing_ground_truth_questions",
            "description": "Identify questions missing expectations that need ground truth added before scoring.",
            "sql": (
                "SELECT q.question_ref, q.asker_ref, f.code "
                f"{findings} AND f.code = 'add_expectation'"
            ),
        },
        {
            "id": "number_passed_source_failed",
            "description": "Find a passed answer check with a citation mismatch, not proof of an access issue.",
            "sql": (
                "SELECT q.question_ref, q.asker_ref, f.check_id, f.answer_passed, f.repeat_num, f.turn_num "
                f"{findings} AND f.code = 'compare_sources' AND f.answer_passed = TRUE"
            ),
        },
        {
            "id": "fix_outcome_retest_pair",
            "description": "Inspect one authorized base/overall comparison for the selected proposal and retest.",
            "sql": (
                "SELECT x.proposal_ref, x.before_run_ref, x.before_publication_ref, x.retest_run_ref, "
                "x.retest_publication_ref, x.lever, x.action_code, x.owner_role, x.confidence, "
                "x.outcome_status, x.improved, x.regressed, x.changed, x.p_value, x.verified_at "
                f"FROM {v_fixes} x "
                "WHERE x.before_run_ref = :run_ref AND x.before_publication_ref = :publication_ref "
                "AND x.proposal_ref = :proposal_ref AND x.retest_run_ref = :retest_run_ref "
                "AND x.retest_publication_ref = :retest_publication_ref "
                "AND :asker_ref = 'base' AND :cohort = 'overall'"
            ),
        },
    ]

    paired_examples = [
        {
            "pair_id": "unsupported_access_claim_vs_proven_fix",
            "unsupported_case": {
                "scenario": "Groundedness failed and no expected total was saved (add_expectation + verify_claims); no fix proposal exists.",
                "required_response_rule": "Select explain_no_fixes only for an explicit fix_count of zero. Cite the review handle, not an inferred access problem.",
            },
            "proven_case": {
                "scenario": "A recorded eligible fix proposal exists in advisor_fix_outcomes with confidence Likely and committed before_publication_ref.",
                "required_response_rule": "Select explain_suggested_fix with the single authorized fix handle. Confidence does not prove improvement.",
            },
        }
    ]

    return {
        "schema_version": 1,
        "definition_version": ADVISOR_DEFINITION_VERSION,
        "policy_version": policy_version,
        "title": "Genie One Eval Advisor",
        "description": "Explains saved Genie One Eval results using governed evaluation views and approved canonical guidance.",
        "intended_audience": "business_users_and_benchmark_authors",
        "execution_mode": "STANDARD",
        "data_sources": {
            "tables": tables,
            "volumes": [vol],
        },
        "capabilities": dict(REQUIRED_CAPABILITY_LOCKS),
        "glossary": glossary,
        "instructions": instructions,
        "example_questions": example_questions,
        "sql_snippets": sql_snippets,
        "paired_examples": paired_examples,
    }


def validate_advisor_definition(definition: Mapping[str, Any]) -> tuple[bool, list[str]]:
    """Check declared capability limits, approved data sources and portability offline."""
    errors: list[str] = []
    if not isinstance(definition, Mapping):
        return False, ["definition_not_mapping"]

    serialized = json.dumps(definition, sort_keys=True)
    if _FORBIDDEN_RUNTIME_RE.search(serialized):
        errors.append("contains_runtime_url_or_token")

    caps = definition.get("capabilities")
    if not isinstance(caps, Mapping):
        errors.append("missing_capabilities")
    else:
        for cap_name, required_val in REQUIRED_CAPABILITY_LOCKS.items():
            if caps.get(cap_name) is not required_val:
                errors.append(f"capability_violation:{cap_name}")
        extra_caps = set(caps.keys()) - set(REQUIRED_CAPABILITY_LOCKS.keys())
        if extra_caps:
            errors.append(f"unexpected_capabilities:{','.join(sorted(extra_caps))}")

    ds = definition.get("data_sources")
    if not isinstance(ds, Mapping):
        errors.append("missing_data_sources")
    else:
        tables = ds.get("tables")
        if not isinstance(tables, list) or len(tables) != len(ADVISOR_VIEW_NAMES):
            errors.append("invalid_table_count")
        else:
            seen_views: set[str] = set()
            schemas: set[tuple[str, str]] = set()
            for entry in tables:
                ident = entry.get("identifier") if isinstance(entry, Mapping) else None
                if not isinstance(ident, str) or ident.count(".") != 2:
                    errors.append("malformed_table_identifier")
                    continue
                cat, sch, tbl = ident.split(".")
                if sch == "genie_one_eval":
                    errors.append("engine_schema_attached")
                if tbl not in ADVISOR_VIEW_NAMES:
                    errors.append(f"unapproved_view:{tbl}")
                    continue
                seen_views.add(tbl)
                schemas.add((cat, sch))
                cols = tuple(entry.get("columns") or ())
                if cols != VIEW_COLUMNS[tbl]:
                    errors.append(f"column_mismatch:{tbl}")
            if seen_views != set(ADVISOR_VIEW_NAMES):
                errors.append("missing_required_views")
            if len(schemas) != 1:
                errors.append("mixed_serving_schemas")

        volumes = ds.get("volumes")
        if not isinstance(volumes, list) or len(volumes) != 1:
            errors.append("must_attach_exactly_one_managed_volume")
        else:
            vol = volumes[0]
            if not isinstance(vol, str) or not _VOLUME_RE.fullmatch(vol):
                errors.append("invalid_volume_path")
            elif "/genie_one_eval/" in vol or vol.endswith(("/raw", "/question_sets")):
                errors.append("engine_volume_attached")

    if definition.get("execution_mode") != "STANDARD":
        errors.append("execution_mode_must_be_standard")

    # Verify instructions do not attach workspace-wide or action tools
    if definition.get("tools") or definition.get("connectors") or definition.get("agents"):
        errors.append("forbidden_tool_or_agent_attachment")

    return len(errors) == 0, errors


def definition_hash(definition: Mapping[str, Any]) -> str:
    """Deterministic SHA-256 over canonical normalized definition JSON for provisioning drift checks."""
    canonical = json.dumps(definition, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def detect_definition_drift(
    *,
    active_definition_hash: str,
    active_manifest_hash: str,
    candidate_definition: Mapping[str, Any],
    candidate_manifest_hash: str,
) -> dict[str, Any]:
    """Compare normalized definition and manifest hashes before switching revisions.

    Never mutates or drops the active qualified binding when drift or validation failure occurs.
    """
    valid, errors = validate_advisor_definition(candidate_definition)
    cand_def_hash = definition_hash(candidate_definition) if valid else None
    if not valid:
        return {
            "can_switch": False,
            "retain_active": True,
            "reason": "candidate_invalid",
            "errors": errors,
            "definition_changed": None,
            "manifest_changed": None,
        }
    def_changed = cand_def_hash != active_definition_hash
    man_changed = candidate_manifest_hash != active_manifest_hash
    return {
        "can_switch": True,
        "retain_active": False,
        "reason": "qualified_change" if (def_changed or man_changed) else "unchanged",
        "errors": [],
        "definition_changed": def_changed,
        "manifest_changed": man_changed,
        "candidate_definition_hash": cand_def_hash,
        "candidate_manifest_hash": candidate_manifest_hash,
    }
