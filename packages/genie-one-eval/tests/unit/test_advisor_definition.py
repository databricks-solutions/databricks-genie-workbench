"""Task 6A.2: Unit tests for portable Genie One Eval Advisor definition & drift detection."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest
import yaml
from genie_one_eval.advisor.definition import (
    ADVISOR_DEFINITION_VERSION,
    build_advisor_definition,
    definition_hash,
    detect_definition_drift,
    validate_advisor_definition,
)
from genie_one_eval.rules.published_results import POLICY_VERSION
from genie_one_eval.store.advisor_views import ADVISOR_VIEW_NAMES

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "advisor_dialogues.yaml"


def test_portable_definition_builds_validates_and_hashes_deterministically() -> None:
    d1 = build_advisor_definition(
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
    )
    d2 = build_advisor_definition(
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
    )
    ok, errors = validate_advisor_definition(d1)
    assert ok is True, errors
    assert d1["definition_version"] == ADVISOR_DEFINITION_VERSION
    assert d1["policy_version"] == POLICY_VERSION
    assert d1["execution_mode"] == "STANDARD"
    assert definition_hash(d1) == definition_hash(d2)
    assert [t["identifier"].split(".")[-1] for t in d1["data_sources"]["tables"]] == list(ADVISOR_VIEW_NAMES)


def test_definition_requests_only_a_closed_server_selection() -> None:
    from backend.services.genie_one_eval_chat.review_reply import CLOSED_ADVISOR_INTENTS

    definition = build_advisor_definition(serving_catalog="main")
    instructions = " ".join(definition["instructions"])
    for term in ("JSON", "required_output_schema.intent", "publication_id", "evidence_packet",
                 "evidence_refs", "guide_refs", "allowed_guide_sections"):
        assert term in instructions
    # The Agent selects; the server renders every fact. Its only prose is an optional note the server checks.
    assert "no summary" in instructions.lower() and "the server checks it" in instructions.lower()
    assert "retrieved this turn" in instructions.lower()
    examples = json.dumps(definition["paired_examples"])
    intents = set(re.findall(r"\b(?:explain|ask|suggest)_\w+", instructions + examples))
    assert {"explain_no_fixes", "explain_suggested_fix"} <= intents <= CLOSED_ADVISOR_INTENTS


def test_definition_rejects_engine_schema_and_runtime_urls() -> None:
    with pytest.raises(ValueError, match="separate_serving_schema_required"):
        build_advisor_definition(
            serving_catalog="main",
            serving_schema="genie_one_eval",
            knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
        )

    base = build_advisor_definition(
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
    )

    # Inject workspace URL -> rejected
    with_url = copy.deepcopy(base)
    with_url["description"] = "See https://adb-123.azuredatabricks.net"
    ok, errors = validate_advisor_definition(with_url)
    assert ok is False
    assert "contains_runtime_url_or_token" in errors

    # Enable workspace-wide tools or delegated agent -> rejected
    with_tool = copy.deepcopy(base)
    with_tool["capabilities"]["workspace_wide_tools"] = True
    ok, errors = validate_advisor_definition(with_tool)
    assert ok is False
    assert "capability_violation:workspace_wide_tools" in errors

    # Attach raw engine table -> rejected
    with_engine = copy.deepcopy(base)
    with_engine["data_sources"]["tables"][0]["identifier"] = "main.genie_one_eval.runs"
    ok, errors = validate_advisor_definition(with_engine)
    assert ok is False
    assert "engine_schema_attached" in errors

    # Attach raw volume -> rejected
    with_raw_vol = copy.deepcopy(base)
    with_raw_vol["data_sources"]["volumes"] = ["/Volumes/main/genie_one_eval/raw"]
    ok, errors = validate_advisor_definition(with_raw_vol)
    assert ok is False
    assert "engine_volume_attached" in errors

    # Attach external action tool -> rejected
    with_action = copy.deepcopy(base)
    with_action["tools"] = [{"name": "rerun_genie"}]
    ok, errors = validate_advisor_definition(with_action)
    assert ok is False
    assert "forbidden_tool_or_agent_attachment" in errors


def test_drift_detection_retains_active_binding_on_invalid_candidate() -> None:
    active = build_advisor_definition(
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
    )
    active_hash = definition_hash(active)

    bad = copy.deepcopy(active)
    bad["capabilities"]["action_tools"] = True
    res = detect_definition_drift(
        active_definition_hash=active_hash,
        active_manifest_hash="man-1",
        candidate_definition=bad,
        candidate_manifest_hash="man-2",
    )
    assert res["can_switch"] is False
    assert res["retain_active"] is True
    assert res["reason"] == "candidate_invalid"

    # Valid updated policy version triggers qualified_change
    updated = build_advisor_definition(
        serving_catalog="main",
        serving_schema="genie_one_eval_advisor",
        knowledge_volume_path="/Volumes/main/genie_one_eval_advisor/advisor_guide",
        policy_version="1.1.0",
    )
    res_ok = detect_definition_drift(
        active_definition_hash=active_hash,
        active_manifest_hash="man-1",
        candidate_definition=updated,
        candidate_manifest_hash="man-1",
    )
    assert res_ok["can_switch"] is True
    assert res_ok["definition_changed"] is True
    assert res_ok["manifest_changed"] is False


def test_dialogues_fixture_includes_expected_scenarios() -> None:
    data = yaml.safe_load(FIXTURES.read_text(encoding="utf-8"))
    assert data["schema_version"] == 1
    ids = {d["id"] for d in data["dialogues"]}
    assert {
        "flight_year1_and_year2_multiturn",
        "supported_fix_and_retest_check",
        "sql_only_run_counts",
        "document_only_check_meaning",
        "stale_policy_revision_refusal",
        "denied_volume_still_reports_facts",
        "holdout_and_dispute_guardrails",
    }.issubset(ids)
