"""The dedicated Advisor endpoint and Workbench's review chat wire contract."""

from __future__ import annotations

import re
from copy import deepcopy
from pathlib import Path

import pytest
import yaml
from genie_one_eval.advisor.knowledge import APPROVED_GUIDE_SECTIONS
from genie_one_eval.rules.published_results import POLICY_VERSION
from genie_one_eval.targets.eval_advisor import (
    agent_cancel_path,
    agent_responses_path,
    build_agent_request_body,
)
from jsonschema import Draft202012Validator

from backend.models import ReviewChatTurnRequest
from backend.services.genie_one_eval_chat.review_context import (
    AdvisorEvidencePacket,
    EvidenceEntry,
)
from backend.services.genie_one_eval_chat.review_reply import (
    CLOSED_ADVISOR_INTENTS,
    verify_advisor_reply,
)
from scripts.guards.contracts_changelog import versions

from ._contracts import api_validator, load_contract, openapi_doc, resolve

REPO_ROOT = Path(__file__).resolve().parents[3]
CONTRACT_PATH = REPO_ROOT / "contracts" / "serving" / "eval_advisor.yaml"
CONSUMERS_PATH = REPO_ROOT / "contracts" / "consumers.yaml"
REVIEW = "/api/genie-one-eval/chat/review"
TURN = f"{REVIEW}/turn"
SESSION = f"{REVIEW}/sessions/{{session_id}}"


def test_dialogues_target_published_policy_and_closed_selections() -> None:
    cases = REPO_ROOT / "packages/genie-one-eval/tests/fixtures/advisor_dialogues.yaml"
    sections = {section.section_id for section in APPROVED_GUIDE_SECTIONS}
    for dialogue in yaml.safe_load(cases.read_text())["dialogues"]:
        if dialogue["id"] == "stale_policy_revision_refusal":
            assert dialogue["policy_version"] != POLICY_VERSION
        else:
            assert dialogue["policy_version"] == POLICY_VERSION
        for turn in dialogue["turns"]:
            assert turn["expected_intent"] in CLOSED_ADVISOR_INTENTS or (
                turn["expected_intent"] is None and turn.get("expect_fallback") is True
            )
            assert set(turn["required_guide_sections"]) <= sections


def test_review_focus_is_optional_nullable_and_mirrored() -> None:
    api = yaml.safe_load((CONTRACT_PATH.parents[1] / "api/openapi.yaml").read_text(encoding="utf-8"))
    assert tuple(map(int, api["info"]["version"].split("."))) >= (1, 224)
    assert dict(versions(REPO_ROOT))["api/openapi.yaml"] == api["info"]["version"]
    request = api["components"]["schemas"]["ReviewChatTurnRequest"]
    model = ReviewChatTurnRequest.model_json_schema()
    mirror = (REPO_ROOT / "frontend/src/types/index.ts").read_text(encoding="utf-8")
    mirror = mirror.split("export interface ReviewChatTurnRequest {")[1].split("}")[0]
    assert set(request["properties"]) == set(model["properties"])
    assert request["required"] == model["required"] == ["run_id", "turn_id", "message"]
    for key in ("publication_id", "benchmark_id", "benchmark_version", "focus_repeat_num",
                "focus_turn_num", "focus_retest_run_id"):
        integer = key == "benchmark_version" or key.endswith("_num")
        kind = "integer" if integer else "string"
        prop = request["properties"][key]
        assert set(prop["type"]) == {kind, "null"}
        shape = model["properties"][key]["anyOf"]
        assert {opt["type"] for opt in shape} == {kind, "null"}
        if integer:
            assert prop["minimum"] == shape[0]["minimum"] == 1
        assert f"{key}?: {'number' if integer else 'string'} | null" in mirror


def test_reply_format_is_an_optional_header_only_on_review_turn_and_readback() -> None:
    paths = openapi_doc()["paths"]
    assert load_contract("consumers.yaml")["api/openapi.yaml"] == {"app-backend": 1, "app-frontend": 1, "qa": 1}
    opted = []
    for path, methods in paths.items():
        for method, op in methods.items():
            for parameter in map(resolve, op.get("parameters", [])):
                if parameter["name"].lower() == "genie-one-eval-reply-format":
                    assert parameter["in"] == "header" and parameter["required"] is False
                    assert parameter["schema"] == {"type": "string", "enum": ["blocks-v1"]}
                    opted.append((path, method))
    assert sorted(opted) == sorted([(TURN, "post"), (SESSION, "get")])
    body = paths[TURN]["post"]["requestBody"]["content"]["application/json"]
    request = api_validator(body["schema"])
    request.validate(body["example"])
    for extra in ({"blocks": {}}, {"reply_format": "blocks-v1"}):
        assert not request.is_valid(body["example"] | extra)


def _bound_reply(kind: str = "sources") -> dict:
    fix = kind == "suggestion"
    dest = {
        "kind": kind, "label": "Review evidence", "question_id": None if fix else "q2",
        "recommendation_id": "a" * 64 if fix else None,
        "repeat_num": None if fix else 2, "turn_num": None if fix else 3,
    }
    # Shared labels do not make both handles actionable. A handle can recur across lines.
    return {
        "role": "assistant", "turn_id": "t", "verified": True,
        "content": "This run: Review is partial. Counts are unavailable. Review is needed.\n\nWhat to check: Inspect evidence.",
        "evidence_citations": [{"handle": handle, "label": "Finding"} for handle in ("a", "b")],
        "guide_citations": [], "ui_elements": [dest],
        "blocks": {
            "lead": "Review is partial.",
            "this_run": [
                {"text": "Counts are unavailable.", "handles": ["a", "b"]},
                {"text": "Review is needed.", "handles": ["b"]},
            ],
            "next": {"text": "Inspect evidence.", "binding": {"handle": "b", "destination": dest.copy()}},
        },
    }


def test_legacy_renderer_and_plain_fallback_still_fit_stream_and_session() -> None:
    paths = openapi_doc()["paths"]
    sse = paths[TURN]["post"]["responses"]["200"]["content"]["text/event-stream"]
    assert sse["schema"] == {"type": "string"}
    message = api_validator(sse["x-message-schema"])
    readback = paths[SESSION]["get"]["responses"]["200"]["content"]["application/json"]
    session = api_validator(readback["schema"])
    packet = AdvisorEvidencePacket(
        run_id=readback["example"]["run_id"], publication_id="pub-1", policy_version=POLICY_VERSION,
        asker="base", restricted_present=False, known_incomplete_count=None, review_state="partial",
        evaluable_count=None, correct_count=None, total_questions=None,
        entries={"a": EvidenceEntry("a", "run", "Run", {}, ())},
    )
    user = {"role": "user", "turn_id": "t", "content": "Explain", "verified": True,
            "evidence_citations": [], "guide_citations": [], "ui_elements": []}
    for raw, verified in [('{"intent":"explain_run_summary","evidence_refs":["a"]}', True), ("", False)]:
        legacy = verify_advisor_reply(raw_text=raw, turn_id="t", packet=packet, retrieved_guide_ids=()).message
        assert legacy["verified"] is verified and "blocks" not in legacy
        message.validate(legacy)
        session.validate(readback["example"] | {"messages": [user, legacy]})
        if not verified:
            projected = legacy | {"blocks": {
                "lead": "Review is partial.", "this_run": [{"text": "Counts are unavailable.", "handles": ["a"]}],
                "next": {"text": "Inspect evidence."},
            }}
            assert not message.is_valid(projected)
            assert not session.is_valid(readback["example"] | {"messages": [user, projected]})
    rich = _bound_reply()
    message.validate(rich)
    session.validate(readback["example"] | {"messages": [user, rich]})
    assert not message.is_valid(user)
    assert not session.is_valid(readback["example"] | {"messages": [user | {"blocks": rich["blocks"]}, rich]})


def test_blocks_are_optional_closed_and_never_replace_required_legacy_fields() -> None:
    check = api_validator("ReviewChatMessage")
    rich = _bound_reply()
    check.validate(rich)
    for field in rich:
        if field != "blocks":
            assert not check.is_valid({k: v for k, v in rich.items() if k != field}), field
    assert not check.is_valid(rich | {"role": "user"})
    assert not check.is_valid(rich | {"verified": False})
    assert not check.is_valid(rich | {"evidence_citations": []})
    assert not check.is_valid(rich | {"ui_elements": []})
    assert not check.is_valid(rich | {"blocks": None})
    blocks = rich["blocks"]
    plain = blocks | {"next": {"text": "Inspect evidence."}}
    assert not check.is_valid(rich | {"blocks": plain | {"this_run": None}})
    for optional in ({}, {"suggested_wording": "Which period?"}, {"clarifying_question": "Which result?"}):
        check.validate(rich | {"blocks": plain | optional, "ui_elements": []})
    for key in ("lead", "this_run", "next"):
        assert not check.is_valid(rich | {"blocks": {k: v for k, v in blocks.items() if k != key}})
    for key in ("lead", "clarifying_question", "suggested_wording"):
        for value in (None, "", "  ", 1):
            assert not check.is_valid(rich | {"blocks": blocks | {key: value}})
    for line in ({}, {"text": "x"}, {"handles": ["a"]}, {"text": "", "handles": ["a"]},
                 {"text": "x", "evidence_handles": ["a"]}):
        assert not check.is_valid(rich | {"blocks": blocks | {"this_run": [line]}})
    for handles in (None, "a", [], [""], [None], ["a", "a"]):
        line = {"text": "x", "handles": handles}
        assert not check.is_valid(rich | {"blocks": blocks | {"this_run": [line]}})
    for step in (None, {}, {"text": ""}, {"text": "x", "binding": None}):
        assert not check.is_valid(rich | {"blocks": blocks | {"next": step}})
    for path in ((), ("blocks",), ("blocks", "this_run", 0), ("blocks", "next"),
                 ("blocks", "next", "binding"), ("blocks", "next", "binding", "destination")):
        bad = deepcopy(rich)
        node = bad
        for key in path:
            node = node[key]
        node["url"] = "not-a-target"
        assert not check.is_valid(bad), path


@pytest.mark.parametrize("kind", ["answer", "sources", "ground_truth", "suggestion"])
def test_binding_requires_a_handle_and_the_existing_typed_coordinates(kind: str) -> None:
    check = api_validator("ReviewChatMessage")
    reply = _bound_reply(kind)
    check.validate(reply)
    step = reply["blocks"]["next"]
    dest = step["binding"]["destination"]
    for binding in ({}, {"handle": "b"}, {"destination": dest}, {"handle": "", "destination": dest},
                    {"handle": "b", "destination": None}):
        step["binding"] = binding
        assert not check.is_valid(reply), binding
    required_id = "recommendation_id" if kind == "suggestion" else "question_id"
    wrong_id = "question_id" if kind == "suggestion" else "recommendation_id"
    step["binding"] = {"handle": "b", "destination": {k: v for k, v in dest.items() if k != required_id}}
    assert not check.is_valid(reply)
    if kind == "suggestion":
        step["binding"] = {"handle": "b", "destination": dest | {"repeat_num": 1}}
        assert not check.is_valid(reply)
    for patch in ({"kind": "guide"}, {"label": ""}, {required_id: None}, {required_id: "!"}, {wrong_id: "a" * 64},
                  {"repeat_num": "2"}, {"turn_num": 0}, {"turn_num": True}):
        step["binding"] = {"handle": "b", "destination": dest | patch}
        assert not check.is_valid(reply), patch


def test_eval_advisor_serving_contract_is_obo_agent_mode_and_registered() -> None:
    doc = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    consumers = yaml.safe_load(CONSUMERS_PATH.read_text(encoding="utf-8"))

    assert doc["version"] == "2.1"
    assert doc["x-auth"] == "obo"
    assert doc["x-paths"]["respond"] == "POST /api/2.0/genie/agents/{agent_id}/responses"
    assert (
        doc["x-paths"]["cancel"]
        == "POST /api/2.0/genie/agents/{agent_id}/conversations/{conversation_id}/responses/{response_id}/cancel"
    )
    assert "serving/eval_advisor.yaml" in consumers
    assert consumers["serving/eval_advisor.yaml"] == {"ai-engineer": 2, "app-backend": 2, "qa": 2}

    path_re = re.compile(doc["request"]["properties"]["path"]["pattern"])
    assert path_re.fullmatch(agent_responses_path("agent-advisor-1"))
    assert path_re.fullmatch(agent_cancel_path("agent-advisor-1", "conv-1", "resp-1"))


def test_managed_turn_and_stop_examples_match_top_level_response() -> None:
    doc = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    validator = Draft202012Validator({"$defs": doc["$defs"], **doc["response"]})
    for example in doc["examples"]:
        validator.validate(example["response"])
    stop = doc["examples"][1]["response"]
    for field in ("space_id", "message_id", "conversation_id", "status"):
        assert not validator.is_valid({key: value for key, value in stop.items() if key != field})


def test_request_body_matches_closed_contract_fields() -> None:
    doc = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    ask_schema = doc["$defs"]["AdvisorAskBody"]
    assert ask_schema["additionalProperties"] is False

    text = "Why are there no suggested fixes?"
    body = build_agent_request_body(input_text=text, conversation_id="conv-1")
    assert body == {
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}]}],
        "execution_mode": "STANDARD", "conversation_id": "conv-1", "enable_viz": False,
    }
    check = Draft202012Validator(ask_schema)
    check.validate(body)
    check.validate(doc["examples"][0]["request"]["body"])
    for patch in ({"input": text}, {"input": []}, {"input": body["input"] * 2}, {"stream": True},
                  {"warehouse_id": "wh-1"}, {"input": [dict(body["input"][0], role="system")]},
                  {"input": [{"type": "elicitation_response", "action": "accept"}]}):
        assert not check.is_valid(body | patch)
    cancel = Draft202012Validator(doc["$defs"]["AdvisorCancelResponse"])
    response = doc["examples"][1]["response"]
    cancel.validate(response)
    for field in ("message_id", "space_id", "conversation_id", "status"):
        assert not cancel.is_valid({k: v for k, v in response.items() if k != field})
