"""Contract tests for lane L2 (the Chat charter §6 requests h and a): api 1.86 and question_set 1.11.

api 1.86 puts Chat's three routes and the draft question-set routes in openapi.yaml, as
the routers serve them. question_set 1.11 adds ``expected_answer`` (text), provenance origin ``chat``, and the rule
that an expected fact must be one facts_match can check (a number or a quoted value).
"""

from __future__ import annotations

import copy

from ._contracts import load_contract, parse_version, validator

API = "api/openapi.yaml"
QS = "package/question_set.yaml"
PREFIX = "/api/genie-one-eval"
CHAT_TURN = f"{PREFIX}/chat/turn"
CHAT_SESSION = f"{PREFIX}/chat/sessions/{{session_id}}"
DRAFTS = f"{PREFIX}/question-sets/drafts"
DRAFT = f"{PREFIX}/question-sets/drafts/{{draft_id}}"
DRAFT_EDITS = f"{PREFIX}/question-sets/drafts/{{draft_id}}/edits"
DRAFT_SAVE = f"{PREFIX}/question-sets/drafts/{{draft_id}}/save"


def _api() -> dict:
    return load_contract(API)


def _responses(doc: dict, path: str, method: str) -> dict:
    return doc["paths"][path][method]["responses"]


def _ref_of(response: dict) -> str:
    return response.get("$ref", "")


def test_api_is_1_86_or_later():
    # A floor, not a pin: a later additive minor (1.87 and on) keeps these routes; only a drop below 1.86 breaks them.
    assert parse_version(_api()["info"]["version"]) >= parse_version("1.86")


def test_chat_turn_is_a_post_that_streams_sse_and_names_the_gate_and_the_owner_404():
    doc = _api()
    op = doc["paths"][CHAT_TURN]["post"]
    assert op["operationId"] == "chatTurn"
    body = op["requestBody"]["content"]["application/json"]["schema"]
    assert body == {"$ref": "#/components/schemas/ChatTurnRequest"}
    ok = op["responses"]["200"]["content"]
    assert set(ok) == {"text/event-stream"}
    responses = op["responses"]
    assert _ref_of(responses["403"]) == "#/components/responses/Forbidden"
    assert _ref_of(responses["404"]) == "#/components/responses/NotFound"
    assert "400" in responses
    assert "someone else" in op["description"]


def test_chat_turn_stream_events_are_listed():
    desc = _api()["paths"][CHAT_TURN]["post"]["responses"]["200"]["description"]
    for event in ("session", "thinking", "tool_call", "tool_result", "heartbeat", "message_delta", "message",
                  "error", "done", "draft_changed", "confirm", "run_linked"):
        assert event in desc, event


def test_chat_session_routes_are_get_and_delete_with_the_gate_and_the_owner_404():
    doc = _api()
    get = doc["paths"][CHAT_SESSION]["get"]
    delete = doc["paths"][CHAT_SESSION]["delete"]
    assert get["operationId"] == "getChatSession"
    assert delete["operationId"] == "deleteChatSession"
    assert get["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ChatSession"}
    assert delete["responses"]["200"]["content"]["application/json"]["schema"]["properties"]["deleted"] == {
        "type": "boolean", "enum": [True]}
    for op in (get, delete):
        assert _ref_of(op["responses"]["403"]) == "#/components/responses/Forbidden"
        assert _ref_of(op["responses"]["404"]) == "#/components/responses/NotFound"
        assert "someone else" in op["description"].lower()


def test_chat_schemas_mirror_the_request_and_session():
    schemas = _api()["components"]["schemas"]
    turn = schemas["ChatTurnRequest"]
    assert turn["properties"]["message"]["maxLength"] == 10000
    assert turn["properties"]["message"]["default"] == ""
    assert turn["properties"]["session_id"]["pattern"] == "^[0-9a-f]{32}$"
    session = schemas["ChatSession"]
    assert session["required"] == ["session_id", "history", "draft_id", "run_ids"]
    assert session["properties"]["history"]["items"] == {"$ref": "#/components/schemas/ChatHistoryMessage"}
    assert schemas["ChatHistoryMessage"]["properties"]["role"]["enum"] == ["user", "assistant"]
    assert session["properties"]["draft_id"]["type"] == ["string", "null"]


def test_draft_routes_are_in_the_contract_with_the_gate_and_the_conflict():
    doc = _api()
    assert doc["paths"][DRAFTS]["post"]["operationId"] == "createQuestionSetDraft"
    assert doc["paths"][DRAFT]["get"]["operationId"] == "readQuestionSetDraft"
    assert doc["paths"][DRAFT_EDITS]["post"]["operationId"] == "editQuestionSetDraft"
    assert doc["paths"][DRAFT_SAVE]["post"]["operationId"] == "saveQuestionSetDraft"
    for path, method in ((DRAFTS, "post"), (DRAFT, "get"), (DRAFT_EDITS, "post"), (DRAFT_SAVE, "post")):
        responses = _responses(doc, path, method)
        assert _ref_of(responses["403"]) == "#/components/responses/Forbidden", path
        assert _ref_of(responses["404"]) == "#/components/responses/NotFound", path
        assert "503" in responses, path
    assert "409" in _responses(doc, DRAFT_EDITS, "post")
    assert "409" in _responses(doc, DRAFT_SAVE, "post")


def test_draft_schemas_state_the_owner_rule_and_the_save_reply():
    schemas = _api()["components"]["schemas"]
    draft = schemas["Draft"]
    assert set(draft["required"]) >= {"draft_id", "name", "owner", "revision", "questions"}
    assert draft["properties"]["revision"]["minimum"] == 1
    edit = schemas["DraftEdit"]
    # Accept_answer; lane B22 (ADR-113 SC-5): add_conversation; lane CH2 (api 1.203): add_turn
    assert edit["properties"]["op"]["enum"] == ["add", "edit", "remove", "accept_answer", "add_conversation", "add_turn"]
    edits = schemas["DraftEditRequest"]
    assert edits["required"] == ["revision", "edits"]
    saved = schemas["SavedVersion"]  # The benchmark version a save wrote
    assert saved["required"] == ["benchmark_id", "version", "question_set_ref", "skipped"]
    assert "owner" in str(schemas["Draft"]["properties"]["owner"]["description"]).lower()


def test_question_set_is_1_11_or_later_with_expected_answer_chat_provenance_and_checkable_facts():
    contract = load_contract(QS)
    # A floor, so a later bump never edits it: 1.12 the dashboard kind; 1.13 ADR-112's fields.
    assert tuple(map(int, contract["version"].split("."))) >= (1, 11)
    question = contract["schema"]["properties"]["questions"]["items"]
    assert question["properties"]["expected_answer"]["type"] == "string"
    origin = question["properties"]["provenance"]["properties"]["origin"]
    assert origin["enum"] == ["generated", "real", "chat", "csv"]  # Csv
    facts = question["properties"]["expected_facts"]
    assert "facts_match" in facts["description"]


def test_question_set_1_11_still_validates_the_contract_examples():
    contract = load_contract(QS)
    v = validator(contract["schema"])
    valid = copy.deepcopy(contract["examples"]["valid"])
    doc = copy.deepcopy(valid)
    doc["questions"][0]["expected_answer"] = "Net revenue was 4.2 million dollars."
    doc["questions"][0]["provenance"] = {"schema_version": 1, "origin": "chat", "source": None}
    assert list(v.iter_errors(doc)) == []


def test_question_set_declares_its_contract_version_for_the_fact_rule():
    """Decision: the checkable-fact rule applies to a file that declares question_set 1.11 or later (and to
    every draft save). A file without the key is an older one, and it keeps validating as it did."""
    contract = load_contract(QS)
    declared = contract["schema"]["properties"]["contract_version"]
    assert declared["type"] == "string"
    assert declared["enum"] == ["1.11", "1.12"]  # 1.12 adds itself; 1.11 files keep loading
    assert "contract_version" not in contract["schema"]["required"]
    assert "1.11" in contract["schema"]["properties"]["contract_version"]["description"]


def test_h2_events_and_notes_are_named_components_of_the_contract():
    """Chat's H2 (request h2-events): the turn's own events and the panel's notes, as schemas."""
    schemas = _api()["components"]["schemas"]
    assert schemas["ChatDraftChanged"]["required"] == ["draft_id", "revision"]
    assert schemas["ChatDraftChanged"]["properties"]["revision"]["minimum"] == 1
    confirm = schemas["ChatConfirm"]
    assert confirm["required"] == ["action", "draft_id", "revision", "question_set_ref"]
    assert confirm["properties"]["action"]["enum"] == ["save", "run"]
    assert confirm["properties"]["question_set_ref"]["type"] == ["string", "null"]
    assert schemas["ChatRunLinked"]["required"] == ["run_id"]


def test_chat_note_is_a_closed_object_of_its_kinds_and_its_optional_fields():
    # 1.86: five kinds; 1.92: verdict_recorded, sources_corrected and run_finished; 1.100: draft_opened
    note = _api()["components"]["schemas"]["ChatNote"]
    assert note["required"] == ["kind"]
    assert note["additionalProperties"] is False
    assert note["properties"]["kind"]["enum"] == ["draft_saved", "run_started", "fact_confirmed",
                                                  "fix_marked_applied", "retest_started", "verdict_recorded",
                                                  "sources_corrected", "run_finished", "draft_opened",
                                                  "draft_edited",  # lane B22 (Chat's request z)
                                                  "live_asked", "live_answered"]  # lane B25 (the walk's C4)
    assert note["properties"]["draft_id"]["pattern"] == "^[0-9a-f]{32}$"
    assert note["properties"]["revision"]["minimum"] == 1
    assert note["properties"]["question_id"]["pattern"] == "^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"
    assert note["properties"]["recommendation_id"]["pattern"] == "^[0-9a-f]{64}$"
    assert note["properties"]["verdict"]["enum"] == ["right", "wrong"]
    # Live_answered's completed and incomplete beside run_finished's statuses (each kind takes only its own)
    assert note["properties"]["status"]["enum"] == ["succeeded", "partial", "failed", "cancelled", "completed", "incomplete"]
    assert note["properties"]["observation_ref"]["pattern"].endswith(":[1-9][0-9]{0,4}$")


def test_chat_turn_request_takes_at_most_twenty_notes_defaulting_to_none():
    notes = _api()["components"]["schemas"]["ChatTurnRequest"]["properties"]["notes"]
    assert {k: notes[k] for k in ("type", "maxItems", "default", "items")} == {
        "type": "array", "maxItems": 20, "default": [], "items": {"$ref": "#/components/schemas/ChatNote"}}
