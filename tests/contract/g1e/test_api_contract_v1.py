"""Contract tests: api/openapi.yaml@1.4.

1.2-1.4 are additive: six routes marked `x-milestone: M2` (501 until WI-M2-13 fills them),
optional fields, and from 1.4 the Genie One probe recorded by `prepare`.

Target `mock`: the contract's own examples stand in for the router. Target
`dev` needs a human deploy and runs in qa-03. Tests that need
backend/routers/genie_one_eval.py, backend/models.py or the frontend types skip
until those land on the trunk.
"""

from __future__ import annotations

import re

import pytest

from ._contracts import (
    REPO_ROOT,
    api_validator,
    assert_pin,
    errors,
    is_rfc3339_date_time,
    load_contract,
    openapi_doc,
    resolve,
)

REL = "api/openapi.yaml"

M1_OPERATIONS = {
    ("get", "/api/genie-one-eval/availability", "getAvailability"),  # 1.62: the tab's read, no probe
    ("get", "/api/genie-one-eval/config", "getConfig"),
    ("get", "/api/genie-one-eval/question-sets", "listQuestionSets"),
    ("get", "/api/genie-one-eval/runs", "listRuns"),
    ("post", "/api/genie-one-eval/runs", "startRun"),
    ("get", "/api/genie-one-eval/runs/{run_id}", "getRun"),
    ("get", "/api/genie-one-eval/runs/{run_id}/progress", "getRunProgress"),
}
M2_OPERATIONS = {
    ("get", "/api/genie-one-eval/runs/{run_id}/questions/{question_id}", "getRunQuestion"),
    ("get", "/api/genie-one-eval/runs/{run_id}/scorecard", "getRunScorecard"),
    ("get", "/api/genie-one-eval/runs/{run_id}/recommendations", "listRunRecommendations"),
    ("get", "/api/genie-one-eval/runs/{run_id}/report", "getRunReport"),
    ("get", "/api/genie-one-eval/runs/{run_id}/compare", "compareRuns"),
    ("get", "/api/genie-one-eval/recommendations/{recommendation_id}/artifact", "downloadRecommendationArtifact"),
}
# api 1.15: each marked x-milestone or with its work item, 501 until that item fills it.
M3_OPERATIONS = {
    ("get", "/api/genie-one-eval/owners", "listScopeOwnerEntries"),  # 1.70; 1.156: its add and end routes retired
    ("get", "/api/genie-one-eval/scopes", "listScopes"),
    ("post", "/api/genie-one-eval/scopes", "createScope"),
    ("get", "/api/genie-one-eval/scopes/assets", "listScopeAssets"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}", "getScope"),
    ("put", "/api/genie-one-eval/scopes/{scope_id}", "saveScope"),
    ("post", "/api/genie-one-eval/scopes/{scope_id}/resolve", "resolveScope"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/access", "getScopeAccess"),  # 1.41
    ("get", "/api/genie-one-eval/scopes/{scope_id}/plan", "getScopePlan"),
    ("put", "/api/genie-one-eval/scopes/{scope_id}/plan", "saveScopePlan"),
    ("post", "/api/genie-one-eval/scopes/{scope_id}/plan/brief", "planFromBrief"),
    # 1.212: the brief proposed in the background, polled; each declares 502 as every route does
    ("post", "/api/genie-one-eval/scopes/{scope_id}/plan/brief/proposals", "proposePlanFromBrief"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/plan/brief/proposals/{proposal_id}", "getBriefProposal"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/estimate", "getScopeEstimate"),
    ("post", "/api/genie-one-eval/scopes/{scope_id}/generate", "startGenerate"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/generate/latest", "getLatestGenerateRun"),  # 1.37
    ("get", "/api/genie-one-eval/scopes/{scope_id}/generate/{generate_run_id}", "getGenerateRun"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/benchmarks", "listScopeBenchmarks"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/benchmarks/{benchmark_version}/items", "listBenchmarkItems"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/benchmarks/{benchmark_version}/imported-questions",
     "listImportedQuestions"),  # 1.38
    ("get", "/api/genie-one-eval/scopes/{scope_id}/patterns", "listScopePatterns"),
    ("put", "/api/genie-one-eval/scopes/{scope_id}/patterns/{pattern_id}/decision", "decidePattern"),
    ("get", "/api/genie-one-eval/runs/{run_id}/scorecard/by-level", "getRunScorecardByLevel"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/personas", "listScopePersonas"),
    ("put", "/api/genie-one-eval/scopes/{scope_id}/personas/{persona_id}", "upsertScopePersona"),
    ("get", "/api/genie-one-eval/scopes/{scope_id}/persona-suggestions", "listPersonaSuggestions"),
    ("get", "/api/genie-one-eval/runs/{run_id}/matrix", "getRunMatrix"),
    ("get", "/api/genie-one-eval/runs/{run_id}/memory", "getRunMemory"),
}
# api 1.21: x-milestone M2, filled by WI-UX2-18 or (501 until then) WI-UX2-19.
UX2_OPERATIONS = {
    ("get", "/api/genie-one-eval/runs/{run_id}/changes", "getRunChanges"),
    ("post", "/api/genie-one-eval/runs/{run_id}/baseline", "setRunAsBaseline"),
    ("post", "/api/genie-one-eval/runs/{run_id}/cancel", "cancelRun"),
    ("post", "/api/genie-one-eval/recommendations/{recommendation_id}/applied", "markRecommendationApplied"),
    ("post", "/api/genie-one-eval/recommendations/{recommendation_id}/retest", "retestRecommendation"),
    ("post", "/api/genie-one-eval/recommendations/retest", "retestRecommendations"),
    # 1.144 (the pre-walk review's 1.1): the retest's plan, read without starting it.
    ("post", "/api/genie-one-eval/recommendations/retest/plan", "planRetest"),
}
# api 1.77: x-milestone M3b, each with the work item that fills it.
M3B_OPERATIONS = {
    ("get", "/api/genie-one-eval/runs/{run_id}/map", "getRunMap"),  # 1.77
}
# api 1.86: the Chat face's routes and the draft question-set routes. Each runs
# the eval gate like every eval route. Only the draft save reads Databricks (the volume, 502); create, read and edit use
# Lakebase, and Chat's turn reports a model failure as its error event, so none of these documents 502 except save.
L2_OPERATIONS = {
    ("post", "/api/genie-one-eval/chat/turn", "chatTurn"),
    ("get", "/api/genie-one-eval/chat/sessions/{session_id}", "getChatSession"),
    ("delete", "/api/genie-one-eval/chat/sessions/{session_id}", "deleteChatSession"),
    ("get", "/api/genie-one-eval/question-sets/drafts", "listQuestionSetDrafts"),  # api 1.89
    ("post", "/api/genie-one-eval/question-sets/drafts", "createQuestionSetDraft"),
    ("get", "/api/genie-one-eval/question-sets/drafts/{draft_id}", "readQuestionSetDraft"),
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/edits", "editQuestionSetDraft"),
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/save", "saveQuestionSetDraft"),
    # api 1.126: where a draft saves, changed before its first save
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/target", "retargetQuestionSetDraft"),
    # a CSV of questions into the draft; Lakebase only, so no 502
    ("post", "/api/genie-one-eval/question-sets/drafts/{draft_id}/csv", "importQuestionSetDraftCsv"),
}
# api 1.90: the live ask and the verdict. Both run the eval gate
# and take the caller's own token (x-auth obo). The live ask's failures are events in its stream, so it documents no
# 502; the verdict's MLflow write can fail upstream, so it documents 502 (nothing is recorded, so a retry is safe).
CH3_OPERATIONS = {
    ("post", "/api/genie-one-eval/ask/live", "liveAsk"),
    ("post", "/api/genie-one-eval/ask/{ref}/verdict", "recordVerdict"),
    # 1.92 (provisional): the caller's own verdict on an answer, the same access rule; its read can fail upstream
    ("get", "/api/genie-one-eval/ask/{ref}/verdict", "getVerdict"),
    # 1.98 (provisional): the caller's own verdicts on a run's answers in one call, getVerdict's rule
    ("get", "/api/genie-one-eval/runs/{run_id}/verdicts", "listRunVerdicts"),
}
# api 1.122: GET /ask/{ref}, a live answer read back for its asker from the stored observation. Its access is the
# verdict route's; the store read can fail, so it documents 502 (the error's class only, in words).
LIVE_ANSWER_OPERATIONS = {
    ("get", "/api/genie-one-eval/ask/{ref}", "readAnswer"),
}
# api 1.158: the picker's named-group check, as the caller (membership is the caller's own).
ACT_AS_OPERATIONS = {
    ("get", "/api/genie-one-eval/groups/check", "checkGroup"),
    ("get", "/api/genie-one-eval/groups/mine", "listMyGroups"),  # 1.231: the picker's list of the caller's own groups
}
# 1.162 (ID-4 item 2): the asking group a run would ask as, read as the caller (the default role's rule).
ASKING_GROUP_OPERATIONS = {
    ("get", "/api/genie-one-eval/asking-group", "getAskingGroupChoice"),
}
# 1.163: "Run these grants as me", the caller's own token; 502 for the warehouse call.
RUN_GRANTS_OPERATIONS = {
    ("post", "/api/genie-one-eval/scopes/{scope_id}/access/grants/run", "runScopeGrantsAsMe"),
}
# 1.194: the trace table setting (read and save as the app SP; its statements run as the
# admin through the warehouse); each reads Databricks, so each documents 502.
TRACE_SETTING_OPERATIONS = {
    ("get", "/api/genie-one-eval/settings/trace-table", "getTraceTableSetting"),
    ("put", "/api/genie-one-eval/settings/trace-table", "saveTraceTableSetting"),
    ("post", "/api/genie-one-eval/settings/trace-table/grants/run", "runTraceTableGrantsAsMe"),
}
# 1.206 (the human's SU-1 (b)): the default asking group setting (read and save as the app SP; a save checks the
# app can act as the group, the start's check); each reads Databricks, so each documents 502. PUT is admin only.
DEFAULT_GROUP_OPERATIONS = {
    ("get", "/api/genie-one-eval/settings/default-asking-group", "getDefaultAskingGroupSetting"),
    ("put", "/api/genie-one-eval/settings/default-asking-group", "saveDefaultAskingGroupSetting"),
}
# The top-level benchmark's registry; each reads the warehouse or MLflow, so each documents 502.
BENCHMARK_OPERATIONS = {
    ("get", "/api/genie-one-eval/benchmarks", "listBenchmarks"),
    ("post", "/api/genie-one-eval/benchmarks", "createBenchmark"),
    ("get", "/api/genie-one-eval/benchmarks/{benchmark_id}/versions", "listBenchmarkVersions"),
    ("get", "/api/genie-one-eval/benchmarks/{benchmark_id}/versions/{n}/items", "listBenchmarkVersionItems"),
    # 1.115: the tools Genie One called in the caller's own runs; it reads the warehouse, so 502 too
    ("get", "/api/genie-one-eval/tools-seen", "listToolsSeen"),
}
# api 1.221: Eval Advisor review chat endpoints (viewer OBO only).
ADVISOR_OPERATIONS = {
    ("post", "/api/genie-one-eval/chat/review/turn", "reviewChatTurn"),
    ("get", "/api/genie-one-eval/chat/review/sessions/{session_id}", "getReviewChatSession"),
    ("post", "/api/genie-one-eval/chat/review/sessions/{session_id}/turns/{turn_id}/cancel", "cancelReviewChatTurn"),
}
# EditQuestionSetDraft documents 502 too, accept_answer's MLflow read of the verdict.
NO_502 = {"getConfig", "getAvailability", "chatTurn", "getChatSession", "deleteChatSession",
          "reviewChatTurn", "getReviewChatSession",
          "createQuestionSetDraft", "readQuestionSetDraft", "listQuestionSetDrafts", "liveAsk",
          "importQuestionSetDraftCsv"}  # 1.99: Lakebase only, as the other draft writes but save and edits
ALL_OPERATIONS = (M1_OPERATIONS | M2_OPERATIONS | M3_OPERATIONS | UX2_OPERATIONS | M3B_OPERATIONS | L2_OPERATIONS
                  | CH3_OPERATIONS | BENCHMARK_OPERATIONS | LIVE_ANSWER_OPERATIONS | ACT_AS_OPERATIONS
                  | ASKING_GROUP_OPERATIONS | RUN_GRANTS_OPERATIONS | TRACE_SETTING_OPERATIONS
                  | DEFAULT_GROUP_OPERATIONS | ADVISOR_OPERATIONS)
# api 1.15 info: the two exceptions to x-auth app, called with the caller's own token. Closed: any other obo fails.
OBO_OPERATIONS = {"listScopeAssets", "resolveScope",
                  "runScopeGrantsAsMe",  # 1.163: the run as the caller, through the warehouse
                  "runTraceTableGrantsAsMe",  # 1.194: the trace table's statements, as the admin
                  "checkGroup",  # 1.158: the picker's membership read, as the caller
                  "listMyGroups",  # 1.231: the picker's list, the caller's own groups
                  "getAskingGroupChoice",  # 1.162 (ID-4 item 2): the default role's rule, as the caller
                  "listScopeOwnerEntries",  # 1.156: the Domains list as the caller
                  # 1.70: the viewer read check reads with the caller's own token
                  "getRun", "getRunQuestion", "getRunReport", "downloadRecommendationArtifact",
                  "getRunMap",  # 1.77: under getRunQuestion's access rule
                  # 1.90 (Chat 3): the live ask asks Genie One as the caller; the verdict is the caller's own
                  # 1.92: the caller's own verdict, read under the same rule
                  "liveAsk", "recordVerdict", "getVerdict",
                  "listRunVerdicts",  # 1.98: getVerdict's rule, once for the run
                  "readAnswer",  # api 1.122: the asker's own answer, read under the verdict route's rule
                  "reviewChatTurn", "getReviewChatSession", "cancelReviewChatTurn",  # 1.221 (Task 6A.3-6A.4): viewer OBO only
                  "listScopeOwnerEntries"}  # 1.156: the Domains list is read as the caller
# api 1.15: optional run fields "absent from a pre-1.15 backend" until WI-M3G-19 fills the routes. Closed:
# only these may be missing from backend/models.py, and only all together (a half-added set fails).
M3_PENDING_FIELDS = {"RunSummary": {"scope_id", "scope_version", "benchmark_version"},
                     "RunDetail": {"scope_id", "scope_version", "benchmark_version"}}

# Pydantic classes in backend/models.py named after the component schemas (contract info).
BODY_SCHEMAS = [
    "GenieOneEvalConfig", "GrantStatus", "QuestionSetInfo", "StartRunRequest", "StartRunResponse",
    "RunSummary", "Citation", "CheckOutcome", "RepeatResult", "QuestionResult", "RunDetail",
    "PhaseStatus", "RunProgress",
    "LiveAnswerView",  # api 1.122: GET /ask/{ref}, mirrored by frontend/src/types/index.ts
]
ERROR_SCHEMAS = ["ErrorResponse", "MissingGrantsError"]  # may be plain HTTPException bodies

ROUTER_FILE = REPO_ROOT / "backend" / "routers" / "genie_one_eval.py"
FRONTEND_PAGE = REPO_ROOT / "frontend" / "src" / "pages" / "GenieOneEval.tsx"
FRONTEND_TYPES = REPO_ROOT / "frontend" / "src" / "types" / "index.ts"

needs_router = pytest.mark.skipif(
    not ROUTER_FILE.exists(),
    reason="needs backend/routers/genie_one_eval.py (WI-M1-13/14, F-024/F-025), not on the trunk yet",
)
needs_frontend = pytest.mark.skipif(
    not FRONTEND_PAGE.exists(),
    reason="needs frontend/src/pages/GenieOneEval.tsx (WI-M1-15, F-026), not on the trunk yet",
)


def _operations():
    for path, item in openapi_doc()["paths"].items():
        for method, op in item.items():
            yield method, path, op


def _json_examples():
    """(id, schema, example) for every request and response example in the contract."""
    out = []
    for method, path, op in _operations():
        body = (op.get("requestBody") or {}).get("content", {}).get("application/json")
        if body and "example" in body:
            out.append((f"{op['operationId']}-request", body["schema"], body["example"]))
        for status, resp in op["responses"].items():
            content = resolve(resp).get("content", {}).get("application/json", {})
            if "example" in content:
                out.append((f"{op['operationId']}-{status}", content["schema"], content["example"]))
    return out


# --- the contract itself (target: mock) ---------------------------------------

def test_pins_openapi_v1():
    doc = load_contract(REL)
    assert_pin(REL, doc)
    assert str(doc["openapi"]).startswith("3.1")


def test_m1_operations_are_exactly_the_six_routes():
    # The six routes, unmarked, plus exactly six routes, each marked x-milestone with the
    # work item that fills them; nothing else.
    ops = {(m, p, op["operationId"]): op for m, p, op in _operations()}
    assert set(ops) == ALL_OPERATIONS
    for key in M1_OPERATIONS:
        assert ops[key].get("x-milestone") in (None, "M1"), key
    for key in M2_OPERATIONS:
        assert ops[key].get("x-milestone") == "M2", key
        assert re.fullmatch(r"WI-M2-\d+", ops[key].get("x-filled-by", "")), key
    for key in M3_OPERATIONS:  # 1.15: or M3-A, filled by a WI-M3G-nn or WI-M3-nn item, 501 until then
        assert ops[key].get("x-milestone") in ("M3-G", "M3-A"), key
        assert re.match(r"WI-M3G?-\d+\b", ops[key].get("x-filled-by", "")), key
        assert "501" in ops[key]["responses"], key
    for key in UX2_OPERATIONS:
        assert ops[key].get("x-milestone") == "M2", key
        filled_by = ops[key].get("x-filled-by", "")
        assert re.match(r"WI-UX2-(18|19)\b", filled_by), key
        assert "501" not in ops[key]["responses"], key  # 1.22: WI-UX2-19's routes are built too
    for key in M3B_OPERATIONS:  # 1.77: M3b, filled by a WI-M3b-nn item
        assert ops[key].get("x-milestone") == "M3b", key
        assert re.match(r"WI-M3b-\d+\b", ops[key].get("x-filled-by", "")), key


@pytest.mark.parametrize("method,path,op", list(_operations()), ids=lambda x: x if isinstance(x, str) else None)
def test_every_operation_is_app_auth_and_documents_403_and_404(method, path, op):
    # x-auth app on every route but api 1.15's two named obo exceptions (the caller's own token)
    assert op["x-auth"] == ("obo" if op["operationId"] in OBO_OPERATIONS else "app"), op["operationId"]
    assert {"403", "404"} <= set(op["responses"]), f"{op['operationId']} must document 403 and 404"


def test_upstream_502_on_exactly_the_routes_that_call_databricks():
    # v1.1: every route but GET /config documents 502 Upstream; a failing probe there is "unknown".
    # 1.2: the six routes read Databricks too, so they document it as well; 1.15: so do the routes.
    with_502 = {op["operationId"] for _, _, op in _operations() if "502" in op["responses"]}
    assert with_502 == {op for _, _, op in ALL_OPERATIONS} - NO_502  # 1.62: reads settings only; 1.86: see L2_OPERATIONS
    for _, _, op in _operations():
        if "502" in op["responses"]:
            assert op["responses"]["502"] == {"$ref": "#/components/responses/Upstream"}, op["operationId"]
    upstream = openapi_doc()["components"]["responses"]["Upstream"]["content"]["application/json"]
    assert upstream["schema"] == {"$ref": "#/components/schemas/ErrorResponse"}
    assert errors(api_validator(upstream["schema"]), upstream["example"]) == []


def test_run_id_routes_document_422():
    for method, path, op in _operations():
        if "{run_id}" in path:
            assert "422" in op["responses"], op["operationId"]


@pytest.mark.parametrize("name", sorted(openapi_doc()["components"]["schemas"]))
def test_component_schema_is_valid_json_schema(name):
    api_validator(name)  # check_schema runs inside


@pytest.mark.parametrize("case", _json_examples(), ids=lambda c: c[0])
def test_every_example_validates(case):
    _, schema, example = case
    assert errors(api_validator(schema), example) == []


def test_examples_cover_every_success_response():
    # every documented success response has an example: 200, or 1.15's 201 (createScope) and 202 (startGenerate)
    covered = {c[0] for c in _json_examples()}
    for _, _, op in _operations():
        success = [s for s in op["responses"] if s.startswith("2")]
        assert success, f"{op['operationId']} documents no success response"
        for status in success:
            content = resolve(op["responses"][status]).get("content", {})
            if "text/event-stream" in content:  # 1.86: chatTurn's stream is SSE; its events are in its description
                continue
            assert f"{op['operationId']}-{status}" in covered, f"{op['operationId']} has no {status} example"


# --- negative cases: the schemas reject what the contract rules out -----------

def _run_summary() -> dict:
    op = openapi_doc()["paths"]["/api/genie-one-eval/runs"]["get"]
    return dict(op["responses"]["200"]["content"]["application/json"]["example"][0])


@pytest.mark.parametrize(
    "mutate,why",
    [
        (lambda d: d.pop("triggered_by"), "required field missing"),
        (lambda d: d.update(status="done"), "status outside the enum"),
        (lambda d: d.update(phase="report"), "phase outside the enum"),
        (lambda d: d.update(started_at="2026-10-29"), "date-only started_at"),
        (lambda d: d.update(started_at="2026-10-29T10:00:00"), "started_at without offset"),
        (lambda d: d.update(finished_at="2026-10-29 10:09:30Z"), "space instead of T"),
        (lambda d: d.update(repeats="2"), "repeats as a string"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_run_summary_rejects(mutate, why):
    doc = _run_summary()
    mutate(doc)
    assert errors(api_validator("RunSummary"), doc), why


def test_run_summary_allows_null_finish_and_counts():
    doc = _run_summary() | {"finished_at": None, "phase": None, "questions_total": None,
                            "questions_passed": None, "questions_evaluable": None, "question_set_version": None}
    assert errors(api_validator("RunSummary"), doc) == []


@pytest.mark.parametrize(
    "schema,doc",
    [
        ("GrantStatus", {"id": "x", "identity": "app_sp", "object": "o", "privilege": "p", "status": "granted",
                         "required": True, "grant_sql": "", "needed_for": []}),
        ("GrantStatus", {"id": "x", "identity": "user", "object": "o", "privilege": "p", "status": "ok",
                         "required": True, "grant_sql": "", "needed_for": []}),
        ("StartRunRequest", {"question_set_ref": "/Volumes/main/genie_one_eval/question_sets/a.yaml", "repeats": 0}),
        ("StartRunRequest", {"repeats": 2}),
        ("CheckOutcome", {"check_id": "rows_match", "outcome": "error", "reason": None}),
        ("Citation", {"kind": "table", "ref": "a.b.c", "label": "c", "url": "https://workspace.example.com/x"}),
        ("RepeatResult", {"repeat": 1, "status": "timeout", "error_code": None, "deep_link": None, "citations": []}),
        ("QuestionResult", {"question_id": "q", "question": "?", "kind": "benchmark", "outcome": "pass",
                            "inconsistent": False, "repeats_errored": 0, "checks": [], "repeats": []}),
        ("PhaseStatus", {"name": "report", "status": "pending", "started_at": None, "finished_at": None}),
        ("QuestionSetInfo", {"ref": "r", "name": "n", "scope": None, "kind": "benchmark", "question_count": None,
                             "version": None, "error": None}),
        ("MissingGrantsError", {"detail": "Required grants are missing"}),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_component_rejects(schema, doc):
    assert errors(api_validator(schema), doc)


def test_run_id_pattern():
    pattern = openapi_doc()["components"]["parameters"]["RunId"]["schema"]["pattern"]
    assert re.fullmatch(pattern, "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b")
    for bad in ["123", "3f2b8c1e0a4d4e8f9b6a1c2d3e4f5a6b", "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6", "../etc"]:
        assert not re.fullmatch(pattern, bad), bad


# --- grant ids ---------------------------------------

def _grant_ids() -> list[dict]:
    return openapi_doc()["info"]["x-grant-ids"]


def test_grant_ids_are_unique_and_complete():
    ids = [g["id"] for g in _grant_ids()]
    assert len(ids) == len(set(ids))
    for g in _grant_ids():
        assert {"id", "identity", "object", "privilege", "required"} <= set(g), g["id"]
        assert g["identity"] in {"app_sp", "asking_group"}  # 1.162: eval_sp is removed


def test_eval_sp_is_removed_from_grants_and_config():
    # 1.162: the eval_sp rows, the secret-scope row and GET /config's evaluation_identity are gone.
    ids = {g["id"] for g in _grant_ids()}
    assert not {i for i in ids if i.startswith("eval_sp.")}
    assert "app_sp.eval_secret_scope.read" not in ids
    example = openapi_doc()["paths"]["/api/genie-one-eval/config"]["get"]["responses"]["200"]["content"][
        "application/json"]["example"]
    assert "evaluation_identity" not in example


def test_genie_one_grant_is_required_and_probed_by_prepare():
    # FX-17 (audit gap 1): the row is probed run-free, config-sourced, as the app's service principal: MCP initialize, then
    # tools/list, never an ask; a missing row blocks Start. prepare still probes again before any ask.
    row = next(g for g in _grant_ids() if g["id"] == "eval_identity.genie_one_mcp.access")
    assert row["required"] is True
    assert row["identity"] == "app_sp" and row["x-milestone"] == "M1"
    assert "x-m1-status" not in row
    probe = row["x-probe"]
    for phrase in ("prepare", "initialize", "tools/list", "never an ask", "blocks Start", "config, run-free"):
        assert phrase in probe, f"x-probe no longer says {phrase!r}: {probe}"


def test_config_example_grants_agree_with_grant_ids():
    by_id = {g["id"]: g for g in _grant_ids()}
    example = openapi_doc()["paths"]["/api/genie-one-eval/config"]["get"]["responses"]["200"]["content"][
        "application/json"]["example"]
    assert any(not g["required"] for g in by_id.values()), "the contract has no optional grant to test"
    for g in example["grants"]:
        assert g["id"] in by_id, g["id"]
        assert g["required"] == by_id[g["id"]]["required"], g["id"]
    genie = next(g for g in example["grants"] if g["id"] == "eval_identity.genie_one_mcp.access")
    assert genie["status"] == "unknown"
    # can_start: unknown doesn't block, so a config with only ok/unknown required rows can start.
    blocking = [g for g in example["grants"] if g["required"] and g["status"] == "missing"]
    assert example["can_start"] is (not blocking)


# --- the strict date-time checker itself (qa-02-contract-tests-notes) ---------

@pytest.mark.parametrize("value", [
    "2026-10-29T10:00:00Z", "2026-10-29T10:00:00.123Z", "2026-10-29T10:00:00+05:30",
    "2026-10-29t10:00:00z", "2024-02-29T23:59:60Z",
])
def test_date_time_accepts(value):
    assert is_rfc3339_date_time(value)


@pytest.mark.parametrize("value", [
    "2026-10-29", "2026-10-29T10:00:00", "2026-10-29 10:00:00Z", "2026-10-29T10:00:00+0530",
    "2026-02-30T10:00:00Z", "2025-02-29T10:00:00Z", "2026-13-01T10:00:00Z", "2026-10-29T24:00:00Z",
    "2026-10-29T10:60:00Z", "2026-10-29T10:00:61Z", "2026-10-29T10:00:00+24:00", "2026-10-29T10:00Z",
    "26-10-29T10:00:00Z", "",
])
def test_date_time_rejects(value):
    assert not is_rfc3339_date_time(value)


# --- target: dev ----------------------------------------------------------------

@pytest.mark.skip(reason="target dev: the team never deploys; qa-03 runs these against a human deploy (F-027)")
def test_dev_responses_validate():
    raise AssertionError("not reached")


# --- real modules: turn on when the router, models and view land --------------

def _router_app():
    import importlib

    from fastapi import FastAPI

    module = importlib.import_module("backend.routers.genie_one_eval")
    app = FastAPI()
    app.include_router(module.router)
    return app


_SERVED: set = set()


def _served() -> set:
    """(method, path) of every route the router serves (once per session)."""
    if not _SERVED:
        _SERVED.update((m.lower(), p) for p, item in _router_app().openapi()["paths"].items() for m in item)
    return _SERVED


@needs_router
def test_router_serves_every_contract_operation():
    served = _served()
    missing = {(m, p) for m, p, _ in M1_OPERATIONS} - served
    assert not missing, f"routes in the contract but not in the router: {sorted(missing)}"


def _model_fields(model) -> set[str]:
    return {(f.alias or name) for name, f in model.model_fields.items()}


@needs_router
@pytest.mark.parametrize("name", BODY_SCHEMAS + ERROR_SCHEMAS)
def test_backend_model_fields_match_contract(name):
    import backend.models as models

    if name in ERROR_SCHEMAS and not hasattr(models, name):
        pytest.skip(f"{name} has no Pydantic class; its body comes from HTTPException")
    assert hasattr(models, name), f"backend/models.py has no class {name} (component schema name, contract info)"
    contract = set(openapi_doc()["components"]["schemas"][name]["properties"])
    fields = _model_fields(getattr(models, name))
    pending = M3_PENDING_FIELDS.get(name, set())
    if pending and not fields & pending:  # a pre-1.15 backend: the whole set absent, nothing else
        contract -= pending
    assert fields == contract


@needs_router
@pytest.mark.parametrize("case", _json_examples(), ids=lambda c: c[0])
def test_backend_models_round_trip_contract_examples(case):
    """Each example parses with the model its schema names, and the model's JSON is valid again."""
    import backend.models as models
    from pydantic import TypeAdapter

    _, schema, example = case
    op_id = case[0].rsplit("-", 1)[0]
    m3 = {o: (m, p) for m, p, o in M3_OPERATIONS}
    if op_id in m3 and m3[op_id] not in _served():
        # api 1.15: 501 until its work item fills it; once the router serves the route, its models must round-trip
        pytest.skip(f"{op_id} isn't served by backend/routers/genie_one_eval.py yet (501, M3)")
    ref = schema.get("$ref") or (schema.get("items") or {}).get("$ref")
    name = ref.rsplit("/", 1)[-1] if ref else None
    if name is None or (name in ERROR_SCHEMAS and not hasattr(models, name)):
        pytest.skip(f"{case[0]} has no named body model (inline schema or HTTPException body)")
    assert hasattr(models, name), f"backend/models.py has no class {name} for {case[0]}"
    model = getattr(models, name)
    adapter = TypeAdapter(list[model] if schema.get("type") == "array" else model)
    dumped = adapter.dump_python(adapter.validate_python(example), mode="json", by_alias=True)
    assert errors(api_validator(schema), dumped) == []


_TS_BLOCK = re.compile(r"export\s+(?:interface\s+(\w+)[^{]*|type\s+(\w+)\s*=\s*)\{")
_TS_FIELD = re.compile(r"^\s*(?:readonly\s+)?['\"]?([A-Za-z_][A-Za-z0-9_]*)['\"]?\??\s*:", re.M)


def _ts_types(text: str) -> dict[str, set[str]]:
    """Top-level field names of each exported interface or object type."""
    out: dict[str, set[str]] = {}
    for m in _TS_BLOCK.finditer(text):
        name = m.group(1) or m.group(2)
        depth, i = 1, m.end()
        start = i
        while depth and i < len(text):
            depth += {"{": 1, "}": -1}.get(text[i], 0)
            i += 1
        body, flat, d = text[start:i - 1], [], 0
        for ch in body:  # keep depth-0 text only, so nested object fields don't count
            if ch == "{":
                d += 1
            elif ch == "}":
                d -= 1
            elif d == 0:
                flat.append(ch)
        out[name] = set(_TS_FIELD.findall("".join(flat)))
    return out


def test_ts_type_parser_reads_nested_and_optional_fields():
    text = "export interface A {\n  a: string;\n  b?: { c: number };\n  readonly d: X[];\n}\nexport type B = {\n e: 1\n}"
    assert _ts_types(text) == {"A": {"a", "b", "d"}, "B": {"e"}}


@needs_frontend
@pytest.mark.parametrize("name", BODY_SCHEMAS)
def test_frontend_types_mirror_contract(name):
    types = _ts_types(FRONTEND_TYPES.read_text())
    assert name in types, f"frontend/src/types/index.ts has no exported type {name} (AC-WI-M1-15.6)"
    assert types[name] == set(openapi_doc()["components"]["schemas"][name]["properties"])
