"""Genie One Eval API: /api/genie-one-eval/*, per api/openapi.yaml@1 (M1 routes, and
from WI-M2-13 the M2 routes that read the diagnosis and recommendation tables).

Every route runs ``require_eval_access`` before anything else: the feature flag off
gives 404, a workspace admin or a member of ``GENIE_ONE_EVAL_GROUP`` passes, anyone
else gets 403 (permissions.md §2). Calls to Databricks (warehouse, Jobs API, probes)
run as the app service principal. Results are read from the uc/genie_one_eval.yaml@1
tables; runs start through ``jobs.run_now`` with package/job_params.yaml@1.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Annotated, Literal, get_args

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from genie_one_eval.contracts import run as run_contract
from pydantic.json_schema import SkipJsonSchema
from starlette.concurrency import run_in_threadpool

from backend.models import (
    Benchmark,
    BenchmarkItem,
    BenchmarkRecordItem,
    BenchmarkVersionEntry,
    BenchmarkVersionInfo,
    BriefProposal,
    CancelRunResponse,
    CostEstimate,
    CreateBenchmarkRequest,
    CreateScopeRequest,
    CreateDraftRequest,
    Draft,
    DraftEditRequest,
    DraftCsvResult,
    DraftEditResult,
    DraftSummary,
    ErrorResponse,
    GenerateRequest,
    GenerateRun,
    GenerateStarted,
    ImportedQuestion,
    OwnerEntryList,
    GenieOneEvalAvailability,
    ActAsRow,
    AskingGroupChoice,
    GenieOneEvalConfig,
    GrantRunRequest,  # X.next (ADR-119, lane H1d)
    GrantRunResult,
    TraceTableGrantRun,  # api 1.194 (lane TS1)
    TraceTableSaveRequest,
    TraceTableSetting,
    DefaultAskingGroupSaveRequest,  # api 1.206 (lane SU1)
    DefaultAskingGroupSetting,
    GroupCheck,
    MemoryReport,
    MissingGrantsError,
    PatternDecision,
    PatternDecisionRequest,
    PatternList,
    Persona,
    PersonaMatrix,
    PersonaRegistry,
    PersonaSuggestions,
    PersonaUpsertRequest,
    Plan,
    PlanBriefRequest,
    QuestionDetail,
    RunMap,
    QuestionSetInfo,
    Recommendation,
    MarkAppliedRequest,
    RetestPlanView,
    RetestRequest,
    RunBaseline,
    RunChanges,
    RunComparison,
    RunDetail,
    RunMap,
    RunProgress,
    RunRecommendations,
    RunReport,
    RunSummary,
    RetargetDraftRequest,
    SaveDraftRequest,
    SavePlanRequest,
    LiveAskRequest,
    SavedVersion,
    ToolsSeen,
    CurrentVerdict,
    LiveAnswerView,
    RunVerdicts,
    VerdictRequest,
    VerdictResponse,
    SaveScopeRequest,
    Scope,
    ScopeAccess,
    ScopeAssetOption,
    ScopeErrorResponse,
    ScopeResolveResponse,
    ScopeSummary,
    ScopeVersionRef,
    Scorecard,
    StartRunRequest,
    StartRunResponse,
    LevelScorecard,
    WarehouseStartingError,
)
from backend.routers._validators import (
    RESERVED_SCOPE_ID,
    RUN_ID_PATTERN,
    BenchmarkVersion,
    GenerateRunId,
    PatternId,
    PersonaId,
    QuestionId,
    RecommendationId,
    RunId,
    ScopeId,
)
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_brief_proposals as brief_proposals
from backend.services import genie_one_eval_cache as list_cache
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_estate as estate
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_owner_entries as owner_entries
from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_fixes as fixes
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_identity as identity
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_grant_runs as grant_runs
from backend.services import genie_one_eval_matrix as matrix
from backend.services import genie_one_eval_memory as memory
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_schema as schema
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_access import (  # the one gate; see genie_one_eval_access
    ADMINS_ONLY,
    FORBIDDEN_DETAIL,
    PERSONA_ADMIN_ONLY_DETAIL,  # noqa: F401 - re-exported: the contract 403 detail the tests pin
    AccessBeforeBodyRoute,
    caller_groups,
    contained,  # noqa: F401 - re-exported: the containment every route enters
    is_workspace_admin,
    require_eval_access,
    require_persona_admin,  # noqa: F401 - re-exported: the x-access admins-only check
)
from backend.services.genie_one_eval_settings import load_settings

logger = logging.getLogger(__name__)

MISSING_GRANTS_DETAIL = "Required grants are missing"
# api 1.9 POST /runs 409, the ux-spec text (AC-WI-M2-32.2).
CLEAR_HISTORY_REFUSED_DETAIL = (
    "This deployment can't start a run without clearing history yet. Leave the box checked, "
    "or ask an admin to deploy the update.")
# Lane Q27e (X2, api 1.142): POST /runs' 409 run_going.
RUN_GOING_DETAIL = "A run of this benchmark is already going. Wait for it to finish, or open it."
# api 1.10 POST /runs 403: only a workspace admin opts a run out of history clearing.
OPT_OUT_ADMIN_ONLY_DETAIL = "Only a workspace admin can start a run with history clearing off."


_PREFIX = "/api/genie-one-eval"
# F-098 review r2 P1-1: the persona routes, by exact path template, read protected text of their
# own (a persona, a scope's domains and tags). F-095 adds the scope, plan and generate routes it
# fills, F-093 the review routes. Since CP1 review r1 P1-3 every route runs inside the SDK and
# transport containment (AccessBeforeBodyRoute), these and the rest alike.
SCOPE_PATHS = frozenset({
    f"{_PREFIX}/scopes",
    f"{_PREFIX}/scopes/assets",
    f"{_PREFIX}/scopes/{{scope_id}}",
    f"{_PREFIX}/scopes/{{scope_id}}/resolve",
    f"{_PREFIX}/scopes/{{scope_id}}/access",
    f"{_PREFIX}/scopes/{{scope_id}}/plan",
    f"{_PREFIX}/scopes/{{scope_id}}/plan/brief",
    f"{_PREFIX}/scopes/{{scope_id}}/estimate",
    f"{_PREFIX}/scopes/{{scope_id}}/generate",
    f"{_PREFIX}/scopes/{{scope_id}}/generate/latest",
    f"{_PREFIX}/scopes/{{scope_id}}/generate/{{generate_run_id}}",
    f"{_PREFIX}/scopes/{{scope_id}}/benchmarks",
    f"{_PREFIX}/scopes/{{scope_id}}/benchmarks/{{benchmark_version}}/items",
    f"{_PREFIX}/scopes/{{scope_id}}/benchmarks/{{benchmark_version}}/imported-questions",  # lane B12 (F-148)
    f"{_PREFIX}/scopes/{{scope_id}}/patterns",
    f"{_PREFIX}/scopes/{{scope_id}}/patterns/{{pattern_id}}/decision",
})
# X.next (ADR-119, lane H1d): the run as the person. Contained like the scope routes, but not a filled M3-G route, so
# it is named here rather than in SCOPE_PATHS (test_wi_m3g_19 compares SCOPE_PATHS to the filled M3-G routes exactly).
RUN_GRANTS_PATHS = frozenset({
    f"{_PREFIX}/scopes/{{scope_id}}/access/grants/run",
})
# api 1.212 (lane W20): a brief proposed in the background and polled. Contained like the scope routes; neither reads
# Databricks in the request (the proposal's thread runs scopes.plan_from_brief, itself contained), so not in SCOPE_PATHS.
BRIEF_PROPOSAL_PATHS = frozenset({
    f"{_PREFIX}/scopes/{{scope_id}}/plan/brief/proposals",
    f"{_PREFIX}/scopes/{{scope_id}}/plan/brief/proposals/{{proposal_id}}",
})
CONTAINED_PATHS = frozenset({
    f"{_PREFIX}/scopes/{{scope_id}}/personas",
    f"{_PREFIX}/scopes/{{scope_id}}/personas/{{persona_id}}",
    f"{_PREFIX}/scopes/{{scope_id}}/persona-suggestions",
}) | SCOPE_PATHS | RUN_GRANTS_PATHS | BRIEF_PROPOSAL_PATHS


async def _require_writers() -> None:
    """Hold version publication and job starts during cutover, not reads or cancellation."""
    if not schema.writers_ready():
        raise HTTPException(status_code=502, detail=(
            "Benchmark updates are temporarily paused. Nothing was submitted. Please try again later."))


def _write_fence(request: Request):
    """PF1 (F-154): a write by a caller invalidates that caller's list reads (genie_one_eval_cache.list_read): their
    generation is bumped before the write runs and again when it has ended, so their next list read is a fresh one."""
    caller = _caller(request)
    if caller is None or request.method in ("GET", "HEAD", "OPTIONS"):
        yield
        return
    list_cache.bump(caller)
    try:
        yield
    finally:
        list_cache.bump(caller)


router = APIRouter(
    prefix=_PREFIX,
    tags=["genie-one-eval"],
    route_class=AccessBeforeBodyRoute,
    dependencies=[Depends(require_eval_access), Depends(_write_fence)],
    responses={
        403: {"model": ErrorResponse, "description": "Neither a workspace admin nor in the group"},
        404: {"model": ErrorResponse, "description": "Feature flag off, or an unknown run_id"},
    },
)


def _caller(request: Request) -> str | None:
    """The caller, preferring the readable identity like ``/api/auth/me``; None when it can't be named."""
    return (
        request.headers.get("X-Forwarded-Email")
        or request.headers.get("X-Forwarded-Preferred-Username")
        or request.headers.get("X-Forwarded-User")
        or os.environ.get("DEV_USER_EMAIL")
        or None
    )


def _triggered_by(request: Request) -> str:
    return _caller(request) or "unknown"


def _listing(request: Request, route: str, settings, *parts):
    """PF1 (F-154): the list cache's key for one read of ``route``: the caller with their groups, the settings it reads
    under, and the request's parameters. None (never kept) with no caller."""
    return list_cache.list_key(route, _caller(request), tuple(sorted(caller_groups(request))), settings, *parts)


def _upstream_error(what: str, exc: Exception) -> HTTPException:
    """502 naming the step and the failure's class only: an upstream message (a principal, a
    table, a host, a token) never reaches the response or the log. Lane FL1: a pydantic ValidationError's log line
    also names its first error's type and location (field names and indexes; never the input value)."""
    logger.warning("Genie One Eval: %s failed (%s%s)", what, type(exc).__name__, _validation_where(exc))
    return HTTPException(status_code=502, detail=f"{what} failed: {type(exc).__name__}")


def _validation_where(exc: Exception) -> str:
    """Lane FL1: for a pydantic ValidationError, ``": <type> at <loc>"`` of its first error (e.g. ``string_type at
    question_set_version``) and how many errors it holds; "" for any other exception. The location keeps field names
    and list indexes only: any other part (a dict key, which is data) reads ``?``. No input value, no message."""
    from pydantic import ValidationError

    if not isinstance(exc, ValidationError):
        return ""
    try:
        errors = exc.errors(include_url=False, include_context=False, include_input=False)
    except Exception:  # noqa: BLE001 - the class alone is still logged
        return ""
    if not errors:
        return ""
    first = errors[0]
    loc = ".".join(str(p) if isinstance(p, int) or (isinstance(p, str) and p.isidentifier() and len(p) <= 64)
                   else "?" for p in first.get("loc", ())) or "-"
    more = f", {len(errors)} errors" if len(errors) > 1 else ""
    return f": {first.get('type', 'unknown')} at {loc}{more}"


@router.get("/availability", response_model=GenieOneEvalAvailability)
async def get_availability() -> GenieOneEvalAvailability:
    """api 1.62: whether the tab shows. require_eval_access (the router's) already gave 404 off and 403; no probe."""
    settings = load_settings()
    return GenieOneEvalAvailability(enabled=settings.enabled, configured=settings.configured)


@router.get("/config", response_model=GenieOneEvalConfig)
async def get_config(request: Request, refresh: bool = False) -> GenieOneEvalConfig:
    """Feature configuration and the setup checklist (grant probes, 60 s cache)."""
    from backend.services.genie_one_eval_chat.review_runtime import advisor_available

    settings = load_settings()
    # api 1.70 (AC-WI-M3-22.6, 22.9; lane Q15): the owner sources ride in the probe's cache with the checklist.
    # AC-WI-UX2-23.6: the checklist's probes and the Setup rows read at once; neither waits for the other.
    (checklist, installed, checked_at, sources), act_as = await asyncio.gather(
        asyncio.to_thread(grants.check_setup_full, settings, refresh=refresh),
        asyncio.to_thread(_setup_act_as, settings, request, refresh),  # ADR-118, ID-2 item 6
    )
    return GenieOneEvalConfig(
        advisor_enabled=settings.enabled and settings.configured and advisor_available(request),
        act_as=act_as,  # [] when nothing is in use or unread
        owner_sources=sources,
        enabled=settings.enabled,
        configured=settings.configured,
        catalog=settings.catalog,
        schema=settings.schema,
        job_id=settings.job_id,
        can_start=settings.configured and not grants.missing_required(checklist),
        group_configured=bool(settings.group),
        grants=checklist,
        not_used=grants.not_used(settings, checklist, installed),
        caller_is_admin=is_workspace_admin(request),  # api 1.10: the check require_eval_access uses
        run_grants_as_me=grant_runs.enabled(),  # X.next (ADR-119 decision 7): the ship guard, off by default
        checked_at=checked_at,  # api 1.54: the probe's start, never the request's time
    )


@router.get("/question-sets", response_model=list[QuestionSetInfo])
async def list_question_sets() -> list[QuestionSetInfo]:
    """Every .yaml file in the question_sets volume, with counts or its first error."""
    try:
        return await asyncio.to_thread(question_sets.list_question_sets, load_settings())
    except Exception as exc:  # noqa: BLE001 - reported, not swallowed
        raise _upstream_error("Listing the question_sets volume", exc) from exc


# --- the draft question set (api 1.86, Chat charter request a) ---------------------------------------
# Every route runs the eval gate, as the rest do. The drafts module keeps a draft in Lakebase only (503 without it,
# never memory) and lets only the owner read or edit one (404 otherwise).

DraftId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]


async def _draft_call(call):
    """Run a drafts call; its refusal becomes the HTTP status and detail the contract names. Lane M16: any other
    failure (the draft store, the warehouse, MLflow) is 502 naming its class only, never a bare 500 or its message."""
    try:
        return await call
    except drafts.DraftError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from None
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001 - the class only
        raise _upstream_error("The draft's step", exc) from None


@router.get("/tools-seen", response_model=ToolsSeen)
async def list_tools_seen(
    request: Request,
    q: Annotated[str | None, Query(max_length=128)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> ToolsSeen:
    """api 1.115 (lane M12, TL1): the (service, tool) pairs Genie One called in the caller's own runs, to pick expected
    tools from. No other person's run is read. No caller identity: 403."""
    caller = _caller(request)
    if not caller:
        raise HTTPException(status_code=403, detail="The caller can't be named")
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        return ToolsSeen(tools=[], runs_read=0)
    try:
        found = await run_in_threadpool(store.tools_seen, settings, caller, q, limit)
    except Exception as exc:  # noqa: BLE001 - the warehouse's own failure: its class only
        raise _upstream_error("Reading the tools seen", exc) from None
    return ToolsSeen.model_validate(found)


@router.get("/question-sets/drafts", response_model=list[DraftSummary])
async def list_question_set_drafts(
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> list[DraftSummary]:
    """api 1.89 (Chat request p): the caller's own drafts, newest first; nobody else's. Without Lakebase, 503."""
    return await _draft_call(drafts.list_drafts(load_settings(), _caller(request), limit))


@router.post("/question-sets/drafts", status_code=201, response_model=Draft)
async def create_question_set_draft(body: CreateDraftRequest, request: Request) -> Draft:
    """A new draft at revision 1, owned by the caller: empty, or (ADR-112) holding a benchmark's newest version."""
    viewer = await run_in_threadpool(_viewer, request) if body.benchmark_id else None
    return await _draft_call(drafts.create_draft(load_settings(), _caller(request), body.name,
                                                 benchmark_id=body.benchmark_id, viewer=viewer))


def _viewer(request: Request):
    """1.102 (GT1): the caller as scope_ownership reads them: their name, groups and admin flag, read at this view."""
    from genie_one_eval.scope_ownership import Viewer

    from backend.services.genie_one_eval_access import caller_groups

    return Viewer(user=_caller(request) or "", groups=frozenset(caller_groups(request)),
                  is_admin=is_workspace_admin(request))


@router.get("/question-sets/drafts/{draft_id}", response_model=Draft)
async def read_question_set_draft(draft_id: DraftId, request: Request) -> Draft:
    """The caller's draft; anyone else's is 404."""
    return await _draft_call(drafts.read_draft(load_settings(), draft_id, _caller(request)))


@router.post("/question-sets/drafts/{draft_id}/edits", response_model=DraftEditResult)
async def edit_question_set_draft(draft_id: DraftId, body: DraftEditRequest, request: Request) -> DraftEditResult:
    """Apply the edits to the revision the caller read; a stale revision is 409 and nothing is written. accept_answer
    (ADR-112 BM2) reads the answer as the caller, under the verdict route's rule."""
    settings = load_settings()
    token = getattr(request.state, "user_token", "") or ""
    viewer = await run_in_threadpool(_viewer, request)  # lane M16: a redacted answer is never the caller's to keep
    return await _draft_call(drafts.edit_draft(settings, draft_id, body.revision, body.edits, _caller(request),
                                               accept=drafts.accept_resolver(settings, token, viewer),
                                               turns=drafts.turn_resolver(settings, token, viewer)))


@router.post("/question-sets/drafts/{draft_id}/target", response_model=Draft)
async def retarget_question_set_draft(draft_id: DraftId, body: RetargetDraftRequest, request: Request) -> Draft:
    """Chat's request y (lane B22): change where the owner's draft saves, before its first save (question_set
    draft.retarget). The draft's own questions are kept; a benchmark's newest version joins them."""
    viewer = await run_in_threadpool(_viewer, request) if body.benchmark_id else None
    return await _draft_call(drafts.retarget_draft(load_settings(), draft_id, body.revision, body.benchmark_id,
                                                   _caller(request), viewer=viewer))


@router.post("/question-sets/drafts/{draft_id}/save", response_model=SavedVersion,
             dependencies=[Depends(_require_writers)])
async def save_question_set_draft(draft_id: DraftId, body: SaveDraftRequest, request: Request) -> SavedVersion:
    """Save the revision as its benchmark's next version (ADR-112); question_set_ref is the ref POST /runs takes."""
    viewer = await run_in_threadpool(_viewer, request)
    token = getattr(request.state, "user_token", "") or ""
    return await _draft_call(drafts.save_draft(load_settings(), draft_id, body.revision, _caller(request),
                                               viewer=viewer, saver_id=lambda: live.principal_id(token),
                                               name=body.name, calculation_replacements=body.calculation_replacements))


CSV_TOO_BIG_DETAIL = "The file is larger than 1 MB. Split it and upload each part."


@router.post("/question-sets/drafts/{draft_id}/csv", response_model=DraftCsvResult)
async def import_question_set_draft_csv(draft_id: DraftId, request: Request,
                                        revision: Annotated[int, Query(ge=1)]) -> DraftCsvResult:
    """ADR-112 BM3: a CSV file's rows as csv questions in the owner's draft, each checked alone, with a per-row report.
    The body is read only to one byte past the cap, so a large upload is refused without being held."""
    from backend.services.genie_one_eval_benchmark_csv import MAX_BYTES

    content = bytearray()
    async for chunk in request.stream():
        content += chunk
        if len(content) > MAX_BYTES:
            raise HTTPException(status_code=422, detail=CSV_TOO_BIG_DETAIL)
    return await _draft_call(drafts.import_csv(load_settings(), draft_id, revision, bytes(content), _caller(request)))


# --- the top-level benchmark (ADR-112 phase 1a; services/genie_one_eval_benchmarks.py) ------------------------------

BenchmarkIdPath = Annotated[str, Path(pattern=r"^[a-z0-9][a-z0-9_]{0,63}$")]


async def _benchmark_call(what: str, fn, *args):
    """Run a registry call on a thread; its refusal is the status and detail it names, anything else 502 by class."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        return await asyncio.to_thread(fn, settings, *args)
    except benchmarks.BenchmarkError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from None
    except Exception as exc:  # noqa: BLE001 - never pass an upstream message on
        raise _upstream_error(what, exc) from None


WAREHOUSE_STARTING_DETAIL = "The SQL warehouse is starting. The benchmarks load once it runs."


@router.get("/benchmarks", response_model=list[Benchmark],
            responses={503: {"model": WarehouseStartingError, "description": "runs=false: the SQL warehouse is starting"}})
async def list_benchmarks(request: Request, runs: bool = True) -> list[Benchmark]:
    """Every benchmark: the authored rows and the scopes' generated ones (no MLflow call). Lane Q27k: the list runs on a
    thread, so the drafts' targets (an async store) are read on this request's loop, through a bounded wait.
    P1-13 (lane PERF2): runs=false is the screen's first paint: the list without its runs, and, while the SQL warehouse
    isn't running, 503 warehouse_starting at once (the warehouse asked to start) rather than a read that waits on it.
    PF1 (F-154): the list is kept per caller for a short time (genie_one_eval_cache.list_read); a list read in part is not."""
    if not runs:
        settings = load_settings()
        if settings.catalog and settings.schema and await asyncio.to_thread(store.warehouse_starting, settings):
            return JSONResponse(status_code=503, headers={"Retry-After": str(store.WAREHOUSE_RETRY_AFTER_S)},
                                content=WarehouseStartingError(detail=WAREHOUSE_STARTING_DETAIL,
                                                               code="warehouse_starting").model_dump())
    loop = asyncio.get_running_loop()

    def draft_targets(draft_ids: list[str]) -> dict[str, str | None] | None:
        try:
            return asyncio.run_coroutine_threadsafe(drafts.draft_targets(draft_ids), loop).result(timeout=10)
        except Exception as exc:  # noqa: BLE001 - the files are then listed plainly; the class is logged
            logger.warning("Listing the benchmarks: the drafts' targets weren't read (%s)", type(exc).__name__)
            list_cache.partial()
            return None

    def listed(settings):
        return list_cache.list_read(_listing(request, "benchmarks", settings, runs),
                                    lambda: benchmarks.list_benchmarks(settings, draft_targets, runs=runs))

    return await _benchmark_call("Listing the benchmarks", listed)


@router.post("/benchmarks", response_model=Benchmark, status_code=201)
async def create_benchmark(body: CreateBenchmarkRequest, request: Request) -> Benchmark:
    """A new authored benchmark with no version; a key a scope or another benchmark has is 409."""
    draft_keys = await _draft_call(drafts.held_keys())  # MX-1 gap 4: the one key check reads every draft's key
    return await _benchmark_call("Creating the benchmark", benchmarks.create, body.name, _caller(request),
                                 body.benchmark_id, draft_keys)


@router.get("/benchmarks/{benchmark_id}/versions", response_model=list[BenchmarkVersionEntry])
async def list_benchmark_versions(benchmark_id: BenchmarkIdPath, request: Request) -> list[BenchmarkVersionEntry]:
    """The benchmark's versions, newest first; dataset_ref is the ref POST /runs takes. PF1 (F-154): kept per caller
    for a short time; it probes MLflow once per version past the row's hint, so the repeat read is the one saved."""
    def versions(settings):
        return list_cache.list_read(_listing(request, "versions", settings, benchmark_id),
                                    lambda: benchmarks.versions(settings, benchmark_id))

    return await _benchmark_call("Reading the benchmark's versions", versions)


@router.get("/benchmarks/{benchmark_id}/versions/{n}/items", response_model=list[BenchmarkRecordItem])
async def list_benchmark_version_items(benchmark_id: BenchmarkIdPath, n: Annotated[int, Path(ge=1)],
                                       request: Request) -> list[BenchmarkRecordItem]:
    """A version's items, as its dataset records hold them; a generated benchmark's for an owner of its scope (GT1);
    graded_by_you from the caller's sign-in (lane B5)."""
    viewer = await run_in_threadpool(_viewer, request)
    token = getattr(request.state, "user_token", "") or ""
    return await _benchmark_call("Reading the benchmark version", benchmarks.items, benchmark_id, n, viewer,
                                 lambda: live.principal_id(token))


# --- Chat 3: the live ask as the caller, and the caller's verdict (api 1.90; the human's CH1 to CH5) ----------------

LIVE_SIGN_IN_DETAIL = "Your sign-in to Genie One didn't work. Sign in again, then ask again."
# Lane B25 (the walk's C3): the 409's reason in words, after its code, so a client knows the refusal and what to do.
_NO_TRACE_WORDS = {
    "pending": ("trace_pending", "the answer's trace is still being written, so the verdict has nowhere to go yet. "
                                 "Try again in a minute."),
    "none": ("no_trace", "the answer has no trace, so the verdict has nowhere to go. Ask the question again to grade it."),
    "store_unreachable": ("trace_store_unreachable", "the app can't reach the store that holds answers' traces, so the "
                                                     "verdict can't be recorded now. Nothing was recorded."),
}


def no_trace_detail(reason: str) -> str:
    """``answer_has_no_trace: <reason code>: <reason in words>`` (api 1.130, lane B25)."""
    code, words = _NO_TRACE_WORDS.get(reason, _NO_TRACE_WORDS["none"])
    return f"answer_has_no_trace: {code}: {words}"
NO_WAREHOUSE_DETAIL = "No SQL warehouse is set for Genie One Eval."
def verdict_upstream_detail(step: str, error_class: str) -> str:
    """The 502's detail (api 1.90): the step MLflow failed at and the error's class, never its message."""
    return f"The verdict couldn't be recorded: MLflow failed to {step} ({error_class}). Nothing was recorded; try again."


@router.post("/ask/live")
async def live_ask(body: LiveAskRequest, request: Request) -> StreamingResponse:
    """One question asked of Genie One as the caller, with the caller's own token; the answer streams as SSE (started,
    commentary, final_answer, citation, then done or error). The eval gate runs first. A draft the caller doesn't own
    is 404 (the draft routes' rule)."""
    token = getattr(request.state, "user_token", "") or ""
    try:
        live.require_user_token(token)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    settings = load_settings()
    # mlflow_conventions experiment.key.draft (MX-1 G2): the draft's key, owner-checked; no draft is chat.asks (None)
    experiment_key = (await _draft_call(drafts.experiment_key_for_ask(settings, body.draft_id, _caller(request)))
                      if body.draft_id else None)
    try:
        events = await run_in_threadpool(
            live.open_live_ask, settings, token, caller=_caller(request), question=body.question,
            run_id=body.run_id, question_id=body.question_id, conversation_id=body.conversation_id,
            session_id=body.session_id, draft_id=body.draft_id, experiment_key=experiment_key)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    except live.LiveAskNotFound:
        raise HTTPException(status_code=404, detail="Not Found") from None
    except live.LiveAskNoWarehouse:
        raise HTTPException(status_code=503, detail=NO_WAREHOUSE_DETAIL) from None
    return StreamingResponse(live.background_frames(events)(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def verdict_read_failed_detail(error_class: str) -> str:
    """The 502 when the viewer check of a run's answer couldn't be read (api 1.92): the error's class, never its message."""
    return f"The answer couldn't be checked for your access: the read failed ({error_class}). Nothing was recorded; try again."


@router.post("/ask/{ref}/verdict", response_model=VerdictResponse)
async def record_ask_verdict(ref: Annotated[str, Path(max_length=400)], body: VerdictRequest,
                             request: Request) -> VerdictResponse:
    """The caller's Right or Wrong on one answer: a live ask or a run's answer (api 1.92). An MLflow assessment with a
    human source on the answer's trace, one per person per answer. A live ask is the asker's only; a run's answer
    takes the run's viewer rule. Anyone else, and an unknown ref, is 404 before MLflow is called; no trace is 409."""
    token = getattr(request.state, "user_token", "") or ""
    try:
        viewer = await run_in_threadpool(_viewer, request)  # lane M16: F-104's owner rule for a run's answer
        result = await run_in_threadpool(live.verdict_for_caller, load_settings(), token, ref,
                                         verdict=body.verdict, note=body.note, viewer=viewer)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    except live.LiveAskNotFound:
        raise HTTPException(status_code=404, detail="Not Found") from None
    except live.LiveAskNoTrace as exc:
        raise HTTPException(status_code=409, detail=no_trace_detail(exc.reason)) from None
    except live.LiveAskReadFailed as exc:
        raise HTTPException(status_code=502, detail=verdict_read_failed_detail(exc.error_class)) from None
    except live.LiveAskUpstream as exc:
        raise HTTPException(status_code=502, detail=verdict_upstream_detail(exc.step, exc.error_class)) from None
    except ValueError:  # a verdict or source id the service refuses: the body's fault
        raise HTTPException(status_code=422, detail="The verdict can't be recorded as sent.") from None
    return VerdictResponse(**result)


@router.get("/ask/{ref}/verdict", response_model=CurrentVerdict)
async def read_ask_verdict(ref: Annotated[str, Path(max_length=400)], request: Request) -> CurrentVerdict:
    """The caller's own current verdict on one answer (api 1.92; gap G3): the same access rule as the POST, nothing written.
    verdict is null when the caller has recorded none; another person's verdict is never returned."""
    token = getattr(request.state, "user_token", "") or ""
    try:
        viewer = await run_in_threadpool(_viewer, request)  # lane M16: as the POST
        result = await run_in_threadpool(live.read_verdict_for_caller, load_settings(), token, ref, viewer=viewer)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    except live.LiveAskNotFound:
        raise HTTPException(status_code=404, detail="Not Found") from None
    except live.LiveAskNoTrace as exc:
        raise HTTPException(status_code=409, detail=no_trace_detail(exc.reason)) from None
    except live.LiveAskReadFailed as exc:
        raise HTTPException(status_code=502, detail=verdict_read_failed_detail(exc.error_class)) from None
    except live.LiveAskUpstream as exc:
        raise HTTPException(status_code=502, detail=verdict_upstream_detail(exc.step, exc.error_class)) from None
    except ValueError:
        raise HTTPException(status_code=422, detail="The verdict can't be read as asked.") from None
    return CurrentVerdict(**result)


def answer_read_failed_detail(error_class: str) -> str:
    """The 502 when a live answer's stored observation can't be read (api 1.122): the error's class, never its message."""
    return f"The answer couldn't be read: the store read failed ({error_class}). Nothing was changed; try again."


@router.get("/ask/{ref}", response_model=LiveAnswerView)
async def read_ask_answer(ref: Annotated[str, Path(max_length=400)], request: Request) -> LiveAnswerView:
    """A live answer read back for its asker (api 1.122, lane P9): the stored observation's question, answer, citations,
    status and observed tool calls, under the verdict route's access rule. Anyone else, and an unknown ref, is 404."""
    token = getattr(request.state, "user_token", "") or ""
    try:
        viewer = await run_in_threadpool(_viewer, request)  # lane M16's viewer, as the verdict routes
        result = await run_in_threadpool(live.read_answer_for_caller, load_settings(), token, ref, viewer=viewer)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    except live.LiveAskNotFound:
        raise HTTPException(status_code=404, detail="Not Found") from None
    except live.LiveAskReadFailed as exc:
        raise HTTPException(status_code=502, detail=answer_read_failed_detail(exc.error_class)) from None
    return LiveAnswerView(**result)


@router.get("/runs/{run_id}/verdicts", response_model=RunVerdicts)
async def list_run_verdicts(run_id: RunId, request: Request) -> RunVerdicts:
    """The caller's own verdicts on a run's answers, in one call (api 1.98, lane Q3; gap G3): one per traced answer,
    read as getVerdict reads it, under getVerdict's access rule once for the run. Nothing is written."""
    token = getattr(request.state, "user_token", "") or ""
    try:
        viewer = await run_in_threadpool(_viewer, request)  # lane M17: a redacted answer is left out
        result = await run_in_threadpool(live.read_run_verdicts_for_caller, load_settings(), token, run_id,
                                         viewer=viewer)
    except live.LiveAskUnauthorized:
        raise HTTPException(status_code=401, detail=LIVE_SIGN_IN_DETAIL) from None
    except live.LiveAskNotFound:
        raise HTTPException(status_code=404, detail="Not Found") from None
    except live.LiveAskReadFailed as exc:
        raise HTTPException(status_code=502, detail=verdict_read_failed_detail(exc.error_class)) from None
    except live.LiveAskUpstream as exc:
        raise HTTPException(status_code=502, detail=verdict_upstream_detail(exc.step, exc.error_class)) from None
    except ValueError:
        raise HTTPException(status_code=422, detail="The verdicts can't be read as asked.") from None
    return RunVerdicts(**result)


@router.get("/runs", response_model=list[RunSummary])
async def list_runs(
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    question_set_ref: str | None = None,
    scope_id: Annotated[str | None, Query(max_length=128)] = None,
    per_set: bool = False,
) -> list[RunSummary]:
    """Run summaries, newest first by started_at; ``question_set_ref`` (M2, for compare)
    keeps only the runs of that question set, matched exactly. ``scope_id`` (api 1.73) keeps
    only that scope's runs, every benchmark version, matched exactly; with both, both match.
    X.next (lane PERF-1, AC-WI-UX2-23.5): ``per_set`` answers the Benchmarks cards' runs for every question set in one
    read (each set's newest run and newest finished runs, and its baseline); limit is ignored with it, and the other
    two filters are refused with it."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        return []
    if per_set:
        if question_set_ref is not None or scope_id is not None:
            raise HTTPException(status_code=422, detail="per_set takes no question_set_ref or scope_id")
        try:
            return await asyncio.to_thread(
                list_cache.list_read, _listing(request, "runs", settings, "per_set"),
                lambda: results.list_runs_per_set(settings))
        except Exception as exc:  # noqa: BLE001
            raise _upstream_error("Reading runs", exc) from exc
    try:
        return await asyncio.to_thread(
            list_cache.list_read, _listing(request, "runs", settings, limit, question_set_ref, scope_id),
            lambda: results.list_runs(settings, limit, question_set_ref, scope_id))
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading runs", exc) from exc


def _validate_question_set_ref(settings, ref: str) -> None:
    """A .yaml file directly in the question_sets volume, or (M2) an evaluation dataset
    in this catalog and schema, plain or (question_set 1.3) a YAML version's: the refs
    GET /question-sets lists. A version's dataset runs as a dataset set, with no import."""
    if (question_sets.is_file_ref(settings, ref) or question_sets.is_dataset_ref(settings, ref)
            or question_sets.is_benchmark_ref(settings, ref)):
        return
    raise HTTPException(status_code=422, detail=[{
        "loc": ["body", "question_set_ref"],
        "msg": (f"must be a .yaml file directly in {settings.question_sets_dir}, or "
                f"{settings.catalog}.{settings.schema}.dataset_<scope>[__v<sha8>], or "
                f"{settings.catalog}.{settings.schema}.benchmark_<scope>__b<N>"),
        "type": "value_error",
    }])


ACT_AS_TTL_S = 60.0  # the same 60 s as GET /config's checklist: a read of the live check, memoised, never stored
_ACT_AS_MEMO: dict[tuple, tuple[float, list[ActAsRow]]] = {}


def clear_act_as_memo() -> None:
    _ACT_AS_MEMO.clear()


def _setup_act_as(settings, request: Request, refresh: bool = False) -> list[ActAsRow]:
    """ADR-118 (ID-2 item 6): one Setup row pair per group in use: the default role, and every group a recent run
    asked as. A read that fails leaves the rows out (GET /config still answers)."""
    from backend.services import genie_one_eval_default_group as default_group

    try:
        person = _person(request)
        default = default_group.group(settings)
        key = (settings.catalog, settings.schema, default, person.email, tuple(sorted(person.groups)))
        hit = _ACT_AS_MEMO.get(key)
        if not refresh and hit is not None and time.monotonic() - hit[0] < ACT_AS_TTL_S:
            return hit[1]
        configs = store.recent_run_configs(settings, None) if settings.configured else []
        names = [default] if default else []
        for config in configs:
            for entry in config.get("asking_groups") or []:
                if isinstance(entry, dict) and isinstance(entry.get("group_name"), str):
                    names.append(entry["group_name"])
        rows = asking.setup_rows(names, person=person, ctx=asking.production_context(),
                                 configs_newest_first=configs) if names else []
        _ACT_AS_MEMO[key] = (time.monotonic(), rows)
        return rows
    except Exception as exc:  # noqa: BLE001
        logger.info("Genie One Eval: the Setup rows for the asking groups weren't read (%s)", type(exc).__name__)
        return []


ASKING_NONE_DETAIL = (
    "This run has no group to ask Genie One as. Name one (Asking group), or ask an admin to set the default asking "
    "group in Setup and access.")
ASKING_GOING_DETAIL = "A run is already asking Genie One as this group. Wait for it to finish, or open it."


def _person(request: Request) -> asking.Person:
    """The signed-in person from their own identity: the forwarded email, their groups, and their own token."""
    email = (request.headers.get("X-Forwarded-Email") or "").strip().lower()
    # FD-8 (W3): what the person is called on screen and in the manager request: their email, else their preferred
    # username. X-Forwarded-User is an ID on Apps ("<user id>@<workspace id>"), never a name.
    display = (request.headers.get("X-Forwarded-Email") or "").strip() or (
        request.headers.get("X-Forwarded-Preferred-Username") or "").strip() or email
    return asking.Person(email=email, groups=frozenset(identity.caller_groups(request)), display=display)


def _check_now(settings, request: Request, name: str) -> GroupCheck:
    """ADR-118: one group's check for this caller, with the app's submit record read from the newest runs."""
    person = _person(request)
    configs = store.recent_run_configs(settings, None) if settings.configured else []
    ctx = asking.production_context()
    return asking.check_group(name, person=person, ctx=ctx,
                              app_can_act=asking.app_can_act_from(asking.asking_runs(configs), name))


@router.get("/groups/check", response_model=GroupCheck,
            responses={502: {"model": ErrorResponse, "description": "A Databricks call failed"}})
async def check_group_route(request: Request,
                            name: Annotated[str, Query(min_length=1, max_length=256)]) -> GroupCheck:
    """ADR-118 (ID-3): the picker's named-group check, as the caller. The person's Act-as is read with their own token;
    a refused read fails closed to membership. The app's Act-as is confirmed at submit. Never a token or a member."""
    settings = load_settings()
    try:
        return await asyncio.to_thread(_check_now, settings, request, name)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Checking the group", exc) from exc


def _asking_choice(settings, request: Request, question_set_ref: str) -> AskingGroupChoice | None:
    """X.next (ADR-118, ID-4 item 2): the group POST /runs would pick when it names none (the same choose as
    _start_asking), checked for this person. Read only: nothing is started or written."""
    from backend.services import genie_one_eval_default_group as default_group

    configs = store.recent_run_configs(settings, None, limit=200) if settings.configured else []
    picked = (scopes.scope_asking_group(settings, None, asking.group_key(question_set_ref)) if settings.configured
              else asking.choose(None, last_used=None, default=default_group.group(settings)))
    if picked is None:
        return None
    name, source = picked
    person = _person(request)
    check = asking.check_group(name, person=person, ctx=asking.production_context(),
                               app_can_act=asking.app_can_act_from(asking.asking_runs(configs), name))
    return AskingGroupChoice(name=name, group_id=check.group_id,
                             source=source)


@router.get("/asking-group", response_model=AskingGroupChoice | None,
            responses={502: {"model": ErrorResponse, "description": "A Databricks call failed"}})
async def get_asking_group_choice(
    request: Request,
    question_set_ref: Annotated[str, Query(min_length=1, max_length=1024)],
) -> AskingGroupChoice | None:
    """X.next (ADR-118, ID-4 item 2): the asking group a run would ask as if it started now, as the person. Null when
    there is none (the start would refuse with 409 no_asking_group). The frontend shows it before a start."""
    settings = load_settings()
    try:
        return await asyncio.to_thread(_asking_choice, settings, request, question_set_ref)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Choosing the asking group", exc) from exc


def _check_asking(settings, request: Request, picks: list[tuple[str, str]]):
    """ADR-118 (per run): each (group name, source) is checked for the person and the app, the same way; then no other
    run may be asking as it. Returns (entries, refusal): the asking_groups entries to record, or a 409 in words."""
    person = _person(request)
    configs = store.recent_run_configs(settings, None, limit=200) if settings.configured else []
    ctx = asking.production_context()
    entries: list[tuple[str, str | None, str]] = []
    for name, source in picks:
        if any(name.strip().lower() == done[0].strip().lower() for done in entries):
            continue  # a persona's group the chosen one already names
        check = asking.check_group(name, person=person, ctx=ctx,
                                   app_can_act=asking.app_can_act_from(asking.asking_runs(configs), name))
        if check.status in ("not_found", "not_eligible") or check.you_can_act != "ok" or check.app_can_act == "missing":
            return None, JSONResponse(status_code=409, content=MissingGrantsError(
                detail=asking.act_as_detail(check), missing_grants=[], code="act_as_missing",
                act_as=[asking.act_as_row(check)]).model_dump(mode="json"))
        for job_run_id, config in store.running_asks(settings):
            if job_run_id is None or not asking.asks_as(config, check.name):
                continue
            if jobs.job_run_ended(int(job_run_id)) is not True:
                return None, JSONResponse(status_code=409, content=MissingGrantsError(
                    detail=ASKING_GOING_DETAIL, missing_grants=[], code="run_going").model_dump(mode="json"))
        entries.append((check.name, check.group_id, source))
    return entries, None


def _start_asking(settings, request: Request, named: str | None, question_set_ref: str):
    """ADR-118 (the start, as the person): the group a run asks as, the same way for a named, last-used or default
    group; then the scope's personas' groups (ID-4). The scope is the real scope_id the set's ref names (asking.scope_of)."""
    from backend.services import genie_one_eval_default_group as default_group

    picked = (scopes.scope_asking_group(settings, named, asking.group_key(question_set_ref)) if settings.configured
              else asking.choose(named, last_used=None, default=default_group.group(settings)))
    if picked is None:
        return None, JSONResponse(status_code=409, content=MissingGrantsError(
            detail=ASKING_NONE_DETAIL, missing_grants=[], code="no_asking_group").model_dump(mode="json"))
    picks = [picked]
    scope = asking.scope_of(settings, question_set_ref) if settings.configured else None
    if scope:
        picks += [(group, "persona") for group in personas.role_groups(settings, scope)]
    return _check_asking(settings, request, picks)


def _pinned_scope_version(settings, scope: str, question_set_ref: str) -> tuple[bool, int | None]:
    """PV1, the one rule every start-time read of the scope uses (PX1 set it for the persona record): the scope version
    the run is pinned to, as prepare pins it (its benchmark's scope version, scopes.benchmark_scope_version). A set with
    no benchmark version reads the newest (None). The flag is False when the benchmark's version names no scope version
    here: nothing is read, so the caller treats it as can't tell."""
    parts = run_contract.benchmark_parts(question_set_ref)
    if parts is None:
        return True, None
    version = scopes.benchmark_scope_version(settings, scope, parts[1])
    return version is not None, version


def _asking_group_unreadable(settings, question_set_ref: str, asks) -> JSONResponse | None:
    """NIGHT-1 item 2a (the human's walk): the chosen asking group's read access to the scope version the set's run is
    pinned to (PV1: _pinned_scope_version), by the one rule GET /scopes/{scope_id}/access shows (scopes.unreadable_assets).
    A confirmed missing grant refuses the start, naming the first asset and its GRANT; a set with no scope, or a read that
    fails or can't tell, never refuses."""
    scope = asking.scope_of(settings, question_set_ref) if settings.configured and asks else None
    if not scope or not asks:
        return None
    group = asks[0][0]
    try:
        known, version = _pinned_scope_version(settings, scope, question_set_ref)
        if not known:
            return None  # the benchmark's version names no scope version: nothing to read, so can't tell
        unreadable = scopes.group_unreadable(settings, scope, group, version)
    except Exception as exc:  # noqa: BLE001 - an access read that fails is can't tell: the start goes ahead
        logger.info("Genie One Eval start: the asking group's access wasn't read (%s)", type(exc).__name__)
        return None
    if not unreadable:
        return None
    sql = [block for block in unreadable if block.kind == "sql"]
    if not sql:  # only the app's shares: they never refuse a start
        return None
    shares = [block for block in unreadable if block.kind == "genie_agent_share"]
    first = sql[0]
    more = f" {len(sql) - 1} more assets need grants too." if len(sql) > 1 else ""
    share = (f" The app also needs {len(shares)} Genie Agent {'share' if len(shares) == 1 else 'shares'}"
             f" (Can Manage)." if shares else "")
    # Lane GR3 (api 1.214, the human's request 4): words only. The statements are in unreadable and run_grants, which
    # the app shows as its one copyable grant block, never inline in a sentence.
    detail = (f"The asking group {group} can't read {first.asset}, so this run's answers would fail. "
              f"Ask an admin to run the grants shown with this message.{more}{share}")
    return JSONResponse(status_code=409, content=MissingGrantsError(
        detail=detail, missing_grants=[], code="asking_group_cannot_read", unreadable=unreadable,
        run_grants=_refusal_run_grants(settings, scope, group, version), scope_id=scope).model_dump(mode="json"))


def _refusal_run_grants(settings, scope: str, group: str, version: int | None) -> list:
    """L2b (api 1.199): the refusal's whole run_grants list, for the version the run is pinned to (PV1); [] when it can't
    be read (the refusal still stands with its unreadable blocks, as the access read's own failure is no block)."""
    try:
        return scopes.refusal_run_grants(settings, scope, group, version)
    except Exception as exc:  # noqa: BLE001 - the refusal's run list is best-effort; the blocks already say what's wrong
        logger.info("Genie One Eval start: the refusal's run grants weren't read (%s)", type(exc).__name__)
        return []


@router.post(
    "/runs",
    response_model=StartRunResponse,
    dependencies=[Depends(_require_writers)],
    responses={409: {"model": MissingGrantsError,
                     "description": "A required grant is missing, or the job can't opt out of clearing"}},
)
async def start_run(body: StartRunRequest, request: Request):
    """Write a runs row, then jobs.run_now with exactly the declared job parameters.

    Refusals, none writing a row or starting a job, in this order: an opt-out
    (``clear_history`` false) from a caller who isn't a workspace admin is 403 (api 1.10); then
    the two 409s, missing grants first, then an opt-out on a job that doesn't declare the
    parameter, since that run would clear the history the admin asked to keep (AC-WI-M2-32.2);
    then (lane Q27e, 1.142) a run of the same set queued or running, 409 run_going."""
    if body.clear_history is not True and not is_workspace_admin(request):
        raise HTTPException(status_code=403, detail=OPT_OUT_ADMIN_ONLY_DETAIL)
    settings = load_settings()
    # Repeat the required-grant check fresh, so a stale page can't start a failing run.
    checklist = await asyncio.to_thread(grants.check_grants, settings, refresh=True)
    missing = grants.missing_required(checklist)
    if missing or not settings.configured:
        # W39 (FX-10): a missing code row says its fix in words, before the asking run is submitted.
        words = grants.start_refusal_words(checklist, missing) if missing else None
        return JSONResponse(
            status_code=409,
            content=MissingGrantsError(detail=words or MISSING_GRANTS_DETAIL, missing_grants=missing)
            .model_dump(),
        )
    _validate_question_set_ref(settings, body.question_set_ref)

    declared = await asyncio.to_thread(jobs.declared_parameters, settings)
    if body.clear_history is not True and not jobs.can_opt_out(declared):
        return JSONResponse(
            status_code=409,
            content=MissingGrantsError(detail=CLEAR_HISTORY_REFUSED_DETAIL, missing_grants=[],
                                       code="clear_history_not_declared").model_dump(),
        )
    # Lane Q27e (X2, api 1.142): one run of a set at a time; two would each clear the same role's history. A run is
    # going when its row reads queued or running, its job run is recorded (none: the start itself failed) and the Jobs
    # API doesn't say that job run ended (a job that died without updating its row never blocks the set for good).
    try:
        rows = await asyncio.to_thread(store.runs_going_for_set, settings, body.question_set_ref)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading the runs going", exc) from exc
    going = False
    for row in rows:
        if row.get("job_run_id") is None:
            continue
        if await asyncio.to_thread(jobs.job_run_ended, int(row["job_run_id"])) is not True:
            going = True
            break
    if going:
        return JSONResponse(
            status_code=409,
            content=MissingGrantsError(detail=RUN_GOING_DETAIL, missing_grants=[], code="run_going").model_dump(),
        )
    # ADR-118 (ID-4): the asking group, checked for the person and the app; then no other run may ask as it.
    try:
        asks, refusal = await asyncio.to_thread(
            _start_asking, settings, request, body.asking_group, body.question_set_ref)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Checking the asking group", exc) from exc
    if refusal is not None:
        return refusal
    blocked = await asyncio.to_thread(_asking_group_unreadable, settings, body.question_set_ref, asks)
    if blocked is not None:
        return blocked
    run_id = str(uuid.uuid4())
    parameters = jobs.job_parameters(
        settings, run_id=run_id, question_set_ref=body.question_set_ref, repeats=body.repeats,
        declared=declared, clear_history=body.clear_history)
    return await _launch(settings, request, parameters, asking_groups=asks)


def _persona_access_of_set(settings, question_set_ref: str) -> tuple[dict, str | None]:
    """L5 (benchmark 1.68, the human's persona model): each registered persona's asking group's read access to the set's
    scope, read now by the app and recorded in the run's config (persona_access) for the job to derive each persona's
    expectation from. A set with no scope, or a read that fails, records none: every persona then reads as unknown
    access (not evaluable), never as readable.

    PX2 (uc 1.81): (persona_access, persona_access_reason). The reason is the fixed code saying why no entry was
    recorded (no_scope, scope_unpinned, scope_unresolved, read_failed:<ErrorClass>), else None, so a run says why."""
    scope = asking.scope_of(settings, question_set_ref) if settings.configured else None
    if not scope:
        return {}, "no_scope"
    try:
        known, version = _pinned_scope_version(settings, scope, question_set_ref)  # PX1 / PV1: the pinned version
        if not known:
            return {}, "scope_unpinned"  # the benchmark's version names no scope version here: nothing to read
        return scopes.persona_access(settings, scope, version)
    except Exception as exc:  # noqa: BLE001 - an access read that fails records none (unknown, not readable)
        logger.warning("Genie One Eval start: the personas' access wasn't read (%s)", type(exc).__name__)
        return {}, scopes.read_failed(exc)


_CLAIM_LOCK = threading.Lock()


def _claim_run(settings, row: dict, identity: str) -> bool:
    """Lane M24i (1.13): one worker's retest starts one at a time; the conditional insert covers other workers."""
    with _CLAIM_LOCK:
        return store.insert_run_claimed(settings, row, identity)


async def _run_key(settings, question_set_ref: str) -> str | None:
    """MX-1 G1, G4: the benchmark key the run records (mlflow_conventions experiment.key). A YAML set's is the reader's
    key for the file (benchmarks.run_key). A dataset of an imported version takes its file's, so a run started from
    the version's dataset is the same benchmark's; any other dataset records none, and the engine reads its own key."""
    ref = question_set_ref
    if not ref.endswith((".yaml", ".yml")):
        ref = await asyncio.to_thread(benchmarks.file_of_version, settings, ref)
        if ref is None:
            return None
    draft = benchmarks.chat_draft_of(ref)
    targets = await drafts.draft_targets([draft]) if draft else None
    return await asyncio.to_thread(benchmarks.run_key, settings, ref, targets)


async def _launch(settings, request: Request, parameters: dict[str, str],
                  retest: dict | None = None, asking_groups: list | None = None) -> StartRunResponse:
    """Write the runs row for ``parameters``, then jobs.run_now; a failed start marks the row
    failed and is 502. ``retest`` is uc 1.20's record, written in the same row. ``asking_groups`` is the run's
    asking groups as (name, group_id, source): ADR-118 writes them as config_json.asking_groups, and the row
    reads eval_identity ``group``."""
    run_id = parameters["run_id"]
    benchmark_key = await _run_key(settings, parameters["question_set_ref"])
    config = {
        "schema_version": 1,
        "question_set_ref": parameters["question_set_ref"],
        "catalog": settings.catalog,
        "schema": settings.schema,
        "repeats": int(parameters["repeats"]),
        "concurrency": jobs.DEFAULT_CONCURRENCY,
        # uc runs.eval_identity, the kind (not a job parameter since job_params 1.6): app before asking groups, else group
        "eval_identity": "app",
        "warehouse_id": settings.warehouse_id,
        # api 1.12: the experiment folder as sent to the job ("" when not sent), for RunSummary.mlflow.
        "experiment_folder": parameters.get("experiment_folder", ""),
    }
    if benchmark_key is not None:  # MX-1: the run's experiment is its benchmark's (mlflow_conventions experiment.key)
        config[run_contract.BENCHMARK_KEY_FIELD] = benchmark_key
    if retest is not None:
        config["retest"] = retest
    row_identity = config["eval_identity"]
    if asking_groups is not None:
        # ADR-118 (ID-5 item 4): a run that asks as a group records the kind ``group``, with the chosen group's ID and
        # name. The eval_sp mode is removed (X.next), so every new run with groups is ``group``.
        groups = asking.asking_groups_record(asking_groups)
        config["asking_groups"] = groups
        config["eval_identity"] = row_identity = "group"
        config["eval_principal"] = groups[0]["group_id"]
        # L5 (benchmark 1.68): each persona's asking group's read access, read now so the job derives each expectation
        # PX2 (uc 1.81): and why none was read, a fixed code (null when the personas' access was read)
        config["persona_access"], config["persona_access_reason"] = await asyncio.to_thread(
            _persona_access_of_set, settings, parameters["question_set_ref"])
        config["eval_principal_name"] = groups[0]["group_name"]
    row = {
        "run_id": run_id,
        "question_set_ref": parameters["question_set_ref"],
        "status": "queued",
        "triggered_by": _triggered_by(request),
        "eval_identity": row_identity,
        "repeats": int(parameters["repeats"]),
        "config_json": json.dumps(config),
        "started_at": datetime.now(UTC),
    }
    try:
        await asyncio.to_thread(store.ensure_runs_table, settings)
        if retest is None:
            await asyncio.to_thread(store.insert_run, settings, row)
            claimed = True
        else:  # lane M24i (the pre-walk review's 1.13; api 1.149): the identity's going check and this row, one claim
            claimed = await asyncio.to_thread(_claim_run, settings, row, row_identity)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Writing the runs row", exc) from exc
    if not claimed:
        raise HTTPException(status_code=409, detail=fixes.RUN_GOING)

    try:
        job_run_id = await asyncio.to_thread(jobs.start_run, settings, parameters)
    except Exception as exc:  # noqa: BLE001
        try:
            await asyncio.to_thread(
                store.mark_run_failed, settings, run_id, f"start: {type(exc).__name__}")
        except Exception as mark_exc:  # noqa: BLE001 - the 502 below still reports the start failure
            logger.warning("Could not mark run %s failed (%s)", run_id, type(mark_exc).__name__)
        raise _upstream_error("Starting the job", exc) from exc

    # SU-1 (the coordinator, 2026-12-11): the job run id is what the run-end reconciler checks a row by. A row without it
    # reads running for as long as it stays so, so this write is retried a few times before it is given up.
    for attempt in range(1, JOB_RUN_ID_ATTEMPTS + 1):
        try:
            await asyncio.to_thread(store.set_job_run_id, settings, run_id, job_run_id)
            break
        except Exception as exc:  # noqa: BLE001 - the job is running; the response still links it
            logger.warning("Could not record job run %s on run %s (attempt %d, %s)", job_run_id, run_id, attempt,
                           type(exc).__name__)
            if attempt < JOB_RUN_ID_ATTEMPTS:
                await asyncio.sleep(JOB_RUN_ID_RETRY_S)
    return StartRunResponse(run_id=run_id, job_run_id=job_run_id)


JOB_RUN_ID_ATTEMPTS = 3  # SU-1: the job run id's write, tried this many times
JOB_RUN_ID_RETRY_S = 0.5  # the wait between tries


def _not_found() -> HTTPException:
    return HTTPException(status_code=404, detail="Not Found")


@router.get("/runs/{run_id}", response_model=RunDetail)
async def get_run(run_id: RunId, request: Request) -> RunDetail:
    """Run summary plus per-question outcomes, citations and deep links; lane B9 (RM1): each question's saved grade,
    graded_by_you from the caller's sign-in."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    token = getattr(request.state, "user_token", "") or ""
    try:
        detail = await asyncio.to_thread(results.run_detail, settings, run_id, lambda: live.principal_id(token))
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading the run", exc) from exc
    if detail is None:
        raise _not_found()
    redactor = await _redactor(settings, run_id, request)
    shown = redactor.run_detail(detail)
    if not is_workspace_admin(request):
        # ADR-118 (the asking run's link): shown to admins until the build-time check of a non-admin's Can View passes.
        shown = shown.model_copy(update={"asking_runs": [
            run.model_copy(update={"run_page_url": None}) for run in shown.asking_runs]})
    return shown


async def _redactor(settings, run_id: str, request: Request):
    """F-104 (AC-WI-M3-22.1 to 22.5; lane Q14): this view's one redaction, the owner check read once, for every
    route that shows a run's question."""
    try:
        return await asyncio.to_thread(redaction.Redactor, settings, run_id, _viewer(request))
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Checking who owns the run", exc) from exc


async def _redacted_detail_for(settings, run_id: str, redactor):
    """The run detail a surface reads its redactions from, read only for a viewer who isn't an owner."""
    if redactor.unredacted:
        return None
    try:
        return await asyncio.to_thread(results.run_detail, settings, run_id)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading the run", exc) from exc


@router.get("/runs/{run_id}/progress", response_model=RunProgress)
async def get_run_progress(run_id: RunId) -> RunProgress:
    """Phase, per-phase status, ask counts and the job run link."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        progress = await asyncio.to_thread(results.run_progress, settings, run_id)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading run progress", exc) from exc
    if progress is None:
        raise _not_found()
    return progress


# ── M2 routes (design §5.3, WI-M2-13) ────────────────────────────────────────────
# The router's access check and the path validators run first, so 404, 403 and 422
# win before any read. Each declares the contract's responses and response model; the
# contract keeps 501 for routes whose work item hasn't landed, and none answers it now.

NOT_BUILT_DETAIL = "Not built yet"
_M2_RESPONSES = {
    501: {"model": ErrorResponse, "description": "Not built yet (WI-M2-28 stub)"},
    502: {"model": ErrorResponse, "description": "A Databricks call failed"},
}


async def _m2_read(what: str, fn, settings, *args):
    """Run one M2 read: 404 when the feature isn't configured or the thing is unknown,
    502 naming the failure (a Databricks call, or a stored row the contract rejects)."""
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        result = await asyncio.to_thread(fn, settings, *args)
    except results.UnprovenGroup as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except (results.CompareConflict, results.BaselineRefused):
        raise
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error(what, exc) from exc
    if result is None:
        raise _not_found()
    return result


async def _read_as_run_question(what: str, fn, *args):
    """getRunQuestion's access rule, one rule for the question detail and the run's map (F-160, api 1.77): when it
    changes (F-104's redaction), both routes read under the change alike."""
    return await _m2_read(what, fn, load_settings(), *args)


@router.get("/runs/{run_id}/questions/{question_id}", response_model=QuestionDetail,
            responses=_M2_RESPONSES)
async def get_run_question(run_id: RunId, question_id: QuestionId, request: Request) -> QuestionDetail:
    """One question: both repeats' observations, scores and the diagnosis; lane B9 (RM1): its saved grade."""
    token = getattr(request.state, "user_token", "") or ""
    detail = await _read_as_run_question("Reading the question", results.question_detail, run_id, question_id,
                                         lambda: live.principal_id(token))
    redactor = await _redactor(load_settings(), run_id, request)
    return await asyncio.to_thread(redactor.question_detail, detail)


_MAP_RESPONSES = {
    **_M2_RESPONSES,
    501: {"model": ErrorResponse, "description": "scope estate: not built yet (F-162)"},
}


@router.get("/runs/{run_id}/map", response_model=RunMap, responses=_MAP_RESPONSES)
async def get_run_map(run_id: RunId, scope: Annotated[Literal["run", "estate"], Query()], request: Request) -> RunMap:
    """A run's map (M3b, F-160): the estate sub-graph its questions touched, with each question's observed path and
    missing node IDs, as grade stored it; read under getRunQuestion's access rule. Labelled observed, never
    reasoning (design §6.11). F-162 (api 1.107): scope estate, the run's scope's estate map, is an owner's of the
    scope or an admin's only (403 before the snapshot is read); a run with no scope has none (404)."""
    if scope == "estate":
        settings = load_settings()
        if not (settings.catalog and settings.schema):
            raise _not_found()
        try:
            scope_id = await asyncio.to_thread(estate.run_scope, settings, run_id)
            if scope_id is estate.NO_RUN or scope_id is None:
                raise _not_found()
            if not await asyncio.to_thread(estate.may_read_estate, settings, scope_id, _viewer(request)):
                raise HTTPException(status_code=403, detail="Only an owner of this run's scope or an admin can read its estate map")
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise _upstream_error("Reading the estate map's access", exc) from exc
        estate_graph = await _read_as_run_question("Reading the estate map", results.run_map, run_id, "estate")
        # Lane Q26d (pre-walk review 2, M3): the run map's one redaction (F-104). Its readers today are owners and
        # admins, who see it whole with no read check; were it served to anyone else, their unreadable nodes go.
        redactor = await _redactor(settings, run_id, request)
        detail = await _redacted_detail_for(settings, run_id, redactor)
        return await asyncio.to_thread(redactor.run_map, estate_graph, detail)
    graph = await _read_as_run_question("Reading the run's map", results.run_map, run_id)
    settings = load_settings()
    redactor = await _redactor(settings, run_id, request)
    detail = await _redacted_detail_for(settings, run_id, redactor)
    return await asyncio.to_thread(redactor.run_map, graph, detail)


@router.get("/runs/{run_id}/scorecard", response_model=Scorecard, responses=_M2_RESPONSES)
async def get_run_scorecard(run_id: RunId) -> Scorecard:
    """The 6 measures with coverage, misses by layer and the run's cost."""
    return await _m2_read("Reading the scorecard", results.scorecard, load_settings(), run_id)


@router.get("/runs/{run_id}/recommendations", response_model=RunRecommendations,
            responses=_M2_RESPONSES)
async def list_run_recommendations(
    run_id: RunId, request: Request,
    # Omission selects the current state. A supplied query value must be a run ID, never null.
    verification_run_id: Annotated[str, Query(pattern=RUN_ID_PATTERN)] | SkipJsonSchema[None] = None,
    include_review: bool = False,
) -> RunRecommendations:
    """The run's recommendations, grouped by owner, then lever. Lane M16 (AC-WI-M3-22.5): a recommendation for a
    question redacted for the caller is withheld here as its artifact is."""
    return await read_recommendations(run_id, request, verification_run_id, include_review)


async def read_recommendations(
    run_id: str, request: Request, verification_run_id: str | None, include_review: bool,
    *, displayed: RunDetail | None = None,
) -> RunRecommendations:
    """A review turn already has this disclosure's caller-filtered RunRead. Never accept it over HTTP."""
    if displayed is not None and (not isinstance(displayed, results.RunRead) or displayed.run.run_id != run_id):
        raise _not_found()
    settings = load_settings()
    token = getattr(request.state, "user_token", "") or ""
    caller = (lambda: live.principal_id(token)) if include_review else None
    recs = await _m2_read(
        "Reading recommendations",
        lambda s, r_id, v_id: results.run_recommendations(
            s, r_id, v_id, include_review=include_review, caller_id=caller,
            **({"prove_inputs": True} if displayed is not None else {}),
        ),
        settings, run_id, verification_run_id,
    )
    redactor = await _redactor(settings, run_id, request)
    detail = displayed if displayed is not None else await _redacted_detail_for(settings, run_id, redactor)
    shown = await asyncio.to_thread(redactor.recommendations, recs, detail)
    if not verification_run_id or not isinstance(recs, results.HistoricalRead):
        return shown
    candidates = await _m2_read("Reading the recorded comparison", fixes.comparison_candidates,
                                settings, recs, verification_run_id)
    # A hand-picked baseline grants no rights on either the original proposal or the retest.
    views = {run_id: (redactor, detail)}
    compared = []
    for rec in candidates:
        for source in (run_id, rec.run_id, verification_run_id):
            if source not in views:
                viewer = await _redactor(settings, source, request)
                views[source] = viewer, await _redacted_detail_for(settings, source, viewer)
            viewer, read = views[source]
            if await asyncio.to_thread(viewer.artifact_withheld, rec.expected_effect["question_ids"], read):
                break
        else:
            compared.append(rec)
    return shown.model_copy(update={"compared_fixes": compared})


@router.get("/runs/{run_id}/report", response_model=RunReport, responses=_M2_RESPONSES)
async def get_run_report(run_id: RunId, request: Request) -> RunReport:
    """The run's Markdown report; null with the status while the run hasn't finished. 1.70 (AC-WI-M3-22.5): withheld
    when any of the run's questions is redacted for the caller."""
    settings = load_settings()
    report = await _m2_read("Reading the report", results.run_report, settings, run_id)
    redactor = await _redactor(settings, run_id, request)
    detail = await _redacted_detail_for(settings, run_id, redactor)
    return await asyncio.to_thread(redactor.report, report, detail)


@router.get(
    "/runs/{run_id}/compare", response_model=RunComparison,
    responses={**_M2_RESPONSES, 409: {
        "model": ErrorResponse,
        "description": ("The two runs used different question sets, or different versions "
                        "of one (1.13, the route's description gives both details)")}},
)
async def compare_runs(
    run_id: RunId,
    with_: Annotated[str, Query(alias="with", pattern=RUN_ID_PATTERN)],
) -> RunComparison:
    """Per-measure and per-question deltas, this run minus the earlier run ``with``, for one
    question set on one version only (api 1.13); otherwise 409 naming why."""
    try:
        return await _m2_read("Comparing the runs", results.compare, load_settings(),
                              run_id, with_)
    except results.CompareConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# ── UX v2's M2 set (api 1.21, WI-UX2-18 and WI-UX2-19) ─────────────────────────────

_UPSTREAM = {502: {"model": ErrorResponse, "description": "A Databricks call failed"}}
SAME_RUN_DETAIL = "Compare with a different run"
CANCEL_FINISHED_DETAIL = "This run has finished, so there's nothing to cancel"
CANCEL_NOT_STARTED_DETAIL = "This run's job hasn't started yet. Try again in a moment."


@router.get("/runs/{run_id}/changes", response_model=RunChanges, responses=_UPSTREAM)
async def get_run_changes(
    run_id: RunId,
    with_: Annotated[str | None, Query(alias="with", pattern=RUN_ID_PATTERN)] = None,
) -> RunChanges:
    """What changed against the set's baseline, or the run ``with``; a pair that can't be
    compared is 200 with the reason, never 409 (AC-WI-UX2-18.2, 18.4)."""
    if with_ is not None and with_.lower() == run_id.lower():
        raise HTTPException(status_code=422, detail=SAME_RUN_DETAIL)
    return await _m2_read("Reading what changed", results.run_changes, load_settings(),
                          run_id, with_)


@router.post("/runs/{run_id}/baseline", response_model=RunBaseline, responses={
    **_UPSTREAM, 409: {"model": ErrorResponse,
                       "description": "The run isn't finished, or its set isn't known yet"}})
async def set_run_as_baseline(run_id: RunId, request: Request) -> RunBaseline:
    """Make this run its set's baseline (AC-WI-UX2-18.1); anyone with eval access, in M2."""
    settings = load_settings()
    try:
        return await _m2_read("Setting the baseline", results.set_baseline, settings, run_id,
                              _triggered_by(request))
    except results.BaselineRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/runs/{run_id}/cancel", response_model=CancelRunResponse, responses={
    **_UPSTREAM, 409: {"model": ErrorResponse,
                       "description": "The run has finished, or its job hasn't started yet"}})
async def cancel_run(run_id: RunId, request: Request) -> CancelRunResponse:
    """Cancel the job run, then mark the row cancelled unless it succeeded or is partial by
    then (AC-WI-UX2-18.7, uc 1.19). Refusals write nothing; a failed Jobs call changes nothing."""
    settings = load_settings()
    row = await _m2_read("Reading the run", store.get_run, settings, run_id)
    if row["status"] not in ("queued", "running"):
        raise HTTPException(status_code=409, detail=CANCEL_FINISHED_DETAIL)
    if row.get("job_run_id") is None:
        raise HTTPException(status_code=409, detail=CANCEL_NOT_STARTED_DETAIL)
    try:
        await asyncio.to_thread(jobs.cancel_run, row["job_run_id"])
        await asyncio.to_thread(store.mark_run_cancelled, settings, run_id,
                                f"cancel: {_triggered_by(request)}")
        after = await asyncio.to_thread(store.get_run, settings, run_id)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Cancelling the run", exc) from exc
    if after is None or after["status"] != "cancelled":
        raise HTTPException(status_code=409, detail=CANCEL_FINISHED_DETAIL)
    return CancelRunResponse(run_id=run_id, status="cancelled")


_RETEST_CONFLICT = {409: {"model": ErrorResponse | MissingGrantsError, "description": (
    "Required grants are missing (MissingGrantsError); or a fix isn't of a target run, isn't "
    "applied or has no comparable run before it, the fixes' runs before differ, the set's "
    "must-never-break run pinned no dataset, no experiment folder is sent, or another run is "
    "going for the identity")}}


@router.post("/recommendations/{recommendation_id}/applied", response_model=Recommendation,
             dependencies=[Depends(_require_writers)],
             responses={**_UPSTREAM, 409: {"model": ErrorResponse, "description": "A benchmark fix (lane M24i)"}})
async def mark_recommendation_applied(recommendation_id: RecommendationId, request: Request,
                                      body: MarkAppliedRequest = Body(default=None)) -> Recommendation:
    """Record that a person applied a readable fix (AC-WI-UX2-19.1). Lane M24i (1.8, 1.9; api 1.149): compare with the run
    it was proposed from unless the body chooses another; a benchmark fix is 409."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    visible = await _visible_fixes(settings, request, [recommendation_id], include_link=True)
    try:
        return await asyncio.to_thread(fixes.mark_applied, settings, visible[recommendation_id], _triggered_by(request),
                                       body.before_run_id if body else None)
    except fixes.FixRefused as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from exc
    except Exception as exc:  # noqa: BLE001 - a Databricks call, or a stored row the contract rejects
        raise _upstream_error("Marking the fix applied", exc) from exc


async def _visible_fixes(settings, request: Request, recommendation_ids: list[str], *,
                         include_link: bool = False) -> dict[str, Recommendation]:
    """Check the whole batch before any write. Use the same parsed rows when planning or recording it."""
    views = {}
    visible = {}
    for recommendation_id in dict.fromkeys(recommendation_ids):
        row = await _m2_read("Reading the fix", store.recommendation, settings, recommendation_id)
        try:
            rec = results.recommendation_model(row, jobs.workspace_host() if include_link else None)
        except results.UnprovenGroup as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except results.EmptyEffect as exc:
            raise HTTPException(status_code=422, detail=fixes.NO_QUESTIONS) from exc
        except Exception as exc:
            raise _upstream_error("Reading the fix", exc) from exc
        if rec.run_id not in views:
            redactor = await _redactor(settings, rec.run_id, request)
            views[rec.run_id] = redactor, await _redacted_detail_for(settings, rec.run_id, redactor)
        redactor, detail = views[rec.run_id]
        if await asyncio.to_thread(redactor.artifact_withheld, rec.expected_effect["question_ids"], detail):
            raise HTTPException(status_code=403, detail=redaction.WITHHELD_ARTIFACT)
        visible[recommendation_id] = rec
    return visible


async def _retest(request: Request, recommendation_ids: list[str]):
    """AC-WI-UX2-19.2 and 19.7: one run over the fixes' questions and the set's
    must-never-break questions, with the before run's identity and repeats and history
    cleared. Every refusal comes before any row or job."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    visible = await _visible_fixes(settings, request, recommendation_ids)
    # W53 (FX-15): the start's own fresh check of the required rows (the optional rows' probes aren't needed to start).
    checklist = await asyncio.to_thread(grants.start_checklist, settings)
    missing = grants.missing_required(checklist)
    if missing or not settings.configured:
        return JSONResponse(status_code=409, content=MissingGrantsError(
            detail=MISSING_GRANTS_DETAIL, missing_grants=missing).model_dump())
    declared = await asyncio.to_thread(jobs.declared_parameters, settings)
    run_id = str(uuid.uuid4())
    probe = jobs.job_parameters(settings, run_id=run_id, question_set_ref="", repeats=1, declared=declared)
    try:
        record, before = await asyncio.to_thread(
            fixes.plan_retest, settings, visible, asking.KIND)
        going = await asyncio.to_thread(store.runs_going, settings, asking.KIND)
    except fixes.FixRefused as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from exc
    except Exception as exc:  # noqa: BLE001 - a Databricks call, or a stored row the contract rejects
        raise _upstream_error("Reading the fixes", exc) from exc
    if "experiment_folder" not in probe:
        raise HTTPException(status_code=409, detail=fixes.NO_FOLDER)
    if going:
        raise HTTPException(status_code=409, detail=fixes.RUN_GOING)
    before_ref = question_sets.pinned_dataset(settings, before).ref
    parameters = jobs.job_parameters(
        settings, run_id=run_id, question_set_ref=before_ref,
        repeats=int(before["repeats"]), declared=declared, clear_history=True)
    # ADR-118 (ID-5 item 9): a retest asks as the groups its before run asked as, checked the same way. A before run
    # that recorded none takes the start's own choice of group, so a retest never falls to the legacy kind.
    before_config = await asyncio.to_thread(store.run_config_of, settings, before["run_id"])
    recorded = [(group["group_name"], group.get("source") if group.get("source") in asking.SOURCES else "chosen")
                for group in before_config.get("asking_groups") or []
                if isinstance(group, dict) and isinstance(group.get("group_name"), str)]
    if recorded:
        asks, refusal = await asyncio.to_thread(_check_asking, settings, request, recorded)
    else:
        asks, refusal = await asyncio.to_thread(_start_asking, settings, request, None, before_ref)
    if refusal is not None:
        return refusal
    return await _launch(settings, request, parameters, retest=record, asking_groups=asks)


@router.post("/recommendations/{recommendation_id}/retest", response_model=StartRunResponse,
             dependencies=[Depends(_require_writers)],
             responses={**_UPSTREAM, **_RETEST_CONFLICT})
async def retest_recommendation(recommendation_id: RecommendationId, request: Request):
    """Start a run that retests one applied fix (AC-WI-UX2-19.2)."""
    return await _retest(request, [recommendation_id])


@router.post("/recommendations/retest/plan", response_model=RetestPlanView,
             responses={**_UPSTREAM, **_RETEST_CONFLICT})
async def plan_retest(body: RetestRequest, request: Request):
    """api 1.144 (lane M24d, the pre-walk review's 1.1): what a retest of these fixes would ask, by the start's own
    checks and refusals, in its order, but nothing is written and no job starts. A run going for the identity is a
    start's check only."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    visible = await _visible_fixes(settings, request, body.recommendation_ids)
    checklist = await asyncio.to_thread(grants.check_grants, settings, refresh=True)
    missing = grants.missing_required(checklist)
    if missing or not settings.configured:
        return JSONResponse(status_code=409, content=MissingGrantsError(
            detail=MISSING_GRANTS_DETAIL, missing_grants=missing).model_dump())
    declared = await asyncio.to_thread(jobs.declared_parameters, settings)
    probe = jobs.job_parameters(settings, run_id=str(uuid.uuid4()), question_set_ref="", repeats=1, declared=declared)
    try:
        view = await asyncio.to_thread(fixes.retest_plan_view, settings, visible, asking.KIND)
    except fixes.FixRefused as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from exc
    except Exception as exc:  # noqa: BLE001 - a Databricks call, or a stored row the contract rejects
        raise _upstream_error("Reading the fixes", exc) from exc
    if "experiment_folder" not in probe:
        raise HTTPException(status_code=409, detail=fixes.NO_FOLDER)
    return RetestPlanView(**view)


@router.post("/recommendations/retest", response_model=StartRunResponse,
             dependencies=[Depends(_require_writers)],
             responses={**_UPSTREAM, **_RETEST_CONFLICT})
async def retest_recommendations(body: RetestRequest, request: Request):
    """Start one run that retests several applied fixes of one set (AC-WI-UX2-19.2)."""
    return await _retest(request, body.recommendation_ids)


@router.get(
    "/recommendations/{recommendation_id}/artifact", response_class=Response,
    responses={**_M2_RESPONSES, 200: {
        "description": "proposed_content, typed by its lever",
        "content": {"text/markdown": {}, "application/sql": {}, "application/json": {}}}},
)
async def download_recommendation_artifact(recommendation_id: RecommendationId, request: Request) -> Response:
    """A recommendation's proposed content as a download, typed by its lever. 1.70 (AC-WI-M3-22.5): 403 withheld
    when a question in its expected effect is redacted for the caller."""
    settings = load_settings()
    content, media_type, filename, run_id, question_ids, proof = await _m2_read(
        "Reading the recommendation", results.recommendation_artifact_with_questions, settings, recommendation_id)
    redactor = await _redactor(settings, run_id, request)
    detail = await _redacted_detail_for(settings, run_id, redactor)
    if await asyncio.to_thread(redactor.artifact_withheld, question_ids, detail, proof):
        raise HTTPException(status_code=403, detail=redaction.WITHHELD_ARTIFACT)
    return Response(content=content, media_type=media_type,
                    headers={"Content-Disposition": f'attachment; filename="{filename}"'})


# ── M3 routes (api 1.15 stubs, WI-M3G-01 and WI-M3-20) ──────────────────────────────
# The router's access check runs first (404 with the flag off, 403 outside the group), then
# the persona PUT's admin check (its x-access), both before the body is read; then FastAPI's
# validation of the path, query and body (422). GET /scopes/assets is declared before every
# /scopes/{scope_id} route, and ScopeId refuses "assets", so the picker is never read as a
# scope. A route still a stub answers 501 and reads nothing.

_M3_RESPONSES = {
    501: {"model": ErrorResponse, "description": "Not built yet (WI-M3G-01, WI-M3-20 stub)"},
    502: {"model": ErrorResponse, "description": "A Databricks call failed"},
}


def _scope_conflict(description: str) -> dict:
    return {409: {"model": ScopeErrorResponse, "description": description}}


def _not_built() -> HTTPException:
    return HTTPException(status_code=501, detail=NOT_BUILT_DETAIL)


AssetKind = Literal["domain", "genie_agent", "metric_view", "table", "view", "dashboard",
                    "catalog", "schema"]

# ── scopes, plans and generate runs (WI-M3G-19, F-095; services/genie_one_eval_scopes.py) ──
# Every refusal is the contract's code and status; anything else that fails is 502 naming
# the step and the failure's class, never its message, in the reply and the log alike.

CAP_ADMIN_ONLY_DETAIL = "Only a workspace admin can change a scope's caps."
# api 1.18's codes, read from the model; a code outside them is sent as the same shape.
_SCOPE_ERROR_CODES = frozenset(get_args(ScopeErrorResponse.model_fields["code"].annotation))


def _scope_settings():
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    return settings


def _scope_upstream(what: str, cls: str) -> HTTPException:
    logger.warning("Genie One Eval: %s failed (%s)", what, cls)
    return HTTPException(status_code=502, detail=f"{what} failed: {cls}")


def _scope_refusal(exc: scopes.ScopeRefused) -> JSONResponse:
    body = {"detail": exc.detail, "code": exc.code, **exc.fields}
    if exc.code in _SCOPE_ERROR_CODES:
        body = {k: v for k, v in ScopeErrorResponse.model_validate(body).model_dump().items()
                if v is not None}
    return JSONResponse(status_code=exc.status, content=body)


async def _scope_call(what: str, fn, *args):
    try:
        return await asyncio.to_thread(fn, *args)
    except scopes.ScopeNotFound:
        raise _not_found() from None
    except scopes.ScopeRefused as exc:
        return _scope_refusal(exc)
    except scopes.DefinitionInvalid as exc:
        return JSONResponse(status_code=422, content={"detail": [
            {"loc": list(exc.loc), "msg": exc.problem, "type": "value_error"}]})
    except scopes.CapChangeForbidden:
        raise HTTPException(status_code=403, detail=CAP_ADMIN_ONLY_DETAIL) from None
    except scopes.BriefCallFailed:
        raise _scope_upstream(what, "brief_call_failed") from None
    except scopes.WriteConflict:
        raise _scope_upstream(what, "version_conflict") from None
    except scopes.GenerateStartFailed as exc:
        raise _scope_upstream(what, exc.cls) from None
    except Exception as exc:  # noqa: BLE001 - never pass an upstream message on
        raise _scope_upstream(what, scopes.error_class(exc)) from None


@router.get("/scopes", response_model=list[ScopeSummary], responses=_M3_RESPONSES)
async def list_scopes(request: Request) -> list[ScopeSummary]:
    """Every saved scope, newest version each (WI-M3G-19, F-095). PF1 (F-154): kept per caller for a short time."""
    settings = _scope_settings()
    return await _scope_call("Listing the scopes",
                             lambda: list_cache.list_read(_listing(request, "scopes", settings),
                                                          lambda: scopes.list_scopes(settings)))


@router.post("/scopes", response_model=ScopeVersionRef, status_code=201,
             responses={**_M3_RESPONSES, **_scope_conflict("A scope with this scope_id exists")})
async def create_scope(request: Request, body: CreateScopeRequest) -> ScopeVersionRef:
    """Save a new scope at version 1 (WI-M3G-19, F-095). "assets" is refused with the
    contract's scope_id_reserved (review r1 P0-3); a cap other than the default is an
    admin's (403)."""
    if body.scope_id == RESERVED_SCOPE_ID:
        return JSONResponse(status_code=422, content=ScopeErrorResponse(
            detail=f"scope_id: {RESERVED_SCOPE_ID} is reserved", code="scope_id_reserved",
            field="scope_id").model_dump(exclude_none=True))
    settings = _scope_settings()
    is_admin = await run_in_threadpool(is_workspace_admin, request)
    draft_keys = await _draft_call(drafts.held_keys())  # MX-1 gap 4: the one key check reads every draft's key
    return await _scope_call("Saving the scope", scopes.create_scope, settings, body,
                             _triggered_by(request), is_admin, draft_keys)


UNLISTED_KINDS_HEADER = "X-G1E-Unlisted-Kinds"
VIEWER_IS_OWNER_HEADER = "X-G1E-Viewer-Is-Owner"  # api 1.70 (AC-WI-M3-22.10): the items route's owner answer


@router.get("/scopes/assets", response_model=list[ScopeAssetOption], response_model_exclude_none=True,
            responses=_M3_RESPONSES)
async def list_scope_assets(
    request: Request,
    response: Response,
    kind: AssetKind | None = None,
    q: Annotated[str | None, Query(max_length=200)] = None,
    under: Annotated[str | None, Query(max_length=512)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[ScopeAssetOption]:
    """The assets the caller can pick for a scope (x-auth obo; WI-M3G-19, F-095). Unfiltered,
    the kinds that couldn't be listed are named in X-G1E-Unlisted-Kinds (api 1.34). under lists
    one catalog's or schema's children for the catalog tree (api 1.36)."""
    # The caller keys the listing's cache (phase 1, walk note W3): a caller who can't be named is never cached.
    listing = await _scope_call("Listing the assets", scopes.list_assets_by_kind,
                                _scope_settings(), kind, q, limit, under, _caller(request))
    if not isinstance(listing, scopes.AssetListing):
        return listing
    if listing.unlisted:
        response.headers[UNLISTED_KINDS_HEADER] = ",".join(listing.unlisted)
    return listing.options


@router.get("/scopes/{scope_id}", response_model=Scope, responses=_M3_RESPONSES)
async def get_scope(
    scope_id: ScopeId, version: Annotated[int | None, Query(ge=1)] = None,
) -> Scope:
    """One scope version with its resolution, readiness and plan (WI-M3G-19, F-095)."""
    return await _scope_call("Reading the scope", scopes.get_scope, _scope_settings(), scope_id,
                             version)


@router.put("/scopes/{scope_id}", response_model=ScopeVersionRef, responses=_M3_RESPONSES)
async def save_scope(request: Request, scope_id: ScopeId,
                     body: SaveScopeRequest) -> ScopeVersionRef:
    """Save a new version of a scope's definition (WI-M3G-19, F-095); a changed cap is an
    admin's (403)."""
    settings = _scope_settings()
    is_admin = await run_in_threadpool(is_workspace_admin, request)
    return await _scope_call("Saving the scope", scopes.save_scope, settings, scope_id,
                             body.definition, _triggered_by(request), is_admin)


@router.post("/scopes/{scope_id}/resolve", response_model=ScopeResolveResponse,
             responses={**_M3_RESPONSES, **_scope_conflict(
                 "warehouse_not_configured or user_token_missing (api 1.151, lane Q26i A24): nothing read")})
async def resolve_scope(request: Request, scope_id: ScopeId) -> ScopeResolveResponse:
    """Resolve a scope's assets (x-auth obo; WI-M3G-19, F-095, engine F-075)."""
    return await _scope_call("Resolving the scope", scopes.resolve_scope, _scope_settings(),
                             scope_id, _triggered_by(request))


@router.get("/scopes/{scope_id}/access", response_model=ScopeAccess,
            responses={**_M3_RESPONSES, **_scope_conflict("The scope isn't resolved yet")})
async def get_scope_access(request: Request, scope_id: ScopeId) -> ScopeAccess:
    """What the evaluation identity can read of the latest resolved version, with the grants that fix
    the rest (api 1.41, AC-WI-UX2-11.6). Read as the app service principal; nothing is granted or stored.
    The answer is cached per caller and scope version for 60 s (phase 1, walk note W3). api 1.135 (lane M24): it
    names the scope's asking group it checked (X.next, ADR-118: ScopeAccess.asking_group)."""
    settings = _scope_settings()
    return await _scope_call("Checking the scope's access", scopes.get_access, settings, scope_id, _caller(request))


@router.post("/scopes/{scope_id}/access/grants/run", response_model=GrantRunResult,
             responses={**_M3_RESPONSES, **_scope_conflict("The scope isn't resolved, no warehouse is set, or no user token (nothing runs)"),
                        422: {"model": ScopeErrorResponse, "description": "statement_not_generated: an ID the generator didn't produce for this scope; not_runnable: a Genie Agent share's ID, a manual step the app never runs (1.200). Nothing runs."}})
async def run_scope_grants_as_me(request: Request, scope_id: ScopeId, body: GrantRunRequest) -> GrantRunResult:
    """ADR-119 (lane H1d, x-auth obo): run the scope's generated GRANT statements the IDs name, each on its own, as the
    caller through the app's warehouse; then read the access again. 404 unless G1E_RUN_GRANTS_AS_ME is on (the ship guard)."""
    if not grant_runs.enabled():
        raise _not_found()
    return await _scope_call("Running the scope's grants as you", grant_runs.run, _scope_settings(), scope_id,
                             body.statement_ids, _triggered_by(request))


TRACE_SETTING_ADMIN_DETAIL = "Only an admin can set the trace table or run its statements."


def _trace_setting_body(settings, row, request: Request, *, check):
    """The setting as the API gives it: the statements shown only while its trace table row isn't ok."""
    from backend.services import genie_one_eval_trace_setting as trace_setting

    app_id = grants.app_sp_application_id(grants.get_service_principal_client())
    shown = [] if check is not None and check.status == "ok" else trace_setting.statements(
        settings, row, app_id, _triggered_by(request))
    return trace_setting.view(row, check=check, shown=shown)


@router.get("/settings/trace-table", response_model=TraceTableSetting, responses=_UPSTREAM)
async def get_trace_table_setting(request: Request) -> TraceTableSetting:
    """api 1.194 (the human's TS-1): the unified trace table setting (uc 1.74 app_settings, read through
    genie_one_eval.app_settings; app.yaml's G1E_TRACE_TABLE saved once when no row exists)."""
    from backend.services import genie_one_eval_trace_setting as trace_setting

    settings = load_settings()

    def read():
        row = trace_setting.current(settings)
        check = grants.probe_row(settings, grants.TRACE_TABLE_GRANT) if (row or {}).get("reads") else None
        return _trace_setting_body(settings, row, request, check=check)

    try:
        return await asyncio.to_thread(read)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading the trace table setting", exc) from exc


@router.put("/settings/trace-table", response_model=TraceTableSetting, responses=_UPSTREAM)
async def save_trace_table_setting(request: Request, body: TraceTableSaveRequest) -> TraceTableSetting:
    """api 1.194: set, change or clear the trace table (admins). A new row; Setup's row probed again; the next run's
    grade reads it. Clearing turns the trace path off, and the system-table fallback carries on."""
    from backend.services import genie_one_eval_trace_setting as trace_setting

    if not is_workspace_admin(request):
        raise HTTPException(status_code=403, detail=TRACE_SETTING_ADMIN_DETAIL)
    settings = load_settings()

    def save():
        row = trace_setting.save(settings, body.trace_table, _triggered_by(request), grants.get_service_principal_client())
        return _trace_setting_body(settings, row, request, check=grants.probe_row(settings, grants.TRACE_TABLE_GRANT))

    try:
        return await asyncio.to_thread(save)
    except trace_setting.TraceSettingRefused as exc:
        return JSONResponse(status_code=exc.status, content={"detail": exc.detail, "code": exc.code})
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Saving the trace table setting", exc) from exc


DEFAULT_GROUP_CHECK_LATER = "The group couldn't be checked just now. Check it again in a moment, on Setup's Act as rows."


def _default_group_check(settings, request: Request, name: str) -> GroupCheck:
    """SU-1 (b): the save's check, the same one a run's start makes for a group (ADR-118): the group's check for the
    caller, with the app's Act-as read from its newest submit as the group."""
    configs = store.recent_run_configs(settings, None, limit=200) if settings.configured else []
    return asking.check_group(name, person=_person(request), ctx=asking.production_context(),
                              app_can_act=asking.app_can_act_from(asking.asking_runs(configs), name))


@router.get("/settings/default-asking-group", response_model=DefaultAskingGroupSetting, responses=_UPSTREAM)
async def get_default_asking_group_setting(request: Request) -> DefaultAskingGroupSetting:
    """SU-1 (b, api 1.206): the default asking group (uc 1.80 app_settings, setting_key default_asking_group; app.yaml's
    G1E_DEFAULT_ASK_GROUP saved once when no row exists). A read checks nothing."""
    from backend.services import genie_one_eval_default_group as default_group

    settings = load_settings()

    def read():
        return default_group.view(default_group.current(settings))

    try:
        return await asyncio.to_thread(read)
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Reading the default asking group", exc) from exc


@router.put("/settings/default-asking-group", response_model=DefaultAskingGroupSetting, responses=_UPSTREAM)
async def save_default_asking_group_setting(request: Request, body: DefaultAskingGroupSaveRequest) -> DefaultAskingGroupSetting:
    """SU-1 (b, api 1.206): set, change or clear the default asking group (admins). A new row; on save the app checks it
    can act as the group (the start's check) and says what is missing, in words (steps; never SQL)."""
    from backend.services import genie_one_eval_default_group as default_group

    if not is_workspace_admin(request):
        raise HTTPException(status_code=403, detail=default_group.ADMIN_DETAIL)
    settings = load_settings()

    def save():
        row = default_group.save(settings, body.group_name, _triggered_by(request))
        clear_act_as_memo()
        name = row.get("value") or ""
        if not name:
            return default_group.view(row)
        try:
            check = _default_group_check(settings, request, name)
        except Exception as exc:  # noqa: BLE001 - the row is saved; only the check is unread
            logger.info("Genie One Eval: the default asking group's check didn't run (%s)", type(exc).__name__)
            return default_group.view(row, steps=[DEFAULT_GROUP_CHECK_LATER])
        return default_group.view(row, act_as=asking.act_as_row(check), steps=default_group.step_words(check))

    try:
        return await asyncio.to_thread(save)
    except default_group.DefaultGroupRefused as exc:
        return JSONResponse(status_code=exc.status, content={"detail": exc.detail, "code": exc.code})
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Saving the default asking group", exc) from exc


@router.post("/settings/trace-table/grants/run", response_model=TraceTableGrantRun, responses=_UPSTREAM)
async def run_trace_table_grants_as_me(request: Request, body: GrantRunRequest) -> TraceTableGrantRun:
    """api 1.194 (ADR-119): the trace table's own statements the IDs name, re-generated here, each run as the admin who
    asks; logged in grant_runs; the setting read again and its row probed again after the run."""
    from backend.services import genie_one_eval_trace_setting as trace_setting

    if not grant_runs.enabled():
        return JSONResponse(status_code=409, content={"detail": "Run these grants as me is off here.", "code": "off"})
    if not is_workspace_admin(request):
        raise HTTPException(status_code=403, detail=TRACE_SETTING_ADMIN_DETAIL)
    settings = load_settings()
    if not settings.warehouse_id:
        return JSONResponse(status_code=409, content={"detail": scopes.WAREHOUSE_NOT_CONFIGURED_DETAIL,
                                                      "code": "warehouse_not_configured"})

    def run():
        try:
            user = scopes._user_client()
        except scopes.UserTokenMissing:
            raise trace_setting.TraceSettingRefused(409, "user_token_missing", scopes.USER_TOKEN_MISSING_DETAIL) from None
        app_id = grants.app_sp_application_id(grants.get_service_principal_client())
        run_id, run_at, logged, results = trace_setting.run_as_me(settings, body.statement_ids, _triggered_by(request),
                                                                   app_id, user)
        trace_setting.clear_cache()
        row = trace_setting.current(settings)
        setting = _trace_setting_body(settings, row, request,
                                      check=grants.probe_row(settings, grants.TRACE_TABLE_GRANT))
        return TraceTableGrantRun(run_id=run_id, run_at=run_at, logged=logged, results=results, setting=setting)

    try:
        return await asyncio.to_thread(run)
    except trace_setting.TraceSettingRefused as exc:
        return JSONResponse(status_code=exc.status, content={"detail": exc.detail, "code": exc.code})
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Running the trace table's statements as you", exc) from exc


@router.get("/scopes/{scope_id}/plan", response_model=Plan,
            responses={**_M3_RESPONSES, **_scope_conflict("The scope isn't resolved yet")})
async def get_scope_plan(request: Request, scope_id: ScopeId) -> Plan:
    """The scope's plan (WI-M3G-19, F-095, engine F-077)."""
    return await _scope_call("Planning the scope", scopes.get_plan, _scope_settings(), scope_id,
                             _triggered_by(request))


@router.put("/scopes/{scope_id}/plan", response_model=Plan,
            responses={**_M3_RESPONSES, **_scope_conflict("The scope isn't resolved yet")})
async def save_scope_plan(request: Request, scope_id: ScopeId, body: SavePlanRequest) -> Plan:
    """Save an edited plan (WI-M3G-19, F-095, engine F-077)."""
    return await _scope_call("Saving the plan", scopes.save_plan, _scope_settings(), scope_id,
                             body, _triggered_by(request))


@router.post("/scopes/{scope_id}/plan/brief", response_model=Plan,
             responses={**_M3_RESPONSES, **_scope_conflict("The scope isn't resolved yet")})
async def plan_from_brief(request: Request, scope_id: ScopeId, body: PlanBriefRequest) -> Plan:
    """A plan from a written brief (WI-M3G-19, F-095, engine F-077). api 1.212: deprecated; the screen proposes through
    the proposals routes below, since the model call can outlast the request the Apps proxy holds."""
    return await _scope_call("Planning from the brief", scopes.plan_from_brief,
                             _scope_settings(), scope_id, body.brief, _triggered_by(request))


ProposalId = Annotated[str, Path(pattern=RUN_ID_PATTERN)]


@router.post("/scopes/{scope_id}/plan/brief/proposals", response_model=BriefProposal, status_code=202,
             responses=_M3_RESPONSES)
async def propose_plan_from_brief(request: Request, scope_id: ScopeId, body: PlanBriefRequest) -> BriefProposal:
    """api 1.212 (lane W20): start proposing a plan from the brief in the background; 202 at once, proposing."""
    return brief_proposals.start(_scope_settings(), scope_id, body.brief, _triggered_by(request))


@router.get("/scopes/{scope_id}/plan/brief/proposals/{proposal_id}", response_model=BriefProposal,
            responses=_M3_RESPONSES)
async def get_brief_proposal(request: Request, scope_id: ScopeId, proposal_id: ProposalId) -> BriefProposal:
    """api 1.212 (lane W20): the proposal as it stands; another caller's, another scope's or an unknown one is 404."""
    _scope_settings()
    proposal = brief_proposals.read(scope_id, proposal_id, _triggered_by(request))
    if proposal is None:
        raise _not_found()
    return proposal


@router.get("/scopes/{scope_id}/estimate", response_model=CostEstimate,
            responses={**_M3_RESPONSES, **_scope_conflict("A cell's asset semantics read nothing")})  # api 1.55
async def get_scope_estimate(
    scope_id: ScopeId, plan_version: Annotated[int | None, Query(ge=1)] = None,
) -> CostEstimate:
    """The cost of generating and running a plan (WI-M3G-19, F-095, engine F-077)."""
    return await _scope_call("Estimating the plan", scopes.get_estimate, _scope_settings(),
                             scope_id, plan_version)


def _generate_asking(settings, request: Request, chosen: str | None, key: str):
    """ADR-118 (AU-4 decision 1): the group a generate run's hand-off asks are asked as, by the same chooser and the same
    check as a run's start: the group the person named (FD-7c), else the scope's last-used group, else the shared default
    role, else refused (no_asking_group). FD-9: the chooser is called with the named group and the scope."""
    picked = scopes.scope_asking_group(settings, chosen, key)
    if picked is None:
        return None, JSONResponse(status_code=409, content=MissingGrantsError(
            detail=ASKING_NONE_DETAIL, missing_grants=[], code="no_asking_group").model_dump(mode="json"))
    return _check_asking(settings, request, [picked])


@router.post("/scopes/{scope_id}/generate", response_model=GenerateStarted, status_code=202,
             dependencies=[Depends(_require_writers)],
             responses={**_M3_RESPONSES, 409: {"model": ScopeErrorResponse | MissingGrantsError, "description": (
                 "Generate can't start (ScopeErrorResponse), or the asking group is refused as the run start refuses it: "
                 "no_asking_group, or act_as_missing (MissingGrantsError, FD-7c)")}})
async def start_generate(request: Request, scope_id: ScopeId,
                         body: GenerateRequest) -> GenerateStarted:
    """Start the generate job for a saved plan (WI-M3G-19, F-095, with F-086). ADR-118 (AU-4 decision 1): the run's
    hand-off asks are asked as the group chosen here, written to generate_runs.config_json before the job starts; a start
    with no group, or whose group the person or the app can't act as, writes no row and no run."""
    settings = _scope_settings()
    try:
        asks, refusal = await asyncio.to_thread(_generate_asking, settings, request, body.asking_group,
                                                run_contract.scope_key(scope_id))
    except Exception as exc:  # noqa: BLE001
        raise _upstream_error("Checking the asking group", exc) from exc
    if refusal is not None:
        return refusal
    return await _scope_call("Starting the generate job", scopes.start_generate,
                             settings, scope_id, body.plan_version, _triggered_by(request), asks)


@router.get("/scopes/{scope_id}/generate/latest", response_model=GenerateRun, responses=_M3_RESPONSES)
async def get_latest_generate_run(scope_id: ScopeId) -> GenerateRun:
    """The scope's newest generate run, with its progress (api 1.37, AC-WI-UX2-11.8). Before the route
    below, whose IDs are uuids."""
    return await _scope_call("Reading the latest generate run", scopes.get_latest_generate_run,
                             _scope_settings(), scope_id)


@router.get("/scopes/{scope_id}/generate/{generate_run_id}", response_model=GenerateRun,
            responses=_M3_RESPONSES)
async def get_generate_run(scope_id: ScopeId, generate_run_id: GenerateRunId) -> GenerateRun:
    """A generate run's status and summary (WI-M3G-19, F-095, with F-086)."""
    return await _scope_call("Reading the generate run", scopes.get_generate_run,
                             _scope_settings(), scope_id, generate_run_id)


@router.get("/scopes/{scope_id}/benchmarks", response_model=list[BenchmarkVersionInfo],
            responses=_M3_RESPONSES)
async def list_scope_benchmarks(scope_id: ScopeId) -> list[BenchmarkVersionInfo]:
    """The scope's stored benchmark versions (WI-M3G-19, F-095)."""
    return await _scope_call("Listing the benchmarks", scopes.list_benchmarks, _scope_settings(),
                             scope_id)


@router.get("/scopes/{scope_id}/benchmarks/{benchmark_version}/items",
            response_model=list[BenchmarkItem], responses=_M3_RESPONSES)
async def list_benchmark_items(
    scope_id: ScopeId, benchmark_version: BenchmarkVersion, request: Request, response: Response,
    holdout: bool | None = None,
) -> list[BenchmarkItem]:
    """One benchmark version's items (WI-M3G-19, F-095), read as the app service principal. 1.70 (AC-WI-M3-22.10):
    for a caller who isn't an owner of the scope (the one owner read, at this view), each item's Means, Key and SQL
    are withheld; X-G1E-Viewer-Is-Owner says which."""
    from backend.services import genie_one_eval_scope_owners as scope_owners_read

    settings = _scope_settings()
    items = await _scope_call("Listing the benchmark items", scopes.list_items, settings,
                              scope_id, benchmark_version, holdout)
    owner = await asyncio.to_thread(scope_owners_read.scope_owner_viewer, settings, scope_id, _viewer(request))
    response.headers[VIEWER_IS_OWNER_HEADER] = "true" if owner else "false"
    return items if owner else [scopes.keys_withheld(item) for item in items]


@router.get("/scopes/{scope_id}/benchmarks/{benchmark_version}/imported-questions",
            response_model=list[ImportedQuestion], responses=_M3_RESPONSES)
async def list_imported_questions(
    scope_id: ScopeId, benchmark_version: BenchmarkVersion,
) -> list[ImportedQuestion]:
    """A benchmark version's imported questions, From import (api 1.38, AC-WI-UX2-13.6; built by lane B12, F-148)."""
    return await _scope_call("Listing the imported questions", scopes.list_imported_questions, _scope_settings(),
                             scope_id, benchmark_version)


@router.get("/scopes/{scope_id}/patterns", response_model=PatternList, responses=_M3_RESPONSES)
async def list_scope_patterns(
    scope_id: ScopeId, request: Request, benchmark_version: Annotated[int | None, Query(ge=1)] = None,
) -> PatternList:
    """A benchmark version's question patterns for review (WI-M3G-17, F-093), read as the app
    service principal."""
    return await _scope_call("Listing the patterns", review.list_patterns, _scope_settings(),
                             scope_id, benchmark_version, _viewer(request))


@router.put("/scopes/{scope_id}/patterns/{pattern_id}/decision", response_model=PatternDecision,
            dependencies=[Depends(_require_writers)],
            responses=_M3_RESPONSES)
async def decide_pattern(
    request: Request, scope_id: ScopeId, pattern_id: PatternId, body: PatternDecisionRequest,
) -> PatternDecision:
    """Approve, reject or edit a question pattern (WI-M3G-17, F-093): written as the app service
    principal, decided_by the calling user; refused when the caller can't be named (api 1.30)."""
    decided_by = _caller(request)
    if decided_by is None:
        raise HTTPException(status_code=403, detail="A decision needs a signed-in caller to record it as.")
    return await _scope_call("Saving the decision", review.decide_pattern, _scope_settings(),
                             scope_id, pattern_id, body, decided_by, await run_in_threadpool(_viewer, request))


NO_BENCHMARK_DETAIL = "This run didn't use a generated benchmark"


@router.get("/runs/{run_id}/scorecard/by-level", response_model=LevelScorecard,
            responses={**_M3_RESPONSES, 409: {
                "model": ErrorResponse, "description": "The run didn't ask a generated benchmark"}})
async def get_run_scorecard_by_level(run_id: RunId) -> LevelScorecard:
    """A benchmark run's accuracy by answer-key level (api 1.61; WI-M3G-15, 30, 34; F-091, F-137, F-149)."""
    settings = _scope_settings()
    try:
        card = await asyncio.to_thread(scorecard.level_scorecard, settings, run_id)
    except scorecard.NoBenchmark:
        raise HTTPException(status_code=409, detail=NO_BENCHMARK_DETAIL) from None
    except Exception as exc:  # noqa: BLE001 - the contract's 502, never the upstream message
        raise _upstream_error("Reading the scorecard", exc) from exc
    if card is None:
        raise _not_found()
    return card


@router.get("/scopes/{scope_id}/personas", response_model=PersonaRegistry,
            responses=_M3_RESPONSES)
async def list_scope_personas(scope_id: ScopeId) -> PersonaRegistry:
    """The scope's personas by persona_id, each with its setup status probed live
    (WI-M3-21, F-098). A scope with no persona gives an empty list, not 404."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        found = await asyncio.to_thread(
            personas.list_personas, settings, personas.probe_client, scope_id)
    except Exception as exc:  # noqa: BLE001 - never pass an upstream message on
        raise _persona_upstream("Reading the personas", exc) from None
    return PersonaRegistry(scope_id=scope_id, personas=found)


@router.put("/scopes/{scope_id}/personas/{persona_id}", response_model=Persona,
            responses=_M3_RESPONSES, openapi_extra={"x-access": ADMINS_ONLY})
async def upsert_scope_persona(
    request: Request, scope_id: ScopeId, persona_id: PersonaId, body: PersonaUpsertRequest,
) -> Persona:
    """Create or replace a persona, admins only; its setup status is probed and stored with
    it (WI-M3-21, F-098). A domain outside the scope is 422 domain_outside_scope."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        return await asyncio.to_thread(
            personas.upsert_persona, settings, personas.probe_client, scope_id, persona_id,
            body, _triggered_by(request))
    except personas.ScopeNotFound:
        raise _not_found() from None
    except personas.DomainOutsideScope as exc:
        return JSONResponse(status_code=422, content=ScopeErrorResponse(
            detail=f"{exc.field}: domain_outside_scope: not one of the scope's domains",
            code="domain_outside_scope", field=exc.field).model_dump(exclude_none=True))
    except Exception as exc:  # noqa: BLE001 - never pass an upstream message on
        raise _persona_upstream("Saving the persona", exc) from None


@router.get("/scopes/{scope_id}/persona-suggestions", response_model=PersonaSuggestions,
            responses=_M3_RESPONSES)
async def list_persona_suggestions(scope_id: ScopeId) -> PersonaSuggestions:
    """Starter personas from the scope's domains: one per domain the Domains API lists whose
    tag key the scope's assets carry, an exec persona and an outsider; none, with
    domains_unreadable or no_domains, otherwise (WI-M3-21, F-098, api 1.74)."""
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _not_found()
    try:
        return await asyncio.to_thread(personas.suggestions, settings, scope_id)
    except personas.ScopeNotFound:
        raise _not_found() from None
    except Exception as exc:  # noqa: BLE001 - never pass an upstream message on
        raise _persona_upstream("Suggesting personas", exc) from None


def _persona_upstream(what: str, exc: Exception) -> HTTPException:
    """502 naming the step and the failure's class only: persona text, tag values and
    upstream messages never reach the response or the log (F-098, AC-06)."""
    logger.warning("Genie One Eval: %s failed (%s)", what, type(exc).__name__)
    return HTTPException(status_code=502, detail=f"{what} failed: {type(exc).__name__}")


@router.get("/owners", response_model=OwnerEntryList, responses=_M3_RESPONSES)
async def list_scope_owner_entries() -> OwnerEntryList:
    """The caller's Domains list with each domain's owners, and the retired entries (api 1.156, x-auth obo; ADR-117,
    OC-5, lane Q26k). POST /owners and its end route are removed: a domain's owners change in Catalog Explorer."""
    return await _owner_call("Reading the owners", owner_entries.list_entries, _scope_settings())


async def _owner_call(action: str, fn, *args):
    """An Owners read off the event loop; any failure 502 by class."""
    try:
        return await asyncio.to_thread(fn, *args)
    except Exception as exc:  # noqa: BLE001 -- a failed read is the upstream's, named by class only
        raise HTTPException(status_code=502, detail=f"{action} failed: {type(exc).__name__}") from None


@router.get("/runs/{run_id}/matrix", response_model=PersonaMatrix, responses=_M2_RESPONSES)
async def get_run_matrix(run_id: RunId) -> PersonaMatrix:
    """A run's accuracy by persona and domain, from the stored persona outcomes (WI-M3-23, F-105; AC-WI-M3-23.5).
    Read under the same eval gate as the scorecard; a base run has one row, base, which the view doesn't call a
    persona result."""
    return await _m2_read("Reading the persona matrix", matrix.run_matrix, load_settings(), run_id)


@router.get("/runs/{run_id}/memory", response_model=MemoryReport, responses=_M3_RESPONSES)
async def get_run_memory(run_id: RunId) -> MemoryReport:
    """A run's memory results, reported, never scored (WI-M3-24, F-106; api 1.116): read under the same eval gate as
    the scorecard, an unknown run 404."""
    return await _m2_read("Reading the memory report", memory.run_memory, load_settings(), run_id)
