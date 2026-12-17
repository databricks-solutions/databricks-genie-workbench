"""Opt-in Eval Advisor composition. Nothing here provisions a resource or discovers a binding.

Only review_qualification installs a managed runtime. Its local evidence reader must recheck
the exact delegated caller and binding, including during streaming. The availability hint
never probes a service or authorizes a run.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Mapping
from contextvars import copy_context
from dataclasses import dataclass, field
from typing import Any

from databricks.sdk import WorkspaceClient
from fastapi import HTTPException, Request
from genie_one_eval.advisor.definition import (
    ADVISOR_DEFINITION_VERSION,
    definition_hash,
    validate_advisor_definition,
)
from genie_one_eval.advisor.knowledge import (
    MANIFEST_FILENAME,
    validate_knowledge_volume,
)
from genie_one_eval.rules.published_results import POLICY_VERSION
from genie_one_eval.targets.eval_advisor import (
    AdvisorHttpTransport,
    EvalAdvisorClient,
    EvalAdvisorConfig,
)

from backend.models import QuestionDetail, RunDetail
from backend.services import auth
from backend.services.agent_runtime import caller_of
from backend.services.genie_one_eval_access import contained, require_eval_access
from backend.services.genie_one_eval_chat.review import ReviewRuntimeDeps
from backend.services.genie_one_eval_chat.review_binding import AdvisorReadback
from backend.services.genie_one_eval_chat.review_context import (
    AdvisorEvidencePacket,
    build_review_context,
)
from backend.services.genie_one_eval_chat.review_session import (
    PostgresReviewTurnReservationStore,
)
from backend.services.genie_one_eval_identity import (
    delegated_request,
    in_databricks_app,
)
from backend.services.genie_one_eval_results import RecommendationsRead


@dataclass(frozen=True, slots=True, repr=False)
class AdvisorAccess:
    """Server-only, request-local proof for this exact qualified revision, never a client input."""

    viewer: str
    binding: EvalAdvisorConfig
    genie_scope: bool
    agent_allowed: bool
    views_allowed: bool
    managed_revision: str
    # Managed deployments require an explicit bool; only False proves result-only access.
    volume_readable: bool | None = None


@dataclass(frozen=True, slots=True, repr=False, eq=False)
class _AdvisorRuntime:
    config: EvalAdvisorConfig
    managed_revision: str
    transport: AdvisorHttpTransport
    store: PostgresReviewTurnReservationStore
    manifest: bytes
    access_for: Callable[[WorkspaceClient], AdvisorAccess | None] | None = None
    approval_revision: str | None = None


# Replacing the runtime, even with identical pins, invalidates an in-flight check.
_Admission = tuple[_AdvisorRuntime, AdvisorAccess]


def build_review_runtime(
    *,
    config: EvalAdvisorConfig,
    definition: Mapping[str, Any],
    guide_files: Mapping[str, bytes],
    transport: AdvisorHttpTransport,
    pool: Any,
    readback: AdvisorReadback | None = None,
    pool_provider: Any = None,
) -> _AdvisorRuntime | None:
    """Validate the supplied snapshots against independent admin pins, without I/O or DDL."""
    try:
        if (not isinstance(config, EvalAdvisorConfig) or not isinstance(readback, AdvisorReadback)
                or readback.config != config or not re.fullmatch("[a-f0-9]{64}", readback.revision)
                or not re.fullmatch(r"https://[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+", config.workspace_host)
                or not callable(getattr(transport, "post_stream", None))
                or not callable(getattr(transport, "post_json", None))
                or not callable(getattr(pool, "acquire", None))):
            return None
        # Reuse the serving contract's agent and warehouse validation; never construct a default transport.
        EvalAdvisorClient(config=config, transport=transport)
        files = dict(guide_files)
        if (definition.get("definition_version") != ADVISOR_DEFINITION_VERSION
                or definition.get("policy_version") != POLICY_VERSION
                or not validate_advisor_definition(definition)[0] or definition_hash(definition) != config.definition_hash
                or not validate_knowledge_volume(files)[0]):
            return None
        manifest = files[MANIFEST_FILENAME]
        metadata = json.loads(manifest)
        if (not isinstance(manifest, bytes) or metadata["manifest_sha256"] != config.manifest_hash
                or not all(re.fullmatch(r"[A-Za-z0-9._-]{1,64}", metadata.get(key, ""))
                           for key in ("source_revision", "bundle_revision"))):
            return None
        return _AdvisorRuntime(config, readback.revision, transport, PostgresReviewTurnReservationStore(
            # The app recreates its pool at each Lakebase token refresh; read the current one on every use.
            pool_provider=pool_provider if callable(pool_provider) else pool),
                               manifest)
    except Exception:  # noqa: BLE001 - an invalid or unknown binding is disabled, never logged or inferred
        return None


def _qualified(request: Request, *, refresh: bool = False) -> _Admission | None:
    """Local checks only. In particular, never resolve groups or construct a workspace client here."""
    try:
        runtime = request.app.state.advisor_runtime
        token = request.state.user_token
        if (not isinstance(runtime, _AdvisorRuntime)
                or request.state.eval_access_checked is not True
                or not isinstance(token, str) or not token.strip()
                or not request.headers.get("X-Forwarded-Email", "").strip()):
            return None
        obo = auth.require_obo_workspace_client()
        if obo.config.host != runtime.config.workspace_host:
            return None
        if runtime.access_for is not None:
            proof = runtime.access_for(obo)
        elif not in_databricks_app() and callable(getattr(request.state, "refresh_advisor_access", None)):
            # Isolated offline routers predate the deployment adapter. Never use this seam on Apps.
            proof = request.state.refresh_advisor_access() if refresh else request.state.advisor_access
        else:
            return None
        if (not isinstance(proof, AdvisorAccess)
                or not proof.viewer or proof.viewer != caller_of(request) or proof.binding != runtime.config
                or proof.managed_revision != runtime.managed_revision
                or proof.genie_scope is not True or proof.agent_allowed is not True or proof.views_allowed is not True):
            return None
        return runtime, proof
    except Exception:  # noqa: BLE001 - missing middleware, incomplete proof or no delegated client
        return None


def advisor_available(request: Request) -> bool:
    return _qualified(request) is not None


def _authorized_request(request: Request, admission: _Admission) -> Request:
    """A request's original capability can limit, but never renew, a disclosure."""
    current = delegated_request(request)
    require_eval_access(current)
    current.state.eval_access_checked = True
    if _qualified(current, refresh=True) != admission:
        raise ValueError("Advisor access changed")
    current.state.advisor_access = admission[1]
    return current


@dataclass
class _Disclosure:
    """Current visibility for one check of the turn and its history, never the next check."""

    authorized: Request | None = None
    runs: dict[str, RunDetail] = field(default_factory=dict)
    reviews: dict[tuple[str, str | None], RecommendationsRead] = field(default_factory=dict)


async def _read_context(
    request: Request, run_id: str, asker: str, manifest: Mapping[str, Any], selection: dict[str, Any],
    reads: _Disclosure, details: dict[tuple[str, str], tuple[str, QuestionDetail]],
) -> AdvisorEvidencePacket:
    # Import lazily: the results router also exposes advisor_available on /config. Calling the actual
    # handlers preserves their current-viewer scope, grade, redaction and comparison rules together.
    from backend.routers import genie_one_eval as routes

    qid = selection.get("focus_question_id")
    retest = selection.get("focus_retest_run_id")
    if not selection.get("publication_id") or (retest and not selection.get("focus_recommendation_id")):
        raise ValueError("Unpinned review")
    for rid in (run_id, retest):
        if rid and rid not in reads.runs:
            reads.runs[rid] = await routes.get_run(rid, request)
    recs = reads.reviews.get((run_id, retest))
    if recs is None:
        recs = await routes.read_recommendations(run_id, request, retest, True, displayed=reads.runs[run_id])
    # A missing or extra displayed member would shift ordinals even when the
    # visible queue and headline still agree. Check the full authorized set.
    if (not isinstance(recs, RecommendationsRead) or recs.review_meta is None
            or recs.review_meta.unproven_question_ids
            or recs.review_meta.all_question_ids != {q.question_id for q in reads.runs[run_id].questions}
            or (qid and qid not in recs.review_meta.all_question_ids)):
        raise ValueError("Unproven review")
    reads.reviews[run_id, retest] = recs
    detail = None
    if qid:
        # Only the question model can be reused within this HTTP request. The new
        # run and review must still prove its exact inputs and current visibility.
        digest = recs.review_meta.input_digest
        if not digest:
            raise ValueError("Missing question proof")
        key = run_id, qid
        if key not in details:
            details[key] = digest, await routes.get_run_question(run_id, qid, request)
        previous, detail = details[key]
        if digest != previous:
            raise ValueError("Question evidence changed")
    readable = request.state.advisor_access.volume_readable is True
    return build_review_context(
        run_id=run_id, asker=asker, **selection,
        read_run_summary=reads.runs.__getitem__,
        read_recommendations_with_review=lambda rid, verification_run_id=None: (
            recs if (rid, verification_run_id) == (run_id, retest) else None
        ),
        read_question_detail=lambda rid, question: detail if (rid, question) == (run_id, qid) else None,
        guide_manifest=manifest if readable else None, viewer_has_volume_access=readable,
    )


async def request_dependencies(request: Request) -> ReviewRuntimeDeps:
    """Capture the middleware's OBO context once. Each disclosure reads fresh evidence on the ASGI loop."""
    admission = _qualified(request)
    if admission is None:
        raise HTTPException(status_code=503, detail="Review assistant unavailable.")
    runtime, proof = admission
    # Even an empty session and Stop disclose state. Don't rely on the ordinary
    # route's cached membership before reading a reservation.
    try:
        initial = await asyncio.to_thread(_authorized_request, request, admission)
    except Exception:  # noqa: BLE001 - an unavailable membership or entitlement is not proof
        raise HTTPException(status_code=403, detail="Advisor access unavailable.") from None
    viewer = proof.viewer
    obo = auth.require_obo_workspace_client()
    context = copy_context()
    manifest = json.loads(runtime.manifest)
    details: dict[tuple[str, str], tuple[str, QuestionDetail]] = {}
    reads = _Disclosure(authorized=initial)

    def begin_disclosure() -> None:
        nonlocal reads
        reads = _Disclosure()

    def current() -> bool:
        return _qualified(request) == admission and auth.require_obo_workspace_client() is obo

    async def read_packet(caller: str, run_id: str, asker: str, **selection: Any) -> AdvisorEvidencePacket:
        async def read() -> AdvisorEvidencePacket:
            with contained():
                if caller != viewer or not current():
                    raise ValueError("Viewer unavailable")
                if reads.authorized is None:
                    reads.authorized = await asyncio.to_thread(_authorized_request, request, admission)
                if reads.authorized.state.eval_delegated_groups != initial.state.eval_delegated_groups:
                    raise ValueError("Viewer role changed")
                packet = await _read_context(reads.authorized, run_id, asker, manifest, selection, reads, details)
                # The warehouse reads can outlive the rights that authorized them.
                latest = await asyncio.to_thread(_authorized_request, request, admission)
                if not current() or latest.state.eval_delegated_groups != initial.state.eval_delegated_groups:
                    raise ValueError("Viewer changed")
                return packet

        # The SSE pump advances its iterator in a different task per event. Task 3's to_thread
        # reads inherit this request's context, even after middleware has cleared its own.
        return await asyncio.create_task(read(), context=context.copy())

    return ReviewRuntimeDeps(
        client=EvalAdvisorClient(config=runtime.config, transport=runtime.transport),
        reservation_store=runtime.store, read_packet=read_packet,
        managed_revision=runtime.approval_revision or runtime.managed_revision,
        begin_disclosure=begin_disclosure,
        binding_current=lambda: context.copy().run(current), guide_manifest=manifest,
    )
