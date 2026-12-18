"""Task 6A.3-6A.4 / Sections 6 & 7: Eval Advisor turn & cancel orchestration service.

Wires together:
- Viewer OBO authentication (zero SP fallback)
- Genuine cross-worker durable `(owner, run_id, turn_id)` reservation (`ReviewTurnReservationStore`);
  FAILS CLOSED whenever durable persistence is unavailable or errors!
- Current evidence checks before upstream send, storage, delivery, GET readback and completed-turn replay
- No native conversation reuse without proof of its full history and Agent revision
- Bounded Task 3 evidence packet assembly (`review_context`) supporting real Pydantic models
- Upstream Agent mode client (`EvalAdvisorClient`, injectable for offline tests; returns 503 when unconfigured)
- Closed-intent verification & authoritative server-rendered official facts (`review_reply`)
- Strict pre-wire SSE allowlist filtering (`filter_review_sse_event`)
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import suppress
from contextvars import ContextVar, copy_context
from dataclasses import asdict, dataclass, replace
from typing import Any

from fastapi import HTTPException
from genie_one_eval.targets.eval_advisor import (
    AdvisorCancelOutcome,
    AdvisorStreamResult,
    EvalAdvisorClient,
    EvalAdvisorError,
)

from backend.models import ReviewChatMessage, ReviewChatTurnRequest
from backend.services.genie_one_eval_chat import review_session
from backend.services.genie_one_eval_chat.review_context import (
    AdvisorEvidencePacket,
    build_review_context,
    fingerprint,
    question_handle,
)
from backend.services.genie_one_eval_chat.review_reply import (
    CLOSED_ADVISOR_INTENTS,
    VerifiedReviewReply,
    filter_review_sse_event,
    verify_advisor_reply,
)
from backend.services.genie_one_eval_chat.review_session import (
    ReservationStoreUnavailable,
    ReviewSession,
    ReviewTurnReservationStore,
    turn_payload_hash,
)
from backend.services.genie_one_eval_diagnostics import contained

_log = logging.getLogger(__name__)
_SAFE_CODE = re.compile(r"^[a-z0-9_]{1,64}$")


def turn_error_label(exc: BaseException, *, created: bool) -> str:
    """One safe line for a turn that ended with an error: the client's closed code and status, or the class name.
    Never the exception's message, which can carry upstream text."""
    bound = "response bound" if created else "unbound"
    if isinstance(exc, EvalAdvisorError):
        code = exc.code if isinstance(exc.code, str) and _SAFE_CODE.fullmatch(exc.code) else "unknown_code"
        status = exc.status if isinstance(exc.status, int) else "none"
        return f"{code} ({status}, {bound})"
    return f"{type(exc).__name__} ({bound})"


class _DispatchRefused(Exception):
    """The worker rejected the queued turn before making any upstream request."""


@dataclass(frozen=True, kw_only=True)
class CitedReviewResult(AdvisorStreamResult):
    """Local evidence of final citations for this response, supplied only by qualified offline fakes.

    The managed citation format is unqualified. Neither the transport nor the candidate JSON
    can construct this proof from annotations, document names or search results.
    """

    bundle_revision: str
    manifest_sha256: str
    cited_section_sha256: Mapping[str, str]


@dataclass
class ReviewRuntimeDeps:
    """Injectable dependencies for the Eval Advisor review service.

In production before admin provisioning, `client` and `reservation_store`
    are None so Advisor routes fail closed cleanly (`503`) with zero hidden fallback.
    """

    client: EvalAdvisorClient | None = None
    reservation_store: ReviewTurnReservationStore | None = None
    read_run_summary: Callable[[str], Any] | None = None
    read_recommendations_with_review: Callable[..., Any] | None = None
    read_question_detail: Callable[[str, str], Any] | None = None
    guide_manifest: Mapping[str, Any] | None = None
    viewer_has_volume_access: Callable[[str], bool] | None = None
    read_packet: Callable[..., Awaitable[AdvisorEvidencePacket]] | None = None
    binding_current: Callable[[], bool] | None = None
    begin_disclosure: Callable[[], None] | None = None
    managed_revision: str | None = None
    blocks_enabled: bool = True


# Compatibility for the offline service/transport tests. Application requests pass their
# own dependencies explicitly; no caller, reader, or token is registered here by a route.
_test_deps: ContextVar[ReviewRuntimeDeps | None] = ContextVar("review_test_deps", default=None)


def get_review_deps(fallback: ReviewRuntimeDeps | None = None) -> ReviewRuntimeDeps:
    return _test_deps.get() or fallback or ReviewRuntimeDeps()


def configure_review_deps(deps: ReviewRuntimeDeps) -> None:
    _test_deps.set(deps)


def _require_obo_token(token: str) -> str:
    cleaned = (token or "").strip()
    if not cleaned:
        raise HTTPException(
            status_code=403,
            detail="Review assistant requires your own Databricks sign-in token (OBO).",
        )
    return cleaned


def _require_reservation_store(deps: ReviewRuntimeDeps) -> ReviewTurnReservationStore:
    if deps.reservation_store is None:
        raise HTTPException(
            status_code=503,
            detail="Durable turn reservation store is unavailable; review assistant is disabled.",
        )
    return deps.reservation_store


def _compose_upstream_input(user_message: str, packet: AdvisorEvidencePacket) -> str:
    envelope = {
        "user_question": user_message.strip(),
        "required_output_schema": {
            "intent": sorted(CLOSED_ADVISOR_INTENTS),
            "publication_id": packet.publication_id,
            "evidence_refs": ["authorized handles from evidence_packet"],
            "guide_refs": ["section_ids from allowed_guide_sections actually retrieved"],
            "next": "optional primary destination kind: answer | sources | ground_truth | suggestion",
            "clarification_question": "optional non-factual clarifying prompt ONLY for intent=ask_clarification",
            "suggested_wording": "optional non-factual question rewrite ONLY for intent=suggest_question_wording",
            "note": ("optional: one or two plain sentences (at most 280 characters) on how the selected evidence fits "
                     "together. Name questions only as 'Question N' from the packet and use only its counts; no "
                     "identifiers, codes, links or Markdown. The server drops a note that doesn't match the evidence."),
        },
        "evidence_packet": packet.prompt_payload,
    }
    return json.dumps(envelope, sort_keys=True, separators=(",", ":"))


def _session_shell(sess_dict: Mapping[str, Any]) -> ReviewSession:
    """The SSE pump needs a lock and a session ID. All persistent state lives in the durable store."""
    return ReviewSession(
        session_id=str(sess_dict["session_id"]),
        owner=str(sess_dict["owner"]),
        run_id=str(sess_dict["run_id"]),
        publication_id=sess_dict.get("publication_id"),
        asker=str(sess_dict.get("asker") or "base"),
        created_at=float(sess_dict.get("created_at") or 0.0),
        last_active=float(sess_dict.get("last_active") or 0.0),
    )


def _binding_digest(deps: ReviewRuntimeDeps) -> str:
    """Require an explicit qualified revision. Object identity isn't stable across workers."""
    config = getattr(deps.client, "config", None)
    fields = [getattr(config, name, None) for name in
              ("workspace_host", "agent_id", "warehouse_id", "definition_hash", "manifest_hash")]
    if ((deps.binding_current is not None and not deps.binding_current())
            or not all(isinstance(v, str) and v.strip() for v in fields)
            or not all(re.fullmatch("[0-9a-f]{64}", digest) for digest in fields[-2:])):
        raise HTTPException(status_code=503, detail="Review assistant binding unavailable.")
    if deps.managed_revision is not None:
        # A recreated view or volume can have the old name and content, but not the old identity.
        fields.append(deps.managed_revision)
    return fingerprint(fields)


def _bound_guide_manifest(deps: ReviewRuntimeDeps) -> Mapping[str, Any] | None:
    manifest = deps.guide_manifest
    if not manifest or deps.client is None:
        return None
    digest = fingerprint({k: v for k, v in manifest.items() if k != "manifest_sha256"})
    if digest != manifest.get("manifest_sha256") or digest != deps.client.config.manifest_hash:
        return None
    return manifest


def _qualified_guide_ids(
    deps: ReviewRuntimeDeps, result: AdvisorStreamResult, packet: AdvisorEvidencePacket,
) -> tuple[str, ...]:
    """After reauthorization, bind explicit final citations to unique approved section bytes.

    Never promote the transport's retrieved_guide_ids, even if a candidate names the same IDs.
    """
    if not isinstance(result, CitedReviewResult) or not packet.guidance_available:
        return ()
    manifest = _bound_guide_manifest(deps)
    if (not manifest or result.manifest_sha256 != manifest["manifest_sha256"]
            or not result.bundle_revision or result.bundle_revision != manifest.get("bundle_revision")
            or not isinstance(result.cited_section_sha256, Mapping)):
        return ()
    approved: dict[str, str] = {}
    for section in manifest["sections"]:
        if not isinstance(section, Mapping):
            return ()
        gid, digest = section.get("section_id"), section.get("sha256")
        if (not isinstance(gid, str) or gid in approved
                or not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)):
            return ()
        approved[gid] = digest
    return tuple(
        gid for gid, digest in result.cited_section_sha256.items()
        if gid in packet.compatible_guides and gid in approved and digest == approved[gid]
    )


async def _authorized_packet(
    deps: ReviewRuntimeDeps, caller: str, run_id: str, asker: str, **selection: Any,
) -> AdvisorEvidencePacket:
    """Read the current viewer's evidence, including access to guide sections, at each disclosure boundary."""
    if deps.client is None or deps.reservation_store is None:
        raise HTTPException(status_code=503, detail="Review assistant is not configured for this workspace.")
    if deps.read_packet is None and (deps.read_run_summary is None or deps.read_recommendations_with_review is None):
        raise HTTPException(status_code=503, detail="Review evidence is unavailable.")
    binding = _binding_digest(deps)
    try:
        if deps.read_packet is not None:
            packet = await deps.read_packet(caller, run_id, asker, **selection)
        else:
            packet = build_review_context(
                run_id=run_id,
                asker=asker,
                **selection,
                read_run_summary=deps.read_run_summary,
                read_recommendations_with_review=deps.read_recommendations_with_review,
                read_question_detail=deps.read_question_detail,
                guide_manifest=_bound_guide_manifest(deps),
                viewer_has_volume_access=(
                    deps.viewer_has_volume_access is not None and deps.viewer_has_volume_access(caller) is True
                ),
            )
    except Exception:  # noqa: BLE001 - any reader failure denies disclosure; its detail may contain private data
        packet = None
    if (packet is None or not packet.publication_id or not packet.identity_digest or packet.restricted_present
            or packet.review_state == "unavailable"
            or (not selection.get("publication_id") and (selection.get("focus_recommendation_id")
                or packet.prompt_payload["run"]["benchmark_id"] is not None
                or packet.prompt_payload["run"]["benchmark_version"] is not None))):
        raise HTTPException(status_code=409, detail="Review publication unavailable: prior_evidence_unauthorized")
    return replace(packet, binding_digest=binding)


async def _still_authorized(deps: ReviewRuntimeDeps, caller: str, packet: AdvisorEvidencePacket) -> bool:
    # The same publication and handles can now describe different counts, evidence or destinations.
    try:
        current = await _authorized_packet(deps, caller, packet.run_id, packet.asker, **packet.selection)
    except HTTPException:
        return False
    return current == packet


def _followup_packet(
    packet: AdvisorEvidencePacket, message: str, previous: ReviewChatMessage | None,
) -> AdvisorEvidencePacket:
    """Resolve question numbers and relative selections only within the authorized displayed run.

    Neither the headline cohort nor a bounded list of examples proves membership.
    A message can't switch a pinned UI selection. A conflict gets no question link.
    """
    if not packet.selection.get("publication_id"):
        return packet
    text = " ".join(message.casefold().split())
    numbers = set(re.findall(r"\bq(?:uestion)?\s*#?\s*([0-9]+)\b", text))
    relative = re.search(r"\bother (?:one|question)\b", text)
    if not relative and not numbers:
        return packet
    reviews = {e.facts["question_id"]: e for e in packet.entries.values() if e.kind == "review" and not e.is_holdout}
    selected = None
    order = packet.question_order
    if len(numbers) == 1 and not relative:
        member = next((qid for i, qid in enumerate(order, 1) if str(i) in numbers), None)
        if member and member == packet.focus_question_id:
            return packet
        if member in reviews:
            selected = reviews[member].handle
    elif (not numbers and previous and previous.verified and not packet.restricted_present
            and packet.review_state == "needs_review" and len(order) == packet.review_question_count == 2
            and set(order) == reviews.keys()):
        refs = {c.handle for c in previous.evidence_citations} - {f"ev:run:{packet.run_id}"}
        for qid, entry in reviews.items():
            if refs and refs <= {entry.handle, question_handle("question", qid)}:
                selected = next(e.handle for other, e in reviews.items() if other != qid)
                break
    entries = {k: e for k, e in packet.entries.items() if e.kind == "run" or k == selected}
    items = [item for item in packet.prompt_payload["review_items"] if item["handle"] == selected]
    return replace(packet, entries=entries, prompt_payload={
        **packet.prompt_payload, "review_items": items, "fixes": [],
        "focused_question": None, "focus_recommendation_handle": None,
    })


def _reproduce(
    reply: ReviewChatMessage, packet: AdvisorEvidencePacket, *, project: bool,
) -> VerifiedReviewReply | None:
    """Raise on failed legacy proof. Return parts only if the exact matches agree on them."""
    if reply.role != "assistant" or reply.guide_citations:
        # Retrieval evidence isn't retained. A citation alone cannot stand in for it.
        raise ValueError("Unproven review history")
    selection = {
        "publication_id": packet.publication_id,
        "evidence_refs": [citation.handle for citation in reply.evidence_citations],
        "guide_refs": [],
        "next": reply.ui_elements[0].kind if reply.ui_elements else None,
        # A saved note is checked again by the same rules; it's kept only if it still matches the evidence.
        **({"note": reply.note} if reply.note is not None else {}),
    }
    # The intent isn't stored. Only accept an exact output of the current closed renderer,
    # including the verified flag, labels and ordered destinations. No model call or text parsing.
    saved = reply.model_dump()
    if not reply.verified:
        fallback = verify_advisor_reply(raw_text="", turn_id=reply.turn_id, packet=packet, retrieved_guide_ids=())
        if fallback.message == saved:
            return None
    match = None
    for intent in CLOSED_ADVISOR_INTENTS:
        rendered = verify_advisor_reply(
            raw_text=json.dumps({"intent": intent, **selection}),
            turn_id=reply.turn_id,
            packet=packet,
            retrieved_guide_ids=(),
        )
        if rendered.message == saved:
            if not project or rendered.parts is None:
                return None
            if match is not None and rendered.parts != match.parts:
                return None  # Legacy is proven, the optional projection is ambiguous.
            match = rendered
    if match is None:
        raise ValueError("Unreproducible review history")
    return match


def _request_hash(message: str, packet: AdvisorEvidencePacket) -> str:
    # The binding prefix also protects Stop before a reply or any evidence handles exist.
    digest = turn_payload_hash(message=message, asker=packet.asker, **packet.selection)
    return f"{packet.binding_digest}:{digest}"


def _proof_handles(packet: AdvisorEvidencePacket, reply: Mapping[str, Any]) -> list[str]:
    """Server-only evidence handles in the existing reservation; no new columns or wire fields.

    Include the selection needed to reread the original packet and a fingerprint of *all*
    evidence sent, including uncited entries. Citations alone are not an access proof.
    """
    return [
        *(citation["handle"] for citation in reply["evidence_citations"]),
        *(f"selection:{key}:{value}" for key, value in packet.selection.items() if value is not None),
        f"packet:{fingerprint(asdict(packet))}",
    ]


def _prior_selection(rec: Mapping[str, Any]) -> dict[str, Any]:
    fields = {}
    for handle in rec["evidence_handles"]:
        if handle.startswith("selection:"):
            _, key, value = handle.split(":", 2)
            fields[key] = int(value) if key in ("benchmark_version", "focus_repeat_num", "focus_turn_num") else value
    request = ReviewChatTurnRequest.model_validate({
        **fields, "message": rec["user_message"], "run_id": rec["run_id"], "turn_id": rec["turn_id"],
    }, strict=True)
    return request.model_dump(exclude={"run_id", "turn_id", "session_id", "message", "asker"})


async def _authorize_history(
    deps: ReviewRuntimeDeps, session: Mapping[str, Any], packet: AdvisorEvidencePacket | None = None,
    *, pending: str | None = None,
    just_verified: Mapping[str, Any] | None = None,
    projections: dict[str, VerifiedReviewReply] | None = None,
) -> bool:
    """Check the complete ordered transcript against durable turns and current caller-authorized reads.

    Return whether every prior turn was explicitly pinned, a prerequisite for a new Workbench turn.
    Never reuse the native conversation, even when the displayed transcript can be reproduced.
    """
    try:
        owner, run_id, asker = session["owner"], session["run_id"], session["asker"]
        if packet and (packet.run_id != run_id or packet.asker != asker
                       or packet.publication_id != session["publication_id"]):
            raise ValueError
        turns = session["turns"]
        if not turns or len(turns) > review_session.MAX_HISTORY_TURNS:
            raise ValueError
        if pending and (pending != session["active_turn_id"] or turns[pending]["status"] not in ("reserved", "running")):
            raise ValueError
        messages = [ReviewChatMessage.model_validate(m, strict=True) for m in session["messages"]]
        if any(m.blocks is not None for m in messages):
            raise ValueError("Response-only fields in stored history")
        # A pair can be reproducible in isolation and still change the meaning
        # of "the other one" if moved. Check the separate reservation chronology
        # before selecting any evidence. Never break a timestamp tie by ID.
        ordered = [message.turn_id for message in messages[::2]]
        if pending:
            ordered.append(pending)
        last = 0
        for tid in ordered:
            stamp = turns[tid]["created_at"]
            if type(stamp) not in (float, int) or not math.isfinite(stamp) or stamp <= last:
                raise ValueError
            last = stamp
        seen, handles = set(), set()
        pinned = True
        packets = {fingerprint(packet.selection): packet} if packet else {}
        previous = None
        for user, reply in zip(messages[::2], messages[1::2], strict=True):
            rec = turns[user.turn_id]
            # Equality of two dicts alone does not distinguish JSON true from 1.
            ReviewChatMessage.model_validate(rec["reply"], strict=True)
            selection = _prior_selection(rec)
            key = fingerprint(selection)
            if key not in packets:
                packets[key] = await _authorized_packet(deps, owner, run_id, asker, **selection)
            prior = packets[key]
            if not selection["publication_id"]:
                pinned = False
                if not packet and (prior.focus_question_id or prior.focus_recommendation_id):
                    raise ValueError
            if (
                user.role != "user"
                or not user.verified
                or user.turn_id in seen
                or user.turn_id != reply.turn_id
                or user.evidence_citations
                or user.guide_citations
                or user.ui_elements
                or rec["status"] != "completed"
                or rec["session_id"] != session["session_id"]
                or rec["run_id"] != run_id or rec["owner"] != owner
                or rec["turn_id"] != user.turn_id or rec["user_message"] != user.content
                or rec["reply"] != reply.model_dump()
                or rec["publication_id"] != prior.publication_id
                or session["publication_id"] != prior.publication_id
                or rec["payload_hash"] != _request_hash(user.content, prior)
                or rec["evidence_handles"] != _proof_handles(prior, rec["reply"])
            ):
                raise ValueError
            if rec["reply"] != just_verified:
                match = _reproduce(
                    reply, _followup_packet(prior, user.content, previous), project=projections is not None,
                )
                if projections is not None and match is not None:
                    projections[reply.turn_id] = match
            previous = reply
            seen.add(user.turn_id)
            handles.update(rec["evidence_handles"])
        if seen != set(turns) - {pending} or handles != set(session["evidence_refs_used"]):
            raise ValueError
        return pinned
    except (TypeError, ValueError, KeyError, AttributeError, HTTPException):
        raise HTTPException(status_code=409, detail="Review session must be reset: prior_evidence_unauthorized") from None


async def _owned_session(store: ReviewTurnReservationStore, caller: str, session_id: str) -> dict[str, Any]:
    try:
        session = await store.get_session(owner=caller, session_id=session_id)
    except ReservationStoreUnavailable:
        raise HTTPException(status_code=503, detail="Review session is unavailable.") from None
    if session is None or session.get("owner") != caller or session.get("session_id") != session_id:
        raise HTTPException(status_code=404, detail="Review session not found or expired")
    return session


async def prepare_review_turn(
    *,
    caller: str,
    user_token: str,
    run_id: str,
    turn_id: str,
    message: str,
    session_id: str | None,
    focus_question_id: str | None,
    focus_recommendation_id: str | None,
    asker: str,
    publication_id: str | None = None,
    benchmark_id: str | None = None,
    benchmark_version: int | None = None,
    focus_repeat_num: int | None = None,
    focus_turn_num: int | None = None,
    focus_retest_run_id: str | None = None,
    deps: ReviewRuntimeDeps | None = None,
) -> tuple[ReviewSession, str, AdvisorEvidencePacket, dict[str, Any]]:
    """Validate OBO auth, require durable persistence, assemble Task 3 evidence, reauthorize, and atomically reserve."""
    _require_obo_token(user_token)
    deps = deps or get_review_deps()
    rstore = _require_reservation_store(deps)

    if not message.strip():
        raise HTTPException(status_code=422, detail="A review question is required.")
    packet = await _authorized_packet(
        deps, caller, run_id, asker, focus_question_id=focus_question_id, focus_recommendation_id=focus_recommendation_id,
        publication_id=publication_id, benchmark_id=benchmark_id, benchmark_version=benchmark_version,
        focus_repeat_num=focus_repeat_num, focus_turn_num=focus_turn_num, focus_retest_run_id=focus_retest_run_id,
    )
    prior_turns = set()
    if session_id:
        existing = await _owned_session(rstore, caller, session_id)
        pinned = await _authorize_history(deps, existing, packet)
        prior_turns = set(existing["turns"])
        if turn_id not in prior_turns and (not pinned or not publication_id
                                           or len(prior_turns) >= review_session.MAX_HISTORY_TURNS):
            raise HTTPException(status_code=409, detail="Review session must be reset: upstream_history_unverifiable")

    p_hash = _request_hash(message, packet)

    # Atomic cross-worker durable reservation BEFORE any upstream inference (including first send!)
    try:
        action, rec, sess_dict = await rstore.reserve_turn(
            owner=caller,
            run_id=run_id,
            turn_id=turn_id,
            session_id=session_id,
            payload_hash=p_hash,
            user_message=message,
            publication_id=packet.publication_id,
            asker=asker,
        )
    except ReservationStoreUnavailable:
        raise HTTPException(status_code=503, detail="Review reservation is unavailable.") from None

    if action == "session_not_found":
        raise HTTPException(status_code=404, detail="Review session not found or expired")
    if action == "session_run_mismatch":
        raise HTTPException(status_code=409, detail="Review session belongs to a different run.")
    if action == "conflict":
        raise HTTPException(
            status_code=409,
            detail="Turn ID conflict: this turn_id was already used with a different message or selection.",
        )
    if action == "busy":
        raise HTTPException(status_code=409, detail="Another review turn is already in progress.")
    if action == "in_flight":
        raise HTTPException(status_code=409, detail="This turn is already in progress.")
    if action == "finished_no_replay":
        raise HTTPException(
            status_code=409,
            detail="This turn already ended without a verified reply; send a new turn_id.",
        )

    if action == "replay":
        # The idempotency lookup precedes session/expiry checks, including a first-send retry.
        if session_id and rec["session_id"] != session_id:
            raise HTTPException(status_code=409, detail="Turn belongs to a different review session.")
        sess_dict = await _owned_session(rstore, caller, rec["session_id"])
        await _authorize_history(deps, sess_dict, packet)
        reply = rec.get("reply")
        if (
            rec.get("publication_id") != packet.publication_id
            or not isinstance(reply, dict)
            or reply.get("turn_id") != turn_id
            or reply.get("role") != "assistant"
            or reply not in sess_dict["messages"]
            or rec != sess_dict["turns"].get(turn_id)
            or rec.get("evidence_handles") != _proof_handles(packet, reply)
        ):
            raise HTTPException(status_code=409, detail="Committed review reply cannot be verified.")
    elif action == "start" and turn_id in prior_turns:
        # A retained turn without its matching reservation isn't a new, chargeable request.
        with suppress(ReservationStoreUnavailable):
            await rstore.mark_failed(owner=caller, run_id=run_id, turn_id=turn_id, reason="missing_prior_reservation")
        raise HTTPException(status_code=409, detail="Committed review turn cannot be verified.")

    if action not in {"start", "replay"} or sess_dict is None:
        raise HTTPException(status_code=503, detail="Review reservation is unavailable.")
    # Keep the actual accepting dependencies local to this stream. None of these enter the session shell.
    return _session_shell(sess_dict), action, packet, {**rec, "_store": rstore, "_client": deps.client, "_deps": deps}


async def mark_review_interrupted(
    store: ReviewTurnReservationStore, *, owner: str, run_id: str, turn_id: str
) -> None:
    """Disconnect is not upstream cancellation. Only a still-reserved or running turn can change."""
    with suppress(ReservationStoreUnavailable):
        await store.mark_uncertain(owner=owner, run_id=run_id, turn_id=turn_id, reason="client_disconnected")


async def stream_review_turn(
    *,
    session: ReviewSession,
    action: str,
    packet: AdvisorEvidencePacket,
    rec: dict[str, Any],
    turn_id: str,
    user_message: str,
    user_token: str,
    include_blocks: bool = False,
) -> AsyncIterator[dict[str, Any]]:
    """Run (or safely replay) one review turn and yield ONLY strictly filtered safe SSE events."""
    def _emit(event: dict[str, Any]) -> dict[str, Any] | None:
        return filter_review_sse_event(event)

    def _end(status: str, code: str = "advisor_error") -> Iterator[dict[str, Any]]:
        if status != "cancelled":
            if status == "uncertain":
                message = "Couldn't confirm the outcome. Check this turn before sending another question."
            elif code == "review_evidence_changed":
                message = "Couldn't verify current access to these results. Start a new review."
            else:
                message = "The review assistant couldn't answer right now. Saved results are unchanged."
            error = _emit({"event": "error", "data": {"code": code, "message": message}})
            if error is not None:
                yield error
        done = _emit({"event": "done", "data": {"turn_id": turn_id, "status": status}})
        if done is not None:
            yield done

    owner = session.owner or ""
    run_id = session.run_id
    client, rstore = rec["_client"], rec["_store"]
    deps = rec["_deps"]
    project = include_blocks and deps.blocks_enabled is True
    projections = {} if project and action == "replay" else None
    created: tuple[str, str] | None = None
    presented: AdvisorEvidencePacket | None = None

    async def _binding_current(*, pending: str | None = None, just_verified=None) -> bool:
        nonlocal presented
        try:
            if deps.begin_disclosure is not None:
                deps.begin_disclosure()
            durable = await _owned_session(rstore, owner, session.session_id)
            if (deps.client is not client or deps.reservation_store is not rstore
                    or not await _still_authorized(deps, owner, packet)):
                return False
            await _authorize_history(
                deps, durable, packet, pending=pending, just_verified=just_verified, projections=projections,
            )
            if pending:
                history = durable["messages"]
                previous = ReviewChatMessage.model_validate(history[-1], strict=True) if history else None
                current = _followup_packet(packet, user_message, previous)
                if presented is not None and presented != current:
                    return False
                presented = current
            # Stop can win on another worker during any of the Task 3 awaits. A stale
            # pre-read reservation must not authorize a new, potentially billable POST.
            if pending and created is None and durable != await _owned_session(rstore, owner, session.session_id):
                return False
            saved = durable["turns"].get(turn_id)
            return bool(saved and _binding_digest(deps) == packet.binding_digest
                        and saved["payload_hash"] == rec["payload_hash"]
                        and (not created or created == (saved["conversation_id"], saved["response_id"]))
                        and (pending or saved["reply"] == (just_verified or rec["reply"])))
        except HTTPException:
            return False

    if action == "replay":
        if not await _binding_current():
            for event in _end("failed", "review_evidence_changed"):
                yield event
            return
        ev = filter_review_sse_event(
            {"event": "message", "data": rec.get("reply")},
            projection=projections.get(turn_id) if projections else None,
        )
        if ev is None:
            for event in _end("failed", "review_evidence_changed"):
                yield event
            return
        yield ev
        done = _emit({"event": "done", "data": {"turn_id": turn_id, "status": "completed"}})
        if done is not None:
            yield done
        return

    loop = asyncio.get_running_loop()

    async def _finish_error(reason: str, *, resolved: bool = False) -> Iterator[dict[str, Any]]:
        """Never let an ambiguous send or a lost write acknowledgment release a paid slot."""
        mark = rstore.mark_failed if resolved else rstore.mark_uncertain
        with suppress(ReservationStoreUnavailable):
            if await mark(owner=owner, run_id=run_id, turn_id=turn_id, reason=reason):
                return _end("failed", reason) if resolved else _end("uncertain")
        # Stop can win at any await. A missing row, failed read or pending Stop proves nothing.
        with suppress(HTTPException):
            durable = await _owned_session(rstore, owner, session.session_id)
            saved = durable["turns"].get(turn_id)
            if saved and saved["payload_hash"] == rec["payload_hash"] and saved["status"] == "cancelled":
                return _end("cancelled")
        return _end("uncertain")

    act1 = _emit({"event": "activity", "data": {"label": "Checking saved results..."}})
    if act1 is not None:
        yield act1

    if not await _binding_current(pending=turn_id) or client is None or presented is None:
        for event in await _finish_error("review_evidence_changed", resolved=True):
            yield event
        return

    upstream_input = _compose_upstream_input(user_message, presented)

    def _on_created(conv_id: str, resp_id: str) -> None:
        nonlocal created
        if not conv_id or not resp_id or created:
            raise ReservationStoreUnavailable("Cannot bind response")
        created = conv_id, resp_id
        binding = {
            "owner": owner, "run_id": run_id, "turn_id": turn_id,
            "conversation_id": conv_id, "response_id": resp_id,
        }

        def bind_once() -> bool:
            if hasattr(rstore, "mark_running_sync"):
                return rstore.mark_running_sync(**binding)
            return asyncio.run_coroutine_threadsafe(rstore.mark_running(**binding), loop).result(timeout=5.0)

        try:
            accepted = bind_once()
        except (ReservationStoreUnavailable, TimeoutError):
            # Retry only the local bind-if-empty for a subsequent Stop, never the Agent POST.
            # Even if this saves the IDs, the interrupted stream remains uncertain.
            with suppress(ReservationStoreUnavailable, TimeoutError):
                bind_once()
            raise
        if not accepted:
            raise ReservationStoreUnavailable("Cannot bind response")

    @contained()
    def send() -> AdvisorStreamResult:
        # The executor queue can outlive the local viewer or deployment proof.
        # Only refusal before send_turn is a known, uncharged failure.
        try:
            binding = _binding_digest(deps)
        except HTTPException:
            raise _DispatchRefused from None
        if deps.client is not client or deps.reservation_store is not rstore or binding != packet.binding_digest:
            raise _DispatchRefused
        return client.send_turn(
            caller_obo_token=user_token,
            input_text=upstream_input,
            conversation_id=None,
            on_created=_on_created,
        )

    try:
        # Submit before yielding: an interrupted stream must never announce
        # dispatch for work it hasn't submitted. Preserve to_thread's context.
        pending = loop.run_in_executor(None, copy_context().run, send)
        try:
            dispatched = _emit({"event": "activity", "data": {"label": "Reviewing evidence..."}})
            if dispatched is not None:
                yield dispatched
            result = await pending
        finally:
            # The generator can close while suspended at the activity event.
            # Release only the local waiter; this does not confirm upstream Stop.
            if not pending.cancel() and not pending.cancelled():
                pending.exception()
        if created != (result.conversation_id, result.response_id) or result.status != "completed":
            raise ReservationStoreUnavailable("Unconfirmed response")
    except asyncio.CancelledError:
        await mark_review_interrupted(rstore, owner=owner, run_id=run_id, turn_id=turn_id)
        raise
    except _DispatchRefused:
        for event in await _finish_error("review_evidence_changed", resolved=True):
            yield event
        return
    except EvalAdvisorError as exc:
        # Only a definite request rejection or an independently verified terminal failure
        # resolves the send. A timeout, malformed stream or 5xx can follow a paid POST.
        rejected = created is None and exc.status in (400, 401, 403, 404, 409, 429)
        terminal = created is not None and exc.code in ("upstream_response_failed", "upstream_response_incomplete")
        code = {401: "caller_unauthorized", 403: "caller_unauthorized", 409: "conversation_busy",
                429: "rate_limited"}.get(exc.status, "advisor_error")
        _log.warning("Advisor turn ended: %s", turn_error_label(exc, created=created is not None))
        for event in await _finish_error(code, resolved=rejected or terminal):
            yield event
        return
    except Exception as exc:  # noqa: BLE001 - no unexpected upstream text may escape this boundary
        _log.warning("Advisor turn ended: %s", turn_error_label(exc, created=created is not None))
        for event in await _finish_error("unexpected_error"):
            yield event
        return

    act2 = _emit({"event": "activity", "data": {"label": "Verifying explanation..."}})
    if act2 is not None:
        yield act2

    if not await _binding_current(pending=turn_id):
        for event in await _finish_error("review_evidence_changed", resolved=True):
            yield event
        return

    verified = verify_advisor_reply(
        raw_text=result.final_text,
        turn_id=turn_id,
        packet=presented,
        retrieved_guide_ids=_qualified_guide_ids(deps, result, presented),
    )

    try:
        committed = await rstore.mark_completed(
            owner=owner,
            run_id=run_id,
            turn_id=turn_id,
            user_message=user_message,
            reply_message=verified.message,
            evidence_handles=_proof_handles(packet, verified.message),
        )
    except (ReservationStoreUnavailable, TimeoutError):
        committed = False

    # COMMIT may have succeeded before the connection failed. The same authorized durable
    # proof is required with or without its acknowledgment; never send the upstream POST again.
    if not await _binding_current(just_verified=verified.message):
        ending = _end("failed", "review_evidence_changed") if committed else await _finish_error("persistence_unavailable")
        for event in ending:
            yield event
        return

    msg = filter_review_sse_event(
        {"event": "message", "data": verified.message}, projection=verified if project else None,
    )
    if msg is None:
        for event in _end("failed", "review_evidence_changed"):
            yield event
        return
    yield msg
    done = _emit({"event": "done", "data": {"turn_id": turn_id, "status": "completed"}})
    if done is not None:
        yield done


async def cancel_review_turn(
    *,
    caller: str,
    user_token: str,
    session_id: str,
    turn_id: str,
    deps: ReviewRuntimeDeps | None = None,
) -> dict[str, Any]:
    """Explicitly cancel an owner's pending review turn across workers using caller OBO token."""
    token = _require_obo_token(user_token)
    deps = deps or get_review_deps()
    rstore = _require_reservation_store(deps)

    try:
        state, rec = await rstore.begin_cancel(owner=caller, session_id=session_id, turn_id=turn_id)
    except ReservationStoreUnavailable:
        raise HTTPException(status_code=503, detail="Review cancellation is unavailable.") from None

    if state == "not_found":
        raise HTTPException(status_code=404, detail="Review session not found or expired")
    if state == "turn_not_found":
        raise HTTPException(status_code=404, detail="Turn not found")

    if state == "already_finished":
        return {
            "session_id": session_id,
            "turn_id": turn_id,
            "status": "already_finished",
            "confirmed": True,
            "message": "Already finished.",
        }

    unconfirmed = {
        "session_id": session_id,
        "turn_id": turn_id,
        "status": "cancel_unconfirmed",
        "confirmed": False,
        "message": "Couldn't confirm it stopped.",
    }
    if state == "busy":
        # A newer turn owns the active slot. We neither acquired the old turn nor confirmed a stop.
        return unconfirmed

    assert rec is not None
    run_id = str(rec["run_id"])
    conv_id = rec.get("conversation_id")
    resp_id = rec.get("response_id")
    try:
        bound = rec["payload_hash"].startswith(_binding_digest(deps) + ":")
    except HTTPException:
        bound = False
    if not bound or deps.client is None or not conv_id or not resp_id:
        try:
            await rstore.finalize_cancel(
                owner=caller, run_id=run_id, turn_id=turn_id, confirmed=False, status="cancel_unconfirmed"
            )
        except ReservationStoreUnavailable:
            pass
        return unconfirmed

    try:
        outcome: AdvisorCancelOutcome = await asyncio.to_thread(
            contained()(deps.client.cancel_turn),
            caller_obo_token=token,
            conversation_id=str(conv_id),
            response_id=str(resp_id),
        )
    except EvalAdvisorError as exc:
        try:
            await rstore.finalize_cancel(
                owner=caller, run_id=run_id, turn_id=turn_id, confirmed=False, status="cancel_unconfirmed"
            )
        except ReservationStoreUnavailable:
            pass
        if exc.status in (401, 403):
            raise HTTPException(status_code=exc.status, detail="Not authorized to cancel this turn.") from None
        raise HTTPException(status_code=502, detail="Couldn't confirm it stopped.") from None

    try:
        saved = await rstore.finalize_cancel(
            owner=caller,
            run_id=run_id,
            turn_id=turn_id,
            confirmed=outcome.confirmed,
            status=outcome.status,
        )
    except ReservationStoreUnavailable:
        raise HTTPException(status_code=503, detail="Review cancellation is unavailable.") from None
    if not saved:
        return unconfirmed

    return {
        "session_id": session_id,
        "turn_id": turn_id,
        "status": outcome.status,
        "confirmed": outcome.confirmed,
        "message": outcome.detail,
    }


async def read_review_session(
    *,
    caller: str,
    user_token: str,
    session_id: str,
    deps: ReviewRuntimeDeps | None = None,
    include_blocks: bool = False,
) -> dict[str, Any]:
    """Read back an owner's review session ONLY after reauthorizing all previously shown evidence."""
    _require_obo_token(user_token)
    deps = deps or get_review_deps()
    rstore = _require_reservation_store(deps)
    sess_dict = await _owned_session(rstore, caller, session_id)
    result = {
        "session_id": sess_dict["session_id"],
        "run_id": sess_dict["run_id"],
        "publication_id": sess_dict.get("publication_id"),
        "asker": sess_dict.get("asker") or "base",
        "active_turn_id": sess_dict.get("active_turn_id"),
        "messages": [],
    }
    projections = {} if include_blocks and deps.blocks_enabled is True else None
    try:
        await _authorize_history(deps, sess_dict, projections=projections)
        messages = sess_dict["messages"]
        if projections:
            messages = [
                projections[m["turn_id"]].project(m)
                if m["role"] == "assistant" and m["turn_id"] in projections else m
                for m in messages
            ]
    except (HTTPException, ValueError):
        return result
    return {**result, "messages": messages}
