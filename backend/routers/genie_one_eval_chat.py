"""/api/genie-one-eval/chat: the Genie One Eval Chat face's routes (Chat 1; the).

One chat turn streams as SSE on the shared agent runtime (contract f): the runtime's events, plus the chat's own
once H2 adds them. A session belongs to the caller who created it; anyone else gets 404.

The gate: every route runs the eval's access gate, the same one every ``/api/genie-one-eval`` route runs
(``genie_one_eval_access``: 404 with the feature off, 403 outside the group, before the body is read). The exported
``router`` is built with it; ``build_router(gate, route_class)`` lets tests pass their own.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.routing import APIRoute

from backend.models import ChatTurnRequest, ReviewChatTurnRequest
from backend.services import model_catalog
from backend.services.agent_runtime import caller_of, sse_response
from backend.services.agent_runtime.sse import ReservedRounds
from backend.services.genie_one_eval_access import (
    AccessBeforeBodyRoute,
    caller_groups,
    is_workspace_admin,
    require_eval_access,
)
from backend.services.genie_one_eval_chat import notes as chat_notes
from backend.services.genie_one_eval_chat import review as review_service
from backend.services.genie_one_eval_chat import review_runtime
from backend.services.genie_one_eval_chat import session as chat_session
from backend.services.genie_one_eval_chat.agent import get_chat_agent

PREFIX = "/api/genie-one-eval/chat"
PANEL_PREFIX = "[The panel] "  # a note's line in the user's turn, for the agent; never shown back as the user's
_REPLY_FORMAT = "Genie-One-Eval-Reply-Format"


def _wants_blocks(request: Request) -> bool:
    # Repeated headers and comma-combined proxy values must not opt a legacy reader in.
    return request.headers.getlist(_REPLY_FORMAT) == ["blocks-v1"]


def _review_headers(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"
    response.headers.add_vary_header(_REPLY_FORMAT)


def _own_words(content: str) -> str:
    """A user turn as the person typed it: the panel's note lines dropped (the turn's message follows a blank line)."""
    return "\n".join(line for line in content.split("\n") if not line.startswith(PANEL_PREFIX)).strip()


# Request w (api 1.105): the tools a Chat card is drawn from; their results ride back on the reply they belong to.
CARD_TOOLS = frozenset({"offer_try", "run_results", "offer_action", "ask_to_save", "ask_to_run"})


def _result(content: Any) -> Any:
    """A tool turn's result as the stream's tool_result carried it: the JSON the runtime stored, or the text as is."""
    try:
        return json.loads(content) if isinstance(content, str) else content
    except ValueError:
        return content


def _visible(history: list[dict]) -> list[dict]:
    """The conversation as the person saw it: their words and the agent's replies, no notes. Request w: each reply
    carries the card steps of its turn (``steps``, in the order they ran), so the face draws its cards again. A step
    goes on the reply it followed, or the turn's next reply when none came before it; a turn whose cards came with no
    reply at all gets one with no words."""
    out: list[dict] = []
    names: dict[str, str] = {}  # tool_call_id -> tool name, from the assistant turns that made the calls
    current: dict | None = None  # this turn's latest reply
    pending: list[dict] = []  # this turn's steps with no reply before them yet

    def close_turn() -> None:
        nonlocal current, pending
        if pending:
            if current is not None:
                current.setdefault("steps", []).extend(pending)
            else:
                out.append({"role": "assistant", "content": "", "steps": pending})
        current, pending = None, []

    for m in history:
        role = m.get("role")
        for tc in m.get("tool_calls") or []:
            names[tc.get("id")] = (tc.get("function") or {}).get("name")
        if role == "tool":
            tool = names.get(m.get("tool_call_id"))
            result = _result(m.get("content"))
            step = None
            if tool in CARD_TOOLS:
                step = {"tool": tool, "result": result}
            elif tool == "add_questions" and isinstance(result, dict) and isinstance(result.get("offered"), dict):
                # chat-3t: the live card add_questions offered, as the contract's own card step (offer_try).
                step = {"tool": "offer_try", "result": {"offered": result["offered"]}}
            if step is not None:
                (current.setdefault("steps", []) if current is not None else pending).append(step)
            continue
        if role == "user":
            content = _own_words(m.get("content") or "")
            close_turn()
            if content:
                out.append({"role": "user", "content": content})
            continue
        if role == "assistant" and m.get("content"):
            current = {"role": "assistant", "content": m["content"]}
            if pending:
                current["steps"], pending = pending, []
            out.append(current)
    close_turn()
    return out


def _viewer(request: Request):
    """The caller as the one redaction reads them: their name, groups and admin flag, read at this request, as the
    eval router's own viewer is."""
    from genie_one_eval.scope_ownership import Viewer

    return Viewer(user=caller_of(request) or "", groups=frozenset(caller_groups(request)),
                  is_admin=is_workspace_admin(request))


NO_CALLER_DETAIL = "The chat needs to know who you are: sign in again."


def _caller(request: Request) -> str:
    """chat-3ac (the request's caller; none is 403, so no two callers share a session with no
    owner."""
    caller = caller_of(request)
    if not caller:
        raise HTTPException(status_code=403, detail=NO_CALLER_DETAIL)
    return caller


async def _owned(session_id: str, request: Request):
    caller = _caller(request)
    session = await chat_session.store.get_async(session_id, chat_session.pool())
    if session is None or not session.owned_by(caller):
        raise HTTPException(status_code=404, detail="Session not found or expired")
    return session


def build_router(gate: Callable[[Request], None], route_class: type[APIRoute] = APIRoute) -> APIRouter:
    """The chat's routes behind ``gate``, run before the body by ``route_class``."""
    r = APIRouter(prefix=PREFIX, tags=["genie-one-eval-chat"], route_class=route_class,
                  dependencies=[Depends(gate)])

    @r.post("/turn")
    async def turn(body: ChatTurnRequest, request: Request):
        """One round of the chat, as SSE: ``session`` first, the runtime's events, then ``done``."""
        caller = _caller(request)
        is_continuation = not body.message.strip() and not body.notes
        if is_continuation and not body.session_id:
            raise HTTPException(status_code=400, detail="session_id is required for continuation")
        if body.session_id:
            session = await _owned(body.session_id, request)  # A session keeps the model its first round chose
        else:
            # MS1 (api 1.94): the model is honoured on a session's first round only, checked against the catalog as
            # Create's router checks it; a refused one is 422 in the catalog's words, before any session exists.
            model = None
            if (body.model or "").strip():
                try:
                    model = model_catalog.validate_chat_model(body.model)
                except model_catalog.ModelValidationError as exc:
                    raise HTTPException(status_code=422, detail=str(exc)) from None
            session = chat_session.store.create(owner=caller)
            if model:
                session.llm_model = model
        # the agent's reads of a run are redacted for this caller, as the routes' are.
        session.viewer = _viewer(request)
        agent = get_chat_agent()
        message = body.message
        applied = chat_notes.Applied()
        if body.notes:
            async with session._lock:  # the turn's own lock (the SSE pump's), held while the notes link
                try:
                    applied = await chat_notes.apply(session, body.notes,
                                                     user_token=getattr(request.state, "user_token", "") or "")
                except chat_notes.BadNote as bad:
                    raise HTTPException(status_code=422, detail=str(bad)) from None
            told = "\n".join(f"{PANEL_PREFIX}{line}" for line in applied.lines)
            message = f"{told}\n\n{message}" if message.strip() else told

        async def rounds():
            for event in applied.events:
                yield event
            if body.notes and not message.strip():
                # Notes with nothing new (a run already linked): no round, or it would read as a continuation.
                yield {"event": "done", "data": {"needs_continuation": False}}
                return
            async for event in agent.chat(session, message):
                yield event

        async def persist(s):
            await chat_session.store.persist(s, chat_session.pool())

        return sse_response(rounds, session=session, user_token=getattr(request.state, "user_token", ""),
                            persist=persist)

    @r.get("/sessions/{session_id}")
    async def get_session(session_id: str, request: Request):
        """The caller's session: its visible conversation, its draft, its runs, and (api 1.88) the version
        the panel last saved, from its checked draft_saved note; null before a save."""
        session = await _owned(session_id, request)
        saved = ({"revision": session.saved_revision, "question_set_ref": session.saved_ref}
                 if session.saved_revision and session.saved_ref else None)
        return {"session_id": session.session_id, "history": _visible(session.history), "draft_id": session.draft_id,
                "run_ids": list(session.run_ids), "saved": saved}

    @r.delete("/sessions/{session_id}")
    async def delete_session(session_id: str, request: Request):
        """Delete the caller's session (the conversation only; its draft and runs stay in their stores)."""
        await _owned(session_id, request)
        await chat_session.store.delete_async(session_id, chat_session.pool())
        return {"deleted": True}

    # --- Task 6A.3-6A.4: Eval Advisor review chat routes (viewer OBO only) ---

    # Isolated unit routers can be constructed in one test thread and served in another.
    # The application router never captures a caller or a test override at import time.
    test_deps = review_service.get_review_deps() if gate is not require_eval_access else None

    async def review_dependencies(request: Request) -> review_service.ReviewRuntimeDeps:
        if hasattr(request.app.state, "advisor_runtime") or hasattr(request.state, "advisor_access"):
            return await review_runtime.request_dependencies(request)
        return review_service.get_review_deps(test_deps)

    @r.post("/review/turn")
    async def review_turn(body: ReviewChatTurnRequest, request: Request):
        """One Eval Advisor review turn over a saved run, streamed as strictly filtered SSE."""
        caller = _caller(request)
        user_token = getattr(request.state, "user_token", "") or ""
        deps = await review_dependencies(request)
        session, action, packet, rec = await review_service.prepare_review_turn(
            deps=deps,
            caller=caller,
            user_token=user_token,
            **body.model_dump(),
        )

        def rounds():
            return review_service.stream_review_turn(
                session=session,
                action=action,
                packet=packet,
                rec=rec,
                turn_id=body.turn_id,
                user_message=body.message,
                user_token=user_token,
                include_blocks=_wants_blocks(request),
            )

        async def interrupted():
            # Use the store that accepted this turn, even if configuration changed during the stream.
            await review_service.mark_review_interrupted(
                rec["_store"], owner=caller, run_id=body.run_id, turn_id=body.turn_id
            )

        async def persist(_session):
            # The reservation transaction already persisted the review. Never write a second
            # shell into the authoring runtime's ambient pool or cache.
            return None

        # Caller OBO token is passed explicitly to EvalAdvisorClient for its single HTTP request
        # header only (never via ambient SDK ContextVar).
        stream = ReservedRounds(rounds, interrupted) if action == "start" else rounds
        response = sse_response(stream, session=session, user_token="", persist=persist)
        _review_headers(response)
        return response

    @r.get("/review/sessions/{session_id}")
    async def get_review_session(session_id: str, request: Request, response: Response):
        """Read the caller's Eval Advisor review session (reauthorizing prior evidence)."""
        caller = _caller(request)
        user_token = getattr(request.state, "user_token", "") or ""
        _review_headers(response)
        return await review_service.read_review_session(
            deps=await review_dependencies(request), caller=caller, user_token=user_token, session_id=session_id,
            include_blocks=_wants_blocks(request),
        )

    @r.post("/review/sessions/{session_id}/turns/{turn_id}/cancel")
    async def cancel_review_turn(session_id: str, turn_id: str, request: Request):
        """Explicitly cancel an owner's pending Eval Advisor review turn via caller OBO."""
        caller = _caller(request)
        user_token = getattr(request.state, "user_token", "") or ""
        return await review_service.cancel_review_turn(
            deps=await review_dependencies(request), caller=caller, user_token=user_token, session_id=session_id, turn_id=turn_id
        )

    return r


router = build_router(require_eval_access, AccessBeforeBodyRoute)
