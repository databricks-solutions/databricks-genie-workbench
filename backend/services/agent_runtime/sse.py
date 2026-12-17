"""The SSE pump every agent router shares (contract f; moved from ``routers/create.py``)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from dataclasses import dataclass

from anyio import CancelScope
from fastapi.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from backend.services.agent_runtime.session import RuntimeSession
from backend.services.auth import clear_obo_user_token, set_obo_user_token

KEEPALIVE_SECONDS = 15.0  # between SSE keepalive comments; under the Apps proxy's idle timeout


def format_event(event_type: str, data: dict) -> str:
    """One SSE event."""
    return f"event: {event_type}\ndata: {json.dumps(data, default=str)}\n\n"


@dataclass
class ReservedRounds:
    """Opt in when a resource has already been reserved before the first SSE event."""

    start: Callable[[], AsyncIterator[dict]]
    on_interrupt: Callable[[], Awaitable[None]] | None

    def __call__(self) -> AsyncIterator[dict]:
        return self.start()

    async def interrupt(self) -> None:
        if self.on_interrupt is not None:
            await self.on_interrupt()
            self.on_interrupt = None


class _ReservedResponse(StreamingResponse):
    """Starlette can stop in send(), outside the generator, even before its first iteration."""

    def __init__(self, stream: AsyncGenerator[str, None], rounds: ReservedRounds, **kwargs):
        super().__init__(stream, **kwargs)
        self._stream = stream
        self._rounds = rounds

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            with CancelScope(shield=True):
                await self._stream.aclose()
                await self._rounds.interrupt()  # aclose() is a no-op if sending headers failed


def sse_response(
    rounds: Callable[[], AsyncIterator[dict]],
    *,
    session: RuntimeSession,
    user_token: str,
    persist: Callable[[RuntimeSession], Awaitable[None]],
    keepalive_seconds: float = KEEPALIVE_SECONDS,
) -> StreamingResponse:
    """Stream ``rounds()``'s events as SSE: the ``session`` event first, a keepalive comment whenever the round is
    quiet for ``keepalive_seconds``, the session's lock held for the round, then ``persist(session)``.

    The OBO token is re-set inside the generator: ContextVars don't reach an async generator that outlives the
    middleware's ``call_next``, so the handler passes the token it stashed on ``request.state``."""
    reserved = rounds if isinstance(rounds, ReservedRounds) else None

    async def event_stream():
        events = pending = None
        if user_token:
            set_obo_user_token(user_token)
        try:
            yield format_event("session", {"session_id": session.session_id})
            async with session._lock:
                events = rounds().__aiter__()
                while True:
                    if pending is None:
                        pending = asyncio.ensure_future(events.__anext__())
                    try:
                        event = await asyncio.wait_for(asyncio.shield(pending), timeout=keepalive_seconds)
                        pending = None
                        yield format_event(event["event"], event["data"])
                    except TimeoutError:
                        yield ": keepalive\n\n"
                    except StopAsyncIteration:
                        break
            await persist(session)
            if reserved is not None:
                reserved.on_interrupt = None
        finally:
            clear_obo_user_token()
            if reserved is not None and reserved.on_interrupt is not None:
                # Keepalive timeouts must leave __anext__ running, but a disconnect must not.
                # Starlette's AnyIO task group can cancel every checkpoint during teardown.
                with CancelScope(shield=True):
                    try:
                        if pending is not None:
                            pending.cancel()
                            await asyncio.gather(pending, return_exceptions=True)
                        if isinstance(events, AsyncGenerator):
                            await events.aclose()
                    finally:
                        await reserved.interrupt()

    headers = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}
    if reserved is not None:
        return _ReservedResponse(event_stream(), reserved, media_type="text/event-stream", headers=headers)
    return StreamingResponse(event_stream(), media_type="text/event-stream", headers=headers)
