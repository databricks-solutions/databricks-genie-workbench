"""The streaming chat-completions client every agent shares (contract f; moved from ``create_agent.py``).

Each call is built from the LLM route (``resolve_chat``), tagged with the calling agent's component, so the
gateway counts and caps it like any other model call.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import time
from typing import Any, AsyncGenerator, Callable, Generator

from backend.services.llm_route import (
    MODEL_UNAVAILABLE_MESSAGE,
    LLMRoute,
    get_llm_route,
    is_model_unavailable_404,
    is_reasoning_effort_400,
    resolve_chat,
)
from backend.services.llm_utils import is_gateway_scope_403

logger = logging.getLogger(__name__)

MAX_LLM_RETRIES = 4
RETRY_BACKOFF_BASE = 2  # seconds
_RETRYABLE_STATUSES = {429, 502, 503}


def stream_chat(
    messages: list[dict],
    *,
    tools: list[dict] | None,
    model: str,
    component: str,
    get_client: Callable[[], Any],
    get_sp_client: Callable[[], Any],
    space_id: str | None = None,
    max_retries: int = MAX_LLM_RETRIES,
    backoff_base: float = RETRY_BACKOFF_BASE,
) -> Generator[dict, None, None]:
    """Stream chunks from the serving endpoint (sync).

    Uses the SDK's pre-authenticated requests.Session so auth works across all methods (PAT, OAuth/M2M, CLI
    profile). Retries on 429 (rate limit) and 502/503 (transient) with exponential backoff. The clients are
    resolved inside the generator, so they come from the context the generator runs in.
    """
    client = get_client()
    host = (client.config.host or "").rstrip("/")

    body: dict[str, Any] = {
        "messages": messages,
        "max_tokens": 16384,
        "stream": True,
    }
    if tools:
        body["tools"] = tools

    rc = resolve_chat(host, model, component, space_id=space_id)
    url = rc.url
    if rc.model is not None:
        body["model"] = rc.model
    logger.info("Streaming LLM call to %s with %d messages", model, len(messages))
    if logger.isEnabledFor(logging.DEBUG):
        for i, m in enumerate(messages):
            role = m.get("role", "?")
            has_tc = bool(m.get("tool_calls"))
            tc_id = m.get("tool_call_id", "")
            content_preview = str(m.get("content", ""))[:80] if m.get("content") else "(none)"
            logger.debug("  msg[%d] role=%s tool_calls=%s tc_id=%s content=%r", i, role, has_tc, tc_id, content_preview)
            if has_tc:
                for j, tc in enumerate(m["tool_calls"]):
                    logger.debug("    tc[%d] id=%s fn=%s args_len=%d", j, tc.get("id", "?"),
                                 tc.get("function", {}).get("name", "?"),
                                 len(tc.get("function", {}).get("arguments", "")))

    def post_with_retries(http):
        for attempt in range(max_retries + 1):
            resp = http.post(url, json=body, stream=True, timeout=120, headers=rc.extra_headers)
            if resp.status_code in _RETRYABLE_STATUSES:
                resp.close()
                if attempt >= max_retries:
                    logger.error("LLM endpoint returned %d after %d retries, giving up", resp.status_code, max_retries)
                    raise RuntimeError(f"LLM endpoint returned {resp.status_code} after {max_retries} retries.")
                retry_after = resp.headers.get("Retry-After")
                delay = float(retry_after) if retry_after else backoff_base * (2 ** attempt)
                logger.warning("%d from LLM endpoint, retrying in %.1fs (attempt %d/%d)",
                               resp.status_code, delay, attempt + 1, max_retries)
                time.sleep(delay)
                continue
            break
        return resp

    http = client.api_client._api_client._session
    resp = post_with_retries(http)

    # Gateway-only and 403-only, status first: ``resp.text`` is read on that 403 and never on a streaming 200.
    if (
        get_llm_route() is LLMRoute.GATEWAY
        and resp.status_code == 403
        and is_gateway_scope_403(resp.status_code, resp.text)
    ):
        sp_client = get_sp_client()
        if sp_client is not client:
            resp.close()
            logger.warning(
                "%s: user token lacks the ai-gateway scope; retrying the gateway call as the service "
                "principal. Verify the app's user_api_scopes if this is unexpected.", component)
            http = sp_client.api_client._api_client._session
            resp = post_with_retries(http)

    # reasoning_effort retry: reasoning-backed models 400 on tool calls unless reasoning_effort='none' is
    # sent; non-reasoning models 400 if it IS sent. So send plain first, and retry once only when the 400 body
    # names reasoning_effort.
    #
    # Gateway-only, 400-only, and short-circuit ordered: the ``status_code == 400`` term MUST precede the
    # ``is_reasoning_effort_400(..., resp.text)`` term so that ``resp.text`` is never evaluated on a 200 —
    # reading it forces ``.content`` (a full ``iter_content`` buffer) and would defeat incremental SSE
    # streaming. On classic the behavior stays byte-identical (fail-safe). This retry POST is deliberately
    # outside the 429/502/503 backoff loop above.
    if (
        get_llm_route() is LLMRoute.GATEWAY
        and resp.status_code == 400
        and is_reasoning_effort_400(resp.status_code, resp.text)
    ):
        resp.close()
        body = {**body, "reasoning_effort": "none"}
        resp = http.post(url, json=body, stream=True, timeout=120, headers=rc.extra_headers)

    try:
        if not resp.ok:
            if get_llm_route() is LLMRoute.GATEWAY and is_model_unavailable_404(resp.status_code, ""):
                logger.warning("Gateway model unavailable/entitlement 404 for %s", model)
                raise RuntimeError(MODEL_UNAVAILABLE_MESSAGE)
            error_body = resp.text[:1000]
            logger.error("LLM endpoint returned %s: %s", resp.status_code, error_body)
            raise RuntimeError(f"LLM endpoint returned {resp.status_code}: {error_body[:300]}")

        resp.encoding = "utf-8"
        for line in resp.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data: "):
                continue
            data = line[6:].strip()
            if data == "[DONE]":
                break
            try:
                yield json.loads(data)
            except json.JSONDecodeError:
                continue
    finally:
        resp.close()


async def aiter_sync(gen: Generator[dict, None, None]) -> AsyncGenerator[dict, None]:
    """Bridge a sync generator to async, each step in the executor under one captured context.

    One shared context for every step (``run_in_context`` copies per call, which a generator can't use).
    """
    loop = asyncio.get_event_loop()
    ctx = contextvars.copy_context()
    sentinel = object()
    while True:
        chunk = await loop.run_in_executor(None, lambda: ctx.run(next, gen, sentinel))
        if chunk is sentinel:
            break
        yield chunk
