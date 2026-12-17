"""Shared LLM utilities for calling serving endpoints and parsing responses."""

import json
import logging
import os
import time
from typing import Any

import httpx

from backend.services.auth import get_service_principal_client, get_workspace_client
from backend.services.llm_route import (
    LLMRoute,
    MODEL_UNAVAILABLE_MESSAGE,
    get_llm_route,
    is_model_unavailable_404,
    resolve_chat,
)

logger = logging.getLogger(__name__)

_MAX_RETRIES = 4
_RETRY_BACKOFF_BASE = 2  # seconds
_RETRYABLE_STATUSES = {429, 502, 503}


def is_gateway_scope_403(status: int, body_text: str) -> bool:
    """The user's token lacks the gateway scope ("403 Invalid scope, required scopes:
    ai-gateway"). Callers MUST gate on the gateway route; the SP retry is gateway-only."""
    return status == 403 and "scope" in body_text.lower()


def _post_with_retries(url: str, body: dict, headers: dict, timeout: float) -> httpx.Response:
    for attempt in range(_MAX_RETRIES + 1):
        resp = httpx.post(
            url,
            json=body,
            headers=headers,
            timeout=timeout,
        )

        if resp.status_code in _RETRYABLE_STATUSES:
            if attempt >= _MAX_RETRIES:
                logger.error("Serving endpoint returned %d after %d retries, giving up", resp.status_code, _MAX_RETRIES)
                raise RuntimeError(f"Serving endpoint returned {resp.status_code} after {_MAX_RETRIES} retries.")
            retry_after = resp.headers.get("Retry-After")
            delay = float(retry_after) if retry_after else _RETRY_BACKOFF_BASE * (2 ** attempt)
            logger.warning("%d from serving endpoint, retrying in %.1fs (attempt %d/%d)", resp.status_code, delay, attempt + 1, _MAX_RETRIES)
            time.sleep(delay)
            continue
        break
    return resp


# The app's one default model, for every agent when LLM_MODEL is unset: Claude Opus 5.5. On the gateway route it is
# called as system.ai.claude-opus-5-5 (llm_route.gateway_model_name); on the classic route, the serving endpoint of
# this name. The human's decision, 2026-12-04 (walk note CW10); probed on both routes with streaming and tools.
DEFAULT_LLM_MODEL = "databricks-claude-opus-5-5"


def get_llm_model() -> str:
    """The configured LLM model name: LLM_MODEL, else DEFAULT_LLM_MODEL."""
    return os.environ.get("LLM_MODEL") or DEFAULT_LLM_MODEL


def normalize_message_content(content: Any) -> str:
    """Normalize OpenAI-compatible message content into plain text.

    Databricks serving endpoints can return either a string or structured
    content blocks. Claude 5 models may use the structured form for both
    streaming deltas and complete messages. Only known text-bearing fields are
    retained so unrelated block metadata is not rendered to users.
    """
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, (list, tuple)):
        return "".join(normalize_message_content(part) for part in content)
    if isinstance(content, dict):
        for key in ("text", "content", "value"):
            if key in content:
                return normalize_message_content(content[key])
        return ""

    for attribute in ("text", "content", "value"):
        value = getattr(content, attribute, None)
        if value is not None and value is not content:
            return normalize_message_content(value)
    return str(content)


def call_serving_endpoint(
    messages: list[dict],
    model: str | None = None,
    max_tokens: int | None = None,
    timeout: float = 600,
    component: str = "workbench",
) -> str:
    """Call the LLM serving endpoint using httpx with explicit timeout.

    Uses httpx instead of the SDK's api_client.do() to avoid opaque retry
    behavior on 429 (rate limit) responses that can cause silent 5-minute hangs.

    Args:
        messages: List of chat messages in OpenAI format
        model: Model name to use. Defaults to LLM_MODEL env var.
        max_tokens: Optional max tokens for response.
        timeout: Per-request timeout in seconds (default 600s / 10 min).

    Returns:
        The assistant's response content

    Raises:
        RuntimeError: If rate limited (429) or other HTTP error
        ValueError: If response format is unexpected or content is empty
    """
    if model is None:
        model = get_llm_model()

    client = get_workspace_client()
    host = client.config.host.rstrip("/")

    # Use SDK auth machinery to get proper headers for any auth type
    # (PAT, oauth-m2m service principal, OBO user token, etc.)
    auth_headers = client.config.authenticate()

    rc = resolve_chat(host, model, component)
    url = rc.url
    body: dict = {"messages": messages}
    if rc.model is not None:
        body["model"] = rc.model          # gateway puts the model in the body
    if max_tokens is not None:
        body["max_tokens"] = max_tokens
    headers = {**auth_headers, **rc.extra_headers}

    logger.info(f"Calling serving endpoint: {model}")

    resp = _post_with_retries(url, body, headers, timeout)

    if (
        get_llm_route() is LLMRoute.GATEWAY
        and resp.status_code == 403
        and is_gateway_scope_403(resp.status_code, resp.text)
    ):
        sp_client = get_service_principal_client()
        if sp_client is not client:
            logger.warning(
                "%s: user token lacks the ai-gateway scope; retrying the gateway call as the "
                "service principal. Verify the app's user_api_scopes if this is unexpected.",
                component,
            )
            sp_headers = {**sp_client.config.authenticate(), **rc.extra_headers}
            resp = _post_with_retries(url, body, sp_headers, timeout)

    if resp.status_code != 200:
        if get_llm_route() is LLMRoute.GATEWAY and is_model_unavailable_404(resp.status_code, ""):
            logger.warning("Gateway model unavailable/entitlement 404 for %s", model)
            raise RuntimeError(MODEL_UNAVAILABLE_MESSAGE)
        raise RuntimeError(
            f"Serving endpoint returned {resp.status_code}: {resp.text[:500]}"
        )

    response = resp.json()

    # Response is in OpenAI-compatible format
    if not isinstance(response, dict):
        raise ValueError(f"Unexpected response type: {type(response)}")

    if "choices" not in response:
        logger.error(f"Response missing 'choices': {response}")
        raise ValueError(f"Response missing 'choices' key: {list(response.keys())}")

    if not response["choices"]:
        raise ValueError("Response has empty 'choices' list")

    content = normalize_message_content(response["choices"][0]["message"]["content"])
    if not content:
        raise ValueError("LLM returned empty content")

    return content


def _repair_json(content: str) -> str:
    """Attempt to repair common JSON syntax errors from LLM responses.

    Fixes:
    - Missing commas between array elements or object properties
    - Trailing commas (not valid JSON but LLMs often add them)
    """
    import re

    # Remove trailing commas before closing brackets/braces
    content = re.sub(r",\s*([}\]])", r"\1", content)

    # Fix missing commas between string values and opening braces/brackets
    # e.g., "value"{ -> "value",{  or "value" \n { -> "value",{
    content = re.sub(r'(")\s*\n?\s*([{\[])', r'\1,\n\2', content)

    # Fix missing commas between closing and opening braces/brackets
    # e.g., }{ -> },{  and ][ -> ],[  (with optional whitespace/newlines)
    content = re.sub(r"([}\]])\s*\n?\s*([{\[])", r"\1,\n\2", content)

    # Fix missing commas between string values (including across newlines)
    # e.g., "value" "key" -> "value", "key"
    # e.g., "value"\n"key" -> "value",\n"key"
    content = re.sub(r'(")\s*\n\s*(")', r'\1,\n\2', content)
    content = re.sub(r'(")\s+(")', r'\1, \2', content)

    # Fix missing commas after closing brace/bracket before string (including newlines)
    # e.g., } "key" -> }, "key"  or }\n"key" -> },\n"key"
    content = re.sub(r'([}\]])\s*\n\s*(")', r'\1,\n\2', content)
    content = re.sub(r'([}\]])\s+(")', r'\1, \2', content)

    # Fix missing commas after values before keys (number/bool/null followed by string key)
    # e.g., true\n"key" -> true,\n"key"
    content = re.sub(r'(true|false|null|\d+)\s*\n\s*(")', r'\1,\n\2', content)

    return content


def _extract_first_json_object(content: str) -> str:
    """Return the first balanced JSON object from content, if one exists."""
    json_start = content.find("{")
    if json_start == -1:
        return content

    brace_count = 0
    in_string = False
    escaped = False

    for i, char in enumerate(content[json_start:], json_start):
        if escaped:
            escaped = False
            continue
        if char == "\\" and in_string:
            escaped = True
            continue
        if char == '"':
            in_string = not in_string
            continue
        if in_string:
            continue
        if char == "{":
            brace_count += 1
        elif char == "}":
            brace_count -= 1
            if brace_count == 0:
                return content[json_start:i + 1]

    return content


def parse_json_from_llm_response(content: str) -> dict:
    """Parse JSON from an LLM response, handling markdown code blocks.

    LLM responses often wrap JSON in ```json ... ``` code blocks.
    This function extracts and parses the JSON content, with automatic
    repair for common LLM JSON errors.

    Args:
        content: The raw LLM response content

    Returns:
        Parsed JSON as a dict

    Raises:
        json.JSONDecodeError: If JSON parsing fails even after repair
        ValueError: If no valid JSON found
    """
    content = content.strip()

    # Handle markdown code blocks
    if content.startswith("```"):
        lines = content.split("\n")
        # Skip first line (```json or ```)
        start_idx = 1
        # Find closing ```
        end_idx = len(lines)
        for i in range(len(lines) - 1, 0, -1):
            if lines[i].strip() == "```":
                end_idx = i
                break
        content = "\n".join(lines[start_idx:end_idx])

    # Handle text before/after JSON, including multiple JSON objects.
    # LLMs sometimes answer with a valid object followed by "Wait..." and
    # another object; downstream callers expect the first complete object.
    content = _extract_first_json_object(content)

    if not content:
        raise ValueError("LLM returned empty response after parsing")

    # Try parsing as-is first
    try:
        return json.loads(content)
    except json.JSONDecodeError as e:
        logger.warning(f"Initial JSON parse failed: {e}. Attempting repair...")

        # Try to repair and parse again
        repaired = _repair_json(content)
        try:
            result = json.loads(repaired)
            logger.info("JSON repair successful")
            return result
        except json.JSONDecodeError:
            # Re-raise original error with context
            logger.error(f"JSON repair failed. Content preview: {content[:500]}...")
            raise e
