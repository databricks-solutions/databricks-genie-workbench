"""A model's reply as the generate job's parsers read it. A newer model may wrap the one JSON document it
was asked for in a fenced block (```json, or a bare ```), with blank lines around it: the same answer. This gives
the text inside that one block, or the reply as it is; it never finds a document inside other text, so a reply with
two blocks or text beside its block is read as it is, and its parser refuses it as before."""

from __future__ import annotations

import re
from typing import Any

_JSON_FENCE = re.compile(r"```(?:json)?[ \t]*\n(.*?)\n?[ \t]*```", re.S | re.I)


def json_text(raw: Any) -> Any:
    """``raw`` without the one fenced block around it, when it is exactly one ```json (or bare ```) block; else
    ``raw`` unchanged (a non-string too)."""
    if not isinstance(raw, str):
        return raw
    body = raw.strip()
    fenced = _JSON_FENCE.fullmatch(body)
    return fenced.group(1) if fenced and "```" not in fenced.group(1) else raw
