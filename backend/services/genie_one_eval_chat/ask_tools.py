"""How the agent asks. It never ends a turn on a bare question. ``offer_choices``
gives the user choices to click (the panel shows them as chips; free text is always open) and ends the turn, so the
user answers. ``suggest_sources`` reads the assets the caller can pick, through the scope picker's own reader
(``genie_one_eval_scopes.list_assets_by_kind``, as the caller, as ``GET /scopes/assets`` does), so the agent can ask which
tables, metric views, Genie Agents or dashboards should answer a question. Neither writes.

A picked asset is recorded as an expected source with draft_tools' ``set_expected_sources``, through the core's public
mapping (``genie_one_eval.contracts.expected_source_kind``), so ``suggest_sources`` offers only assets that
mapping takes. It's offered while the sources-first part is on (``prompts.SOURCES_FIRST``).
"""

from __future__ import annotations

import logging
import re
from typing import Any, Callable

from genie_one_eval.contracts import ASSET_SOURCE_KIND, expected_source_kind

from backend.services import genie_one_eval_scopes as scopes
from backend.services.genie_one_eval_chat.session import ChatSession
from backend.services.genie_one_eval_settings import load_settings

logger = logging.getLogger(__name__)

MIN_CHOICES, MAX_CHOICES = 2, 6
MAX_CHOICE_CHARS = 80
MAX_SUGGESTIONS = 8
# The picker's kinds an expected source can come from: the public mapping's (contracts.ASSET_SOURCE_KIND).
SOURCE_ASSET_KINDS = tuple(ASSET_SOURCE_KIND)

OFFER_CHOICES: dict = {"type": "function", "function": {
    "name": "offer_choices",
    "description": "End your turn with choices for the user to click (2 to 6 short answers to the question you just "
                   "asked; the user can always type their own instead). Call it whenever your message asks the user "
                   "something.",
    "parameters": {"type": "object", "properties": {
        "question": {"type": "string", "description": "One line, shown above the choices: what you're asking the user "
                                                      "to choose, and why, from what you found (\"Which Genie Agent "
                                                      "should answer this? I found 3.\")."},
        "options": {
            "type": "array", "minItems": MIN_CHOICES, "maxItems": MAX_CHOICES,
            "items": {"type": "string", "description": "One choice, in the user's words, a few words long."},
        },
    }, "required": ["question", "options"]},
}}

MAX_QUESTION_CHARS = 160

SUGGEST_SOURCES: dict = {"type": "function", "function": {
    "name": "suggest_sources",
    "description": "Assets the user can pick as a question's expected sources: the tables, views, metric views and "
                   "Genie Agents they can see. When the user names a catalog, schema or asset (main, main.sales, "
                   "main.sales.orders), pass it as ref, exactly as they typed it, never split into words: a catalog "
                   "gives its schemas to look into, a schema its tables, views and metric views, and a full name that "
                   "asset. Otherwise search names with q, one word from the question. Offer the best few as choices, "
                   "then record the user's pick with set_expected_sources.",
    "parameters": {"type": "object", "properties": {
        "ref": {"type": "string", "description": "A catalog, catalog.schema or catalog.schema.asset name the user "
                                                 "typed, exactly as typed."},
        "q": {"type": "string", "description": "One word to search asset names for, from the question."},
        "kind": {"type": "string", "enum": list(SOURCE_ASSET_KINDS), "description": "One kind only; omit for all."},
    }},
}}


def definitions(sources_first: bool) -> list[dict]:
    return [OFFER_CHOICES, SUGGEST_SOURCES] if sources_first else [OFFER_CHOICES]


class _Refusal(Exception):
    def __init__(self, error: str, message: str):
        self.out = {"error": error, "message": message}


def _choice(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= MAX_CHOICE_CHARS else text[:MAX_CHOICE_CHARS - 1] + "…"


def _offer_choices(args: dict, session: ChatSession) -> dict:
    seen: set[str] = set()
    offered: list[str] = []
    for raw in args.get("options") or []:
        text = _choice(str(raw)) if raw is not None else ""
        if text and text.lower() not in seen:
            seen.add(text.lower())
            offered.append(text)
    if len(offered) < MIN_CHOICES:
        raise _Refusal("too_few_choices", f"Offer at least {MIN_CHOICES} different choices.")
    out: dict = {"offered": offered[:MAX_CHOICES]}
# The human's walk (chat-3n): choices with no line saying why felt stuck; the panel shows this line above them.
    question = " ".join(str(args.get("question") or "").split())
    if question:
        out["question"] = question if len(question) <= MAX_QUESTION_CHARS else question[:MAX_QUESTION_CHARS - 1] + "…"
    return out


_REF_PART = re.compile(r"^[A-Za-z0-9_-]+$")


def _ref(raw: Any) -> list[str] | None:
    """A catalog, schema or asset the user named, as typed: its dot-separated parts (backticks dropped), or None
    when it isn't one (a part blank or with spaces, or more than three)."""
    text = str(raw or "").strip().replace("`", "")
    if not text:
        return None
    parts = text.split(".")
    if len(parts) > 3 or not all(_REF_PART.match(p) for p in parts):
        raise _Refusal("bad_ref", "ref is a catalog, catalog.schema or catalog.schema.asset name, exactly as typed.")
    return parts


def _suggest_sources(args: dict, session: ChatSession) -> dict:
    ref = _ref(args.get("ref"))
    q = str(args.get("q") or "").strip()[:200] or None
    if ref is None and q is None:
        raise _Refusal("nothing_to_search", "Give the name the user typed as ref, or a word from the question as q.")
    kind = args.get("kind") or None
    if kind is not None and kind not in SOURCE_ASSET_KINDS:
        raise _Refusal("bad_kind", f"kind is one of {', '.join(SOURCE_ASSET_KINDS)}, or omitted.")
    # CW7, through the scope picker's own reader (api 1.36): a catalog lists its schemas and a schema its data assets
    # (``under``); a full asset ref is found by name (``q`` matches the dotted ref).
    under = ".".join(ref) if ref is not None and len(ref) < 3 else None
    if ref is not None and len(ref) == 3:
        q = ".".join(ref)
    try:
        listing = scopes.list_assets_by_kind(load_settings(), kind, q, MAX_SUGGESTIONS, under, session.owner)
    except Exception as exc:  # noqa: BLE001 - the class only, as the router reports it
        logger.warning("Genie One Eval chat: suggesting sources failed (%s)", type(exc).__name__)
        raise _Refusal("upstream", f"Suggesting sources failed: {type(exc).__name__}") from None
    # Only an asset a question can expect, with the expected-source kind it becomes (request r's public mapping).
    options = [o for o in getattr(listing, "options", None) or [] if expected_source_kind(o.kind) is not None]
    out: dict[str, Any] = {"assets": [{"kind": o.kind, "ref": o.ref, "name": o.name, "source_kind": expected_source_kind(o.kind)}
                                      for o in options[:MAX_SUGGESTIONS]]}
    if under is not None and len(ref or []) == 1:
        # A catalog's schemas: places to look into (suggest_sources with that schema's ref), never expected sources.
        out["schemas"] = [{"ref": o.ref, "name": o.name} for o in getattr(listing, "options", None) or [] if o.kind == "schema"]
    if getattr(listing, "unlisted", None):
        out["unlisted"] = list(listing.unlisted)
    return out


_TOOLS: dict[str, Callable[[dict, ChatSession], dict]] = {
    "offer_choices": _offer_choices,
    "suggest_sources": _suggest_sources,
}
NAMES = frozenset(_TOOLS)


def run(name: str, args: dict, session: ChatSession) -> dict:
    """One ask tool's result for the LLM; a refusal is ``{"error", "message"}``."""
    tool = _TOOLS.get(name)
    if tool is None:
        return {"error": "unknown_tool", "message": f"There's no tool {name}."}
    try:
        return tool(args if isinstance(args, dict) else {}, session)
    except _Refusal as refusal:
        return refusal.out
