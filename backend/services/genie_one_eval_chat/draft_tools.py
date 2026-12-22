"""The agent's draft tools, on the drafts module (``genie_one_eval_drafts``; api 1.86's Draft, DraftEdit and
SavedVersion).

The agent edits the draft only: it creates the caller's draft on the first question, adds, edits and
removes questions, and proposes expected facts for the user to confirm in the panel (C3r). It never sets a fact, and
never judges a fact's kind: the question_set validator does that once, for both faces, when the panel's confirm
edits the draft. Saving and running are the panel's buttons; ``ask_to_save`` and ``ask_to_run`` only ask for them.

Every edit names the revision the agent last saw (``ChatSession.draft_revision``). If the user changed the draft
meanwhile the module refuses it as stale, and the tool says so; it never retries blind.

The module's calls are coroutines on the Lakebase pool, so these tools are too: the runtime runs them on the round's
own loop (contract f's coroutine tools).
"""

from __future__ import annotations

import logging
import re
from typing import Any, Awaitable, Callable

from genie_one_eval.contracts import expected_source_kind
from pydantic import ValidationError

from backend.models import DraftEdit
from backend.services import genie_one_eval_drafts as drafts
from backend.services.genie_one_eval_chat import quoted
from backend.services.genie_one_eval_chat.session import ChatSession
from backend.services.genie_one_eval_settings import load_settings

logger = logging.getLogger(__name__)

DRAFT_NAME = "Chat questions"
MAX_QUESTIONS_PER_CALL = 20
# More than this many questions in one add is a card the person presses.
BULK_ADD_MAX = 5
CONFIRM_MESSAGE = ("Shown to the user as a card with its button; nothing changes until they press it. Don't say it's "
                   "done: the panel tells you when they press it.")

_QID = {"type": "string", "description": "A question's id in the draft, as read_draft gives it."}
# A conversation holds no expectations of its own; each turn holds its own. A turn is named by
# its number, as read_draft gives it, and written through the drafts core's per-turn edit (api 1.204).
_TURN = {"type": "integer", "minimum": 1,
         "description": "For a conversation: the turn whose expectations this sets, by its number as read_draft gives "
                        "it. A conversation holds no expectations of its own, only its turns'. Leave out for a single "
                        "question."}

TOOL_DEFINITIONS: list[dict] = [
    {"type": "function", "function": {
        "name": "read_draft",
        "description": "This chat's draft question set: its questions with their expected answers, confirmed "
                       "expected facts, sources and tools, and its revision. A conversation lists its goal and its "
                       "turns, each with its own question, expected answer, facts, sources, tools and grade: a "
                       "conversation's expectations are its turns'. None until the first question is added.",
        "parameters": {"type": "object", "properties": {}},
    }},
    {"type": "function", "function": {
        "name": "add_questions",
        "description": "Add questions to this chat's draft (created on the first one), each with the answer the user "
                       "expects, in words. Facts come separately: propose them with propose_facts. Not for a follow-up "
                       "to an answer Genie One gave in this chat: that is the next turn of its conversation, asked in "
                       "the card's follow-up box.",
        "parameters": {"type": "object", "properties": {"questions": {
            "type": "array", "minItems": 1, "maxItems": MAX_QUESTIONS_PER_CALL,
            "items": {"type": "object", "properties": {
                "question": {"type": "string", "description": "The question, as a user would ask Genie One."},
                "expected_answer": {"type": "string", "description": "The right answer, in words. It's graded: a judge "
                                                                    "compares Genie One's answer with it."},
            }, "required": ["question"]},
        }}, "required": ["questions"]},
    }},
    {"type": "function", "function": {
        "name": "edit_question",
        "description": "Change a draft question's wording or its expected answer. For a conversation, name the turn "
                       "whose expected answer it changes; a turn's question stays as it was asked.",
        "parameters": {"type": "object", "properties": {
            "question_id": _QID,
            "turn": _TURN,
            "question": {"type": "string"},
            "expected_answer": {"type": ["string", "null"]},
        }, "required": ["question_id"]},
    }},
    {"type": "function", "function": {
        "name": "remove_question",
        "description": "Offer the user a card to remove a question from the draft: the user presses Remove; nothing is "
                       "removed until they do.",
        "parameters": {"type": "object", "properties": {"question_id": _QID}, "required": ["question_id"]},
    }},
    {"type": "function", "function": {
        "name": "propose_facts",
        "description": "Propose the facts a right answer must contain, for the user to confirm one by one in the "
                       "panel. Only numbers and exact quoted values can be checked; say so if a fact isn't one.",
        "parameters": {"type": "object", "properties": {
            "question_id": _QID,
            "facts": {"type": "array", "minItems": 1, "maxItems": 10, "items": {"type": "string"}},
        }, "required": ["question_id", "facts"]},
    }},
    {"type": "function", "function": {
        "name": "ask_to_save",
        "description": "Ask the user to press Save, which makes the draft an immutable question-set version.",
        "parameters": {"type": "object", "properties": {}},
    }},
    {"type": "function", "function": {
        "name": "ask_to_run",
        "description": "Ask the user to press Run, which evaluates the saved version with Genie One.",
        "parameters": {"type": "object", "properties": {}},
    }},
    {"type": "function", "function": {
        "name": "set_expected_sources",
        "description": "Record the assets the user picked as a question's expected sources (they replace its "
                       "current ones), in one draft edit. For a conversation, name the turn they're for: a "
                       "conversation's expected sources are its turns'. Use only assets suggest_sources gave you, with "
                       "their kind.",
        "parameters": {"type": "object", "properties": {
            "question_id": _QID,
            "turn": _TURN,
            "sources": {"type": "array", "minItems": 1, "maxItems": 10, "items": {"type": "object", "properties": {
                "asset_kind": {"type": "string", "description": "The asset's kind, as suggest_sources gave it."},
                "ref": {"type": "string", "description": "The asset's ref, as suggest_sources gave it."},
                "name": {"type": "string", "description": "The asset's name, as suggest_sources gave it: the panel "
                                                          "shows it in place of the ref."},
            }, "required": ["asset_kind", "ref"]}},
        }, "required": ["question_id", "sources"]},
    }},
    {"type": "function", "function": {
        "name": "set_expected_tools",
        "description": "Record the tools a right answer to a question must use (TL1), as the user named them: they "
                       "replace the question's current ones, in one draft edit; an empty list clears them. A tool or "
                       "skill is named by its tool name, an MCP server by its service name. For a conversation, name "
                       "the turn: each turn has its own tools.",
        "parameters": {"type": "object", "properties": {
            "question_id": _QID,
            "turn": {"type": "integer", "minimum": 1, "maximum": 20,
                     "description": "A conversation's turn (1 to its count) whose tools these are; leave out for a "
                                    "single question."},
            "tools": {"type": "array", "maxItems": 20, "items": {"type": "object", "properties": {
                "name": {"type": "string", "description": "The tool's name as Genie One's trace records it."},
                "kind": {"type": "string", "enum": ["mcp", "skill", "tool"]},
                "display_name": {"type": "string", "description": "A name for people, shown in place of name."},
            }, "required": ["name", "kind"]}},
        }, "required": ["question_id", "tools"]},
    }},
    {"type": "function", "function": {
        "name": "offer_try",
        "description": "Put a card under your message where the user can see Genie One answer one of the draft's "
                       "questions now, as them. The user presses Ask, then judges the answer and corrects the "
                       "question with the card's own buttons; you never do either.",
        "parameters": {"type": "object", "properties": {"question_id": _QID}, "required": ["question_id"]},
    }},
]

WRITE_TOOLS = frozenset({"add_questions", "edit_question", "remove_question", "set_expected_sources",
                         "set_expected_tools"})


class _Refusal(Exception):
    def __init__(self, error: str, message: str, **extra: Any):
        self.out = {"error": error, **extra, "message": message}


async def _call(fn: Callable[..., Awaitable[Any]], *args):
    """One drafts-module call, its refusals in words; any other failure by class only."""
    try:
        return await fn(load_settings(), *args)
    except drafts.DraftNotFound:
        raise _Refusal("not_found", "There's no such draft.") from None
    except drafts.StaleRevision:
        raise _Refusal("stale_revision",
                       "The draft changed since you last read it (the user may have edited it). Read it again.") from None
    except drafts.DraftInvalid as exc:
        raise _Refusal("invalid", f"The draft refused {exc.field}.", field=exc.field) from None
    except drafts.DraftsUnavailable:
        # This install has no Lakebase. Waiting never clears it, so it's lasting: the agent
        # says what an admin does and never offers to try again.
        raise _Refusal("unavailable", "Drafts can't be saved: this install has no Lakebase database. An admin adds one "
                                      "by rerunning the install with Lakebase; Setup and access shows how.",
                       lasting=True) from None
    except drafts.DraftError as exc:  # 403 no caller, 502 the volume: the module's detail names no value
        raise _Refusal("refused", exc.detail, status=exc.status) from None
    except Exception as exc:  # noqa: BLE001 - the class only, as the router reports it
        logger.warning("Genie One Eval chat: a draft call failed (%s)", type(exc).__name__)
        raise _Refusal("upstream", f"The draft call failed: {type(exc).__name__}") from None


def _sources(item) -> list[dict]:
    return [{"kind": src.kind, "ref": src.ref, **({"name": src.name} if src.name else {})}
            for src in item.expected_sources or []]


def _tools(item) -> list[dict]:
    return [{"name": t.name, "kind": t.kind, **({"display_name": t.display_name} if t.display_name else {})}
            for t in getattr(item, "expected_tools", None) or []]


def _verdict(turn) -> str | None:
    """A turn's grade as the drafts core keeps it: a Wrong waits for facts; a Right names who graded it; else none."""
    if turn.needs_facts:
        return "wrong"
    return "right" if turn.graded_by else None


def _turn_view(turn) -> dict:
    return {"turn": turn.turn, "question": turn.question, "expected_answer": turn.expected_answer,
            "expected_facts": list(turn.expected_facts or []), "expected_sources": _sources(turn),
            "expected_tools": _tools(turn), "graded_by": turn.graded_by, "verdict": _verdict(turn)}


def _view(draft) -> dict:
    return {"draft_id": draft.draft_id, "name": draft.name, "revision": draft.revision, "questions": [
        {"id": q.id, "question": q.question, "expected_answer": q.expected_answer,
         "expected_facts": list(q.expected_facts or []),
         "expected_sources": _sources(q),
         # TL1 (api 1.112): the tools a right answer uses, listed only when the question has any.
         **({"expected_tools": _tools(q)} if getattr(q, "expected_tools", None) else {}),
         # A conversation's expectations are its turns'; its goal is the item's.
         **({"goal": q.goal} if getattr(q, "goal", None) else {}),
         **({"turns": [_turn_view(t) for t in q.turns]} if getattr(q, "turns", None) else {})}
        for q in draft.questions]}


def _written(draft) -> dict:
    return {"draft": _view(draft), "changed": {"draft_id": draft.draft_id, "revision": draft.revision}}


def _saw(session: ChatSession, draft):
    """The agent has now seen this revision: its next edit names it."""
    session.draft_id, session.draft_revision = draft.draft_id, draft.revision
    return draft


async def _read(session: ChatSession):
    if not session.draft_id:
        return None
    return _saw(session, await _call(drafts.read_draft, session.draft_id, session.owner))


async def _edit(session: ChatSession, edits: list[dict]):
    typed = []
    for i, e in enumerate(edits):
        try:
            typed.append(DraftEdit.model_validate(e))
        except ValidationError as exc:  # the contract's shape (an id's pattern, an empty question), named
            loc = ".".join(str(p) for p in exc.errors()[0]["loc"])
            field = f"edits[{i}].{loc}"
            raise _Refusal("invalid", f"The draft refused {field}.", field=field) from None
    return _saw(session, await _call(drafts.edit_draft, session.draft_id, session.draft_revision, typed,
                                     session.owner))


def _next_ids(taken: set[str], n: int) -> list[str]:
    nums = [int(m.group(1)) for t in taken if (m := re.fullmatch(r"q(\d+)", t))]
    start = max(nums, default=0) + 1
    return [f"q{start + i}" for i in range(n)]


async def _read_draft(args: dict, session: ChatSession) -> dict:
    draft = await _read(session)
    return {"draft": None if draft is None else _view(draft)}


async def _add_questions(args: dict, session: ChatSession) -> dict:
    asked = [q for q in args.get("questions") or [] if isinstance(q, dict) and str(q.get("question", "")).strip()]
    if not asked:
        raise _Refusal("nothing_to_add", "Give at least one question.")
    asked = asked[:MAX_QUESTIONS_PER_CALL]
    # A live follow-up's text is a turn of its conversation, never a question of its own: refused in
    # words, before anything is added or offered.
    follow_ups = {_text_key(t) for t in session.live_follow_ups}
    if any(_text_key(str(q["question"])) in follow_ups for q in asked):
        raise _Refusal("live_follow_up", "One of these is a follow-up Genie One answered in this chat. A follow-up is the "
                                         "next turn of that conversation, attached to its question, not a question of its "
                                         "own. Leave it out; add only the other questions.")
    if len(asked) > BULK_ADD_MAX:
        # Many at once is the person's: a card lists them, with Add, and the panel's
        # edit route adds them when they press it. Nothing is added here; a chat with no draft yet gets its (empty)
        # draft, so the panel holds the draft the card adds to.
        out: dict[str, Any] = {}
        if not session.draft_id:
            draft = _saw(session, await _call(drafts.create_draft, session.owner, DRAFT_NAME))
            out["changed"] = {"draft_id": draft.draft_id, "revision": draft.revision}
        return {**out, "confirm": {"action": "add_questions", "draft_id": session.draft_id, "questions": [
            {"question": str(q["question"]).strip(), **({"expected_answer": str(q["expected_answer"])} if q.get("expected_answer") else {})}
            for q in asked]}, "message": CONFIRM_MESSAGE}
    if not session.draft_id:
        draft = _saw(session, await _call(drafts.create_draft, session.owner, DRAFT_NAME))
        taken: set[str] = {q.id for q in draft.questions}
    else:
        taken = {q.id for q in (await _read(session)).questions}
    edits = []
    for qid, q in zip(_next_ids(taken, len(asked)), asked):
        edit = {"op": "add", "question_id": qid, "question": str(q["question"]).strip()}
        if q.get("expected_answer"):
            edit["expected_answer"] = str(q["expected_answer"])
        edits.append(edit)
    out = _written(await _edit(session, edits))
    # chat-3t (the demo walk's step A2): the first new question's live card comes with the add, so a typed question
    # streams its answer next, before any sources search. Nothing is asked until the user presses Ask on it.
    if "error" not in out and edits and session.draft_id:
        first = edits[0]
        out["offered"] = {"action": "try_question", "draft_id": session.draft_id, "question_id": first["question_id"],
                          "question": first["question"]}
    return out


async def _edit_question(args: dict, session: ChatSession) -> dict:
    edit: dict[str, Any] = {"op": "edit", "question_id": str(args.get("question_id", ""))}
    for key in ("question", "expected_answer"):
        if key in args:
            edit[key] = args[key]
    if len(edit) == 2:
        raise _Refusal("nothing_to_change", "Name what to change: the question or its expected answer.")
    _need_draft(session)
    if args.get("turn") is not None:  # A conversation's turn, through the core's per-turn edit
        edit["turn"] = await _turn_of(args, session, edit["question_id"])
    return _written(await _edit(session, [edit]))


async def _turn_of(args: dict, session: ChatSession, qid: str) -> int:
    """The turn an edit names, checked against the draft: the question must be a conversation holding
    that turn. The drafts core's per-turn edit (op edit with turn, api 1.204) writes it; no second writer."""
    try:
        turn = int(args.get("turn"))
    except (TypeError, ValueError):
        raise _Refusal("no_such_turn", "Name the turn by its number, as read_draft gives it.") from None
    draft = await _read(session)
    question = next((q for q in draft.questions if q.id == qid), None) if draft else None
    if question is None:
        raise _Refusal("no_such_question", "The draft has no such question; read it first.")
    turns = [t.turn for t in getattr(question, "turns", None) or []]
    if turn not in turns:
        raise _Refusal("no_such_turn", "That question has no such turn; read the draft for its turns." if turns else
                       "That is a single question, with no turns: leave the turn out.")
    return turn


async def _remove_question(args: dict, session: ChatSession) -> dict:
    """A removal is the person's: the agent offers a card with Remove, and the panel's
    edit route removes it when they press it. Nothing is removed here."""
    _need_draft(session)
    qid = str(args.get("question_id", ""))
    draft = await _read(session)
    question = next((q for q in draft.questions if q.id == qid), None) if draft else None
    if question is None:
        raise _Refusal("no_such_question", "The draft has no such question; read it first.")
    return {"confirm": {"action": "remove_question", "draft_id": session.draft_id, "question_id": qid,
                        "question": question.question},
            "message": CONFIRM_MESSAGE}


async def _propose_facts(args: dict, session: ChatSession) -> dict:
    qid = str(args.get("question_id", ""))
    facts = [str(f) for f in args.get("facts") or [] if str(f).strip()]
    draft = await _read(session)
    if draft is None or qid not in {q.id for q in draft.questions}:
        raise _Refusal("no_such_question", "The draft has no such question; read it first.")
    return {"question_id": qid, "proposed": facts, "message": "Shown to the user, who confirms each fact in the panel."}


async def _set_expected_tools(args: dict, session: ChatSession) -> dict:
    """TL1 (api 1.112): the tools a right answer must use, as the user named them, in one draft edit; the list replaces
    the question's, and an empty one clears it. Each name's shape is the contract's (DraftTool), checked by the edit."""
    _need_draft(session)
    qid = str(args.get("question_id", ""))
    tools: list[dict] = []
    for raw in args.get("tools") or []:
        item = raw if isinstance(raw, dict) else {}
        name, kind = str(item.get("name") or "").strip(), str(item.get("kind") or "")
        if kind not in ("mcp", "skill", "tool") or not name:
            raise _Refusal("not_a_tool", "Each tool needs its name and a kind: mcp, skill or tool.")
        if any(t["name"] == name and t["kind"] == kind for t in tools):
            continue
        shown = str(item.get("display_name") or "").strip()
        tools.append({"name": name, "kind": kind, **({"display_name": shown} if shown else {})})
    # api 1.230: a conversation's tools are its turns'; the write names the turn (1 to its count), and the drafts
    # core's per-turn edit checks it. A single question's are its own.
    turn = args.get("turn")
    if turn is None:
        _single(await _read(session), qid, "Name the turn whose tools to set: each turn has its own.")
        return _written(await _edit(session, [{"op": "edit", "question_id": qid, "expected_tools": tools}]))
    if not isinstance(turn, int) or isinstance(turn, bool) or turn < 1:
        raise _Refusal("not_a_turn", "A turn is a whole number from 1.")
    return _written(await _edit(session, [{"op": "edit", "question_id": qid, "turn": turn, "expected_tools": tools}]))


async def _set_expected_sources(args: dict, session: ChatSession) -> dict:
    """CD2 (sources first): the assets the user picked for a question, as its expected sources, in one draft edit.
    Each asset's kind becomes its expected-source kind through the core's public mapping; one that maps to
    none is refused before any call."""
    _need_draft(session)
    qid = str(args.get("question_id", ""))
    sources = []
    for raw in args.get("sources") or []:
        item = raw if isinstance(raw, dict) else {}
        asset_kind, ref = str(item.get("asset_kind") or ""), str(item.get("ref") or "").strip()
        kind = expected_source_kind(asset_kind)
        if kind is None or not ref:
            raise _Refusal("not_a_source", f"A {asset_kind or 'blank'} asset can't be an expected source; "
                                           "pick tables, views, metric views or Genie Agents from suggest_sources.")
        if any(s["kind"] == kind and s["ref"] == ref for s in sources):
            continue
        # api 1.108: the asset's name rides along for display; the ref stays its identity.
        name = str(item.get("name") or "").strip()
        sources.append({"kind": kind, "ref": ref, **({"name": name} if name else {})})
    edit: dict[str, Any] = {"op": "edit", "question_id": qid}
    if args.get("turn") is not None:  # A conversation's turn, through the core's per-turn edit
        edit["turn"] = await _turn_of(args, session, qid)
    else:
        _single(await _read(session), qid, "Its expected sources are its turns': name the turn they're for.")
    return _written(await _edit(session, [{**edit, "expected_sources": sources}]))


def _single(draft, qid: str, conversation_says: str) -> None:
    """The question an item-level write names: in the draft, and a single question. A conversation holds
    no expectations of its own, so a write to its own fields is refused, saying where they are."""
    question = next((q for q in draft.questions if q.id == qid), None) if draft is not None else None
    if question is None:
        raise _Refusal("no_such_question", "The draft has no such question; read it first.")
    if getattr(question, "turns", None):
        raise _Refusal("conversation", f"That question is a conversation. {conversation_says}")


async def _offer_try(args: dict, session: ChatSession) -> dict:
    """The live card for one of the draft's questions, under the agent's message. The tool asks nothing:
    the card says Genie One answers as the user (C2r), and the user presses Ask."""
    _need_draft(session)
    qid = str(args.get("question_id", ""))
    draft = await _read(session)
    q = next((q for q in draft.questions if q.id == qid), None) if draft is not None else None
    if q is None:
        raise _Refusal("no_such_question", "The draft has no such question; read it first.")
    return {"offered": {"action": "try_question", "draft_id": draft.draft_id, "question_id": qid, "question": q.question},
            "message": "Shown to the user as a card under your message; the user presses Ask, or not. You never ask "
                       "Genie One yourself, and never judge its answer."}


async def _ask_to_save(args: dict, session: ChatSession) -> dict:
    draft = await _read(session)
    if draft is None or not draft.questions:
        raise _Refusal("empty", "The draft has no questions yet.")
    return {"confirm": {"action": "save", "draft_id": draft.draft_id, "revision": draft.revision,
                        "question_set_ref": None}}


async def _ask_to_run(args: dict, session: ChatSession) -> dict:
    if not (session.draft_id and session.saved_ref and session.saved_revision):
        raise _Refusal("not_saved", "Nothing is saved yet; ask the user to save the draft first.")
    out: dict[str, Any] = {"confirm": {"action": "run", "draft_id": session.draft_id,
                                       "revision": session.saved_revision, "question_set_ref": session.saved_ref}}
    if session.draft_revision and session.draft_revision > session.saved_revision:
        out["note"] = "The draft has changed since it was saved; this runs the saved version."
    return out


def _text_key(text: str) -> str:
    """A question's text as compared with a live follow-up's: spacing and case don't make it another question."""
    return " ".join(str(text).split()).casefold()


def _need_draft(session: ChatSession) -> None:
    if not session.draft_id:
        raise _Refusal("no_draft", "There's no draft yet; add a question first.")


_TOOLS: dict[str, Callable[[dict, ChatSession], Awaitable[dict]]] = {
    "read_draft": _read_draft,
    "add_questions": _add_questions,
    "edit_question": _edit_question,
    "remove_question": _remove_question,
    "propose_facts": _propose_facts,
    "ask_to_save": _ask_to_save,
    "ask_to_run": _ask_to_run,
    "offer_try": _offer_try,
    "set_expected_sources": _set_expected_sources,
    "set_expected_tools": _set_expected_tools,
}


async def run(name: str, args: dict, session: ChatSession) -> dict:
    """One draft tool call's result for the LLM; a refusal is ``{"error", ..., "message"}``."""
    tool = _TOOLS.get(name)
    if tool is None:
        return {"error": "unknown_tool", "message": f"There's no tool {name}."}
    try:
        out = await tool(args if isinstance(args, dict) else {}, session)
    except _Refusal as refusal:
        return refusal.out
    # A draft's questions and answers (a CSV's cells among them) are quoted data.
    return quoted.label(out, quoted.DRAFT) if isinstance(out.get("draft"), dict) else out
