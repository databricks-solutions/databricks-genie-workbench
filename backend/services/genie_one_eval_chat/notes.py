"""The panel's notes (request h2-events, ChatTurnRequest.notes): what a button already did, told to the agent.

A note never acts: the button called its REST route itself. The turn checks every note against the store as the
caller first (all or none), and only then links the draft's saved version or a run to the session:
- ``draft_saved``: the draft is read as the caller (another user's draft is not found), and the ref must be a
  question-set file (``question_sets.is_file_ref``);
- ``run_started``: the run must exist (``results.run_progress``);
- api 1.92: ``run_finished``, the run must have that final status (``results.run_progress``);
  ``verdict_recorded``, the caller's current verdict on that answer, read back as them
  (``genie_one_eval_live_ask.read_verdict_for_caller``), must be the note's; ``sources_corrected``, the draft read as
  its owner must have that revision;
- api 1.100: ``draft_opened``, the draft read as its owner, then adopted as the session's draft.
The other kinds only tell the agent. A note that fails is ``BadNote`` naming its index (the route's 422). The
notes' shape is the contract's (``backend.models.ChatNote``, api 1.86), checked before this runs.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from dataclasses import dataclass, field
from typing import Any

from backend.models import ChatNote
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live_ask
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_chat.prompts import SHOWN_ONCE_RULE
from backend.services.genie_one_eval_chat.session import ChatSession
from backend.services.genie_one_eval_settings import load_settings

# chat-3ah : the live card's own events, so the agent knows its state and never
# runs its own script beside it.
LIVE_ASKED_LINE = ("The user pressed Ask on question {question_id}: Genie One is answering it now, in the live card. "
                   "Wait for the answer. Don't ask for the expected answer, and don't tell them to press Ask.")
LIVE_ANSWERED_LINE = ("Genie One has answered question {question_id} in the live card ({status}). The user sees it with "
                      "Right and Wrong: wait for their verdict before you ask them anything about the answer.")


class BadNote(Exception):
    def __init__(self, index: int, why: str):
        super().__init__(f"notes[{index}]: {why}")
        self.index = index
        self.why = why


@dataclass
class Applied:
    lines: list[str] = field(default_factory=list)   # one line per note, for the agent
    events: list[dict] = field(default_factory=list)  # the chat's own events (run_linked)


_FOLLOW_UP_TURN = re.compile(r"\.c[^.]*\.t(\d+)$")  # a live card's turn id: <question>.c<key>.t<turn>


def _remember_follow_up(session: ChatSession, note: ChatNote, read: dict | None) -> None:
    """A live turn after the first is a follow-up of this chat's conversation. Its asked text is kept on
    the session, so add_questions refuses that text as a question of its own."""
    turn = _FOLLOW_UP_TURN.search(note.question_id or "")
    text = str((read or {}).get("question") or "").strip()
    if turn and int(turn.group(1)) >= 2 and text and text not in session.live_follow_ups:
        session.live_follow_ups.append(text)


def _run_id(value: Any) -> str | None:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError):
        return None


async def _check(index: int, note: ChatNote, session: ChatSession, user_token: str, saved_ref: str | None = None) -> Any:
    """The note's check against the store, as the caller; a run's note returns its progress (its status names the
    line). ``saved_ref``: the version this session saved, an earlier note of the same turn's included."""
    settings = load_settings()
    if note.kind == "verdict_recorded":
        # api 1.92: the answer must be one the caller may judge, and the note's verdict their current one on it.
        try:
            current = await asyncio.to_thread(live_ask.read_verdict_for_caller, settings, user_token,
                                              note.observation_ref or "")
        except (live_ask.LiveAskNotFound, live_ask.LiveAskNoTrace, live_ask.LiveAskUnauthorized, ValueError):
            raise BadNote(index, "no such answer") from None
        except Exception:  # noqa: BLE001 - a verdict the store can't read back isn't told
            raise BadNote(index, "verdict not read back") from None
        if current.get("verdict") != note.verdict:
            raise BadNote(index, "not the caller's verdict")
        return None
    if note.kind == "draft_opened":
        # api 1.100: a draft the panel opened (from a benchmark, or for a CSV), read as its owner.
        try:
            return await drafts.read_draft(settings, note.draft_id, session.owner)
        except drafts.DraftError:
            raise BadNote(index, "no such draft") from None
    if note.kind in ("live_asked", "live_answered"):
        # chat-3ah: the answer must be the caller's, by the core's one rule (GET /ask/{ref}'s reader); anyone
        # else's ref, or an unknown one, refuses the note.
        try:
            read = await asyncio.to_thread(live_ask.read_answer_for_caller, settings, user_token, note.observation_ref or "")
        except (live_ask.LiveAskNotFound, live_ask.LiveAskUnauthorized, ValueError):
            raise BadNote(index, "no such answer") from None
        except Exception:  # noqa: BLE001 - an answer the store can't read back isn't told
            raise BadNote(index, "answer not read back") from None
        return read if note.kind == "live_asked" else None  # The asked text, for a follow-up's record
    if note.kind == "draft_edited":
        # api 1.126: the person's own edit, pressed on the agent's card; the draft read as its owner.
        try:
            draft = await drafts.read_draft(settings, note.draft_id, session.owner)
        except drafts.DraftError:
            raise BadNote(index, "no such draft") from None
        if note.revision is None or note.revision > draft.revision:
            raise BadNote(index, "no such revision")
        return draft
    if note.kind == "sources_corrected":
        try:
            draft = await drafts.read_draft(settings, note.draft_id, session.owner)
        except drafts.DraftError:
            raise BadNote(index, "no such draft") from None
        if note.revision is None or note.revision > draft.revision:
            raise BadNote(index, "no such revision")
        return None
    if note.kind == "run_finished":
        run_id = _run_id(note.run_id)
        progress = await asyncio.to_thread(results.run_progress, settings, run_id) if run_id is not None else None
        if progress is None:
            raise BadNote(index, "no such run")
        if getattr(progress, "status", None) != note.status:
            raise BadNote(index, "the run hasn't that status")
        return progress
    if note.kind == "draft_saved":
        try:
            draft = await drafts.read_draft(settings, note.draft_id, session.owner)
        except drafts.DraftError:  # not found, not the caller's, or no Lakebase: never linked
            raise BadNote(index, "no such draft") from None
        if note.revision is None or note.revision > draft.revision:
            raise BadNote(index, "no such revision")
        # A save writes a benchmark version, named by its dataset; a pre-save, a YAML file.
        # chat-3ac (a draft that saves into a benchmark names that benchmark's own dataset.
        target = getattr(draft, "benchmark_id", None)
        if target:
            if not (question_sets.is_benchmark_ref(settings, note.question_set_ref)
                    and question_sets.benchmark_key_of(note.question_set_ref) == target):
                raise BadNote(index, "not this draft's benchmark")
        elif not (question_sets.is_benchmark_ref(settings, note.question_set_ref)
                  or question_sets.is_file_ref(settings, note.question_set_ref)):
            raise BadNote(index, "not a question-set file")
    elif note.kind == "run_started":
        run_id = _run_id(note.run_id)
        progress = await asyncio.to_thread(results.run_progress, settings, run_id) if run_id is not None else None
        if progress is None:
            raise BadNote(index, "no such run")
        # chat-3ac (the run must ask the version this session saved (its question_set_ref).
        if not saved_ref:
            raise BadNote(index, "nothing saved to run")
        detail = await asyncio.to_thread(results.run_detail, settings, run_id)
        asked = {getattr(detail.run, "question_set_ref", None), getattr(detail.run, "dataset_ref", None)} if detail else set()
        if saved_ref not in asked:
            raise BadNote(index, "not a run of the saved version")
        return progress
    return None


async def apply(session: ChatSession, notes: list[ChatNote], *, user_token: str = "") -> Applied:
    """Check every note as the caller (``user_token`` is theirs, for the verdict's read-back), then link and describe
    them; nothing changes if any note fails.

    C3W3: a run is named by its run_id, never left for the agent to find as "the newest run". C3W1: the agent never
    polls a run; the panel follows it and sends run_finished when it ends (api 1.92), which says so with its final
    status."""
    checked = []
    saved_ref = session.saved_ref
    for i, note in enumerate(notes):
        checked.append(await _check(i, note, session, user_token, saved_ref))
        if note.kind == "draft_saved":
            saved_ref = note.question_set_ref  # a save and its run in one turn: the run asks this version
    out = Applied()
    for note, progress in zip(notes, checked):
        if note.kind == "draft_saved":
            session.draft_id, session.saved_revision = note.draft_id, note.revision
            session.saved_ref = note.question_set_ref
            out.lines.append(f"The user saved revision {note.revision} of the draft as a new version of its benchmark.")
        elif note.kind == "run_started":
            run_id = _run_id(note.run_id)
            status = getattr(progress, "status", None)
            if run_id not in session.run_ids:
                session.run_ids.append(run_id)
                out.events.append({"event": "run_linked", "data": {"run_id": run_id}})
                out.lines.append(f"The user started run {run_id} of the saved version; it's {status}. The panel follows "
                                 "it and tells you when it ends, so don't poll for it: read it by this run_id when "
                                 "you're told.")
        elif note.kind == "draft_opened":
            draft = progress  # the draft the check read
            session.draft_id, session.draft_revision = draft.draft_id, draft.revision
            benchmark = getattr(draft, "benchmark_id", None)
            count = len(getattr(draft, "questions", None) or [])
            source = f"from benchmark {benchmark}" if benchmark else "to start a new benchmark"
            out.lines.append(f"The user opened this chat's draft {source}; it holds {count} questions now. Read it with "
                             "read_draft before you change it, and add to it rather than starting another.")
        elif note.kind == "live_asked":
            out.lines.append(LIVE_ASKED_LINE.format(question_id=note.question_id or ""))
            _remember_follow_up(session, note, progress)
        elif note.kind == "live_answered":
            out.lines.append(LIVE_ANSWERED_LINE.format(question_id=note.question_id or "",
                                                       status=getattr(note, "status", None) or "completed"))
        elif note.kind == "draft_edited":
            # The agent's next edit names the revision the person made, so it never meets a stale one.
            session.draft_id, session.draft_revision = note.draft_id, getattr(progress, "revision", note.revision)
            out.lines.append(f"The user changed the draft in the panel (revision {note.revision}). Read it with "
                             "read_draft before you go on.")
        elif note.kind == "run_finished":
            out.lines.append(f"Run {_run_id(note.run_id)} has ended: {note.status}. Read its results by that run_id "
                             "with run_results, and explain them.")
        elif note.kind == "verdict_recorded":
            run_id, question_id, repeat = (note.observation_ref or "::").split(":", 2)
            word = "Right" if note.verdict == "right" else "Wrong"
            # chat-3ah: the verdict's own next step: a Right answer is kept; a Wrong one needs its facts.
            # The card says it was kept; the agent doesn't say it again.
            then = (f" {SHOWN_ONCE_RULE}" if note.verdict == "right" else
                    " Ask what a right answer must contain, then propose those facts with propose_facts.")
            out.lines.append(f"The user judged the answer to question {question_id} (run {run_id}, ask {repeat}) "
                             f"{word}. It's their verdict; never change or repeat it for them.{then}")
        elif note.kind == "sources_corrected":
            out.lines.append(f"The user corrected the expected sources of question {note.question_id} "
                             f"(revision {note.revision} of the draft).")
        elif note.kind == "fact_confirmed":
            out.lines.append(f"The user confirmed an expected fact for question {note.question_id or ''}.")
        elif note.kind == "fix_marked_applied":
            out.lines.append("The user marked a fix applied.")
        elif note.kind == "retest_started":
            out.lines.append("The user started a retest of applied fixes.")
    return out
