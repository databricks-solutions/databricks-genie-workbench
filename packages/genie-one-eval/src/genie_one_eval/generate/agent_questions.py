"""A hand-off cell's question (F-079 1.6b, 2026-11-13 06:30; benchmark 1.18 GoldenRoute.agent).

The agent's own questions come first. ``handoff_question`` reads the agent's serialized space as the app service
principal, the job's run_as: reading a space's definition needs Can Edit, which the app service principal holds on
the agents a scope reads, while the evaluation identity holds Can Run only and asks. Its first sample
question is asked, else its first benchmark question, each in file order and each one usable question (one line,
at most ``MAX_QUESTION`` characters); the source and its question ID are kept as the item's provenance.

When the space can't be read, or holds no usable question, one ``handoff_question@1`` call writes the question from
the agent's title and description, and the reason is kept as a class: ``read_error:<ErrorClass>`` (the shared
allow-list's class, or ``SerializedSpaceUnreadable`` for a space off its shape) or ``no_agent_questions``. When the
app service principal couldn't read the space at all, the title and description are read as the evaluation identity,
which can see every agent it asks. The call's payload is the title and description only. A question no call can
write raises ``QuestionUnwritten`` with a lower_snake reason: the cell is excluded, never asked.

The title and description are also the agent's context text, which qualify's ``leaks_context`` reads (benchmark
1.18 §4). Nothing here stores or logs workspace text but the question asked.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Callable

from genie_one_eval.contracts.benchmark import NO_AGENT_QUESTIONS
from genie_one_eval.generate.phrase import MAX_QUESTION, PhraseError, _question
from genie_one_eval.generate.qualify_checks import error_class
from genie_one_eval.generate.route import QuestionUnwritten
from genie_one_eval.recommend.firewall import normalize
from genie_one_eval.scorers.prompts import GraderPrompt

HANDOFF_QUESTION_V1 = GraderPrompt(
    "handoff_question",
    1,
    "You write one question a business user would ask a data assistant, for a specialist assistant to answer.\n"
    "You get one JSON object: the specialist's title and its description.\n"
    "Write one natural question, in a business user's words, that this specialist answers from its own data. "
    "The question has one reading, never states or guesses a result value, and never copies a sentence of the "
    "title or description.\n"
    'Reply with one JSON object and nothing else: {"question": "the question"}.',
)
UNREADABLE = "SerializedSpaceUnreadable"
# The agent's question ID is kept in Provenance.source, so its shape is checked first (review B P3-4): letters,
# digits, "_" and "-", at most 64. An ID of any other shape makes its entry unusable, as a multi-line one is.
QUESTION_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


class SerializedSpaceUnreadable(ValueError):
    """A serialized space that isn't text holding the sections it's read from, in their shape."""


@dataclass(frozen=True)
class HandoffQuestion:
    """The question a hand-off cell asks, where it came from (benchmark 1.18), and the agent's context text."""

    question: str
    source: str  # agent_sample, agent_benchmark or model_written
    fallback: str | None  # null exactly when the question is the agent's own
    source_ref: str | None  # Provenance.source: <source>:<agent_id>/<question id>; None when model-written
    context: str  # the title and description, one line each: leaks_context's text, never stored


def own_questions(serialized: Any) -> list[tuple[str, str, str]]:
    """``(source, question_id, question)`` for each usable sample question, then each usable benchmark question, in
    file order. ``SerializedSpaceUnreadable`` when the text or a section read is off its shape."""
    if not isinstance(serialized, str):
        raise SerializedSpaceUnreadable()
    try:
        doc = json.loads(serialized)
    except (ValueError, RecursionError):
        raise SerializedSpaceUnreadable() from None
    if not isinstance(doc, dict):
        raise SerializedSpaceUnreadable()
    config, benchmarks = _section(doc, "config"), _section(doc, "benchmarks")
    return [*_usable(config.get("sample_questions"), "agent_sample"),
            *_usable(benchmarks.get("questions"), "agent_benchmark")]


def _section(doc: dict, name: str) -> dict:
    section = doc.get(name)
    if section is None:
        return {}
    if not isinstance(section, dict):
        raise SerializedSpaceUnreadable()
    return section


def _usable(entries: Any, source: str) -> list[tuple[str, str, str]]:
    if entries is None:
        return []
    if not isinstance(entries, list):
        raise SerializedSpaceUnreadable()
    out = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise SerializedSpaceUnreadable()
        question_id, lines = entry.get("id"), entry.get("question")
        if (not isinstance(question_id, str) or not question_id.strip() or not isinstance(lines, list)
                or not all(isinstance(line, str) for line in lines)):
            raise SerializedSpaceUnreadable()
        question = "".join(lines).strip()
        if (QUESTION_ID.fullmatch(question_id.strip()) and normalize(question) and "\n" not in question
                and "\r" not in question and len(question) <= MAX_QUESTION):
            out.append((source, question_id.strip(), question))
    return out


def _text(space: Any) -> tuple[str, str] | None:
    """The space's title and description, or None when its title isn't text."""
    try:
        title, description = space.title, space.description
    except AttributeError:
        return None
    if not isinstance(title, str) or not (description is None or isinstance(description, str)):
        return None
    return title.strip(), (description or "").strip()


def handoff_question(agent_id: str, *, read_space: Callable[[str], Any], read_text: Callable[[str], Any],
                     write: Callable[[GraderPrompt, dict], Any] | None) -> HandoffQuestion:
    """The question ``agent_id``'s hand-off cell asks. ``read_space`` reads the space with its serialized space as
    the app service principal; ``read_text`` reads it without, as the evaluation identity; ``write`` is the phrasing
    completer, None when there's no llm_endpoint."""
    text = None
    try:
        space = read_space(agent_id)
    except Exception as exc:  # noqa: BLE001 - the class only, never the message
        fallback = f"read_error:{error_class(exc)}"
    else:
        try:
            text = _text(space)
            own = own_questions(space.serialized_space)
        except (SerializedSpaceUnreadable, AttributeError):  # AttributeError: a reply that isn't a space
            fallback = f"read_error:{UNREADABLE}"
        else:
            if own and text is not None:
                source, question_id, question = own[0]
                return HandoffQuestion(question, source, None, f"{source}:{agent_id}/{question_id}", _context(text))
            fallback = NO_AGENT_QUESTIONS if text is not None else f"read_error:{UNREADABLE}"
    if text is None:
        try:
            text = _text(read_text(agent_id))
        except Exception:  # noqa: BLE001 - nothing to write it from
            raise QuestionUnwritten("agent_unreadable") from None
    return HandoffQuestion(_written(text, write), "model_written", fallback, None, _context(text) if text else "")


def _context(text: tuple[str, str]) -> str:
    return f"{text[0]}\n{text[1]}"


def agent_context(space: Any) -> str | None:
    """A Genie Agent's context text as generate's gate reads it (benchmark 1.18 §4): its title and description, one line
    each. None when its title isn't text. prepare's run-start contamination check reads it the same way (uc 1.32)."""
    text = _text(space)
    return None if text is None else _context(text)


def _written(text: tuple[str, str] | None, write) -> str:
    if text is None or not text[0]:
        raise QuestionUnwritten("no_agent_text")
    if write is None:
        raise QuestionUnwritten("no_llm_endpoint")
    title, description = text
    try:
        raw = write(HANDOFF_QUESTION_V1, {"title": title, "description": description})
    except Exception:  # noqa: BLE001 - a gateway error or a timeout: the code only
        raise QuestionUnwritten("completer_error") from None
    try:
        return _question(raw)
    except PhraseError as exc:
        raise QuestionUnwritten(exc.args[0]) from None
