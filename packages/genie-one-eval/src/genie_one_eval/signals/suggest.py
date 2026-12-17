"""Draft suggested questions from production (lanes/contracts/requirements-f102.md R-05).

Production questions per domain (from Genie Agent conversation lists; audit rows carry no question
text) are counted by canonical form over the window. The most frequent become draft suggestions,
each with its domain and frequency. A suggestion is never written to a question set file or table:
this module returns values and writes nothing (R-53, R-24).

Fail closed: a question is upstream text. It is dropped, with a reason and never with its text, when
it is malformed, outside the window, in a domain not asked for, or holds a secret, a principal or a
raw data value (R-26; the patterns are Proposed, so a false drop loses a suggestion and never leaks).
It's also dropped when it appears word for word in the context it would test (``leaks_context``,
PRD-F2.3). The reasons of every unreadable signal passed in are shown on the result. Nothing is
logged.

Review r1, fail closed by design:
- R2, one bounded normalisation before every check: percent-decoded, HTML-unescaped and NFKC'd once,
  and whitespace around ``:`` and ``=`` collapsed. A question whose decoded form differs from what was
  written (beyond spacing) is refused as ``ambiguous_encoding``, never classified; so is one with a token
  shaped like an encoding, by shape alone and never decoded (round 3): 8+ base64-alphabet characters and
  nothing else, with a digit and a letter, or a base64 quantum ending in ``=`` or ``==``. Round 4 (the lead,
  past the cap): read as written, before ``=`` is collapsed, so a bare ``=``, ``==``, ``<=``, ``>=`` or ``!=``
  never counts as padding. Round 5 (the lead's design fix): the shape test reads every maximal run of the base64
  alphabet, not whitespace tokens, so an encoding joined by a comma or an apostrophe is read on its own.
- R1, protected values: every non-empty principal and data value passed in protects each of its
  whole-word tokens of 2 or more characters, case-folded ("Contoso" for "Contoso Ltd", "Owner" for "Drift
  Owner"); a question holding one as a whole word is dropped. Architect may refine this partial policy.
- R3, context: a domain gets suggestions only when its context was read (``ContextRead`` ``read``, or
  ``confirmed_empty``, read and holding nothing). An absent or failed context gives that domain none, with
  reason ``context_unavailable``; so does a ``texts`` that isn't a tuple or list of str (round 3), validated
  and materialised once, the same tuple serving certification and the leak check.
"""

from __future__ import annotations

import html
import re
import unicodedata
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Literal, Mapping, Sequence
from urllib.parse import unquote

from genie_one_eval.recommend.leak_check import canonical_question_key
from genie_one_eval.signals.collectors import SignalRead

DROP_REASONS = ("malformed", "ambiguous_encoding", "unrecognised_domain", "outside_window", "context_unavailable",
                "contains_principal", "contains_secret", "contains_data_value", "leaks_context")  # checked in order
CONTEXT_UNAVAILABLE = "context_unavailable"
MAX_QUESTION = 500
PER_DOMAIN = 30  # PRD CUJ 1: a curator accepts about 30
_DOMAIN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_ ./-]{0,127}")  # a governed tag key, Parent/Child; fullmatch

_SECRET = re.compile(
    r"\bdapi[0-9a-f]{16,}|\bdose[0-9a-f]{16,}|\bAKIA[0-9A-Z]{16}\b|-----BEGIN|\bbearer\s+\S+"
    r"|\b(password|passwd|pwd|secret|token|api[ _-]?key|access[ _-]?key|client[ _-]?secret)\s*[:=]"
    r"|(?=[A-Za-z0-9_+/=-]*[0-9])(?=[A-Za-z0-9_+/=-]*[A-Za-z])\b[A-Za-z0-9_+/=-]{24,}",
    re.I,
)
_PRINCIPAL = re.compile(
    r"[^\s@]+@[^\s@]+\.[^\s@]+|\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"
    r"|\b(user|group|sp|service[_-]?principal):\S+",
    re.I,
)
_DATA_VALUE = re.compile(r"'[^']+'|\"[^\"]+\"|\b[0-9]{5,}\b|\b[0-9]+\.[0-9]+\b")
_SPACE = re.compile(r"\s+")
_AROUND = re.compile(r"\s*([:=])\s*")
# Refused by shape, never decoded. Round 5's design: the shape test reads every maximal
# run of the base64 alphabet in the text as written (before = is collapsed), so any character outside the alphabet
# ends a run, whatever it is: a space, a comma, an apostrophe, a bracket. A run is an encoding when its body is (a)
# 8+ characters holding a digit and a letter (round 3), or (b) a base64 quantum ending in padding: 3+ characters
# then "=", or 2+ then "==" (round 4: a bare =, ==, <=, >= or != has no body, so it is never padding).
_RUN = re.compile(r"(?P<body>[A-Za-z0-9+/_-]+)(?P<pad>={1,2})?")  # finditer: maximal, padding attached
_OPAQUE = re.compile(r"(?=[A-Za-z0-9+/_-]*[0-9])(?=[A-Za-z0-9+/_-]*[A-Za-z])[A-Za-z0-9+/_-]{8,}")  # fullmatch, a body
_PAD_MIN = {"=": 3, "==": 2}  # padding -> the shortest body that makes it a quantum
_TOKEN = re.compile(r"\w+")


@dataclass(frozen=True)
class ContextRead:
    """A domain's context texts (Pages, comments), as read. ``confirmed_empty``: read, and holds nothing."""

    status: Literal["read", "confirmed_empty", "failed"]
    texts: tuple[str, ...] = ()


def _decoded(text: str) -> str:
    """One pass of each, bounded: percent-decoded, HTML-unescaped, NFKC."""
    return unicodedata.normalize("NFKC", html.unescape(unquote(text)))


def _encoded_shape(spaced: str) -> bool:
    """Any maximal base64-alphabet run shaped like an encoding (round 5): never decoded, so never classified.
    "Contoso,Q29udG9zbyBMdGQ", "Q29udG9zbyBMdGQ's owner" and "(TQ==)" each hold a run read on its own."""
    for run in _RUN.finditer(spaced):
        body, pad = run["body"], run["pad"]
        if _OPAQUE.fullmatch(body) or (pad is not None and len(body) >= _PAD_MIN[pad]):
            return True
    return False


def _normalised(text: str) -> str | None:
    """The form every check reads, or None when the text is ambiguously encoded (refused, never classified). The
    shape test reads the text as written, before = and : are collapsed: "year = 2025" holds no padding."""
    decoded = _decoded(text)
    spaced = _SPACE.sub(" ", decoded).strip()
    if spaced != _SPACE.sub(" ", text).strip() or _encoded_shape(spaced):
        return None
    return _AROUND.sub(r"\1", spaced)


def _protected_tokens(values: Iterable) -> frozenset[str]:
    """Every whole-word token of 2+ characters of every non-empty value, case-folded."""
    return frozenset(t for v in values if v is not None and str(v).strip()
                     for t in _TOKEN.findall(_decoded(str(v)).casefold()) if len(t) >= 2)


def _holds_token(normal: str, protected: frozenset[str]) -> bool:
    return bool(protected) and not protected.isdisjoint(_TOKEN.findall(normal.casefold()))


@dataclass(frozen=True)
class ProductionQuestion:
    domain: str | None
    question: str | None
    asked_at: datetime | None


@dataclass(frozen=True)
class QuestionsRead:
    """The production questions a reader returned, or why it couldn't."""

    status: Literal["ok", "not_evaluable"]
    reason: str | None
    questions: tuple[ProductionQuestion, ...]


@dataclass(frozen=True)
class Suggestion:
    domain: str
    question: str
    frequency: int
    draft: bool  # always True: a curator accepts it into a set by hand (R-53)


@dataclass(frozen=True)
class Suggestions:
    by_domain: dict[str, tuple[Suggestion, ...]]  # every domain asked for, in order, maybe empty
    dropped: dict[str, int]  # DROP_REASONS code -> questions dropped; never their text
    reasons: tuple[str, ...]  # why a signal, the questions or a domain's context couldn't be read
    context: dict[str, str]  # domain -> read | confirmed_empty | context_unavailable


def _words(text: str) -> str:
    return f" {canonical_question_key(text)} "


def certified_context(read: ContextRead | None) -> tuple[str, tuple[str, ...]]:
    """(state, texts), the container validated once (R3 round 3). ``texts`` must be a tuple or
    list of str; it's materialised once to the tuple both certification and the leak check use. A string (the
    missing-comma ``(text)``), a mapping, a generator, a non-str item or anything else is ``context_unavailable``,
    and so are an absent or failed read and a state its texts contradict: never "nothing to leak"."""
    if not isinstance(read, ContextRead) or not isinstance(read.texts, (tuple, list)):
        return CONTEXT_UNAVAILABLE, ()
    texts = tuple(read.texts)
    if not all(isinstance(t, str) for t in texts):
        return CONTEXT_UNAVAILABLE, ()
    if read.status == "read" and texts:
        return "read", texts
    if read.status == "confirmed_empty" and not texts:
        return "confirmed_empty", ()
    return CONTEXT_UNAVAILABLE, ()


def context_state(read: ContextRead | None) -> str:
    """``read`` (texts read), ``confirmed_empty`` (read, none), else ``context_unavailable``."""
    return certified_context(read)[0]


def _why_dropped(q: ProductionQuestion, domains: set[str], since: datetime, until: datetime,
                 context: Mapping[str, tuple[str, tuple[str, ...]]], principals: frozenset[str],
                 data_values: frozenset[str]) -> tuple[str | None, str]:
    """(the drop reason or None, the normalised text)."""
    text = _SPACE.sub(" ", q.question).strip() if isinstance(q.question, str) else ""
    if not text or len(text) > MAX_QUESTION or not isinstance(q.domain, str) or not isinstance(q.asked_at, datetime) \
            or q.asked_at.tzinfo is None or not canonical_question_key(text):
        return "malformed", ""
    normal = _normalised(text)  # once, before every check
    if normal is None:
        return "ambiguous_encoding", ""
    if q.domain not in domains or not _DOMAIN.fullmatch(q.domain):
        return "unrecognised_domain", ""
    if not since <= q.asked_at < until:
        return "outside_window", ""
    state, texts = context.get(q.domain, (CONTEXT_UNAVAILABLE, ()))  # certified once per domain, in suggest
    if state == CONTEXT_UNAVAILABLE:
        return CONTEXT_UNAVAILABLE, ""
    # Principals first: a UUID is also opaque enough to read as a secret, and is the more exact reason.
    if _PRINCIPAL.search(normal) or _holds_token(normal, principals):
        return "contains_principal", ""
    if _SECRET.search(normal):
        return "contains_secret", ""
    if _DATA_VALUE.search(normal) or _holds_token(normal, data_values):
        return "contains_data_value", ""
    key = _words(normal)
    if state == "read" and any(key in _words(_decoded(c)) for c in texts):
        return "leaks_context", ""
    return None, normal


def suggest(domains: Sequence[str], questions: QuestionsRead, *, since: datetime, until: datetime,
            context: Mapping[str, ContextRead] | None = None, signals: Iterable[SignalRead] = (),
            principals: Sequence[str] = (), data_values: Sequence[str] = (), per_domain: int = PER_DOMAIN) -> Suggestions:
    """Draft suggestions for each of ``domains`` from ``questions`` in ``[since, until)``.

    ``context`` maps a domain to its ``ContextRead``: the texts its questions would test (Pages, comments). A
    question found in one word for word is dropped, and a domain with no context read gets none.
    ``principals`` and ``data_values`` are names and values a suggestion must never carry (the scope's owners
    and identities, sample values)."""
    context = context or {}
    reasons = [s.reason for s in signals if s.status != "ok" and s.reason]
    certified = {d: certified_context(context.get(d)) for d in domains}  # once: the same tuple for both uses
    states = {d: state for d, (state, _) in certified.items()}
    if CONTEXT_UNAVAILABLE in states.values():
        reasons.append(CONTEXT_UNAVAILABLE)
    by_domain: dict[str, tuple[Suggestion, ...]] = {d: () for d in domains}
    if questions.status != "ok":
        reasons.append(questions.reason or "questions_unread")
        return Suggestions(by_domain, {}, tuple(dict.fromkeys(reasons)), states)
    protected_principals, protected_values = _protected_tokens(principals), _protected_tokens(data_values)
    dropped: Counter[str] = Counter()
    counts: dict[str, Counter[str]] = {d: Counter() for d in domains}
    forms: dict[tuple[str, str], Counter[str]] = {}
    for q in questions.questions:
        why, text = _why_dropped(q, set(domains), since, until, certified, protected_principals, protected_values)
        if why:
            dropped[why] += 1
            continue
        key = canonical_question_key(text)
        counts.setdefault(q.domain, Counter())[key] += 1
        forms.setdefault((q.domain, key), Counter())[text] += 1
    for d in domains:
        ranked = sorted(counts[d].items(), key=lambda kv: (-kv[1], kv[0]))[:per_domain]
        by_domain[d] = tuple(
            # shown as its most frequent written form; a tie goes to the first in sort order
            Suggestion(domain=d, question=min(forms[(d, key)].items(), key=lambda fv: (-fv[1], fv[0]))[0],
                       frequency=n, draft=True)
            for key, n in ranked)
    return Suggestions(by_domain, dict(dropped), tuple(dict.fromkeys(reasons)), states)
