"""The phraser: one question from a golden route's meaning, never its key (WI-M3G-06, F-081,
AC-WI-M3G-06.1 to 06.3; package/benchmark.yaml 1.0 ``GoldenRoute``, the layering rules of section 4).

One model call through an injected completer, ``complete(PHRASE_V1, payload)`` (interfaces.md
section 3). The layering rule (lanes/semantics/requirements.md):
- ``PHRASE_V1`` is a constant and holds no route, key or history text.
- ``phrase_input`` builds the only payload, from an allow-list of the route's fields: the measure, the
  dimensions (``group_by``), the filters (dimension, op, values) and the time period (``time_grain``,
  ``as_of``, ``timezone``), plus up to ``MAX_EXAMPLES`` style examples from the scope's history. No
  other route field (its SQL, assets, agent) and no part of the key enters it.
- The key is read only by the output gate, after the call. The gate matches as F-049's
  ``firewall.gate`` does (folded whole tokens, canonical numbers): the question is refused when it
  carries a key cell or the rows hash, or when it folds equal to a style example. Every complete key-value
  occurrence is found first; one is exempt only where a complete route literal (a filter value, a name,
  ``as_of``, the timezone) covers it entirely. A literal inside a key value, or a literal's digits inside a
  longer number, exempt nothing.

The restatement is built from the route by ``restate``, with no model call (AC-WI-M3G-06.2). Fail
closed: an incomplete route or key, a bad period, a completer error and an unusable or refused output
are each a ``PhraseError`` whose ``args[0]`` is a code from ``CODES``; nothing is phrased on part of
a key.
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from genie_one_eval.generate.measure_sql import FILTER_OPS, TIME_GRAINS
from genie_one_eval.generate.reply import json_text
from genie_one_eval.recommend.firewall import _NUMBER, _NUMBER_BEFORE_LETTER, canonical_number, normalize
from genie_one_eval.scorers.prompts import GraderPrompt

MAX_EXAMPLES = 5
MAX_QUESTION = 400
INPUT_FIELDS = ("measure", "dimensions", "filters", "time_period", "style_examples")

PHRASE_V1 = GraderPrompt(
    "phrase_question",
    1,
    "You write one question a business user would ask a data assistant.\n"
    "You get one JSON object: the measure, the dimensions to group by, the filters (each a dimension, an "
    "operator and its values), the time period (its grain, the as_of date a relative period resolves "
    "against, and the timezone), and up to 5 style_examples.\n"
    "Write one natural question that asks for exactly that measure, grouping, filters and time period. "
    "When as_of is set you may name the period relative to it, such as \"last quarter\". Use the "
    "style_examples only for tone and wording: never copy one or ask one of them. Never state or guess "
    "a result value.\n"
    'Reply with one JSON object and nothing else: {"question": "the question"}.',
)

# phrase_question@2 (G4, the lead's walk): v1 plus the business words. A measure is named as the business quantity its
# column says (underscores read as spaces), and a count is never called "records" or "rows": it's what is counted.
PHRASE_V2 = GraderPrompt(
    "phrase_question",
    2,
    PHRASE_V1.text.removesuffix(
        'Reply with one JSON object and nothing else: {"question": "the question"}.')
    + "Name the measure in the business words of its column, with underscores read as spaces. Never call a count "
    "\"records\" or \"entries\": name the thing counted, such as bookings or passengers.\n"
    'Reply with one JSON object and nothing else: {"question": "the question"}.',
)

CODES = (
    "bad_route", "bad_as_of", "bad_timezone", "timezone_mismatch", "key_missing", "key_partial",
    "key_unreadable", "bad_history", "completer_error", "unparseable_output", "empty_question",
    "not_one_question", "too_long", "key_value_in_question", "copies_example",
)


class PhraseError(ValueError):
    """``args`` is ``(code,)``, a code from ``CODES``. ``cause`` (completer_error only) is what the completer raised,
    which route_error names by the allow-list alone (benchmark 1.38), never by its text."""

    cause: BaseException | None = None


class _NoKey:
    """The type of ``NO_KEY``."""


NO_KEY = _NoKey()  # a route stated to have no key (draft, out_of_scope); None is never read as this


@dataclass(frozen=True)
class Phrasing:
    question: str
    restatement: str
    prompt: str  # <prompt_id>@<version>
    as_of: str | None  # the route's, pinned at generate (AC-WI-M3G-06.2), as an ISO date
    timezone: str  # the scope's user_timezone


@dataclass(frozen=True)
class _Route:
    """The allow-listed fields, read and checked; nothing else of the route is kept."""
    measure: str | None
    group_by: tuple[str, ...]
    filters: tuple[tuple[str, str, tuple[str, ...]], ...]
    time_grain: str | None
    as_of: str | None
    timezone: str
    limit: str | None = None  # Wave C fix 6: the route's own LIMIT n, as written in its SQL (a top-N's number)


_LIMIT = re.compile(r"\bLIMIT\s+(\d+)\b", re.IGNORECASE)


def _strs(value: Any) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or not all(isinstance(v, str) and v for v in value):
        raise PhraseError("bad_route")
    return tuple(value)


def _filter(item: Any) -> tuple[str, str, tuple[str, ...]]:
    if isinstance(item, Mapping):
        if set(item) != {"dimension", "op", "values"}:
            raise PhraseError("bad_route")
        dimension, op, values = item["dimension"], item["op"], item["values"]
    else:
        try:
            dimension, op, values = item.dimension, item.op, item.values
        except AttributeError:
            raise PhraseError("bad_route") from None
    if not isinstance(dimension, str) or not dimension or op not in FILTER_OPS:
        raise PhraseError("bad_route")
    values = _strs(values)
    if not values:
        raise PhraseError("bad_route")
    return dimension, op, values


def _read_route(route: Any) -> _Route:
    try:
        measure, group_by, filters = route.measure, route.group_by, route.filters
        time_grain, as_of, timezone = route.time_grain, route.as_of, route.timezone
    except AttributeError:
        raise PhraseError("bad_route") from None
    if measure is not None and (not isinstance(measure, str) or not measure):
        raise PhraseError("bad_route")
    if time_grain is not None and time_grain not in TIME_GRAINS:
        raise PhraseError("bad_route")
    if not isinstance(filters, (list, tuple)):
        raise PhraseError("bad_route")
    if isinstance(as_of, date) and not isinstance(as_of, datetime):  # GoldenRoute's Date is a date
        as_of = as_of.isoformat()
    if as_of is not None:
        try:
            if not isinstance(as_of, str) or len(as_of) != 10 or date.fromisoformat(as_of).isoformat() != as_of:
                raise ValueError
        except ValueError:
            raise PhraseError("bad_as_of") from None
    if not isinstance(timezone, str):
        raise PhraseError("bad_timezone")
    try:
        sql = route.sql
    except AttributeError:  # a route with no SQL text has no limit to state
        sql = None
    limits = _LIMIT.findall(sql) if isinstance(sql, str) else []
    return _Route(measure, _strs(group_by), tuple(_filter(f) for f in filters), time_grain, as_of, timezone,
                  limits[-1] if limits else None)


def _zone(name: Any) -> str:
    try:
        if not isinstance(name, str) or not name or ZoneInfo(name).key != name:
            raise ValueError
    except Exception:  # an unknown key, a path, a non-string
        raise PhraseError("bad_timezone") from None
    return name


def _examples(history: Any) -> tuple[str, ...]:
    """The first ``MAX_EXAMPLES`` distinct non-blank history questions, in the order given."""
    if isinstance(history, (str, bytes)) or not isinstance(history, Sequence):
        raise PhraseError("bad_history")
    out, seen = [], set()
    for q in history:
        if not isinstance(q, str):
            raise PhraseError("bad_history")
        folded = normalize(q)
        if folded and folded not in seen:
            seen.add(folded)
            out.append(q.strip())
        if len(out) == MAX_EXAMPLES:
            break
    return tuple(out)


def phrase_input(route: Any, examples: Sequence[str]) -> dict:
    """The only payload the phrasing call gets: the allow-listed route fields and the style examples."""
    r = route if isinstance(route, _Route) else _read_route(route)
    return {
        "measure": r.measure,
        "dimensions": list(r.group_by),
        "filters": [{"dimension": d, "op": op, "values": list(v)} for d, op, v in r.filters],
        "time_period": {"time_grain": r.time_grain, "as_of": r.as_of, "timezone": r.timezone},
        "style_examples": list(examples),
    }


_OPS = {"eq": "=", "in": "in", "between": "between", "gte": ">=", "lte": "<="}


def restate(route: Any) -> str:
    """The plain restatement, from the route alone: no model call."""
    r = route if isinstance(route, _Route) else _read_route(route)
    parts = [r.measure or "lookup"]
    if r.group_by:
        parts[0] += " by " + ", ".join(r.group_by)
    for d, op, values in r.filters:
        shown = " and ".join(values) if op == "between" else ", ".join(values)
        parts.append(f"{d} {_OPS[op]} {shown}")
    if r.time_grain:
        parts.append(f"per {r.time_grain}")
    if r.as_of:
        parts.append(f"as of {r.as_of} ({r.timezone})")
    return "; ".join(parts)


def _key_cells(key: Any) -> tuple[list, str]:
    """Every cell of the key and its rows hash; the key must be whole."""
    if key is None:
        raise PhraseError("key_missing")
    if key is NO_KEY:
        return [], ""
    try:
        columns, row_count, rows_hash, rows = key.columns, key.row_count, key.rows_hash, key.rows_sample
    except AttributeError:
        raise PhraseError("key_unreadable") from None
    if (not isinstance(row_count, int) or isinstance(row_count, bool) or row_count < 0
            or not isinstance(rows, (list, tuple)) or not isinstance(rows_hash, str) or not rows_hash
            or not isinstance(columns, (list, tuple))):
        raise PhraseError("key_unreadable")
    if len(rows) < row_count:
        raise PhraseError("key_partial")
    if len(rows) > row_count:
        raise PhraseError("key_unreadable")
    cells = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != len(columns):
            raise PhraseError("key_unreadable")
        for c in row:
            if not (c is None or isinstance(c, (str, bool, int)) or (isinstance(c, float) and math.isfinite(c))):
                raise PhraseError("key_unreadable")
            cells.append(c)
    return cells, rows_hash


Span = tuple[int, int]
_TOKEN = re.compile(r"[^\W_]+")  # the words `normalize` keeps
# A literal's edges: never inside a word, and never inside a longer number ("10" in "10.5" or "1,10").
_LITERAL_START = r"(?<![0-9a-z_])(?<!\d[.,])"
_LITERAL_END = r"(?![0-9a-z_])(?![.,]\d)"


def _fold(text: str) -> str:
    """The one coordinate system of the gate: NFKC, then casefold, as `normalize` folds before splitting."""
    return unicodedata.normalize("NFKC", text).casefold()


def _literal_spans(folded: str, literals: Sequence[str]) -> list[Span]:
    """Where each complete authorized route literal occurs whole in the folded question."""
    spans = []
    for literal in {_fold(w).strip() for w in literals if isinstance(w, str) and w.strip()}:
        spans += [m.span() for m in re.finditer(_LITERAL_START + re.escape(literal) + _LITERAL_END, folded)]
    return spans


def _text_hits(folded: str, texts: set[str]) -> list[Span]:
    """Each complete occurrence of a key text, as a window of whole folded tokens."""
    tokens = [(m.group(0), m.start(), m.end()) for m in _TOKEN.finditer(folded)]
    words = [t for t, _, _ in tokens]
    hits = []
    for text in texts:
        want = text.split()
        for i in range(len(words) - len(want) + 1):
            if want and words[i:i + len(want)] == want:
                hits.append((tokens[i][1], tokens[i + len(want) - 1][2]))
    return hits


def _number_hits(folded: str, numbers: set) -> list[Span]:
    """Each written number, as F-049's gate reads it (``_NUMBER``, its comma and underscore parts, and the
    digits before a letter), whose canonical value is a key number."""
    hits = []
    for m in [*_NUMBER.finditer(folded), *_NUMBER_BEFORE_LETTER.finditer(folded)]:
        written = m.group(0)
        parts = [written, *(re.split(r"[,_]", written) if re.search(r"[,_]", written) else [])]
        if any(canonical_number(p) in numbers for p in parts):
            hits.append(m.span())
    return hits


# A relative period (F-081): a closed list of period words. Named in a question, it reads its period from the route's
# as_of; with no as_of the period is unpinned and the question is refused in code, not left to the prompt.
# A count is digits or a number word (the round 2 re-review: "the last three months" is as relative as "last 3").
_PERIOD_COUNT = (r"(?:\d+|a|an|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|fifteen|eighteen|"
                 r"twenty(?:[\s-]four)?|thirty|sixty|ninety|few|couple(?:\s+of)?|several)")
_PERIOD_UNIT = r"(?:day|week|month|quarter|year)s?"
_RELATIVE_PERIOD = re.compile(
    r"\b(?:today|yesterday|tomorrow|tonight|now|ytd|mtd|qtd|"
    r"(?:this|last|previous|prior|past|next|current|coming|recent|latest|trailing|rolling)\s+(?:day|week|month|"
    r"quarter|year|fy|fiscal\s+(?:quarter|year))s?|"
    r"(?:year|quarter|month|week)\s*-?\s*to\s*-?\s*date|"
    rf"(?:last|past|previous|next|prior|trailing|rolling|latest)\s+{_PERIOD_COUNT}\s+{_PERIOD_UNIT}|"
    rf"{_PERIOD_COUNT}\s+{_PERIOD_UNIT}\s+ago|recent(?:ly)?)\b")


def _written(r: _Route) -> list[str]:
    """The route's own literals: a question may repeat them, and a repeated one is not a key value or a period."""
    # Wave C fix 6 (scope/benchmark contract): the route's own LIMIT is one of its literals, so a top-N question's number
    # is not a key value when the route states it; a date's components are still not literals (review r1 P1-2)
    return [*(v for _, _, vs in r.filters for v in vs), *(d for d, _, _ in r.filters), *r.group_by,
            r.measure or "", r.time_grain or "", r.as_of or "", r.timezone, r.limit or ""]


def _unpinned_period(question: str, r: _Route) -> bool:
    """True when the question names a relative period that the route's literals don't cover (F-081)."""
    folded = _fold(question)
    allowed = _literal_spans(folded, _written(r))
    return any(not any(a <= start and end <= b for a, b in allowed)
               for start, end in (m.span() for m in _RELATIVE_PERIOD.finditer(folded)))


def _gate(question: str, cells: list, rows_hash: str, r: _Route, examples: Sequence[str]) -> str | None:
    """None when the question may ship; else why it is refused (review r2 N1, fail closed).

    Every complete key-value occurrence is found first: a key text as whole folded tokens, a key number as
    written. An occurrence is exempt only when one complete authorized route literal (a filter value, a
    name, `as_of`, the timezone) covers it entirely where it occurs. A literal inside a key value never
    exempts the value, and a literal's digits never exempt a longer number."""
    folded = _fold(question)
    allowed = _literal_spans(folded, _written(r))
    texts, numbers = set(), set()
    for c in cells:
        if c is None:
            continue
        if isinstance(c, (bool, str)):
            texts.add(normalize(str(c)))
            if isinstance(c, str) and (n := canonical_number(c)) is not None:  # a number stored as text
                numbers.add(n)
        else:
            numbers.add(canonical_number(repr(c) if isinstance(c, float) else str(c)))
    if rows_hash:
        texts.add(normalize(rows_hash))
    hits = _text_hits(folded, {t for t in texts if t}) + _number_hits(folded, numbers)
    if any(not any(a <= start and end <= b for a, b in allowed) for start, end in hits):
        return "key_value_in_question"
    if normalize(question) in {normalize(e) for e in examples}:
        return "copies_example"
    return None


def _question(raw: Any) -> str:
    try:
        text = json_text(raw)  # lane M4: one fenced block around the document is the same answer
        document = json.loads(text) if isinstance(text, str) else None
    except ValueError:
        document = None
    if not isinstance(document, dict) or set(document) != {"question"} or not isinstance(document["question"], str):
        raise PhraseError("unparseable_output")
    question = document["question"].strip()
    if not normalize(question):
        raise PhraseError("empty_question")
    if "\n" in question or "\r" in question:
        raise PhraseError("not_one_question")
    if len(question) > MAX_QUESTION:
        raise PhraseError("too_long")
    return question


def gate_question(raw: Any, route: Any, *, key: Any, history: Sequence[str] = ()) -> str:
    """The phrase gate, the one every model-written question passes (``phrase``'s and qualify's repair): the
    question ``raw`` holds, or a ``PhraseError`` when it's unusable, carries a key cell or the rows hash, or copies
    a style example of ``history``. ``key`` as ``phrase`` takes it: a whole key, or ``NO_KEY``."""
    r = route if isinstance(route, _Route) else _read_route(route)
    cells, rows_hash = _key_cells(key)
    examples = _examples(history)
    question = _question(raw)
    if r.as_of is None and _unpinned_period(question, r):  # F-081: the period has no as_of to pin it
        raise PhraseError("bad_as_of")
    verdict = _gate(question, cells, rows_hash, r, examples)
    if verdict:
        raise PhraseError(verdict)
    return question


def phrase(route: Any, *, key: Any, scope_timezone: str, complete: Callable[[GraderPrompt, dict], str],
           history: Sequence[str] = ()) -> Phrasing:
    """One question phrased from ``route`` by one ``complete`` call, gated against ``key``."""
    r = _read_route(route)
    if _zone(r.timezone) != _zone(scope_timezone):
        raise PhraseError("timezone_mismatch")
    cells, rows_hash = _key_cells(key)  # a key that can't be read is refused before the call
    examples = _examples(history)
    restatement = restate(r)
    try:
        raw = complete(PHRASE_V2, phrase_input(r, examples))
    except Exception as exc:  # a gateway error, a timeout: the code only, never the exception's text
        error = PhraseError("completer_error")
        error.cause = exc  # named by the allow-list alone (benchmark 1.38)
        raise error from None
    question = gate_question(raw, r, key=key, history=examples)
    return Phrasing(question, restatement, PHRASE_V2.ref, r.as_of, scope_timezone)
