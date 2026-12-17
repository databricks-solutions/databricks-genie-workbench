"""The one gate (package/recommendation.yaml 1.3 ``gate``;
AC-WI-M2-20.8): no text bound for Genie's context, for Genie One or for an asset
owner may carry a corpus value (``recommend/corpus.py``, the one list).

``gate`` checks every text by its lever's destination, read from the contract: one check, the same
for templates, AI drafts and the re-ask prompt, with no per-source or per-lever rule. Benchmark-owner
text passes unchecked only for its destination's owner roles. Fail closed: any failure to decide is
``gate_error``.

F-039's firewall (``check``, its ``Corpus`` and ``corpus_for``, the template-shape rule and the
``leak_check`` echo, Auto-Optimize's is_benchmark_leak) is retired with F-049: ADR-110 lets gated
drafts ship, and drops the echo step. ``leak_check.py`` stays only for its parity test (requirements
A-24), with no caller in the run path.
"""

from __future__ import annotations

import re
import unicodedata
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Sequence

from genie_one_eval.contracts.recommendation import DESTINATIONS, LEVER_DESTINATION

if TYPE_CHECKING:
    from genie_one_eval.recommend.corpus import BenchmarkCorpus

# Every number a text writes: sign, grouping commas and underscores, decimals and exponents.
_NUMBER = re.compile(r"(?<![0-9A-Za-z_])[-+]?(?:\d[\d,_]*(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?(?![0-9A-Za-z_])")


def canonical_number(text: str) -> Decimal | None:
    """The number a token writes, sign and formatting dropped; None when it isn't one number."""
    cleaned = text.strip().replace(",", "").replace("_", "").lstrip("+-")
    if not cleaned or not re.fullmatch(r"(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?", cleaned):
        return None
    try:
        value = Decimal(cleaned)
    except InvalidOperation:
        return None
    return value.normalize() if value.is_finite() else None


# --- the gate (recommendation 1.3 ``gate``, ``destinations``) --------------------

GATED_DESTINATIONS = ("genie_context", "genie_one", "asset_owner", "agent_author", "gso_gate")  # gso_gate: ADR-120 step 3
REASK_DESTINATION = "genie_one"  # the PRD-F7.2 re-ask prompt
BENCHMARK_OWNER = "benchmark_owner"
CORPUS_TEXT = "corpus_text"
CORPUS_NUMBER = "corpus_number"
GATE_ERROR = "gate_error"
GATE_REASONS = (CORPUS_TEXT, CORPUS_NUMBER, GATE_ERROR)
_GATE_NON_WORD = re.compile(r"[\W_]+")
# A number written right before a letter or a unit ("12.5M", "12.5k", "3rd"): ``_NUMBER`` reads none
# of it there (its lookahead refuses a letter), so the gate reads its digits too (fail closed).
_NUMBER_BEFORE_LETTER = re.compile(r"(?<![0-9a-z_])(?:\d[\d,_]*(?:\.\d+)?|\.\d+)(?=[^\W\d_])")


def normalize(text: str) -> str:
    """``gate.normalize`` for text: Unicode NFKC, casefold, every run of non-word characters
    (underscore included, as slice 005's fold) to one space, trimmed."""
    return " ".join(_GATE_NON_WORD.split(unicodedata.normalize("NFKC", text).casefold())).strip()


def destination(lever: str | None) -> str | None:
    """The lever's destination from the contract mirror; None for no lever or one it doesn't list."""
    return LEVER_DESTINATION.get(lever) if isinstance(lever, str) else None


def benchmark_owner_passes(lever: str | None, owner_role: str | None) -> bool:
    """True only when the lever's destination is benchmark_owner and ``owner_role`` is one of its
    ``owner_roles``: the only text the gate passes unchecked."""
    if destination(lever) != BENCHMARK_OWNER:
        return False
    spec = DESTINATIONS.get(BENCHMARK_OWNER)
    return spec is not None and not spec.gated and isinstance(owner_role, str) and owner_role in spec.owner_roles


def _blank(text: str, spans: Sequence[tuple[int, int]]) -> str:
    out = list(text)
    for start, end in spans:
        out[start:end] = " " * (end - start)
    return "".join(out)


def _valid_spans(text: str, spans) -> list[tuple[int, int]]:
    """``current_spans`` checked: each a pair of ints ``[start, end)`` inside ``text``, non-empty,
    none overlapping another. Anything else raises (the gate's ``gate_error``)."""
    if isinstance(spans, (str, bytes)):
        raise TypeError("current_spans: a sequence of (start, end) pairs")
    pairs = []
    for span in spans:
        start, end = span
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= len(text):
            raise ValueError("current_spans: a span outside the text")
        pairs.append((start, end))
    pairs.sort()
    for (_, end), (start, _) in zip(pairs, pairs[1:]):
        if start < end:
            raise ValueError("current_spans: overlapping spans")
    return pairs


def _representations(current_text: str) -> tuple[str, ...]:
    """The forms the owner's text is carried in, in the order they're tried: plain, as an SQL
    string with each ``'`` doubled, and as one with backslash escapes (``\\'``, and ``\\`` doubled:
    ``levers.refs.sql_string``, the comment lever's literal)."""
    return (current_text, current_text.replace("'", "''"),
            current_text.replace("\\", "\\\\").replace("'", "\\'"))


def _minus_current(text: str, current_text: str | None, current_spans=()) -> str:
    """A-25, R6: the target's current text carried over unchanged, blanked, and nothing else.

    Given ``current_spans`` (where the lever wrote it, in its representation), exactly those spans.
    Given none, the first occurrence of ``current_text`` in its plain form, else in an SQL-string
    form (``_representations``): that one only, so a second copy the engine adds is still checked.
    The whole text when it isn't carried over unchanged."""
    spans = _valid_spans(text, current_spans)
    if spans:
        return _blank(text, spans)
    if current_text is None or current_text == "":
        return text
    if not isinstance(current_text, str):
        raise TypeError("current_text: a string or None")
    for form in _representations(current_text):
        i = text.find(form)
        if i >= 0:
            return _blank(text, [(i, i + len(form))])
    return text


# gate.identifiers: the shapes an exempt value has; any other value is ordinary text, gated.
IDENTIFIER_SHAPES = (
    re.compile(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+){0,3}"),  # a Unity Catalog name, 1 to 4 parts
    re.compile(r"[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}"),  # a UUID
    re.compile(r"[0-9A-Fa-f]{32}"),  # a 32-hex ID
    re.compile(r"[A-Za-z0-9_./-]+"),  # one tag-key token, no whitespace
)


def identifier_shaped(value: str) -> bool:
    """True when ``value``, whole, has one of ``IDENTIFIER_SHAPES``."""
    return any(shape.fullmatch(value) for shape in IDENTIFIER_SHAPES)


def _identifier_spans(text: str, identifiers: Sequence[str]) -> list[tuple[int, int]]:
    """Every occurrence of each identifier-shaped value, as a whole word (never inside a longer
    word). A value of no identifier shape (prose, a description) is not an identifier: none of its
    occurrences is exempt."""
    if isinstance(identifiers, str):
        raise TypeError("identifiers: a sequence of values, not one string")
    spans = []
    for value in identifiers:
        if not isinstance(value, str):
            raise TypeError("identifiers: each value is a string")
        if value.strip() and identifier_shaped(value):
            spans += [m.span() for m in re.finditer(rf"(?<!\w){re.escape(value)}(?!\w)", text)]
    return spans


def _merged(spans: list[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for start, end in sorted(spans):
        if out and start <= out[-1][1]:
            out[-1] = (out[-1][0], max(end, out[-1][1]))
        else:
            out.append((start, end))
    return out


def _tokens(text: str, spans: list[tuple[int, int]]) -> list[tuple[str, int | None]]:
    """The folded tokens of ``text``, each with the index of the identifier span it lies in."""
    out: list[tuple[str, int | None]] = []
    pos = 0
    for k, (start, end) in enumerate(spans):
        out += [(t, None) for t in normalize(text[pos:start]).split()]
        out += [(t, k) for t in normalize(text[start:end]).split()]
        pos = end
    return out + [(t, None) for t in normalize(text[pos:]).split()]


def _carries_text(tokens: list[tuple[str, int | None]], texts: frozenset[str]) -> bool:
    """Any folded corpus entry as whole tokens, unless the match lies inside one identifier (an
    identifier is compared whole, never by its parts)."""
    first: dict[str, list[tuple[str, ...]]] = {}
    for entry in texts:
        parts = tuple(entry.split())
        if parts:
            first.setdefault(parts[0], []).append(parts)
    words = [w for w, _ in tokens]
    for i, word in enumerate(words):
        for parts in first.get(word, ()):
            if tuple(words[i:i + len(parts)]) != parts:
                continue
            inside = {k for _, k in tokens[i:i + len(parts)]}
            if len(inside) == 1 and None not in inside:
                continue
            return True
    return False


def _numbers_written(text: str) -> list[Decimal]:
    """Every number written in ``text``, canonical: ``carries_sample_value``'s reading (``_NUMBER``),
    each comma- or underscore-separated part of one too (``1,2,3`` may be a list), and the digits
    of a number written right before a letter."""
    folded = unicodedata.normalize("NFKC", text).casefold()
    found = []
    for m in [*_NUMBER.finditer(folded), *_NUMBER_BEFORE_LETTER.finditer(folded)]:
        written = m.group(0)
        for part in [written, *(re.split(r"[,_]", written) if re.search(r"[,_]", written) else [])]:
            if (n := canonical_number(part)) is not None:
                found.append(n)
    return found


# recommendation 1.11: a number written in checked text, with an optional magnitude word, and
# the label word right before it ("Step 1", "row 3", "#2"), captured as ``label``.
_WRITTEN = re.compile(
    r"(?P<label>(?<!\w)(?:steps?|sections?|pages?|items?|questions?|rows?|figures?|tables?|versions?|numbers?|no)"
    r"\.?\s*|#\s*)?"
    r"(?<![0-9a-z_])(?P<num>[-+]?(?:\d[\d,_]*(?:\.\d+)?|\.\d+)(?:[eE][-+]?\d+)?)"
    r"(?:\s*(?P<mag>k|m|b|thousand|million|billion)\b)?")
_MAGNITUDE = {"k": 3, "thousand": 3, "m": 6, "million": 6, "b": 9, "billion": 9}
LABEL_MAX_DIGITS = 2  # a small ordinal: "Step 1", "row 12"; a longer number after a label word is still a value
YEAR_MIN, YEAR_MAX = 1900, 2100


def _numbers_refused(text: str, corpus: "BenchmarkCorpus") -> bool:
    """Whether a number written in ``text`` (identifier spans already blanked) is a corpus value (gate.precision,
    recommendation 1.11): (a) a small number right after a label word is a label, not a value; (b) a bare four-digit
    year is a corpus value only when it is an expected fact's own value (``fact_numbers``); (c) a number with a
    magnitude word is read at its full value, and a corpus number of at least 1000 also matches its rounding to two or
    three significant figures (``corpus.rounded``), while the digits it is written with stay compared exactly, as
    before ("12.5M" still refuses 12.5, fail closed). Every other number is compared exactly. A list such as 1,2,3 is
    also read as its own numbers."""
    folded = unicodedata.normalize("NFKC", text).casefold()
    for m in _WRITTEN.finditer(folded):
        num, mag, label = m.group("num"), m.group("mag"), m.group("label")
        if label and mag is None and len(re.sub(r"\D", "", num)) <= LABEL_MAX_DIGITS:
            continue  # (a) a label
        if mag is None and re.fullmatch(r"\d{4}", num) and YEAR_MIN <= int(num) <= YEAR_MAX:
            if canonical_number(num) in corpus.fact_numbers:  # (b) only a fact's own value
                return True
            continue
        written = canonical_number(num)
        if written is not None and written in corpus.numbers:  # the digits as written, always (fail closed)
            return True
        if written is not None and mag is not None:
            value = (written * Decimal(10) ** _MAGNITUDE[mag]).normalize()  # (c) the full value
            if value in corpus.numbers or value in corpus.rounded:
                return True
        elif written is not None and written in corpus.rounded:  # (c) a plain rounded value
            return True
        if re.search(r"[,_]", num) and any(
                (n := canonical_number(part)) is not None and n in corpus.numbers for part in re.split(r"[,_]", num)):
            return True
    return False


def gate(text: str, corpus: "BenchmarkCorpus", *, lever: str | None, owner_role: str | None,
         identifiers: Sequence[str] = (), current_text: str | None = None,
         current_spans: Sequence[tuple[int, int]] = ()) -> str | None:
    """None when ``text`` may ship; else the reason it is refused, one of ``GATE_REASONS``.

    Benchmark-owner text that ``benchmark_owner_passes`` returns None unchecked; every other text,
    whatever its lever or destination (missing and unknown included), is checked once over the
    whole text minus the target's current text carried over unchanged (A-25, R6: ``current_spans``
    when given, else the first occurrence of ``current_text`` plain or as an SQL string): refused
    when any folded corpus text entry occurs as whole tokens, or any number written equals a corpus
    number. Each occurrence of an identifier-shaped ``identifiers`` value (``IDENTIFIER_SHAPES``)
    is one token compared whole, and its inner digits are never read as numbers; everything outside
    those spans is checked as usual. Any exception inside is ``gate_error``. No similarity score, no
    benchmark echo: the corpus is the one list."""
    try:
        if benchmark_owner_passes(lever, owner_role):
            return None
        from genie_one_eval.recommend.corpus import BenchmarkCorpus

        if not isinstance(corpus, BenchmarkCorpus) or not isinstance(text, str) or not corpus.texts:
            return GATE_ERROR
        checked = _minus_current(text, current_text, current_spans)
        occurrences = _identifier_spans(checked, identifiers)
        for start, end in occurrences:
            whole = checked[start:end]
            if normalize(whole) in corpus.texts:
                return CORPUS_TEXT
            if canonical_number(unicodedata.normalize("NFKC", whole)) in corpus.numbers:
                return CORPUS_NUMBER
        spans = _merged(occurrences)
        if _carries_text(_tokens(checked, spans), corpus.texts):
            return CORPUS_TEXT
        outside = list(checked)
        for start, end in spans:
            outside[start:end] = " " * (end - start)
        added = "".join(outside)  # identifier spans blanked: their digits are never numbers
        if _numbers_refused(added, corpus):  # recommendation 1.11: gate.precision
            return CORPUS_NUMBER
        return None
    except Exception:  # any failure to decide refuses the text
        return GATE_ERROR
