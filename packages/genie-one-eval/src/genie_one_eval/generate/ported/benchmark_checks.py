"""SQL shapes that can't give a stable key (`deterministic`).

Ported from Auto-Optimize
`packages/genie-space-optimizer/src/genie_space_optimizer/optimization/benchmark_quality.py` @ ae8c4367:
the rules of `_has_unordered_limit`, `_NONDETERMINISTIC_SQL_RE`, `_NONDETERMINISTIC_SAMPLE_RE` and
`_VOLATILE_TIME_RE`, with the cases of its `tests/unit/test_benchmark_quality.py` (lines 565 to 596). Rules
ported, matching rewritten:
- Matching reads `genie_one_eval.sqlcheck` tokens, not the source's masking regex. The regex reads `''` as an
  escaped quote, which Databricks SQL reads as two adjacent literals, and it doesn't read backslash escapes.
  Words inside literals, comments and back-quoted identifiers are never matched.
- A clock function is a finding, not the source's advisory warning. A golden route pins its time to `as_of`
 , so a route that reads the clock drifts from its question.
- SQL that doesn't tokenize is a finding (`unparseable`), and so is an empty one (`no_sql`). The source skips
  an empty SQL, and this module never passes an input it can't read.
- The stable calls are an allow-list (review m3g-routes-qualify r1 P1-2): a route's own closed list
  (`scope._AGGREGATES | _SCALAR_FUNCTIONS`, route._CALLS) less the volatile ones. Any other call, back-quoted,
  qualified or unknown, is `nondeterministic_function`: it can't be shown stable. `unix_timestamp()` with no
  argument reads the clock, ANY_VALUE picks a row the engine chooses, and `current_timezone()` is the session's.
- Literals are an allow-list too (slice 1 review A, standing rule 2): Databricks reads a string cast to a date or
  timestamp as a special value (`DATE 'today'`, `CAST('now' AS TIMESTAMP)`, `to_date('yesterday')`), which reads the
  clock. So a typed literal holds an ISO date or timestamp; no string literal, adjacent ones and ones joined by ||
  read as one, starts with a special value (a dimension value that does is excluded too: fail closed); and a call
  whose brackets hold a string and no column is an ISO conversion, never a string built from constants.
ADR-001 forbids importing the source module.
"""

from __future__ import annotations

import re
from itertools import pairwise

from genie_one_eval.generate.scope import _AGGREGATES, _SCALAR_FUNCTIONS
from genie_one_eval.sqlcheck import SqlParseError, Token, tokenize

NO_SQL = "no_sql"
UNPARSEABLE = "unparseable"
UNORDERED_LIMIT = "unordered_limit"
NONDETERMINISTIC_FUNCTION = "nondeterministic_function"
SAMPLING = "sampling"
CLOCK_FUNCTION = "clock_function"
FINDINGS = (NO_SQL, UNPARSEABLE, UNORDERED_LIMIT, NONDETERMINISTIC_FUNCTION, SAMPLING, CLOCK_FUNCTION)

NONDETERMINISTIC_CALLS = frozenset({"RAND", "RANDOM", "RANDN", "UUID", "MONOTONICALLY_INCREASING_ID", "ANY_VALUE",
                                    "CURRENT_TIMEZONE"})
SAMPLE_METHODS = frozenset({"BERNOULLI", "SYSTEM"})
CLOCK_WORDS = frozenset({"CURRENT_DATE", "CURRENT_TIMESTAMP", "LOCALTIMESTAMP", "NOW", "CURDATE"})
CLOCK_WITH_NO_ARGUMENT = frozenset({"UNIX_TIMESTAMP"})
STABLE_CALLS = (_AGGREGATES | _SCALAR_FUNCTIONS) - NONDETERMINISTIC_CALLS - CLOCK_WORDS
# Words before which "(" groups, lists or opens a subquery (route._PAREN_WORDS), and the forms after a ")" or AS.
_PAREN_WORDS = frozenset({"SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IN", "IS", "ON", "USING", "JOIN", "UNION",
                          "INTERSECT", "EXCEPT", "MINUS", "CASE", "WHEN", "THEN", "ELSE", "AS", "BY", "EXISTS",
                          "HAVING", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "LATERAL", "WITH", "DISTINCT", "ALL",
                          "TABLESAMPLE"})
_AFTER_PAREN = frozenset({"OVER", "FILTER"})
_TYPE_PARAMS = frozenset({"DECIMAL", "DEC", "NUMERIC", "VARCHAR", "CHAR"})


def _depths(tokens: list[Token]) -> list[int]:
    """Each token's bracket depth (a closing bracket is at its opening's depth)."""
    out, depth = [], 0
    for t in tokens:
        if t.kind == "punct" and t.text == ")":
            depth = max(0, depth - 1)
        out.append(depth)
        if t.kind == "punct" and t.text == "(":
            depth += 1
    return out


def _is_word(t: Token, *values: str) -> bool:
    return t.kind == "word" and t.value in values


def _unordered_limit(tokens: list[Token], depths: list[int]) -> bool:
    """A LIMIT with no ORDER BY between it and the SELECT that opens its scope (same depth)."""
    for i, t in enumerate(tokens):
        if not _is_word(t, "LIMIT"):
            continue
        d = depths[i]
        start = next((j for j in range(i - 1, -1, -1) if depths[j] == d and _is_word(tokens[j], "SELECT")), -1)
        scope = [tokens[j] for j in range(start + 1, i) if depths[j] == d]
        if not any(_is_word(a, "ORDER") and _is_word(b, "BY") for a, b in zip(scope, scope[1:])):
            return True
    return False


def _name(t: Token) -> str | None:
    """A word's or a back-quoted identifier's name, upper-cased: Databricks calls `rand`() as rand()."""
    if t.kind == "word":
        return t.value
    return t.value.upper() if t.kind == "ident" else None


def _calls(tokens: list[Token], names: frozenset[str]) -> bool:
    """A name from ``names``, bare or back-quoted, directly followed by an opening bracket: a function call."""
    return any(
        _name(t) in names and nxt.kind == "punct" and nxt.text == "("
        for t, nxt in zip(tokens, tokens[1:])
    )


def _unstable_calls(tokens: list[Token]) -> tuple[bool, bool]:
    """(a call not shown stable, a clock read by a no-argument call): every ``name(`` that isn't a keyword's
    bracket is a call, and only an unquoted, single-part name on STABLE_CALLS is stable."""
    unknown = clock = False
    for i, (t, nxt) in enumerate(pairwise(tokens)):
        if not (nxt.kind == "punct" and nxt.text == "(") or t.kind == "punct":
            continue
        prev = tokens[i - 1] if i > 0 else None
        if t.kind == "word" and (prev is None or prev.text != "."):
            if (t.value in _PAREN_WORDS or (t.value in _AFTER_PAREN and prev is not None and prev.text == ")")
                    or (t.value in _TYPE_PARAMS and prev is not None and _is_word(prev, "AS"))
                    or (t.value in SAMPLE_METHODS and prev is not None and _is_word(prev, "SAMPLE"))):
                continue
            if t.value in CLOCK_WITH_NO_ARGUMENT:
                close = tokens[i + 2] if i + 2 < len(tokens) else None
                clock = clock or (close is not None and close.kind == "punct" and close.text == ")")
                continue
            if t.value in STABLE_CALLS or t.value in CLOCK_WORDS:
                continue
        elif t.kind == "ident" and _name(t) in CLOCK_WORDS:
            continue
        unknown = True
    return unknown, clock


def _sampling(tokens: list[Token]) -> bool:
    """TABLESAMPLE or SAMPLE BERNOULLI / SYSTEM: the clause's words, never a back-quoted name."""
    return any(
        (_is_word(t, "TABLESAMPLE") and nxt.kind == "punct" and nxt.text == "(")
        or (_is_word(t, "SAMPLE") and nxt.kind == "word" and nxt.value in SAMPLE_METHODS)
        for t, nxt in zip(tokens, tokens[1:])
    )


# A string Databricks casts to a date or timestamp reads the clock when, trimmed and case-folded, it starts with a
# special value (on dev's warehouse, 2026-11-16: DATE 'today', TIMESTAMP 'now', CAST('today' AS DATE) and
# to_date('today') each return the current date).
SPECIAL_VALUES = ("epoch", "today", "yesterday", "tomorrow", "now")
_SPECIAL = re.compile(rf"({'|'.join(SPECIAL_VALUES)})(?![a-z0-9])")
TYPED_LITERALS = frozenset({"DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ"})
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)
_ISO_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?)?(Z|[+-]\d{2}:\d{2})?", re.ASCII)
CONVERTERS = frozenset({"DATE", "TIMESTAMP", "TO_DATE", "TO_TIMESTAMP", "CAST", "TRY_CAST"})
# Words inside a call's brackets that never name a column. A type is one only after AS or before a string, and a
# unit only after an interval's value, so a column named date or day still reads as a column. With them these
# cover route._SQL_WORDS (a test holds the copy to it).
_KEYWORDS = frozenset({
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "ORDER", "HAVING", "LIMIT", "AS", "AND", "OR", "NOT", "IN", "BETWEEN",
    "IS", "NULL", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "ALL", "ASC", "DESC", "NULLS", "FIRST", "LAST",
    "LIKE", "ILIKE", "RLIKE", "REGEXP", "TRUE", "FALSE", "WITH", "INTERVAL", "OVER", "PARTITION", "ROWS", "RANGE",
    "UNBOUNDED", "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "FILTER", "ESCAPE", "FOR", "EXISTS", "DIV", "UNKNOWN"})
_TYPES = TYPED_LITERALS | frozenset({"STRING", "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT",
                                     "DECIMAL", "DEC", "NUMERIC", "BOOLEAN", "VARCHAR", "CHAR"})
_UNITS = frozenset({"YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND",
                    "MICROSECOND", "YEARS", "MONTHS", "WEEKS", "DAYS", "HOURS", "MINUTES", "SECONDS"})
_TRIMMED = "".join(chr(c) for c in range(33)) + "\x7f"


def _trimmed(text: str) -> str:
    """As Databricks trims a string before reading a special value: whitespace and control characters."""
    return text.lstrip(_TRIMMED).lstrip().casefold()


def _literal_runs(tokens: list[Token]) -> list[str]:
    """Each value Databricks reads from a run of string literals: adjacent ones ('to' 'day' is 'today') and ones
    joined by || ('to' || 'day')."""
    runs, i = [], 0
    while i < len(tokens):
        if tokens[i].kind != "string":
            i += 1
            continue
        parts, j = [tokens[i].value], i + 1
        while j < len(tokens):
            if tokens[j].kind == "string":
                parts.append(tokens[j].value)
                j += 1
            elif (j + 2 < len(tokens) and tokens[j].text == "|" and tokens[j + 1].text == "|"
                  and tokens[j].kind == tokens[j + 1].kind == "punct" and tokens[j + 2].kind == "string"):
                parts.append(tokens[j + 2].value)
                j += 3
            else:
                break
        runs.append("".join(parts))
        i = j
    return runs


def _adjacent_value(tokens: list[Token], i: int) -> str | None:
    """The literal a typed word at ``i`` reads (DATE 'a' 'b' is DATE 'ab'), or None when no string follows."""
    parts, j = [], i + 1
    while j < len(tokens) and tokens[j].kind == "string":
        parts.append(tokens[j].value)
        j += 1
    return "".join(parts) if parts else None


def _iso(word: str, value: str) -> bool:
    return bool((_ISO_DATE if word == "DATE" else _ISO_TIMESTAMP).fullmatch(value))


def _close(depths: list[int], tokens: list[Token], open_at: int) -> int:
    """The index of the bracket that closes the one at ``open_at`` (the end when it's unclosed)."""
    return next((j for j in range(open_at + 1, len(tokens))
                 if depths[j] == depths[open_at] and tokens[j].kind == "punct" and tokens[j].text == ")"), len(tokens))


def _reads_a_column(args: list[Token]) -> bool:
    """Whether a call's brackets name a column: a back-quoted name, or a word that is no keyword, no type in a
    type's place and no unit in a unit's place, and isn't itself called."""
    for k, t in enumerate(args):
        prev = args[k - 1] if k > 0 else None
        nxt = args[k + 1] if k + 1 < len(args) else None
        if nxt is not None and nxt.kind == "punct" and nxt.text == "(":
            continue
        if t.kind == "ident":
            return True
        if t.kind != "word" or t.value in _KEYWORDS:
            continue
        if t.value in _TYPES and ((prev is not None and _is_word(prev, "AS")) or (nxt is not None and nxt.kind == "string")):
            continue
        if t.value in _UNITS and prev is not None and prev.kind in ("number", "string"):
            continue
        return True
    return False


def _iso_conversion(name: str, args: list[Token]) -> bool:
    """CAST('2026-01-01' AS DATE), to_date('2026-01-01'), TIMESTAMP('2026-01-01 08:00'): one ISO literal."""
    if not args or args[0].kind != "string":
        return False
    if name in ("CAST", "TRY_CAST"):
        if len(args) != 3 or not _is_word(args[1], "AS"):
            return False
        target = args[2].value if args[2].kind == "word" else ""
        return target in TYPED_LITERALS and _iso(target, args[0].value)
    return len(args) == 1 and _iso("DATE" if name in ("DATE", "TO_DATE") else "TIMESTAMP", args[0].value)


def _literal_clock(tokens: list[Token], depths: list[int]) -> tuple[bool, bool]:
    """(a constant string call, a clock read by a literal). The allow-list: no literal run starts with a special
    value; a typed literal holds an ISO date or timestamp; a call whose brackets hold a string and no column is an
    ISO conversion, since any other builds a string the engine may read as a special value."""
    clock = any(_SPECIAL.match(_trimmed(value)) for value in _literal_runs(tokens))
    for i, t in enumerate(tokens):
        if t.kind == "word" and t.value in TYPED_LITERALS:
            value = _adjacent_value(tokens, i)
            if value is not None and not _iso(t.value, value):
                clock = True
    constant = False
    for i, (t, nxt) in enumerate(pairwise(tokens)):
        if not (nxt.kind == "punct" and nxt.text == "(") or t.kind not in ("word", "ident"):
            continue
        if t.kind == "word" and (t.value in _PAREN_WORDS or t.value in _AFTER_PAREN):
            continue
        args = tokens[i + 2:_close(depths, tokens, i + 1)]
        if any(a.kind == "string" for a in args) and not _reads_a_column(args):
            if not (t.kind == "word" and t.value in CONVERTERS and _iso_conversion(t.value, args)):
                constant = True
    return constant, clock


def shape_findings(sql: object) -> tuple[str, ...]:
    """The findings of ``FINDINGS`` that ``sql`` shows, in that order; empty when its shape is stable."""
    if not isinstance(sql, str) or not sql.strip():
        return (NO_SQL,)
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return (UNPARSEABLE,)
    if not tokens:
        return (NO_SQL,)
    depths = _depths(tokens)
    found = []
    if _unordered_limit(tokens, depths):
        found.append(UNORDERED_LIMIT)
    unknown, clock = _unstable_calls(tokens)
    constant, literal_clock = _literal_clock(tokens, depths)
    if unknown or constant or _calls(tokens, NONDETERMINISTIC_CALLS):
        found.append(NONDETERMINISTIC_FUNCTION)
    if _sampling(tokens):
        found.append(SAMPLING)
    # A bare clock word reads the clock with or without brackets; a back-quoted one only when called (else a column).
    if (clock or literal_clock or any(t.kind == "word" and t.value in CLOCK_WORDS for t in tokens)
            or _calls(tokens, CLOCK_WORDS)):
        found.append(CLOCK_FUNCTION)
    return tuple(found)
