"""The result tables a Genie One answer shows, and whether a query result is one of them.

A hand-off's answer embeds the agent's result as a Markdown table, Genie One's own copy of it, so
where time can't tell whose an agent conversation is (tracing/handoff.py), the table can. The match
is loose on presentation: case, spacing, Markdown emphasis and links, thousands separators,
currency and percent signs, the suffixes K, M, B and T, and a number rounded (within half a unit
of the last digit shown) or cut toward zero (less than one unit short) to the digits shown. It is
strict on content: every shown row, in order from the result's first row, and every
shown column read from a result column of its own. A table it can't read shows nothing.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, DecimalException
from typing import Any

from genie_one_eval.contracts.observation import QueryResult


@dataclass(frozen=True)
class ShownTable:
    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]


# Each pattern stays linear on any text (D-LINKRE): no repeated group holds an unbounded quantifier, no
# two space runs meet around an optional part, and a link's text and target stop at the next bracket or
# parenthesis, so no start rescans the rest.
_SEPARATOR_CELL = re.compile(r":?-+:?")
_LINK = re.compile(r"\[([^\[\]]*)\]\([^()]*\)")
_NUMBER = re.compile(
    r"^(?P<sign>[-+\u2212]?)\s*(?:[$\u20ac\u00a3\u00a5]\s*)?(?P<sign2>[-+\u2212]?)"
    r"(?P<digits>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\.\d+)\s*"
    r"(?P<suffix>%|k|m|mm|b|bn|t|thousand|million|billion|trillion)?$"
)
_SCALE = {"k": 3, "thousand": 3, "m": 6, "mm": 6, "million": 6, "b": 9, "bn": 9, "billion": 9, "t": 12, "trillion": 12}
_NULLS = {"", "null", "none", "n/a", "na", "-", "\u2014", "\u2013"}
_DATE = re.compile(r"^\d{4}(-\d{2}){0,2}$")


def answer_tables(markdown: str | None) -> list[ShownTable]:
    """Every Markdown table in the answer whose rows are all its header's width."""
    lines = _without_comments(markdown or "").splitlines()
    tables, i = [], 0
    while i + 1 < len(lines):
        if "|" in lines[i] and _is_separator(lines[i + 1]):
            headers = _cells(lines[i])
            rows, j = [], i + 2
            while j < len(lines) and "|" in lines[j] and lines[j].strip():
                rows.append(_cells(lines[j]))
                j += 1
            if rows and all(len(r) == len(headers) for r in rows):
                tables.append(ShownTable(tuple(headers), tuple(tuple(r) for r in rows)))
            i = j
        else:
            i += 1
    return tables


def _without_comments(text: str) -> str:
    """The text without its ``<!-- ... -->`` comments; an unclosed one stays as written."""
    kept, i = [], 0
    while (start := text.find("<!--", i)) != -1 and (end := text.find("-->", start + 4)) != -1:
        kept.append(text[i:start])
        i = end + 3
    kept.append(text[i:])
    return "".join(kept)


def _is_separator(line: str) -> bool:
    """A table's delimiter row: cells of one or more dashes, each with an optional colon either side."""
    s = line.strip().removeprefix("|").removesuffix("|")
    return all(_SEPARATOR_CELL.fullmatch(c.strip()) for c in s.split("|"))


def _cells(line: str) -> list[str]:
    s = line.strip()
    s = s[1:] if s.startswith("|") else s
    s = s[:-1] if s.endswith("|") and not s.endswith("\\|") else s
    return [c.replace("\\|", "|").strip() for c in re.split(r"(?<!\\)\|", s)]


def shows(table: ShownTable, result: QueryResult) -> bool:
    """Whether the table is the result shown: its rows the result's first rows in order, and each of
    its columns one result column of its own, cell by cell (presentation loose, content strict)."""
    rows = result.rows_sample
    n = len(table.rows)
    if n == 0 or n > len(rows) or not table.headers:
        return False
    width = len(result.columns)
    fits = [{k for k in range(width)
             if all(isinstance(rows[i], list) and k < len(rows[i]) and cell_matches(table.rows[i][j], rows[i][k])
                    for i in range(n))}
            for j in range(len(table.headers))]
    return _each_its_own(fits)


def might_show(table: ShownTable, result: QueryResult) -> bool:
    """Looser than ``shows``: each shown row is some row of the result, in any order, and each shown
    column fits a result column of its own. Only for ruling a conversation in as one an answer may
    show, so a re-sorted copy counts; a looser match here makes a claim harder, never easier."""
    rows = [r for r in result.rows_sample if isinstance(r, list)]
    if not table.rows or not table.headers or len(table.rows) > len(rows):
        return False

    def fits(cell: str, k: int) -> bool:
        return any(k < len(r) and cell_matches(cell, r[k]) for r in rows)

    columns = [{k for k in range(len(result.columns)) if all(fits(row[j], k) for row in table.rows)}
               for j in range(len(table.headers))]
    if not _each_its_own(columns):
        return False
    return all(any(all(any(k < len(r) and cell_matches(row[j], r[k]) for k in columns[j]) for j in range(len(row)))
                   for r in rows)
               for row in table.rows)


def answer_shows(markdown: str | None, result: QueryResult) -> bool:
    return any(shows(t, result) for t in answer_tables(markdown))


def _each_its_own(fits: list[set[int]]) -> bool:
    """Whether every shown column gets a distinct result column it fits (a bipartite matching)."""
    owner: dict[int, int] = {}

    def place(j: int, seen: set[int]) -> bool:
        for k in fits[j]:
            if k in seen:
                continue
            seen.add(k)
            if k not in owner or place(owner[k], seen):
                owner[k] = j
                return True
        return False

    return all(place(j, set()) for j in range(len(fits)))


def _text(value: str) -> str:
    s = _LINK.sub(r"\1", value)
    s = re.sub(r"[*_`~]", "", s).strip().strip("\"'")
    return " ".join(s.split()).casefold()


def cell_matches(shown: str, value: Any) -> bool:
    """One shown cell against one result value, presentation loose."""
    s = _text(shown)
    if value is None:
        return s in _NULLS
    v = _text(str(value))
    if s == v:
        return True
    if s in ("true", "yes") or s in ("false", "no"):
        return v == ("true" if s in ("true", "yes") else "false")
    if _DATE.match(s) and v.startswith(s) and (len(v) == len(s) or v[len(s)] in "-t "):
        return True
    return _number_matches(s, v)


def _number_matches(shown: str, value: str) -> bool:
    """A value the arithmetic can't hold (an ID like ``12e3456789012``) matches nothing."""
    m = _NUMBER.match(shown)
    if m is None:
        return False
    try:
        return _number_fits(m, Decimal(value))
    except DecimalException:
        return False


def _number_fits(m: re.Match, actual: Decimal) -> bool:
    if not actual.is_finite():
        return False
    digits = m["digits"].replace(",", "")
    places = len(digits.split(".")[1]) if "." in digits else 0
    number = Decimal(digits)
    if "-" in (m["sign"] + m["sign2"]) or "\u2212" in (m["sign"] + m["sign2"]):
        number = -number
    suffix = m["suffix"]
    unit = Decimal(1).scaleb(-places)  # one unit of the last digit shown: rounded or cut
    if suffix == "%":
        candidates = [actual, actual * 100]
    elif suffix in _SCALE:
        candidates = [actual.scaleb(-_SCALE[suffix])]
    else:
        candidates = [actual]
    return any(_rounded_or_cut(c, number, unit) for c in candidates)


def _rounded_or_cut(actual: Decimal, shown: Decimal, unit: Decimal) -> bool:
    """``shown`` is ``actual`` rounded to the digits shown (within half a unit), or cut toward zero
    (the same sign, and less than one unit short in magnitude). Nothing else: 3.1 isn't 3.2."""
    if abs(actual - shown) <= unit / 2:
        return True
    return (actual >= 0) == (shown >= 0) and Decimal(0) <= abs(actual) - abs(shown) < unit
