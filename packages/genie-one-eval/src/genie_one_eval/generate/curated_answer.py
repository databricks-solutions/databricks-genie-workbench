"""Whether a curated statement answers a table cell (package/benchmark.yaml 1.71). The one rule the route
(route_cell's table branch) and the planner (plan._cell_forecast) both call, so the plan's forecast and the route's
level can't disagree.

A Genie Agent's benchmark or a dashboard dataset over a table keys a cell only when its result is that cell's answer.
A dashboard dataset is a widget's input (often SELECT *), not an answer, so it keys none; the cell is then built from
the measure's owner definition (a dashboard widget's field, dashboard_semantics) or corroborated.

A statement answers the cell when, read as one SELECT over the cell's table (joins allowed, as an owner's benchmark
may join; no subquery, star, DISTINCT, HAVING, LIMIT, set operation or window):
- its plain select items are the cell's grouping columns and time grain (``DATE_TRUNC('<GRAIN>', <time dim>)``), as
  the builder (measure_sql) writes them for the cell, in any order and under any alias;
- its GROUP BY groups by the same (an ordinal reads as the select item it names);
- its WHERE is the cell's filters, conjunct by conjunct, as the builder writes them;
- it computes one aggregate, the cell's measure: the measure's definition expression (the table record's, e.g. a
  widget field's ``SUM(`amount`)``); or, when the measure has no owner definition (the table's own candidate), an
  aggregate the statement names as the measure (``... AS amount``). A lookup cell (no measure) has no aggregate.
Names compare case-insensitively with their quoting and their table qualifier removed.

Several statements over the table: the one that answers keys the cell (two that compute the same aggregate are one
answer; the first by ref keys it); two that answer with different aggregates are a conflict (``AmbiguousCurated``),
never a silent pick; none answers, none keys it. Pure: no client, no warehouse.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from genie_one_eval.generate import levels
from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql
from genie_one_eval.generate.scope import _AGGREGATES
from genie_one_eval.sqlcheck import SqlParseError, single_statement, tokenize

# plan_cell filter ops -> the builder's (route.OP_OF); a route-form op passes as itself
_OPS = {"eq": "eq", "in": "in", "range": "between", "between": "between", "gte": "gte", "lte": "lte"}
# words that make a statement something other than one plain SELECT whose rows are the cell's answer
_REFUSED = frozenset({"HAVING", "LIMIT", "OFFSET", "QUALIFY", "UNION", "INTERSECT", "EXCEPT", "MINUS", "WINDOW",
                      "OVER", "LATERAL", "TABLESAMPLE", "PIVOT", "UNPIVOT", "CLUSTER", "DISTRIBUTE", "SORT",
                      "GROUPING", "ROLLUP", "CUBE", "VALUES"})
# words that never stand as a bare alias after an item or a table
_RESERVED = frozenset({"AS", "AND", "OR", "NOT", "IS", "IN", "NULL", "TRUE", "FALSE", "END", "CASE", "WHEN", "THEN",
                       "ELSE", "BETWEEN", "LIKE", "ILIKE", "DISTINCT", "ALL", "ASC", "DESC", "INTERVAL", "YEAR",
                       "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "JOIN", "INNER", "LEFT",
                       "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL", "SEMI", "ANTI", "ON", "USING", "WHERE", "GROUP",
                       "ORDER", "BY", "FROM", "SELECT"})


@dataclass(frozen=True)
class Answer:
    """``statement``: the curated statement that keys the cell, or None; ``conflict``: two answer it differently."""
    statement: Any = None
    conflict: bool = False


@dataclass(frozen=True)
class _Item:
    norm: tuple
    alias: str | None
    aggregate: bool


@dataclass(frozen=True)
class _Shape:
    items: tuple[_Item, ...]
    where: tuple
    group: tuple
    aliases: frozenset


def route_filters(filters) -> list[dict] | None:
    """A cell's filters as the builder takes them ({dimension, op, values}, the route's ops), from a plan cell's
    (mappings or PlanFilter objects); None for one whose op or values the route refuses."""
    out = []
    for f in filters or ():
        if isinstance(f, Mapping):
            dimension, op, values = f.get("dimension"), f.get("op"), f.get("values")
        else:
            dimension, op, values = f.dimension, f.op, f.values
        if op not in _OPS or not isinstance(values, (list, tuple)) or not values:
            return None
        out.append({"dimension": dimension, "op": _OPS[op], "values": list(values)})
    return out


def answering(statements: Sequence[Any], sem, measure: str | None, group_by: Sequence[str],
              filters: Sequence[Mapping] | None, time_grain: str | None) -> Answer:
    """The curated statement among ``statements`` (each with ``sql`` and ``ref``, over the cell's table) that answers
    the cell over ``sem`` (an AssetSemantics) with ``measure``, ``group_by``, ``filters`` (route form,
    ``route_filters``) and ``time_grain``; see the module's rule."""
    if sem is None or filters is None or not statements:
        return Answer()
    try:
        expected_sql = measure_sql(sem, measure, group_by=list(group_by), filters=list(filters),
                                   time_grain=time_grain)
    except (MeasureSqlError, ValueError, TypeError):  # the builder refuses the cell: no statement is matched to it
        return Answer()
    ref = sem.asset_ref
    expected = _shape(expected_sql, ref)
    if expected is None:
        return Answer()
    found: list[tuple[Any, tuple]] = []
    for s in statements:
        sql = s.sql
        shape = _shape(sql, ref) if isinstance(sql, str) else None
        form = _answers(shape, expected, sem, measure) if shape is not None else None
        if form is not None:
            found.append((s, form))
    if len({form for _, form in found}) > 1:
        return Answer(conflict=True)
    if not found:
        return Answer()
    return Answer(min((s for s, _ in found), key=lambda s: str(s.ref)))


def _answers(shape: _Shape, expected: _Shape, sem, measure: str | None) -> tuple | None:
    """The statement's aggregate (normalised) when ``shape`` answers the cell ``expected`` describes; else None."""
    def dims(s):
        return sorted(i.norm for i in s.items if not i.aggregate)

    if dims(shape) != dims(expected) or sorted(shape.group) != sorted(expected.group):
        return None
    if sorted(shape.where) != sorted(expected.where):
        return None
    aggregates = [i for i in shape.items if i.aggregate]
    if measure is None:
        return () if not aggregates else None
    if len(aggregates) != 1:
        return None
    (agg,) = aggregates
    expr = dict(sem.exprs).get(measure)
    source = dict(sem.sources).get(measure)
    owner = source is not None and source.kind in levels.OWNER_DEFINITIONS
    if isinstance(expr, str):
        try:
            definition = _norm(tokenize(expr), expected.aliases)
        except (SqlParseError, RecursionError):
            definition = None
        if agg.norm == definition:
            return agg.norm
    if not owner and agg.alias == measure.casefold():
        return agg.norm
    return None


def _named(t) -> bool:
    return t.kind in ("word", "ident")


def _chain(tokens, i) -> tuple[list[str], int]:
    """The dotted name starting at ``i`` (its parts, casefolded) and the index after it."""
    parts, j = [tokens[i].value.casefold()], i
    while j + 2 < len(tokens) and tokens[j + 1].text == "." and _named(tokens[j + 2]):
        parts.append(tokens[j + 2].value.casefold())
        j += 2
    return parts, j + 1


def _norm(tokens, aliases) -> tuple:
    out: list[tuple[str, str]] = []
    i = 0
    while i < len(tokens):
        t = tokens[i]
        if _named(t):
            parts, i = _chain(tokens, i)
            if len(parts) > 1 and ".".join(parts[:-1]) in aliases:
                parts = parts[-1:]
            out.append(("n", ".".join(parts)))
            continue
        if t.kind == "string":
            grain = len(out) >= 2 and out[-2] == ("n", "date_trunc") and out[-1] == ("p", "(")
            out.append(("s", t.value.upper() if grain else t.value))
        elif t.kind == "number":
            out.append(("#", t.text))
        else:
            out.append(("p", t.text))
        i += 1
    return tuple(out)


def _split(tokens, at) -> list[list]:
    """``tokens`` split at depth-0 tokens for which ``at(tokens, i)`` holds (each part without the separator)."""
    parts, cur, depth = [], [], 0
    for i, t in enumerate(tokens):
        if t.text == "(":
            depth += 1
        elif t.text == ")":
            depth -= 1
        if depth == 0 and at(tokens, i):
            parts.append(cur)
            cur = []
            continue
        cur.append(t)
    parts.append(cur)
    return parts


def _conjuncts(tokens) -> list[list]:
    """A WHERE's depth-0 AND conjuncts; a BETWEEN's own AND stays in its conjunct; any depth-0 OR keeps it whole."""
    depth, pending, cuts = 0, 0, []
    for i, t in enumerate(tokens):
        if t.text == "(":
            depth += 1
        elif t.text == ")":
            depth -= 1
        elif depth == 0 and t.kind == "word":
            if t.value == "OR":
                return [tokens]
            if t.value == "BETWEEN":
                pending += 1
            elif t.value == "AND":
                if pending:
                    pending -= 1
                else:
                    cuts.append(i)
    out, start = [], 0
    for c in cuts:
        out.append(tokens[start:c])
        start = c + 1
    out.append(tokens[start:])
    return out


def _alias(item) -> tuple[list, str | None]:
    if len(item) >= 3 and item[-2].kind == "word" and item[-2].value == "AS" and _named(item[-1]):
        return item[:-2], item[-1].value.casefold()
    last, before = (item[-1], item[-2]) if len(item) >= 2 else (None, None)
    if (last is not None and _named(last) and not (last.kind == "word" and last.value in _RESERVED)
            and before.text != "." and (before.text == ")" or before.kind in ("string", "number")
                                        or (_named(before) and not (before.kind == "word" and before.value in _RESERVED)))):
        return item[:-1], last.value.casefold()
    return item, None


def _aliases(tokens, ref: str) -> frozenset | None:
    """The names the cell's table goes by in a FROM clause (its full name, its shorter forms and its alias), or None
    unless the clause names it exactly once."""
    found, names, i = 0, set(), 0
    while i < len(tokens):
        if not _named(tokens[i]) or (tokens[i].kind == "word" and tokens[i].value in _RESERVED):
            i += 1
            continue
        parts, j = _chain(tokens, i)
        if ".".join(parts) == ref:
            found += 1
            names |= {".".join(parts[k:]) for k in range(len(parts))}
            if j + 1 < len(tokens) and tokens[j].kind == "word" and tokens[j].value == "AS" and _named(tokens[j + 1]):
                names.add(tokens[j + 1].value.casefold())
            elif j < len(tokens) and _named(tokens[j]) and not (tokens[j].kind == "word"
                                                                and tokens[j].value in _RESERVED):
                names.add(tokens[j].value.casefold())
        i = j
    return frozenset(names) if found == 1 else None


def _shape(sql: str, ref: str) -> _Shape | None:
    """The statement read as one plain SELECT over ``ref``; None when it isn't one."""
    try:
        tokens = single_statement(sql)
    except (SqlParseError, RecursionError):
        return None
    if not tokens or tokens[0].kind != "word" or tokens[0].value != "SELECT":
        return None
    words = [(i, t.value) for i, t in enumerate(tokens) if t.kind == "word"]
    if any(v in _REFUSED for _, v in words) or any(v == "SELECT" for i, v in words if i > 0):
        return None
    if len(tokens) > 1 and tokens[1].kind == "word" and tokens[1].value in ("DISTINCT", "ALL"):
        return None
    depth, top = 0, {}
    for i, t in enumerate(tokens):
        if t.text == "(":
            depth += 1
        elif t.text == ")":
            depth -= 1
        elif depth == 0 and t.kind == "word" and t.value in ("FROM", "WHERE", "GROUP", "ORDER"):
            top.setdefault(t.value, i)
    if "FROM" not in top:
        return None
    order = [top[k] for k in ("FROM", "WHERE", "GROUP", "ORDER") if k in top]
    if order != sorted(order):
        return None

    def clause(name, skip=1):
        if name not in top:
            return []
        start = top[name] + skip
        ends = [p for p in order if p > top[name]]
        return tokens[start:ends[0] if ends else len(tokens)]

    aliases = _aliases(clause("FROM"), ref)
    if aliases is None:
        return None
    items = []
    for item in _split(tokens[1:top["FROM"]], lambda ts, i: ts[i].text == ","):
        if not item or item[-1].text == "*":  # SELECT * or t.*: columns nobody listed
            return None
        expr, alias = _alias(item)
        aggregate = any(t.kind == "word" and t.value in _AGGREGATES and k + 1 < len(expr) and expr[k + 1].text == "("
                        for k, t in enumerate(expr))
        items.append(_Item(_norm(expr, aliases), alias, aggregate))
    where = tuple(_norm(c, aliases) for c in _conjuncts(clause("WHERE"))) if "WHERE" in top else ()
    group: list[tuple] = []
    if "GROUP" in top:
        body = clause("GROUP")
        if not body or body[0].kind != "word" or body[0].value != "BY":
            return None
        for part in _split(body[1:], lambda ts, i: ts[i].text == ","):
            if len(part) == 1 and part[0].kind == "number" and part[0].text.isdigit():
                k = int(part[0].text)
                if not 1 <= k <= len(items):
                    return None
                group.append(items[k - 1].norm)
            elif part:
                group.append(_norm(part, aliases))
            else:
                return None
    return _Shape(tuple(items), where, tuple(group), aliases)
