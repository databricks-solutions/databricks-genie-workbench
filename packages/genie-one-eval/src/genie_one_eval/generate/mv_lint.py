"""How to query a metric view: the one rule text every SQL-writing prompt sends, and the lint that holds model SQL to it
before the warehouse sees it (ADR-055; package/benchmark.yaml 1.8).

Each rule is a measured fact, not a reading of the docs: tests/fixtures/metric_view_conformance.yaml lists each query
shape with the warehouse's answer (ok, or its error class) and this lint's codes, the unit tests hold the lint to it,
and tests/e2e/g1e/mv_conformance.py holds it to a real metric view.

``lint`` reads every query block whose FROM or JOIN names the view by its full name, and only that block's own tokens
(a CTE or subquery reading the view is its own block; an outer query reading a CTE's columns isn't checked). Its codes:
- ``measure_unwrapped``: a measure read other than as ``MEASURE(m)`` or ``AGG(m)`` (a select alias named like a
  measure, with or without AS, may be read back in ORDER BY, HAVING or QUALIFY, outside an aggregate);
- ``measure_reaggregated``: a measure, wrapped or not, inside another aggregate (``SUM(m)``, ``SUM(MEASURE(m))``);
  a window over a wrapped one (``SUM(MEASURE(m)) OVER ()``, a share of the total) is fine;
- ``measure_in_where`` and ``measure_in_group_by``: a measure in either clause;
- ``measure_as_window``: ``MEASURE(m) OVER (...)``; a window over a measure (``RANK() OVER (ORDER BY MEASURE(m))``) is
  fine;
- ``select_star``: ``*`` or ``alias.*`` in the select list (``COUNT(*)`` is fine);
- ``join_at_query_time``: a JOIN or a comma relation in the block that reads the view;
- ``dimension_ungrouped``: a measure and a dimension outside any aggregate in the select list, and no GROUP BY.
A statement the tokenizer can't read gives no codes, and SQL errors that aren't metric view rules (a GROUP BY that
leaves a selected column out) aren't read: the lint is a pre-check that names misuse before a statement is spent,
never the only gate, and the warehouse still refuses what it refuses.
"""

from __future__ import annotations

from collections.abc import Collection

from genie_one_eval.generate.scope import _AGGREGATES
from genie_one_eval.sqlcheck import SqlParseError, tokenize

RULES = (
    "On a metric view: read every measure as MEASURE(`name`), never bare and never inside another aggregate (not "
    "SUM(`name`), not SUM(MEASURE(`name`))). Select dimensions by name and group by every dimension you select "
    "(GROUP BY ALL does). Never put a measure in WHERE or GROUP BY: filter on a measure in HAVING. Never SELECT *, "
    "never join the metric view to anything, and never use MEASURE() as a window function."
)
CODES = ("measure_unwrapped", "measure_reaggregated", "measure_in_where", "measure_in_group_by", "measure_as_window",
         "select_star", "join_at_query_time", "dimension_ungrouped")
WRAPPERS = frozenset({"MEASURE", "AGG"})
AGGREGATES = (_AGGREGATES - WRAPPERS) | frozenset({
    "TRY_SUM", "TRY_AVG", "MAX_BY", "MIN_BY", "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG", "FIRST", "LAST", "ANY",
    "SOME", "EVERY", "BOOL_AND", "BOOL_OR", "APPROX_PERCENTILE", "PERCENTILE_CONT", "PERCENTILE_DISC", "MODE", "STD",
    "CORR", "COVAR_POP", "COVAR_SAMP", "KURTOSIS", "SKEWNESS", "LISTAGG", "STRING_AGG", "BIT_AND", "BIT_OR", "BIT_XOR"})
_AGGREGATED = AGGREGATES | WRAPPERS | {"FILTER"}  # a dimension inside one of these is aggregated, not selected
_CLAUSES = {"SELECT": "select", "FROM": "from", "WHERE": "where", "HAVING": "having", "QUALIFY": "qualify",
            "LIMIT": "other", "OFFSET": "other", "WINDOW": "other"}
_SET_OPS = frozenset({"UNION", "INTERSECT", "EXCEPT", "MINUS"})
_ALIAS_READS = frozenset({"order", "having", "qualify"})
_STAR_AFTER = frozenset({"SELECT", "DISTINCT", "ALL", ",", "."})
_NOT_ALIAS = frozenset({"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "QUALIFY", "WINDOW", "JOIN", "INNER",
                        "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "SEMI", "ANTI", "ON", "USING", "UNION",
                        "INTERSECT", "EXCEPT", "MINUS", "LATERAL", "PIVOT", "UNPIVOT", "TABLESAMPLE"})
# A bracket after one of these groups, lists or opens a subquery; it never calls (route._PAREN_WORDS' list).
_KEYWORDS = frozenset({"SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IN", "IS", "ON", "USING", "JOIN", "UNION",
                       "INTERSECT", "EXCEPT", "MINUS", "CASE", "WHEN", "THEN", "ELSE", "AS", "BY", "EXISTS", "HAVING",
                       "BETWEEN", "LIKE", "ILIKE", "RLIKE", "LATERAL", "WITH", "DISTINCT", "ALL", "QUALIFY"})


def lint(sql: str, *, asset_ref: str, measures: Collection[str], dimensions: Collection[str]) -> tuple[str, ...]:
    """The codes, in ``CODES`` order, of the rules ``sql`` breaks over the metric view ``asset_ref``; () when clean,
    when no block names the view by its full name, or when the statement doesn't tokenize."""
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return ()
    return _Lint(tokens, asset_ref, measures, dimensions).codes()


class _Lint:
    def __init__(self, tokens, asset_ref, measures, dimensions):
        self.t = tokens
        self.ref = [p.casefold() for p in asset_ref.split(".")]
        self.measures = {m.casefold() for m in measures}
        self.dimensions = {d.casefold() for d in dimensions}
        self.depth, self.opener = [], []  # each token's bracket depth, and the index of the "(" it sits inside
        stack: list[int] = []
        for i, tok in enumerate(tokens):
            if tok.text == ")" and tok.kind == "punct" and stack:
                stack.pop()
            self.depth.append(len(stack))
            self.opener.append(stack[-1] if stack else None)
            if tok.text == "(" and tok.kind == "punct":
                stack.append(i)

    # --- tokens -----------------------------------------------------------------------------------------------
    def word(self, i):
        return self.t[i].value if 0 <= i < len(self.t) and self.t[i].kind == "word" else None

    def text(self, i):
        return self.t[i].text if 0 <= i < len(self.t) else None

    def name(self, i):
        tok = self.t[i] if 0 <= i < len(self.t) else None
        return tok.value.casefold() if tok is not None and tok.kind in ("word", "ident") else None

    def chain(self, i) -> tuple[int, list[str]] | None:
        """The dotted name starting at ``i``: its end and its parts; None unless ``i`` starts one."""
        if self.name(i) is None or self.text(i - 1) == ".":
            return None
        j = i + 1
        while self.text(j) == "." and self.name(j + 1) is not None:
            j += 2
        return j, [self.name(k) for k in range(i, j, 2)]

    def call_openers(self, i) -> list[int]:
        """The ``(`` of each call whose brackets hold token ``i``, innermost first. A bracket after a keyword
        (``SELECT (``, ``IN (``, ``AND (``...) or after punctuation groups and is skipped."""
        out, o = [], self.opener[i]
        while o is not None:
            fn = self.word(o - 1)
            if fn is not None and fn not in _KEYWORDS:
                out.append(o)
            o = self.opener[o]
        return out

    def calls_around(self, i) -> list[str]:
        """The functions whose brackets hold token ``i``, innermost first, upper-cased."""
        return [self.word(o - 1) for o in self.call_openers(i)]

    def call_of(self, i) -> str | None:
        """The function whose brackets hold token ``i`` most closely; None outside every call."""
        around = self.calls_around(i)
        return around[0] if around else None

    def windowed(self, o) -> bool:
        """True when the call whose ``(`` is at ``o`` is a window function: its ``)`` is followed by OVER."""
        close = next((j for j in range(o + 1, len(self.t)) if self.text(j) == ")" and self.depth[j] == self.depth[o]),
                     None)
        return close is not None and self.word(close + 1) == "OVER"

    def implicit_alias(self, i, d, clause) -> bool:
        """A select item's alias written without AS (``MEASURE(m) total``): a name right after the item's last
        token, and before the next item or FROM."""
        if clause != "select" or self.depth[i] != d or self.name(i) is None:
            return False
        if not ((self.text(i + 1) == "," and self.depth[i + 1] == d) or self.word(i + 1) == "FROM"):
            return False
        before = self.t[i - 1] if i > 0 else None
        return before is not None and (before.text == ")" or before.kind in ("ident", "string", "number")
                                       or (before.kind == "word" and before.value not in _KEYWORDS))

    # --- blocks -----------------------------------------------------------------------------------------------
    def blocks(self):
        """Each SELECT's block: (start, end, own token indexes), nested blocks' tokens left out."""
        spans = []
        for s, tok in enumerate(self.t):
            if tok.kind != "word" or tok.value != "SELECT":
                continue
            d, e = self.depth[s], s + 1
            while e < len(self.t) and self.depth[e] >= d and not (self.depth[e] == d and self.word(e) in _SET_OPS):
                e += 1
            spans.append((s, e))
        for s, e in spans:
            inner = [(a, b) for a, b in spans if s < a < e]
            own = [i for i in range(s, e) if not any(a <= i < b for a, b in inner)]
            yield s, e, own

    def codes(self) -> tuple[str, ...]:
        found: set[str] = set()
        for s, _, own in self.blocks():
            found |= self._block(s, own)
        return tuple(c for c in CODES if c in found)

    def _block(self, s, own) -> set[str]:
        d = self.depth[s]
        clause, clauses = None, {}
        for i in own:
            if self.depth[i] == d and self.t[i].kind == "word":
                w = self.t[i].value
                if w in _CLAUSES:
                    clause = _CLAUSES[w]
                elif w == "BY" and self.word(i - 1) == "GROUP":
                    clause = "group"
                elif w == "BY" and self.word(i - 1) == "ORDER":
                    clause = "order"
                elif w == "JOIN":
                    clause = "from"
            clauses[i] = clause
        relation = next((i + 1 for i in own if self.depth[i] == d and clauses[i] == "from"
                         and (self.word(i) in ("FROM", "JOIN") or self.text(i) == ",")
                         and self.chain(i + 1) is not None and self.chain(i + 1)[1] == self.ref), None)
        if relation is None:
            return set()
        end, _ = self.chain(relation)
        alias_at = end + 1 if self.word(end) == "AS" else end
        alias = self.name(alias_at) if (self.chain(alias_at) is not None and self.chain(alias_at)[0] == alias_at + 1
                                        and self.word(alias_at) not in _NOT_ALIAS) else None
        out: set[str] = set()
        if any(self.depth[i] == d and clauses[i] == "from" and (self.word(i) == "JOIN" or self.text(i) == ",")
               for i in own):
            out.add("join_at_query_time")
        implicit = {i for i in own if self.implicit_alias(i, d, clauses[i])}
        aliases = {self.name(i + 1) for i in own if self.word(i) == "AS" and clauses[i] == "select"
                   and self.depth[i] == d and self.name(i + 1) is not None} | {self.name(i) for i in implicit}
        grouped = any(clauses[i] == "group" for i in own)
        wrapped_in_select, loose_dimension = False, False
        skip = {relation, *range(relation, end), *([alias_at] if alias is not None else [])}
        for i in own:
            c = clauses[i]
            if c == "select" and self.depth[i] == d and self.text(i) == "*" and (
                    self.text(i - 1) in _STAR_AFTER or self.word(i - 1) in _STAR_AFTER):
                out.add("select_star")
            if c == "select" and self.word(i) in WRAPPERS and self.text(i + 1) == "(":
                wrapped_in_select = True
            ch = self.chain(i) if i not in skip else None
            if ch is None or self.text(ch[0]) == "(":  # not a name, or a call
                continue
            e, parts = ch
            head, last = parts[:-1], parts[-1]
            if head and not (head == [alias] or head == self.ref[len(self.ref) - len(head):]):
                continue  # another relation's column, or a struct field
            if (self.word(i - 1) == "AS" and c == "select") or i in implicit:
                continue  # an alias being defined
            if last in self.measures:
                out |= self._measure(i, e, c, last if not head else None, aliases)
            elif last in self.dimensions and c == "select" and not (set(self.calls_around(i)) & _AGGREGATED):
                loose_dimension = True
        if wrapped_in_select and loose_dimension and not grouped:
            out.add("dimension_ungrouped")
        return out

    def _measure(self, i, e, clause, bare, aliases) -> set[str]:
        wrapped = self.text(i - 1) == "(" and self.word(i - 2) in WRAPPERS and self.text(e) == ")"
        if clause == "where":
            return {"measure_in_where"}
        if clause == "group":
            return {"measure_in_group_by"}
        if not wrapped:
            if bare is not None and bare in aliases and clause in _ALIAS_READS and self.call_of(i) not in AGGREGATES:
                return set()  # the select alias, read back; inside an aggregate the name is the view's measure
            return {"measure_reaggregated" if self.call_of(i) in AGGREGATES else "measure_unwrapped"}
        out = set()
        outer = self.call_openers(i - 2)
        if outer and self.word(outer[0] - 1) in AGGREGATES and not self.windowed(outer[0]):
            out.add("measure_reaggregated")  # SUM(MEASURE(m)) OVER () is a window over the grouped rows: allowed
        if self.word(e + 1) == "OVER":
            out.add("measure_as_window")
        return out
