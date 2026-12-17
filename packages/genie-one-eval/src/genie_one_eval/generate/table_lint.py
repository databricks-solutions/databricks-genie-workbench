"""The rules for any statement over a table, as ``mv_lint`` holds the
rules for a metric view. ``lint`` names what a statement breaks before it runs, one code per rule, in ``CODES``
order; a new rule is one code:

- ``unreadable``: not one statement the tokenizer reads whole, or not a SELECT. A comment, a carriage return, a
  double-quoted string (an identifier under ANSI quoting), a parameter, a name outside ASCII or a digit-led token
  Databricks reads as a name is unreadable too, since the check must read what Databricks runs. Nothing else is
  checked then;
- ``subquery``: a nested SELECT, or WITH;
- ``set_operation``: UNION, INTERSECT, EXCEPT or MINUS;
- ``not_one_table``: a FROM that doesn't name the table, more than one FROM, a JOIN, a comma relation, LATERAL,
  VALUES, PIVOT or UNPIVOT, or anything after the table but a plain alias and a clause;
- ``select_star``: ``*`` or ``alias.*`` (``COUNT(*)`` is fine);
- ``unknown_name``: a name that isn't one of the table's columns, an SQL word, a select alias (where it's defined,
  or alone in ORDER BY), a CAST type, ``CURRENT_DATE``/``CURRENT_TIMESTAMP``, or ``DATE``/``TIMESTAMP`` before a
  literal; a qualified name is a column under the alias, or under a suffix of the table's ref when there is none;
- ``function_not_allowed``: a call to anything but an allow-listed built-in (``generate.scope``'s aggregates and
  scalar functions, the list ``route`` uses, without ``MEASURE``, which only a metric view has); a back-quoted,
  qualified or non-ASCII callee is never allowed.

Names compare case-insensitively, as Databricks resolves them. The lint is a pre-check that names misuse before a
statement is spent; the warehouse still refuses what it refuses.
"""

from __future__ import annotations

import re
from collections.abc import Collection

from genie_one_eval.generate.scope import _AGGREGATES, _SCALAR_FUNCTIONS
from genie_one_eval.sqlcheck import SqlParseError, tokenize

CODES = ("unreadable", "subquery", "set_operation", "not_one_table", "select_star", "unknown_name",
         "function_not_allowed")
FUNCTIONS = (_AGGREGATES - {"MEASURE"}) | _SCALAR_FUNCTIONS
# Words a statement may hold besides names: route._SQL_WORDS, held equal by a parity test until route reads this lint.
SQL_WORDS = frozenset({
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "ORDER", "HAVING", "LIMIT", "AS", "AND", "OR", "NOT", "IN", "BETWEEN",
    "IS", "NULL", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "ALL", "ASC", "DESC", "NULLS", "FIRST", "LAST",
    "LIKE", "ILIKE", "TRUE", "FALSE", "WITH", "INTERVAL", "OVER", "PARTITION", "ROWS", "RANGE", "UNBOUNDED",
    "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "FILTER", "STRING", "INT", "INTEGER", "BIGINT", "SMALLINT",
    "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "BOOLEAN", "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE",
    "SECOND"})
_SET_OPS = frozenset({"UNION", "INTERSECT", "EXCEPT", "MINUS"})
_RELATIONS = frozenset({"JOIN", "LATERAL", "VALUES", "PIVOT", "UNPIVOT"})
_AFTER_FROM = frozenset({"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"})
_STAR_AFTER = frozenset({"SELECT", "DISTINCT", "ALL", ",", ".", "("})
_PAREN_WORDS = frozenset({"SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IN", "IS", "ON", "USING", "JOIN", "UNION",
                          "INTERSECT", "EXCEPT", "MINUS", "CASE", "WHEN", "THEN", "ELSE", "AS", "BY", "EXISTS",
                          "HAVING", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "LATERAL", "WITH", "DISTINCT", "ALL"})
_AFTER_PAREN = frozenset({"OVER", "FILTER"})
_TYPE_PARAMS = frozenset({"DECIMAL", "DEC", "NUMERIC", "VARCHAR", "CHAR"})
_CAST_TYPES = _TYPE_PARAMS | frozenset({"STRING", "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT",
                                        "BOOLEAN", "DATE", "TIMESTAMP"})
_BARE_BUILT_INS = frozenset({"CURRENT_DATE", "CURRENT_TIMESTAMP"})
_NUMBER = re.compile(r"\d+[lLsSyY]|\d+(\.\d*)?([eE]\d+)?([dDfF]|[bB][dD])?", re.ASCII)


def lint(sql: str, *, asset_ref: str, columns: Collection[str]) -> tuple[str, ...]:
    """The codes, in ``CODES`` order, of the rules ``sql`` breaks as a statement over the table ``asset_ref`` whose
    columns are ``columns``; when it breaks none."""
    tokens = _tokens(sql)
    if tokens is None:
        return ("unreadable",)
    return _Lint(tokens, asset_ref, columns).codes()


def _tokens(sql):
    if not isinstance(sql, str) or not sql.strip() or "\r" in sql:
        return None
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return None
    if _has_comment(sql, tokens):
        return None
    if tokens and tokens[-1].kind == "semi":
        tokens = tokens[:-1]
    if not tokens or any(t.kind == "semi" or t.kind == "param" for t in tokens):
        return None
    if any((t.kind == "string" and t.text.lstrip("rR").startswith('"'))
           or (t.kind in ("word", "ident") and not t.value.isascii())
           or (t.kind == "number" and not _NUMBER.fullmatch(t.text)) for t in tokens):
        return None
    if tokens[0].kind != "word" or tokens[0].value not in ("SELECT", "WITH"):
        return None
    return tokens


def _has_comment(sql, tokens):
    """A comment opener outside every string literal and quoted name. Each quoted token's text is blanked at its
    next occurrence; a comment's opener comes before any quote inside it, so blanking never hides one."""
    rest, at = sql, 0
    for tok in tokens:
        if tok.kind in ("string", "ident"):
            found = rest.find(tok.text, at)
            if found < 0:
                return True
            rest = rest[:found] + " " * len(tok.text) + rest[found + len(tok.text):]
            at = found + len(tok.text)
    return "--" in rest or "/*" in rest


class _Lint:
    def __init__(self, tokens, asset_ref, columns):
        self.t = tokens
        self.ref = [p.casefold() for p in asset_ref.split(".")]
        self.columns = {c.casefold() for c in columns}
        self.depth, depth = [], 0
        for tok in tokens:
            if tok.text == ")" and tok.kind == "punct":
                depth -= 1
            self.depth.append(depth)
            if tok.text == "(" and tok.kind == "punct":
                depth += 1

    def word(self, i):
        return self.t[i].value if 0 <= i < len(self.t) and self.t[i].kind == "word" else None

    def text(self, i):
        return self.t[i].text if 0 <= i < len(self.t) else None

    def name(self, i):
        tok = self.t[i] if 0 <= i < len(self.t) else None
        return tok.value.casefold() if tok is not None and tok.kind in ("word", "ident") else None

    def chains(self) -> dict[int, tuple[int, list[str]]]:
        """start -> (end, names): a name and every ``.name`` after it."""
        out, i = {}, 0
        while i < len(self.t):
            if self.name(i) is None:
                i += 1
                continue
            j = i + 1
            while self.text(j) == "." and self.name(j + 1) is not None:
                j += 2
            out[i] = (j, [self.name(k) for k in range(i, j, 2)])
            i = j
        return out

    def codes(self) -> tuple[str, ...]:
        found: set[str] = set()
        words = [(i, self.word(i)) for i in range(len(self.t)) if self.word(i) is not None]
        if any(w == "WITH" or (w == "SELECT" and i > 0) for i, w in words):
            found.add("subquery")
        if any(w in _SET_OPS for _, w in words):
            found.add("set_operation")
        if any(w in _RELATIONS for _, w in words):
            found.add("not_one_table")
        chains = self.chains()
        relation, alias_at, alias = self._relation(chains, found)
        if self._star():
            found.add("select_star")
        if not self._calls_allowed():
            found.add("function_not_allowed")
        if not self._names_known(chains, relation, alias_at, alias):
            found.add("unknown_name")
        return tuple(c for c in CODES if c in found)

    def _relation(self, chains, found):
        """The one relation and its alias: a top-level FROM (not IS DISTINCT FROM's), the table's ref, at most a
        plain alias, then a clause or the end. Anything else adds ``not_one_table``."""
        froms = [k for k in range(len(self.t)) if self.word(k) == "FROM" and self.depth[k] == 0
                 and self.word(k - 1) != "DISTINCT"]
        if len(froms) != 1 or froms[0] + 1 not in chains or chains[froms[0] + 1][1] != self.ref:
            found.add("not_one_table")
            return None, None, None
        relation = froms[0] + 1
        end = chains[relation][0]
        alias_at = end + 1 if self.word(end) == "AS" else end
        alias = None
        if (alias_at in chains and chains[alias_at][0] == alias_at + 1 and self.word(alias_at) not in SQL_WORDS
                and self.word(alias_at) not in _AFTER_FROM):
            alias, end = self.name(alias_at), alias_at + 1
        elif alias_at != end:
            found.add("not_one_table")  # AS with no plain alias after it
        if self.text(end) is not None and self.word(end) not in _AFTER_FROM:
            found.add("not_one_table")  # a comma relation, a column-alias list, a sample
        return relation, alias_at, alias

    def _star(self) -> bool:
        return any(t.text == "*" and t.kind == "punct"
                   and (self.text(i - 1) in _STAR_AFTER or self.word(i - 1) in _STAR_AFTER)
                   and not (self.text(i - 1) == "(" and self.word(i - 2) == "COUNT" and self.text(i + 1) == ")")
                   for i, t in enumerate(self.t))

    def _calls_allowed(self) -> bool:
        for i, t in enumerate(self.t[:-1]):
            if self.t[i + 1].text != "(" or t.kind == "punct":
                continue
            if t.kind != "word" or (i > 0 and self.t[i - 1].text == ".") or not t.text.isascii():
                return False
            prev = self.t[i - 1] if i > 0 else None
            if (t.value in _PAREN_WORDS or (t.value in _AFTER_PAREN and prev is not None and prev.text == ")")
                    or (t.value in _TYPE_PARAMS and prev is not None and prev.kind == "word" and prev.value == "AS")):
                continue
            if t.value not in FUNCTIONS:
                return False
        return True

    def _names_known(self, chains, relation, alias_at, alias) -> bool:
        clause, select_list, order_by = None, [], []
        for i, t in enumerate(self.t):
            if self.depth[i] == 0 and t.kind == "word":
                if t.value == "SELECT":
                    clause = "select"
                elif t.value == "BY" and self.word(i - 1) == "ORDER":
                    clause = "order"
                elif t.value in ("FROM", "WHERE", "GROUP", "HAVING", "LIMIT", "OFFSET", "ORDER"):
                    clause = "other"
            select_list.append(clause == "select")
            order_by.append(clause == "order" and t.value != "BY")

        def qualifier_ok(head):
            return head == [alias] if alias is not None else head == self.ref[len(self.ref) - len(head):]

        def defined_alias(s):
            return self.word(s - 1) == "AS" and self.depth[s] == 0 and select_list[s] and self.word(s) not in SQL_WORDS

        select_aliases = {self.name(s) for s in chains if defined_alias(s)}
        skip = {relation, alias_at if alias is not None else None} - {None}
        for s, (e, names) in chains.items():
            if s in skip:
                continue
            if len(names) > 1:
                if names[-1] not in self.columns or not qualifier_ok(names[:-1]):
                    return False
                continue
            n, w = names[0], self.word(s)
            if self.text(e) == "(" or n in self.columns or (w is not None and w in SQL_WORDS):
                continue  # a call (checked by _calls_allowed), a column, or an SQL word
            if defined_alias(s):
                continue
            if self.word(s - 1) == "AS" and self.depth[s] > 0 and w in _CAST_TYPES:
                continue
            if w in _BARE_BUILT_INS or (w in ("DATE", "TIMESTAMP") and e < len(self.t) and self.t[e].kind == "string"):
                continue
            if (n in select_aliases and self.depth[s] == 0 and order_by[s]
                    and (self.word(s - 1) == "BY" or self.text(s - 1) == ",")
                    and (self.text(e) in (None, ",") or self.word(e) in ("ASC", "DESC", "NULLS", "LIMIT", "OFFSET"))):
                continue
            return False
        return True
