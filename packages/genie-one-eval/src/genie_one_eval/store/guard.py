"""Recommend only: the engine writes nothing outside its own schema.

``SchemaGuard`` wraps the SQL executor every phase uses and checks each whole
statement before it reaches the warehouse:

- it must be exactly one complete statement (see ``sqlcheck``);
- a read is allowed when it is one read-only query (reference SQL may read anywhere), or
  ``EXPLAIN`` of one (the reference-data preflight);
- anything else must match, token for token, one of the shapes the store emits,
  and every object it names must be inside ``<catalog>.<schema>``.

The allowed write shapes, in full:

    CREATE SCHEMA IF NOT EXISTS <catalog>.<schema>
    CREATE VOLUME IF NOT EXISTS <ours> [COMMENT '...']
    CREATE TABLE IF NOT EXISTS <ours> (<columns>) USING DELTA [COMMENT '...']
    DESCRIBE TABLE <ours>
    ALTER TABLE <ours> ADD COLUMNS (<columns>)
    MERGE INTO <ours> AS t USING (SELECT * FROM VALUES ... AS v) AS s ON ...
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    MERGE INTO <ours> AS t USING (SELECT * FROM VALUES ... AS v) AS s ON ...
        WHEN NOT MATCHED THEN INSERT *                        (insert-only: never with a replace clause)
    UPDATE <ours> SET <col> = :p, ... WHERE ...

and one run-scoped replace, the only statement that may delete: the MERGE above on
``diagnoses``, ``recommendations`` or ``scores`` only, ending in exactly

    WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id THEN DELETE

and on ``scores`` exactly ``... AND t.`run_id` = :run_id AND t.`check_id` = 'recommendation'
THEN DELETE``. Every other DELETE stays refused: a bare DELETE, ``WHEN MATCHED THEN DELETE``, an
unscoped or differently scoped ``NOT MATCHED BY SOURCE``, and any other table.
"""

from __future__ import annotations

from genie_one_eval import sqlcheck
from genie_one_eval.sqlcheck import Token
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor, SqlResult, ident

# Words that never belong in a write the store emits, wherever they appear.
_NEVER = frozenset({"DROP", "DELETE", "TRUNCATE", "RENAME", "REPLACE", "GRANT", "REVOKE", "OWNER", "OVERWRITE"})
# Words a column list may hold: names are identifiers; these are its types and modifiers.
_COLUMN_WORDS = frozenset({"STRING", "INT", "BIGINT", "DOUBLE", "TIMESTAMP", "BOOLEAN", "DATE", "DECIMAL", "NOT", "NULL", "COMMENT"})


class OutsideSchemaError(SqlError):
    pass


# The run-scoped replace's clause, token for token: (kind, value).
_BY_SOURCE_RUN = (("word", "WHEN"), ("word", "NOT"), ("word", "MATCHED"), ("word", "BY"), ("word", "SOURCE"),
                  ("word", "AND"), ("word", "T"), ("punct", "."), ("ident", "run_id"), ("punct", "="), ("param", "run_id"))
_RECOMMENDATION_ROWS = (("word", "AND"), ("word", "T"), ("punct", "."), ("ident", "check_id"), ("punct", "="),
                        ("string", "recommendation"))
_THEN_DELETE = (("word", "THEN"), ("word", "DELETE"))
# table -> the one replace clause it may end with.
REPLACE_TAILS: dict[str, tuple[tuple[str, str], ...]] = {
    "diagnoses": _BY_SOURCE_RUN + _THEN_DELETE,
    "recommendations": _BY_SOURCE_RUN + _THEN_DELETE,
    "scores": _BY_SOURCE_RUN + _RECOMMENDATION_ROWS + _THEN_DELETE,
}


class _Cursor:
    def __init__(self, tokens: list[Token]):
        self.t, self.i = tokens, 0

    def peek(self, k: int = 0) -> Token | None:
        return self.t[self.i + k] if self.i + k < len(self.t) else None

    def words(self, *words: str) -> bool:
        for k, w in enumerate(words):
            tok = self.peek(k)
            if tok is None or tok.kind != "word" or tok.value != w:
                return False
        self.i += len(words)
        return True

    def expect(self, *words: str) -> None:
        if not self.words(*words):
            raise OutsideSchemaError(f"refused: expected {' '.join(words)}")

    def punct(self, ch: str) -> bool:
        tok = self.peek()
        if tok is not None and tok.kind == "punct" and tok.text == ch:
            self.i += 1
            return True
        return False

    def name(self) -> list[str]:
        """A dotted name; each part a word or a back-quoted identifier."""
        parts = []
        while True:
            tok = self.peek()
            if tok is None or tok.kind not in ("word", "ident"):
                raise OutsideSchemaError("refused: expected a name")
            parts.append(tok.value if tok.kind == "ident" else tok.text)
            self.i += 1
            if not self.punct("."):
                return parts

    def group(self) -> list[Token]:
        """A parenthesised group, balanced; returns the tokens inside."""
        if not self.punct("("):
            raise OutsideSchemaError("refused: expected (")
        start, depth = self.i, 1
        while depth:
            tok = self.peek()
            if tok is None:
                raise OutsideSchemaError("refused: unbalanced parentheses")
            if tok.kind == "punct" and tok.text in "()":
                depth += 1 if tok.text == "(" else -1
            self.i += 1
        return self.t[start : self.i - 1]

    def optional_comment(self) -> None:
        if self.words("COMMENT"):
            tok = self.peek()
            if tok is None or tok.kind != "string":
                raise OutsideSchemaError("refused: COMMENT needs a string")
            self.i += 1

    def end(self) -> None:
        if self.peek() is not None:
            raise OutsideSchemaError(f"refused: unexpected {self.peek().text!r} after the statement")


class SchemaGuard:
    def __init__(self, executor: SqlExecutor, catalog: str, schema: str):
        ident(catalog), ident(schema)
        self.inner = executor
        self.catalog = catalog.lower()
        self.schema = schema.lower()
        self.schema_name = f"{ident(catalog)}.{ident(schema)}"

    def _ours(self, parts: list[str], size: int = 3) -> None:
        if len(parts) != size or [p.lower() for p in parts[:2]] != [self.catalog, self.schema]:
            raise OutsideSchemaError(f"refused: {'.'.join(parts)} is outside {self.schema_name}")

    def _columns(self, tokens: list[Token]) -> None:
        for tok in tokens:
            if tok.kind == "word" and tok.value not in _COLUMN_WORDS:
                raise OutsideSchemaError(f"refused: {tok.text!r} in a column list")
            if tok.kind not in ("word", "ident", "string", "number", "punct"):
                raise OutsideSchemaError(f"refused: {tok.text!r} in a column list")

    def check(self, sql: str) -> None:
        tokens = sqlcheck.single_statement(sql)
        if tokens is None:
            raise OutsideSchemaError("refused: not exactly one complete statement")
        if sqlcheck.is_read_only(sql) or sqlcheck.is_explain_of_read_only(sql):
            return
        whole = tokens
        tokens = self._without_replace_tail(tokens)
        if any(t.kind == "word" and t.value in _NEVER for t in tokens):
            raise OutsideSchemaError(f"refused: {sql.strip()[:80]}")
        c = _Cursor(tokens)
        if c.words("CREATE", "SCHEMA", "IF", "NOT", "EXISTS"):
            self._ours(c.name(), size=2)
            c.end()
        elif c.words("CREATE", "VOLUME", "IF", "NOT", "EXISTS"):
            self._ours(c.name())
            c.optional_comment()
            c.end()
        elif c.words("CREATE", "TABLE", "IF", "NOT", "EXISTS"):
            self._ours(c.name())
            self._columns(c.group())
            c.expect("USING", "DELTA")
            c.optional_comment()
            c.end()
        elif c.words("DESCRIBE", "TABLE"):
            self._ours(c.name())
            c.end()
        elif c.words("ALTER", "TABLE"):
            self._ours(c.name())
            c.expect("ADD", "COLUMNS")
            self._columns(c.group())
            c.end()
        elif c.words("MERGE", "INTO"):
            self._ours(c.name())
            c.expect("AS")
            c.name()
            c.expect("USING")
            source = _Cursor(c.group())
            source.expect("SELECT")
            if not source.punct("*"):
                raise OutsideSchemaError("refused: MERGE source must be SELECT * FROM VALUES")
            source.expect("FROM", "VALUES")
            if any(t.kind == "word" and t.value in ("SELECT", "FROM") for t in source.t[source.i :]):
                raise OutsideSchemaError("refused: MERGE source reads another object")
            c.expect("AS")
            c.name()
            c.expect("ON")
            while c.peek() is not None and not (c.peek().kind == "word" and c.peek().value == "WHEN"):
                tok = c.peek()
                if tok.kind in ("word", "ident"):
                    parts = c.name()
                    if len(parts) > 2:
                        raise OutsideSchemaError("refused: MERGE condition names another object")
                else:
                    c.i += 1
            if c.words("WHEN", "MATCHED", "THEN", "UPDATE", "SET"):
                if not c.punct("*"):
                    raise OutsideSchemaError("refused: MERGE must UPDATE SET *")
            elif tokens is not whole:
                raise OutsideSchemaError("refused: an insert-only MERGE never carries a replace clause")
            c.expect("WHEN", "NOT", "MATCHED", "THEN", "INSERT")
            if not c.punct("*"):
                raise OutsideSchemaError("refused: MERGE must INSERT *")
            c.end()
        elif c.words("UPDATE"):
            self._ours(c.name())
            c.expect("SET")
            for tok in tokens[c.i :]:
                if tok.kind == "word" and tok.value in ("SELECT", "FROM", "JOIN"):
                    raise OutsideSchemaError("refused: UPDATE reads another object")
            if not any(t.kind == "word" and t.value == "WHERE" for t in tokens[c.i :]):
                raise OutsideSchemaError("refused: UPDATE without WHERE")
        else:
            raise OutsideSchemaError(f"refused: not an allowed statement: {sql.strip()[:80]}")

    def _without_replace_tail(self, tokens: list[Token]) -> list[Token]:
        """The statement without its ADR-108 replace clause, when it ends in exactly the clause its
        MERGE target may carry (one of ours, by its last name part); otherwise the statement as is,
        so any DELETE left in it is refused below."""
        c = _Cursor(tokens)
        if not c.words("MERGE", "INTO"):
            return tokens
        try:
            parts = c.name()
        except OutsideSchemaError:
            return tokens
        tail = REPLACE_TAILS.get(parts[-1].lower()) if len(parts) == 3 else None
        if tail is None or len(tokens) <= len(tail):
            return tokens
        end = tokens[-len(tail):]
        if [(t.kind, t.value) for t in end] != list(tail):
            return tokens
        self._ours(parts)  # the target is ours, or the statement is refused
        return tokens[: -len(tail)]

    def execute(self, sql: str, params: list[Param] = ()) -> SqlResult:
        self.check(sql)
        return self.inner.execute(sql, params)
