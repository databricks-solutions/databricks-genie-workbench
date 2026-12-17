"""A small Databricks SQL tokenizer for the engine's statement checks.

Two checks depend on it: the read-only rule for reference SQL
(``scorers/exact.py::is_read_only``) and the schema guard (``store/guard.py``).
Literals, back-quoted identifiers and comments (line, and nested block) are
recognised in one left-to-right pass, so a comment marker inside a string, or a
quote inside a comment, can't hide anything. Anything unterminated is an error,
and the checks treat an error as a refusal. So is any comment Databricks' lexer
reads differently: a line comment with a bare carriage return or a trailing
backslash, and a ``/*+`` hint anywhere. A ``${`` anywhere refuses too: variable
substitution rewrites the text before Databricks lexes it.
"""

from __future__ import annotations

from dataclasses import dataclass

WRITE_WORDS = frozenset(
    """INSERT UPDATE DELETE MERGE CREATE DROP ALTER GRANT REVOKE TRUNCATE COPY OPTIMIZE VACUUM
    REFRESH CALL USE RESTORE MSCK ANALYZE COMMENT CACHE UNCACHE LOAD PUT REMOVE SET RESET
    RENAME OWNER""".split()
)
READ_HEADS = frozenset({"SELECT", "WITH", "VALUES"})


class SqlParseError(ValueError):
    pass


@dataclass(frozen=True)
class Token:
    kind: str  # word | ident | string | number | param | punct | semi
    text: str  # as written
    value: str  # word upper-cased; ident and string without quotes
    pos: int = -1  # the offset of ``text`` in the statement (a rewrite inserts at it: scope.qualify_statement)


def tokenize(sql: str) -> list[Token]:
    if "${" in sql:
        raise SqlParseError("a ${...} reference, which Databricks may substitute before it lexes the statement")
    out: list[Token] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            body = sql[i + 2 : j].removesuffix("\r")
            if "\r" in body or body.endswith("\\"):
                raise SqlParseError("a line comment Databricks ends at a carriage return or continues past a backslash")
            i = j
        elif sql.startswith("/*", i):
            depth, j = 1, i + 2
            if sql.startswith("/*+", i):
                raise SqlParseError("a hint, which Databricks lexes as tokens, not a comment")
            while j < n and depth:
                if sql.startswith("/*+", j):
                    raise SqlParseError("a hint inside a comment, which Databricks doesn't nest")
                if sql.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif sql.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            if depth:
                raise SqlParseError("unterminated block comment")
            i = j
        elif ch in "'\"" or (ch in "rR" and i + 1 < n and sql[i + 1] in "'\""):
            raw = ch in "rR"
            q = sql[i + 1] if raw else ch
            j = i + (2 if raw else 1)
            buf = []
            while True:
                if j >= n:
                    raise SqlParseError("unterminated string literal")
                c = sql[j]
                if c == "\\" and not raw:
                    if j + 1 >= n:
                        raise SqlParseError("unterminated string literal")
                    buf.append(sql[j + 1])
                    j += 2
                elif c == q:
                    j += 1
                    break
                else:
                    buf.append(c)
                    j += 1
            out.append(Token("string", sql[i:j], "".join(buf), pos=i))
            i = j
        elif ch == "`":
            j, buf = i + 1, []
            while True:
                if j >= n:
                    raise SqlParseError("unterminated identifier")
                if sql[j] == "`":
                    if sql.startswith("``", j):
                        buf.append("`")
                        j += 2
                        continue
                    j += 1
                    break
                buf.append(sql[j])
                j += 1
            out.append(Token("ident", sql[i:j], "".join(buf), pos=i))
            i = j
        elif ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            out.append(Token("word", sql[i:j], sql[i:j].upper(), pos=i))
            i = j
        elif ch.isdigit():
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] in "._"):
                j += 1
            out.append(Token("number", sql[i:j], sql[i:j], pos=i))
            i = j
        elif ch == ":" and i + 1 < n and (sql[i + 1].isalpha() or sql[i + 1] == "_"):
            j = i + 2
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            out.append(Token("param", sql[i:j], sql[i + 1 : j], pos=i))
            i = j
        elif ch == ";":
            out.append(Token("semi", ";", ";", pos=i))
            i += 1
        else:
            out.append(Token("punct", ch, ch, pos=i))
            i += 1
    return out


def statements(sql: str) -> list[list[Token]]:
    """The non-empty statements, split on semicolons outside literals and comments."""
    stmts, current = [], []
    for t in tokenize(sql):
        if t.kind == "semi":
            if current:
                stmts.append(current)
            current = []
        else:
            current.append(t)
    if current:
        stmts.append(current)
    return stmts


def single_statement(sql: str) -> list[Token] | None:
    """The tokens of exactly one complete statement, or None (several, none, or unparseable)."""
    try:
        stmts = statements(sql)
    except SqlParseError:
        return None
    return stmts[0] if len(stmts) == 1 else None


def is_read_only(sql: str) -> bool:
    """Exactly one SELECT, WITH or VALUES statement with no write keyword outside literals and comments."""
    tokens = single_statement(sql)
    return bool(tokens) and _reads(tokens)


def is_explain_of_read_only(sql: str) -> bool:
    """``EXPLAIN`` followed directly by one read-only query (the reference-data preflight)."""
    tokens = single_statement(sql)
    if not tokens or tokens[0].kind != "word" or tokens[0].value != "EXPLAIN":
        return False
    return _reads(tokens[1:])


def _reads(tokens: list[Token]) -> bool:
    head = next((t for t in tokens if not (t.kind == "punct" and t.text == "(")), None)
    if head is None or head.kind != "word" or head.value not in READ_HEADS:
        return False
    return not any(t.kind == "word" and t.value in WRITE_WORDS for t in tokens)
