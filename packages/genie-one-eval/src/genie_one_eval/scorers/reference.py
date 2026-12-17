"""Reference-data access.

The row check runs each question's ``reference_sql`` as the app service principal.
When that fails because the principal can't read an object (no privilege, or the
object isn't visible to it), the reason is ``reference_no_access`` with the object
named. Any other failure stays ``reference_failed``.

The object named is always one the question set's own SQL names, so the raw
warehouse error, which may name other objects, never reaches the API.
"""

from __future__ import annotations

import re

from genie_one_eval import sqlcheck

IDENTITY = "app_sp"
# Error classes and phrases of a permission or not-found failure (Databricks SQL error classes).
_ACCESS = re.compile(
    r"\b(INSUFFICIENT_PERMISSIONS|PERMISSION_DENIED|TABLE_OR_VIEW_NOT_FOUND|SCHEMA_NOT_FOUND|CATALOG_NOT_FOUND|"
    r"NO_SUCH_CATALOG_EXCEPTION|UNAUTHORIZED_ACCESS)\b|does not have [A-Z_ ]+ (privilege|on)\b",
    re.I,
)
# A dotted name in the error, back-quoted or single-quoted: `a`.`b`.`c`, `a.b`, 'a.b.c'.
_QUOTED = re.compile(r"((?:`[^`]+`\.?)+)|'([^']+)'")
# EXPLAIN reports an analysis failure as its plan text instead of failing (Spark).
PLAN_ERROR = re.compile(r"^\s*Error occurred during query planning", re.I)


def _norm(name: str) -> str:
    return ".".join(p.strip("`").strip().lower() for p in name.split(".") if p.strip("`").strip())


def sql_objects(sql: str) -> list[str]:
    """The table names the query reads (after FROM and JOIN), in order, as the query writes
    them: case kept, back-quotes dropped."""
    try:
        tokens = sqlcheck.tokenize(sql)
    except sqlcheck.SqlParseError:
        return []
    out: list[str] = []
    i = 0
    while i < len(tokens):
        t = tokens[i]
        if t.kind == "word" and t.value in ("FROM", "JOIN") and i + 1 < len(tokens):
            parts, j = [], i + 1
            while j < len(tokens) and tokens[j].kind in ("word", "ident"):
                parts.append(tokens[j].value if tokens[j].kind == "ident" else tokens[j].text)
                if j + 1 < len(tokens) and tokens[j + 1].kind == "punct" and tokens[j + 1].text == ".":
                    j += 2
                else:
                    j += 1
                    break
            name = ".".join(parts)
            if parts and _norm(name) not in {_norm(o) for o in out}:
                out.append(name)
            i = j
        else:
            i += 1
    return out


def is_no_access(message: str) -> bool:
    """Whether a failure is a permission or not-found error (reason reference_no_access)."""
    return bool(_ACCESS.search(message or ""))


def no_access_object(message: str, sql: str) -> str | None:
    """The object an access failure is about, spelled as the query spells it; None when the
    query names no object. The error only picks which one: an object the query names that the
    error also names (or the catalog or schema prefix of one, written the query's way), else
    the first object the query reads. Nothing from the error text is returned."""
    objects = sql_objects(sql)
    for m in _QUOTED.finditer(message or ""):
        name = _norm(m.group(1) or m.group(2))
        if not name:
            continue
        for o in objects:
            parts = o.split(".")
            if _norm(o) == name:
                return o
            if _norm(o).startswith(name + "."):
                return ".".join(parts[: name.count(".") + 1])
    return objects[0] if objects else None
