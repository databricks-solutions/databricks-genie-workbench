"""A Genie Agent's owner definitions, from its serialized space (package/scope.yaml 1.7
``agent_semantics``).

Pure over the payload it's handed, parsed as a plain mapping; nothing from Auto-Optimize. The rules:

- a measure snippet becomes a measure definition on the one table it reads, an expression snippet a dimension
  candidate and a filter snippet a filter candidate, each with ``<agent_id>/<snippet id>`` as its source;
- a snippet reads one table when every qualifier in it is that table's name (the Genie UI's default alias), or it
  has no qualifier and the space has one table. Its SQL is kept as written, so it runs as ``SELECT <sql> FROM
  <table>`` (a filter as that statement's WHERE), and ``table_lint`` checks that statement against the table's
  columns and allow-listed functions;
- a join spec becomes a join edge when its condition is ``column = column`` pairs joined by AND, one side each table;
- a column the space describes counts as a comment (its name only); a comment never defines;
- every snippet or join spec not used is skipped with its reason, and a space outside the shape is skipped whole
  (``space_unreadable``): none of its parts is read as empty.

No display name, synonym, instruction, comment or description text reaches the record.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping

from genie_one_eval.contracts.scope import AgentSemantics
from genie_one_eval.generate import table_lint
from genie_one_eval.generate.ported.usage import canonical_ref
from genie_one_eval.generate.scope import _AGGREGATES
from genie_one_eval.generate.semantics import is_field_name
from genie_one_eval.generate.table_semantics import COUNT_ALL
from genie_one_eval.sqlcheck import SqlParseError, tokenize

SNIPPET_KINDS = (("measures", "measure"), ("expressions", "expression"), ("filters", "filter"))
_LINT_REASONS = {"unknown_name": "unknown_name", "function_not_allowed": "function_not_allowed"}


class _Unreadable(Exception):
    pass


def _mapping(value, *, optional: bool = True) -> Mapping:
    if value is None and optional:
        return {}
    if not isinstance(value, Mapping):
        raise _Unreadable
    return value


def _list(value) -> list:
    if value is None:
        return []
    if not isinstance(value, list):
        raise _Unreadable
    return value


def _sql(entry: Mapping) -> str | None:
    lines = entry.get("sql")
    if isinstance(lines, str):
        lines = [lines]
    if not isinstance(lines, list) or not lines or not all(isinstance(line, str) for line in lines):
        return None
    text = "".join(lines).strip()
    return text or None


def _qualifiers(tokens) -> list[list[str]] | None:
    """Each qualified name's qualifier parts (``orders.amount`` gives ["orders"]); None when a name ends in a dot."""
    out, i = [], 0
    while i < len(tokens):
        if tokens[i].kind not in ("word", "ident"):
            i += 1
            continue
        parts = [tokens[i].value.casefold()]
        j = i + 1
        while j + 1 < len(tokens) and tokens[j].text == "." and tokens[j + 1].kind in ("word", "ident"):
            parts.append(tokens[j + 1].value.casefold())
            j += 2
        if j < len(tokens) and tokens[j].text == "." and tokens[j].kind == "punct":
            return None
        if len(parts) > 1:
            out.append(parts[:-1])
        i = j
    return out


def _table(tokens, tables: list[str], aliases: Collection[str]) -> tuple[str | None, str | None]:
    """(the one table the snippet reads, None) or (None, the reason)."""
    qualifiers = _qualifiers(tokens)
    if qualifiers is None:
        return None, "not_an_expression"
    if not qualifiers:
        return (tables[0], None) if len(tables) == 1 else (None, "not_one_table")
    found = set()
    for parts in qualifiers:
        matches = [t for t in tables if t.split(".")[-len(parts):] == parts]
        if len(matches) != 1:
            return None, "alias_qualified" if len(parts) == 1 and parts[0] in aliases else "not_one_table"
        found.add(matches[0])
    return (found.pop(), None) if len(found) == 1 else (None, "not_one_table")


def _has_aggregate(tokens) -> bool:
    return any(t.kind == "word" and t.value in _AGGREGATES and i + 1 < len(tokens) and tokens[i + 1].text == "("
               for i, t in enumerate(tokens))


def _snippet(kind: str, entry: Mapping, *, tables, aliases, columns) -> tuple[dict | None, str | None]:
    sql = _sql(entry)
    if sql is None:
        return None, "bad_entry"
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return None, "not_an_expression"
    table, reason = _table(tokens, tables, aliases)
    if reason:
        return None, reason
    if table not in columns:
        return None, "table_unread"
    if _has_aggregate(tokens) != (kind == "measure"):
        return None, "wrong_kind"
    statement = f"SELECT COUNT(*) FROM {table} WHERE {sql}" if kind == "filter" else f"SELECT {sql} FROM {table}"
    codes = table_lint.lint(statement, asset_ref=table, columns=columns[table])
    if codes:
        return None, next((_LINT_REASONS[c] for c in codes if c in _LINT_REASONS), "not_an_expression")
    out = {"asset_ref": table, "expr": sql}
    if kind != "filter":  # the alias when it's a field name, else the id; neither may be COUNT(*) (review C P2-1)
        alias = entry.get("alias")
        name = alias if is_field_name(alias) else entry["id"]
        if not is_field_name(name) or name.casefold() == COUNT_ALL.casefold():
            return None, "bad_entry"
        out["name"] = name
    return out, None


def _join(spec: Mapping, tables: list[str]) -> dict | None:
    sides = []
    for side in ("left", "right"):
        node = spec.get(side)
        ref = canonical_ref(node.get("identifier")) if isinstance(node, Mapping) else None
        if ref is None or ref not in tables:
            return None
        names = {ref.split(".")[-1]}
        if isinstance(node.get("alias"), str) and node["alias"]:
            names.add(node["alias"].casefold())
        sides.append((ref, names))
    (left, left_names), (right, right_names) = sides
    if left == right or left_names & right_names:
        return None
    lines = spec.get("sql")
    if not isinstance(lines, list) or not lines or not isinstance(lines[0], str):
        return None
    try:
        tokens = tokenize(lines[0])
    except SqlParseError:
        return None
    left_cols, right_cols = [], []
    for pair in _split_and(tokens):
        if pair is None:
            return None
        (qa, ca), (qb, cb) = pair
        if qa in right_names and qb in left_names:
            (qa, ca), (qb, cb) = (qb, cb), (qa, ca)
        if not (qa in left_names and qb in right_names):
            return None
        left_cols.append(ca)
        right_cols.append(cb)
    if not left_cols:
        return None
    return {"left_table": left, "right_table": right, "left_columns": left_cols, "right_columns": right_cols}


def _name(token) -> str:
    """A name as written: a word's ``value`` is upper-cased, a back-quoted name's is unquoted."""
    return token.text if token.kind == "word" else token.value


def _split_and(tokens):
    """Each ``q.c = q.c`` term of an AND chain as ((q, c), (q, c)); None for a term of any other shape."""
    terms, cur = [], []
    for tok in tokens:
        if tok.kind == "word" and tok.value == "AND":
            terms.append(cur)
            cur = []
        else:
            cur.append(tok)
    terms.append(cur)
    out = []
    for t in terms:
        named = len(t) == 7 and t[1].text == "." and t[3].text == "=" and t[5].text == "." and all(
            t[k].kind in ("word", "ident") for k in (0, 2, 4, 6))
        out.append(((_name(t[0]).casefold(), _name(t[2])), (_name(t[4]).casefold(), _name(t[6]))) if named else None)
    return out


def agent_semantics(agent_id: str, serialized_space, columns: Mapping[str, Collection[str]]) -> AgentSemantics:
    """The agent's definitions, over ``columns`` (each table ref the scope read, to its column names)."""
    empty = {"agent_id": agent_id, "measures": [], "filters": [], "dimensions": [], "join_edges": [],
             "commented_columns": [], "skipped": []}
    try:
        return AgentSemantics.model_validate(_read(agent_id, serialized_space, columns, empty))
    except _Unreadable:
        return AgentSemantics.model_validate(
            {**empty, "skipped": [{"kind": "space", "id": "", "reason": "space_unreadable"}]})


def _read(agent_id, serialized_space, columns, record) -> dict:
    try:
        doc = json.loads(serialized_space) if isinstance(serialized_space, str) else None
    except ValueError:
        doc = None
    doc = _mapping(doc, optional=False)
    sources = _mapping(doc.get("data_sources"), optional=False)
    instructions = _mapping(doc.get("instructions"))
    snippets = _mapping(instructions.get("sql_snippets"))
    joins = _list(instructions.get("join_specs"))
    columns = {canonical_ref(ref): list(cols) for ref, cols in columns.items() if canonical_ref(ref)}
    tables, described = [], []
    for item in _list(sources.get("tables")):
        ref = canonical_ref(item.get("identifier")) if isinstance(item, Mapping) else None
        if ref is None:
            raise _Unreadable
        tables.append(ref)
        names = []
        for config in _list(item.get("column_configs")):
            if not isinstance(config, Mapping) or not isinstance(config.get("column_name"), str):
                raise _Unreadable
            if config.get("description"):
                names.append(config["column_name"])
        if names:
            described.append({"asset_ref": ref, "columns": names})
    aliases = {node["alias"].casefold() for spec in joins if isinstance(spec, Mapping)
               for node in (spec.get("left"), spec.get("right"))
               if isinstance(node, Mapping) and isinstance(node.get("alias"), str) and node["alias"]}
    aliases -= {t.split(".")[-1] for t in tables}
    seen: set[str] = set()

    def entry_id(entry) -> str | None:
        return entry.get("id") if isinstance(entry, Mapping) and isinstance(entry.get("id"), str) and entry["id"] \
            else None

    def source(sid: str) -> dict:
        return {"kind": "genie_snippet", "id": f"{agent_id}/{sid}"}

    def skip(kind: str, sid: str | None, reason: str) -> None:
        record["skipped"].append({"kind": kind, "id": sid or "", "reason": reason})

    for key, kind in SNIPPET_KINDS:
        for entry in _list(snippets.get(key)):
            sid = entry_id(entry)
            if sid is None:
                skip(kind, None, "bad_entry")
                continue
            if sid in seen:
                skip(kind, sid, "duplicate_id")
                continue
            seen.add(sid)
            out, reason = _snippet(kind, entry, tables=tables, aliases=aliases, columns=columns)
            if reason:
                skip(kind, sid, reason)
                continue
            target = {"measure": "measures", "expression": "dimensions", "filter": "filters"}[kind]
            record[target].append({**out, "source": source(sid)})
    for spec in joins:
        sid = entry_id(spec)
        if sid is None or sid in seen:
            skip("join", sid, "bad_entry" if sid is None else "duplicate_id")
            continue
        seen.add(sid)
        edge = _join(spec, tables)
        if edge is None:
            skip("join", sid, "bad_join")
        else:
            record["join_edges"].append({**edge, "source": source(sid)})
    record["commented_columns"] = described
    return record
