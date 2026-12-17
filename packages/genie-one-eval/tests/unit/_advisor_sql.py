"""Execute Databricks SELECT trees offline. Only dialect primitives are translated.

No publication, visibility, membership or outcome logic lives in the adapter.
SQLite resolves columns against real engine DDL at query preparation time.
"""

import hashlib
import json
import re
import sqlite3
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from textwrap import indent

import sqlglot
from genie_one_eval.store.ddl import TABLES
from sqlglot import exp


def _call(name, *args):
    return exp.Anonymous(this=name, expressions=list(args))


def sqlite_select(sql: str) -> str:
    ast = sqlglot.parse_one(sql, read="databricks")
    if isinstance(ast, exp.Create):
        ast = ast.expression
    assert isinstance(ast, exp.Select)
    for table in ast.find_all(exp.Table):
        table.set("catalog", None)
        table.set("db", None)

    # The lateral column aliases are scoped to their own SELECT.
    for select in ast.find_all(exp.Select):
        for lateral in select.args.get("laterals", []):
            alias = lateral.args["alias"]
            cols = alias.columns
            assert isinstance(lateral.this, (exp.Posexplode, exp.Explode))
            for col in list(select.find_all(exp.Column)):
                if col.find_ancestor(exp.Select) is not select:
                    continue
                if col.table == cols[-1].name or (col.table == alias.name and col.db == ""):
                    if col.table == alias.name and col.name == cols[0].name:
                        col.replace(exp.column("key", table=alias.name))
                    else:
                        col.replace(_call("field_of", exp.column("value", table=alias.name), exp.Literal.string(col.name)))
                elif not col.table and len(cols) == 2 and col.name == cols[0].name:
                    col.replace(exp.column("key", table=alias.name))
                elif not col.table and col.name == cols[-1].name:
                    col.replace(exp.column("value", table=alias.name))
                elif col.db == alias.name and col.table == cols[-1].name:
                    col.replace(_call("field_of", exp.column("value", table=alias.name), exp.Literal.string(col.name)))
            select.append("joins", exp.Join(
                this=exp.Table(this=_call("json_each", lateral.this.this), alias=exp.TableAlias(this=alias.this)),
                side="LEFT" if lateral.args.get("outer") else None, on=exp.true(),
            ))
        select.set("laterals", None)

    for node in reversed(list(ast.walk())):
        if isinstance(node, exp.JSONFormat):
            if options := node.args.get("options"):
                assert options.sql("databricks").lower() == "map('ignorenullfields', 'false')"
            node.replace(node.this)
        elif isinstance(node, exp.Dot) and not node.find_ancestor(exp.Lambda):
            node.replace(_call("field_of", node.this, exp.Literal.string(node.expression.name)))
        elif isinstance(node, exp.Bracket):
            assert len(node.expressions) == 1 and node.expressions[0].is_string
            node.replace(_call("field_of", node.this, node.expressions[0]))
        elif isinstance(node, exp.JSONExtractScalar):
            node.replace(_call("get_json_object", node.this, exp.Literal.string(node.expression.sql()[1:-1])))
        elif isinstance(node, exp.TryCast):
            assert node.args["to"].sql("databricks") == "TIMESTAMP"
            node.replace(_call("as_timestamp", node.this))
        elif isinstance(node, exp.ArrayFilter):
            # The sole higher-order use is the dispute code allowlist.
            assert node.expression.this.this.sql() == "x.code"
            node.replace(_call("filter_codes", node.this, *node.expression.this.expressions))
    return ast.sql("sqlite")


def _json(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _parse(text):
    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError
        return dict(pairs)

    try:
        return json.loads(text, object_pairs_hook=unique)
    except (TypeError, ValueError):
        return None


def _scalar(value):
    return _json(value) if isinstance(value, (list, dict)) else value


def _field(text, name):
    obj = _parse(text)
    if isinstance(obj, list):
        return _json([item[name] for item in obj])
    if isinstance(obj, dict):
        return _scalar(obj.get(name))


def _path(text, path):
    for field in path.removeprefix("$.").split("."):
        text = _field(text, field)
    return text


@cache
def _schema(spec):
    return exp.DataType.build(spec, dialect="databricks")


def _typed(value, schema):
    if value is None:
        return None
    kind = schema.this.name
    if kind == "ARRAY" and isinstance(value, list):
        return [_typed(item, schema.expressions[0]) for item in value]
    if kind == "STRUCT" and isinstance(value, dict):
        return {col.name: _typed(value.get(col.name), col.args["kind"]) for col in schema.expressions}
    if kind == "MAP" and isinstance(value, dict):
        return value
    if kind == "DOUBLE" and type(value) in (float, int):
        return float(value)
    if type(value) is {"TEXT": str, "INT": int, "BOOLEAN": bool}.get(kind):
        return value


def _from_json(text, schema):
    return _scalar(_typed(_parse(text), _schema(schema)))


def _struct(*args):
    data = dict(zip(args[::2], args[1::2], strict=True))
    for field in ("blocked", "incomplete", "held_out", "counts_in_accuracy"):
        if data.get(field) is not None:
            data[field] = bool(data[field])
    if "payload" in data:
        data["payload"] = json.loads(data["payload"])
    return _json(data)


class _Collect:
    def __init__(self):
        self.values = []

    def step(self, raw):
        if raw is not None:
            self.values.append(json.loads(raw))

    def finalize(self):
        return _json(self.values)


class _Unique(_Collect):
    def step(self, raw):
        if raw is not None and raw not in self.values:
            self.values.append(raw)


def _sort(text):
    def key(item):
        return tuple(v for k, v in item.items() if k != "payload") if isinstance(item, dict) else item

    if text is not None:
        return _json(sorted(_parse(text), key=key))


def _timestamp(text):
    try:
        return datetime.fromisoformat(text).astimezone(UTC).isoformat()
    except (TypeError, ValueError):
        return None


def register(conn):
    conn.create_aggregate("array_agg", 1, _Collect)
    conn.create_aggregate("array_unique_agg", 1, _Unique)
    conn.create_function("array_except", 2, lambda a, b: _json(sorted(set(_parse(a)) - set(_parse(b)))) if a and b else None)
    conn.create_function("named_struct", -1, _struct)
    conn.create_function("sort_array", 1, _sort)
    conn.create_function("field_of", 2, _field)
    conn.create_function("get_json_object", 2, _path)
    conn.create_function("from_json", 2, _from_json)
    conn.create_function("try_parse_json", 1, lambda t: t if _parse(t) is not None else None)
    conn.create_function("as_timestamp", 1, _timestamp)
    conn.create_function("sha2", 2, lambda s, n: hashlib.new(f"sha{n}", s.encode()).hexdigest() if s is not None else None)
    conn.create_function("regexp_like", 2, lambda s, p: int(bool(re.search(p, s))) if s is not None else None)
    conn.create_function("array_length", 1, lambda a: len(_parse(a)) if isinstance(_parse(a), list) else None)
    conn.create_function("array_contains", 2, lambda a, v: v in _parse(a) if a else None)
    conn.create_function("array_distinct", 1, lambda a: _json(list(dict.fromkeys(_parse(a)))) if a else None)
    conn.create_function("get", 2, lambda a, i: _scalar(_parse(a)[i]) if a and i is not None and 0 <= i < len(_parse(a)) else None)
    conn.create_function("map_keys", 1, lambda a: _json(list(_parse(a))) if a else None)
    conn.create_function("json_keys", 1, lambda a: _json(list(_parse(a))) if isinstance(_parse(a), dict) else None)
    conn.create_function("filter_codes", -1, lambda a, *codes: _json([x for x in _parse(a) if x["code"] in codes]) if a else None)


def warehouse():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    register(conn)
    caller = {"user": "viewer", "groups": {"eval_users"}}
    conn.create_function("current_user", 0, lambda: caller["user"])
    conn.create_function("is_member", 1, lambda g: g in caller["groups"])
    conn.create_function("is_account_group_member", 1, lambda g: g in caller.get("account_groups", caller["groups"]))
    for table in TABLES:
        columns = []
        for col in table.columns:
            kind = {"INT": "INTEGER", "BOOLEAN": "INTEGER", "DOUBLE": "REAL"}.get(col.type, "TEXT")
            columns.append(f'"{col.name}" {kind}')
        conn.execute(f'CREATE TABLE "{table.name}" ({", ".join(columns)})')
    conn.execute("""CREATE TABLE caller_entitlements (
        principal TEXT, run_id TEXT, question_id TEXT, proposal_id TEXT, all_cited_assets_readable BOOLEAN,
        all_merged_members_readable BOOLEAN, retest_run_readable BOOLEAN, ownership_resolved BOOLEAN)""")
    return conn, caller


def insert(conn, table, row):
    cols = ", ".join(f'"{key}"' for key in row)
    values = [v.isoformat() if isinstance(v, datetime) else v for v in row.values()]
    conn.execute(f'INSERT INTO "{table}" ({cols}) VALUES ({", ".join("?" for _ in row)})', values)


if __name__ == "__main__":
    # Explicit snapshot refresh only. Neither importing the builder nor running
    # the tests writes the contract. Version and changelog are separate decisions.
    import argparse

    from genie_one_eval.store.publication_sql import logical_views

    parser = argparse.ArgumentParser()
    parser.add_argument("--refresh-contract-sql", action="store_true", required=True)
    parser.parse_args()
    contract = Path(__file__).resolve().parents[4] / "contracts/uc/genie_one_eval.yaml"
    text = contract.read_text()
    for view, query in logical_views().items():
        start = text.index("\n    sql:", text.index(f"\n  - name: {view}\n"))
        end = text.index("\n\n", start)
        snapshot = "\n    sql: |-\n" + indent(query, "      ")
        if "\n    sqlite_sql:" in text[start:end]:
            snapshot += "\n    sqlite_sql: |-\n" + indent(sqlite_select(query), "      ")
        text = text[:start] + snapshot + text[end:]
    contract.write_text(text)
