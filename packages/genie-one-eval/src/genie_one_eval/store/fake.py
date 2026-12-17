"""An in-memory SQL engine for offline tests.

It understands exactly the statement shapes the store emits (CREATE ... IF NOT
EXISTS, DESCRIBE TABLE, ALTER TABLE ADD COLUMNS, MERGE from VALUES, UPDATE and
SELECT by key) and refuses everything else, so a new statement shape fails a
test instead of passing silently. Read-only queries the tests expect (reference
SQL) are registered with ``register_query``. Every statement is kept in
``statements``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from genie_one_eval.store.sql import Param, SqlError, SqlResult

_CREATE_SCHEMA = re.compile(r"^CREATE SCHEMA IF NOT EXISTS (`[^`]+`\.`[^`]+`)$")
_CREATE_VOLUME = re.compile(r"^CREATE VOLUME IF NOT EXISTS (`[^`]+`\.`[^`]+`\.`[^`]+`) COMMENT '.*'$", re.S)
_CREATE_TABLE = re.compile(r"^CREATE TABLE IF NOT EXISTS (`[^`]+`\.`[^`]+`\.`[^`]+`) \((.*)\) USING DELTA COMMENT '.*'$", re.S)
_DESCRIBE = re.compile(r"^DESCRIBE TABLE (`[^`]+`\.`[^`]+`\.`[^`]+`)$")
_ADD_COLUMNS = re.compile(r"^ALTER TABLE (`[^`]+`\.`[^`]+`\.`[^`]+`) ADD COLUMNS \((.*)\)$", re.S)
_MERGE = re.compile(
    r"^MERGE INTO (`[^`]+`\.`[^`]+`\.`[^`]+`) AS t USING \(SELECT \* FROM VALUES (.*) AS v\(([^()]*)\)( WHERE 1 = 0)?\) AS s "
    r"ON (.*?)( WHEN MATCHED THEN UPDATE SET \*)? WHEN NOT MATCHED THEN INSERT \*"
    r"( WHEN NOT MATCHED BY SOURCE AND t\.`run_id` = :run_id( AND t\.`check_id` = 'recommendation')? THEN DELETE)?$",
    re.S,
)
# The one delete the fake runs: the run-scoped replace clause, at the end of a MERGE.
_REPLACE_CLAUSE = re.compile(
    r" WHEN NOT MATCHED BY SOURCE AND t\.`run_id` = :run_id( AND t\.`check_id` = 'recommendation')? THEN DELETE$")
# One side of a key condition: t.`k` / s.`k`, or coalesce(t.`k`, 'value') for a key_nulls column (uc 1.40).
_KEY_SIDE = re.compile(r"^(?:coalesce\(([ts])\.`([^`]+)`, '((?:[^'\\]|\\.)*)'\)|([ts])\.`([^`]+)`)$")
_UPDATE = re.compile(r"^UPDATE (`[^`]+`\.`[^`]+`\.`[^`]+`) SET (.*?) WHERE (.*)$", re.S)
_IN_LITERALS = re.compile(r"^`([^`]+)` IN \(('[a-z_]+'(?:, '[a-z_]+')*)\)$")
_SELECT = re.compile(r"^SELECT \* FROM (`[^`]+`\.`[^`]+`\.`[^`]+`) WHERE (.*)$", re.S)
_COLUMN = re.compile(r"^`([^`]+)` (\S+?)( NOT NULL)?(?: COMMENT '((?:[^'\\]|\\.)*)')?$", re.S)
_DESTRUCTIVE = re.compile(r"\b(DROP|RENAME|TRUNCATE|DELETE|REPLACE)\b|\bALTER\s+COLUMN\b", re.I)
_LITERAL = re.compile(r"'(?:[^'\\]|\\.)*'")


def _key_sides(condition: str) -> tuple[str, str | None]:
    """A MERGE key condition ``L = R`` must name one column on both sides; returns (column, null default or None)."""
    left, _, right = condition.partition(" = ")
    lm, rm = _KEY_SIDE.match(left), _KEY_SIDE.match(right)
    if not lm or not rm:
        raise SqlError(f"fake engine: unsupported MERGE condition {condition!r}")
    name = lm.group(2) or lm.group(5)
    if (rm.group(2) or rm.group(5)) != name:
        raise SqlError(f"fake engine: MERGE condition {condition!r} names two columns")
    default = lm.group(3) if lm.group(2) else (rm.group(3) if rm.group(2) else None)
    return name, default


def split_top_level(text: str) -> list[str]:
    """Split on commas outside quotes, back-quotes and parentheses."""
    parts, depth, quote, buf = [], 0, None, []
    i = 0
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == "\\" and quote == "'":
                buf.append(text[i + 1])
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'`":
            quote = ch
            buf.append(ch)
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth -= 1
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        i += 1
    if "".join(buf).strip():
        parts.append("".join(buf).strip())
    return parts


@dataclass
class FakeColumn:
    name: str
    type: str
    nullable: bool
    comment: str = ""


@dataclass
class FakeTable:
    columns: list[FakeColumn]
    rows: list[dict] = field(default_factory=list)

    def names(self) -> list[str]:
        return [c.name for c in self.columns]


def _parse_columns(text: str) -> list[FakeColumn]:
    cols = []
    for part in split_top_level(text):
        m = _COLUMN.match(part)
        if not m:
            raise SqlError(f"fake engine: can't parse column {part!r}")
        cols.append(FakeColumn(m.group(1), m.group(2), not m.group(3), m.group(4) or ""))
    return cols


def _where(text: str) -> list[tuple[str, str | None]]:
    """A SELECT's WHERE: ``\\`col\\` = :p`` and ``\\`col\\` IS NOT NULL`` (parameter None) joined by AND."""
    pairs = []
    for cond in text.split(" AND "):
        if m := re.match(r"^`([^`]+)` = :(\w+)$", cond.strip()):
            pairs.append((m.group(1), m.group(2)))
        elif m := re.match(r"^`([^`]+)` IS NOT NULL$", cond.strip()):
            pairs.append((m.group(1), None))
        else:
            raise SqlError(f"fake engine: unsupported condition {cond!r}")
    return pairs


def _update_where(text: str, values: dict):
    """An UPDATE's WHERE: ``\\`col\\` = :p``, ``\\`col\\` IN ('a', 'b')``, ``\\`col\\` <> 'a'``
    and ``(\\`col\\` IS NULL OR \\`col\\` = :p)`` joined by AND, as a row test."""
    tests = []
    for cond in text.split(" AND "):
        cond = cond.strip()
        if m := re.match(r"^`([^`]+)` = :(\w+)$", cond):
            tests.append(lambda row, c=m.group(1), v=values[m.group(2)]: row.get(c) == v)
        elif m := re.match(r"^`([^`]+)` IS NULL$", cond):
            column = m.group(1)
            tests.append(lambda row, c=column: row.get(c) is None)
        elif m := _IN_LITERALS.match(cond):
            allowed = tuple(v.strip().strip("'") for v in m.group(2).split(","))
            tests.append(lambda row, c=m.group(1), a=allowed: row.get(c) in a)
        elif m := re.match(r"^`([^`]+)` <> '([a-z_]+)'$", cond):
            tests.append(lambda row, c=m.group(1), v=m.group(2): row.get(c) != v)
        elif m := re.match(r"^\(`([^`]+)` IS NULL OR `([^`]+)` = :(\w+)\)$", cond):
            if m.group(1) != m.group(2):
                raise SqlError(f"fake engine: unsupported condition {cond!r}")
            tests.append(lambda row, c=m.group(1), v=values[m.group(3)]: row.get(c) is None or row.get(c) == v)
        else:
            raise SqlError(f"fake engine: unsupported condition {cond!r}")
    return lambda row: all(test(row) for test in tests)


class FakeSqlEngine:
    def __init__(self):
        self.schemas: set[str] = set()
        self.volumes: set[str] = set()
        self.tables: dict[str, FakeTable] = {}
        self.statements: list[tuple[str, list[Param]]] = []
        self.queries: dict[str, SqlResult | Exception] = {}

    def register_query(self, sql: str, result: SqlResult | Exception) -> None:
        self.queries[sql.strip()] = result

    def table(self, name: str) -> FakeTable:
        """By bare table name (``observations``) or full back-quoted name."""
        if name in self.tables:
            return self.tables[name]
        matches = [t for full, t in self.tables.items() if full.endswith(f".`{name}`")]
        if len(matches) != 1:
            raise KeyError(name)
        return matches[0]

    def snapshot(self) -> dict:
        return {
            "schemas": sorted(self.schemas),
            "volumes": sorted(self.volumes),
            "tables": {
                k: ([(c.name, c.type, c.nullable) for c in t.columns], [dict(r) for r in t.rows])
                for k, t in sorted(self.tables.items())
            },
        }

    def execute(self, sql: str, params: list[Param] = ()) -> SqlResult:
        sql = sql.strip()
        params = list(params)
        self.statements.append((sql, params))
        values = {p.name: p.value for p in params}
        checked = _REPLACE_CLAUSE.sub("", sql) if sql.startswith("MERGE INTO ") else sql
        if _DESTRUCTIVE.search(_LITERAL.sub("''", checked)):
            raise SqlError(f"fake engine refuses a destructive statement: {sql[:80]}")
        if m := _CREATE_SCHEMA.match(sql):
            self.schemas.add(m.group(1))
            return SqlResult()
        if m := _CREATE_VOLUME.match(sql):
            self._need_schema(m.group(1))
            self.volumes.add(m.group(1))
            return SqlResult()
        if m := _CREATE_TABLE.match(sql):
            self._need_schema(m.group(1))
            self.tables.setdefault(m.group(1), FakeTable(_parse_columns(m.group(2))))
            return SqlResult()
        if m := _DESCRIBE.match(sql):
            t = self._table(m.group(1))
            return SqlResult(
                [{"name": "col_name"}, {"name": "data_type"}, {"name": "comment"}],
                [[c.name, c.type, c.comment] for c in t.columns],
            )
        if m := _ADD_COLUMNS.match(sql):
            t = self._table(m.group(1))
            for c in _parse_columns(m.group(2)):
                if c.name in t.names():
                    raise SqlError(f"column {c.name} already exists")
                if not c.nullable:
                    raise SqlError("ADD COLUMNS with NOT NULL")
                t.columns.append(c)
            return SqlResult()
        if m := _MERGE.match(sql):
            return self._merge(m, values)
        if m := _UPDATE.match(sql):
            t = self._table(m.group(1))
            sets = []
            for part in split_top_level(m.group(2)):
                sm = re.match(r"^`([^`]+)` = :(\w+)$", part)
                if not sm or sm.group(1) not in t.names():
                    raise SqlError(f"fake engine: bad SET {part!r}")
                sets.append((sm.group(1), values[sm.group(2)]))
            matches = _update_where(m.group(3), values)
            matched = [r for r in t.rows if matches(r)]
            for row in matched:
                row.update(sets)
            return SqlResult([{"name": "num_affected_rows"}], [[len(matched)]])
        if m := _SELECT.match(sql):
            t = self._table(m.group(1))
            where = _where(m.group(2))
            rows = [r for r in t.rows
                    if all(r.get(col) is not None if p is None else r.get(col) == values[p] for col, p in where)]
            return SqlResult([{"name": n} for n in t.names()], [[r.get(n) for n in t.names()] for r in rows])
        if sql in self.queries:
            result = self.queries[sql]
            if isinstance(result, Exception):
                raise result
            return result
        raise SqlError(f"fake engine: unsupported statement: {sql[:120]}")

    def _need_schema(self, full: str) -> None:
        schema = ".".join(full.split(".")[:2])
        if schema not in self.schemas:
            raise SqlError(f"SCHEMA_NOT_FOUND {schema}")

    def _table(self, full: str) -> FakeTable:
        if full not in self.tables:
            raise SqlError(f"TABLE_OR_VIEW_NOT_FOUND {full}")
        return self.tables[full]

    def _merge(self, m, values) -> SqlResult:
        t = self._table(m.group(1))
        names = [n.strip().strip("`") for n in m.group(3).split(",")]
        sides = [_key_sides(c.strip()) for c in m.group(5).split(" AND ")]
        keys = [name for name, _ in sides]
        nulls = {name: default for name, default in sides if default is not None}

        def key_value(r, k):
            v = r.get(k)
            return nulls[k] if v is None and k in nulls else v
        tuples = [] if m.group(4) else re.findall(r"\(([^()]*)\)", m.group(2))  # WHERE 1 = 0: the empty set
        source_keys = []
        for tup in tuples:
            markers = [x.strip().lstrip(":") for x in tup.split(",")]
            row = {n: values[p] for n, p in zip(names, markers)}
            for c in t.columns:
                if not c.nullable and row.get(c.name) is None:
                    raise SqlError(f"NOT NULL constraint violated for column {c.name}")
            source_keys.append(tuple(key_value(row, k) for k in keys))
            existing = next((r for r in t.rows if all(key_value(r, k) == key_value(row, k) for k in keys)), None)
            if existing is None:
                t.rows.append({n: row.get(n) for n in t.names()})
            elif m.group(6):  # WHEN MATCHED THEN UPDATE SET *; an insert-only MERGE leaves the row
                existing.update(row)
        if m.group(7):  # WHEN NOT MATCHED BY SOURCE AND <the run> [AND check_id] THEN DELETE
            kept = set(source_keys)

            def doomed(r) -> bool:
                return (r.get("run_id") == values["run_id"] and tuple(key_value(r, k) for k in keys) not in kept
                        and (not m.group(8) or r.get("check_id") == "recommendation"))

            t.rows = [r for r in t.rows if not doomed(r)]
        return SqlResult()


class FakeFiles:
    """Volume files in memory."""

    def __init__(self, files: dict[str, bytes] | None = None):
        self.files = dict(files or {})
        self.writes: list[str] = []

    def read_bytes(self, path: str) -> bytes:
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path]

    def write_bytes(self, path: str, data: bytes) -> None:
        self.writes.append(path)
        self.files[path] = data
