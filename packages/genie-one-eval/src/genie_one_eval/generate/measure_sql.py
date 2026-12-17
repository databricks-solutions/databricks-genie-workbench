"""The MEASURE builder (AC-WI-M3G-03.2 and 03.4; package/benchmark.yaml 1.0
``key_strengths.governed``): one read-only SELECT over a metric view, with no model call. It is the
engine's one writer of metric view SQL: a measure by its dimensions, a lookup of dimensions with no measure,
and, in ``values_sql``, a dimension's distinct values; every shape is a case of
tests/fixtures/metric_view_conformance.yaml, measured on a real view.

Every identifier it writes is the ``AssetSemantics``' own ``Field.name`` or ``asset_ref``, picked by
an exact name match, never the caller's text: a measure, dimension, time dimension or grain the view
doesn't define is refused naming it (``MeasureSqlError``), never guessed. So is a field the SQL names whose
type the column metadata didn't give (``missing_type``): absent, partial or empty metadata. Filter values are the only
caller text in the SQL, as string literals. The same inputs give byte-identical SQL, and the
finished statement is checked by ``sqlcheck``: one read-only SELECT whose literals are the values.

``TIME_GRAINS`` and ``FILTER_OPS`` are benchmark.yaml 1.0's lists (a test holds them equal), until
``contracts/benchmark.py`` is on this branch.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from genie_one_eval.generate.semantics import AssetSemantics, Field, is_asset_ref, is_field_name
from genie_one_eval.sqlcheck import is_read_only, single_statement

TIME_GRAINS = ("day", "week", "month", "quarter", "year")
FILTER_OPS = ("eq", "in", "between", "gte", "lte")
_ARITY = {"eq": 1, "gte": 1, "lte": 1, "between": 2}  # "in": one or more

CODES = (
    "unknown_measure", "unknown_dimension", "unknown_time_dimension", "unknown_grain", "unknown_op",
    "no_time_dimension", "ambiguous_time_dimension", "time_dimension_without_grain", "time_dimension_grouped",
    "grouped_and_filtered", "duplicate_dimension", "bad_filter", "bad_value", "bad_semantics", "missing_type",
    "not_read_only", "no_columns",
)


class MeasureSqlError(ValueError):
    """``args`` is ``(code, name)``: a code from ``CODES`` and the name or value it refuses."""


def _quote(name: str) -> str:
    return f"`{name}`"


def _literal(value: str) -> str:
    # Databricks SQL reads '' inside a literal as two adjacent literals, so escape with backslashes.
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def values_sql(asset_ref: str, dimension: str, *, values: Sequence[str] | None = None,
               limit: int | None = None) -> str | None:
    """One dimension's distinct values over one asset: ``SELECT `d` FROM <asset> [WHERE `d` IN (<values>)]
    GROUP BY `d` [LIMIT n]``, the lookup shape (the conformance corpus's ``lookup`` and ``lookup_filtered``). None
    when a name can't be quoted or a value can't be written: given values must be non-empty strings' list with no
    control character."""
    if not is_asset_ref(asset_ref) or not is_field_name(dimension):
        return None
    if values is not None and (not values or any(
            not isinstance(v, str) or any(ord(ch) < 32 or ord(ch) == 127 for ch in v) for v in values)):
        return None
    view = ".".join(_quote(p) for p in asset_ref.split("."))
    where = f" WHERE {_quote(dimension)} IN ({', '.join(_literal(v) for v in values)})" if values is not None else ""
    return f"SELECT {_quote(dimension)} FROM {view}{where} GROUP BY {_quote(dimension)}" + (
        f" LIMIT {int(limit)}" if limit is not None else "")


def _pick(fields: Sequence[Field], name: Any, code: str) -> Field:
    for f in fields:
        if isinstance(name, str) and f.name == name:
            return f
    raise MeasureSqlError(code, name)


def _filter_parts(item: Any) -> tuple[Any, Any, Any]:
    """(dimension, op, values) of a contract filter item: a mapping or an object with those three
    attributes, and nothing else."""
    if isinstance(item, Mapping):
        if set(item) != {"dimension", "op", "values"}:
            raise MeasureSqlError("bad_filter", sorted(map(str, item)))
        return item["dimension"], item["op"], item["values"]
    try:
        return item.dimension, item.op, item.values
    except AttributeError:
        raise MeasureSqlError("bad_filter", "filter item") from None


def _check_semantics(semantics: Any) -> None:
    if not isinstance(semantics, AssetSemantics) or not is_asset_ref(semantics.asset_ref):
        raise MeasureSqlError("bad_semantics", "asset_ref")
    for f in (*semantics.measures, *semantics.dimensions, *semantics.time_dimensions):
        if not isinstance(f, Field):
            raise MeasureSqlError("bad_semantics", "field")
        if not is_field_name(f.name):
            raise MeasureSqlError("bad_semantics", f.name)
    if any(t not in semantics.dimensions for t in semantics.time_dimensions):
        raise MeasureSqlError("bad_semantics", "time_dimensions")


def measure_sql(semantics: AssetSemantics, measure: str | None, *, group_by: Sequence[str] = (),
                filters: Sequence[Any] = (), time_grain: str | None = None,
                time_dimension: str | None = None) -> str:
    """``SELECT <dims>, [DATE_TRUNC(<grain>, <time dim>)], MEASURE(<m>) FROM <view> [WHERE ...]
    [GROUP BY ...]``, built only from the view's names. With ``measure`` None it is a lookup:
    the same statement with no MEASURE(), which needs a dimension to select (``no_columns``).

    The time dimension a grain truncates: the one time dimension ``group_by`` names, in its place in the
    select list; else ``time_dimension``; else the view's only time dimension, after the other dimensions. Two time
    dimensions grouped with a grain, or a view with two and none named, are ``ambiguous_time_dimension``; a named one
    that isn't the grouped one is ``time_dimension_grouped``. Raises ``MeasureSqlError`` naming what it refuses."""
    _check_semantics(semantics)
    m = _pick(semantics.measures, measure, "unknown_measure") if measure is not None else None
    if isinstance(group_by, str):  # a bare string is one name, not a sequence of them
        raise MeasureSqlError("unknown_dimension", group_by)
    if isinstance(filters, (str, Mapping)):
        raise MeasureSqlError("bad_filter", "filters")
    dims: list[Field] = []
    for name in group_by:
        d = _pick(semantics.dimensions, name, "unknown_dimension")
        if d in dims:
            raise MeasureSqlError("duplicate_dimension", d.name)
        dims.append(d)

    time: Field | None = None
    if time_grain is not None:
        if time_grain not in TIME_GRAINS:
            raise MeasureSqlError("unknown_grain", time_grain)
        grouped = [d for d in dims if d in semantics.time_dimensions]
        if len(grouped) > 1:
            raise MeasureSqlError("ambiguous_time_dimension", ", ".join(t.name for t in grouped))
        if grouped:
            time = grouped[0]
            if time_dimension is not None and time_dimension != time.name:
                raise MeasureSqlError("time_dimension_grouped", time.name)
        elif time_dimension is not None:
            time = _pick(semantics.time_dimensions, time_dimension, "unknown_time_dimension")
        elif len(semantics.time_dimensions) == 1:
            time = semantics.time_dimensions[0]
        elif not semantics.time_dimensions:
            raise MeasureSqlError("no_time_dimension", time_grain)
        else:
            raise MeasureSqlError("ambiguous_time_dimension", ", ".join(t.name for t in semantics.time_dimensions))
    elif time_dimension is not None:
        raise MeasureSqlError("time_dimension_without_grain", time_dimension)
    if m is None and not dims:
        raise MeasureSqlError("no_columns", semantics.asset_ref)

    where, values, filtered = [], [], []
    for item in filters:
        dimension, op, vals = _filter_parts(item)
        d = _pick(semantics.dimensions, dimension, "unknown_dimension")
        if d in dims or d == time:
            raise MeasureSqlError("grouped_and_filtered", d.name)
        if op not in FILTER_OPS:
            raise MeasureSqlError("unknown_op", op)
        if not isinstance(vals, (list, tuple)) or not vals or not all(isinstance(v, str) for v in vals):
            raise MeasureSqlError("bad_filter", d.name)
        if op in _ARITY and len(vals) != _ARITY[op]:
            raise MeasureSqlError("bad_filter", d.name)
        for v in vals:
            if any(ord(c) < 32 or ord(c) == 127 for c in v):
                raise MeasureSqlError("bad_value", d.name)
        col = _quote(d.name)
        lits = [_literal(v) for v in vals]
        if op == "eq":
            where.append(f"{col} = {lits[0]}")
        elif op == "gte":
            where.append(f"{col} >= {lits[0]}")
        elif op == "lte":
            where.append(f"{col} <= {lits[0]}")
        elif op == "between":
            where.append(f"{col} BETWEEN {lits[0]} AND {lits[1]}")
        else:
            where.append(f"{col} IN ({', '.join(lits)})")
        values.extend(vals)
        filtered.append(d)

    # Governed SQL only over fields whose type the metadata gave: every field the SQL
    # names needs a non-empty type, so absent, partial or empty column metadata is refused, never built.
    for f in (*([m] if m is not None else []), *dims, *([time] if time is not None and time not in dims else []),
              *filtered):
        if not (isinstance(f.type, str) and f.type.strip()):
            raise MeasureSqlError("missing_type", f.name)

    trunc = f"DATE_TRUNC('{time_grain.upper()}', {_quote(time.name)})" if time is not None else None
    groups = [trunc if d == time else _quote(d.name) for d in dims]
    select = [f"{trunc} AS {_quote(d.name)}" if d == time else _quote(d.name) for d in dims]
    grain = [time_grain.upper()] if time is not None else []  # written once in SELECT and once in GROUP BY
    if time is not None and time not in dims:
        select.append(f"{trunc} AS {_quote(time.name)}")
        groups.append(trunc)
    if m is not None:
        select.append(f"MEASURE({_quote(m.name)}) AS {_quote(m.name)}")
    view = ".".join(_quote(p) for p in semantics.asset_ref.split("."))
    sql = f"SELECT {', '.join(select)} FROM {view}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if groups:
        sql += " GROUP BY " + ", ".join(groups)

    tokens = single_statement(sql)
    if not is_read_only(sql) or not tokens or tokens[0].value != "SELECT":
        raise MeasureSqlError("not_read_only", semantics.asset_ref)
    if [t.value for t in tokens if t.kind == "string"] != [*grain, *values, *grain]:
        raise MeasureSqlError("not_read_only", semantics.asset_ref)
    return sql
