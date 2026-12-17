"""The table builder (AC-WI-M3G-26.2 and 26.4): one read-only SELECT over one table from a
measure's definition, with no model call. The route records the definition's source (``definition_source``), so its
key's level, Defined, is read from it when the levels land.

A table cell's grouping, filters and time grain follow the metric-view builder's rules exactly, so this module
doesn't restate them: it hands ``measure_sql`` the table's names and types, then puts the definition's expression
where ``MEASURE()`` stood. The select list ends with the measure and holds no literal but the grain, so the swap is
at one known place. The finished statement must then pass ``table_lint``: the expression may name only the table's
columns and allow-listed functions, and may not open a subquery or reach another table.

Refusals are ``MeasureSqlError`` with ``measure_sql``'s codes, plus ``bad_semantics`` (a record this engine didn't
build, a measure from a comment, which describes and never defines, or a ``table_columns`` measure other than
``COUNT(*)``) and ``definition_refused`` (the statement breaks a ``table_lint`` rule; its name is the codes).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from genie_one_eval.contracts.scope import SemanticSource, TableMeasure, TableSemantics
from genie_one_eval.generate import table_lint
from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.generate.table_semantics import COUNT_ALL, UNTYPED
from genie_one_eval.sqlcheck import (
    SqlParseError,
    is_read_only,
    single_statement,
    tokenize,
)

DEFINITION_KINDS = ("table_columns", "metric_view", "genie_snippet", "dashboard_field")


def _definition_holds(m: TableMeasure) -> bool:
    if m.source.kind == "table_columns":  # COUNT(*), or a candidate SUM or AVG of its own column (never owner-built)
        return (m.name == COUNT_ALL and m.expr == COUNT_ALL) or m.expr in (f"SUM({m.name})", f"AVG({m.name})")
    return m.source.kind in DEFINITION_KINDS


def _shadow(semantics: TableSemantics) -> AssetSemantics:
    dims = tuple(Field(d.name, d.type) for d in semantics.dimensions)
    return AssetSemantics(semantics.asset_ref, tuple(Field(m.name, m.type or UNTYPED) for m in semantics.measures),
                          dims, tuple(f for f in dims if f.name in semantics.time_dimensions))


def _strings(sql: str) -> list[str]:
    try:
        return [t.text for t in tokenize(sql) if t.kind == "string"]
    except SqlParseError:
        return []


def definition_source(semantics: TableSemantics, measure: str) -> SemanticSource:
    """The source of the definition ``table_sql`` builds ``measure`` from, for the route to record."""
    for m in semantics.measures:
        if m.name == measure:
            if m.source.kind == "table_columns" and measure != COUNT_ALL:  # A candidate is no owner's definition
                raise MeasureSqlError("unknown_measure", measure)
            return m.source
    raise MeasureSqlError("unknown_measure", measure)


def table_sql(semantics: TableSemantics, measure: str | None, *, group_by: Sequence[str] = (),
              filters: Sequence[Any] = (), time_grain: str | None = None, time_dimension: str | None = None) -> str:
    """``SELECT <dims>, [DATE_TRUNC(<grain>, <time dim>)], <definition> AS <measure> FROM <table> [WHERE ...]
    [GROUP BY ...]``. With ``measure`` None it is a lookup. Raises ``MeasureSqlError`` naming what it refuses."""
    if not isinstance(semantics, TableSemantics):
        raise MeasureSqlError("bad_semantics", "table_semantics")
    for m in semantics.measures:
        if not _definition_holds(m):
            raise MeasureSqlError("bad_semantics", m.name)
    if measure is not None and measure != COUNT_ALL:  # A candidate (table_columns) measure is no owner's definition
        source = next((m.source for m in semantics.measures if m.name == measure), None)
        if source is not None and source.kind == "table_columns":
            raise MeasureSqlError("unknown_measure", measure)
    sql = measure_sql(_shadow(semantics), measure, group_by=group_by, filters=filters, time_grain=time_grain,
                      time_dimension=time_dimension)
    built = sql
    if measure is not None:
        expr = next(m.expr for m in semantics.measures if m.name == measure)
        table = ".".join(f"`{p}`" for p in semantics.asset_ref.split("."))
        stood = f"MEASURE(`{measure}`) AS `{measure}` FROM {table}"
        at = sql.find(stood)
        if at < 0:
            raise MeasureSqlError("not_read_only", semantics.asset_ref)
        built = sql[:at] + f"{expr} AS `{measure}` FROM {table}" + sql[at + len(stood):]
        grain = len(_strings(sql[:at]))
        expected = [*_strings(sql)[:grain], *_strings(expr), *_strings(sql)[grain:]]
        if _strings(built) != expected:
            raise MeasureSqlError("definition_refused", "unreadable")
    codes = table_lint.lint(built, asset_ref=semantics.asset_ref, columns=semantics.columns)
    if codes:
        raise MeasureSqlError("definition_refused", ",".join(codes))
    tokens = single_statement(built)
    if not is_read_only(built) or not tokens or tokens[0].value != "SELECT":
        raise MeasureSqlError("not_read_only", semantics.asset_ref)
    return built
