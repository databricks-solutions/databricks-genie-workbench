"""Doubles of slice 007's modules, by their committed names (lane routes A-01): imported first by
every F-078 test. Each double goes into ``sys.modules`` only when the real module can't be imported, so once
slice 007's lanes land on the base the same tests run on the real modules (QUEUED until then).

- ``generate.semantics``: ``Field``, ``AssetSemantics``, ``NAME``, the shapes fc82d27b commits.
- ``generate.measure_sql``: ``measure_sql``, permissive on purpose (it quotes whatever it's given and checks
  nothing), so the route's own allow-list is what the tests prove; ``MeasureSqlError``.
- ``generate.curated_sql``: ``CuratedSource`` (source, ref, sql, provenance).
- ``generate.scope``: ``query_tables``, a stand-in for the resolve lane's relation parser (eb1b73e2's grammar,
  not copied): every FROM, JOIN or comma-joined target must be a three-part name, a CTE name, or a subquery;
  anything else is OSError.
"""

from __future__ import annotations

import importlib
import re
import sys
import types
from dataclasses import dataclass

DOUBLED: list[str] = []


def _install(name: str, build) -> None:
    try:
        importlib.import_module(name)
    except ModuleNotFoundError:
        module = types.ModuleType(name)
        build(module)
        sys.modules[name] = module
        DOUBLED.append(name)


def _semantics(m):
    @dataclass(frozen=True)
    class Field:
        name: str
        type: str | None

    @dataclass(frozen=True)
    class AssetSemantics:
        asset_ref: str
        measures: tuple
        dimensions: tuple
        time_dimensions: tuple

    m.Field, m.AssetSemantics, m.NAME = Field, AssetSemantics, re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class MeasureSqlError(ValueError):
    pass


def measure_sql(semantics, measure, *, group_by=(), filters=(), time_grain=None, time_dimension=None):
    if measure == "refuse_me":
        raise MeasureSqlError("unknown_measure", measure)
    view = ".".join(f"`{p}`" for p in semantics.asset_ref.split("."))
    dims = ", ".join(f"`{g}`" for g in group_by)
    where = " AND ".join(f"`{f['dimension']}` IN ({', '.join(repr(v) for v in f['values'])})" for f in filters)
    return (f"SELECT {dims + ', ' if dims else ''}MEASURE(`{measure}`) AS `{measure}` FROM {view}"
            + (f" WHERE {where}" if where else "") + (f" GROUP BY {dims}" if dims else ""))


def _measure_sql(m):
    m.measure_sql, m.MeasureSqlError = measure_sql, MeasureSqlError


def _curated(m):
    @dataclass(frozen=True)
    class CuratedSource:
        source: str
        ref: str
        sql: str
        provenance: str

    m.CuratedSource = CuratedSource


_TARGET = re.compile(r"\b(?:FROM|JOIN)\s+([`\w.]+|\()|,\s*([`\w]+\.[`\w]+\.[`\w]+)", re.I)


def query_tables(sql, *, catalog=None, schema=None):
    ctes = {m.group(1).lower() for m in re.finditer(r"(?:WITH|,)\s*(\w+)\s+AS\s*\(", sql, re.I)}
    out = []
    for m in _TARGET.finditer(sql):
        name = m.group(1) or m.group(2)
        if name == "(":
            continue
        parts = [p.strip("`").lower() for p in name.split(".")]
        if len(parts) == 1 and parts[0] in ctes:
            continue
        if len(parts) != 3 or not all(parts):
            raise OSError("a relation the double can't account for")
        out.append(".".join(parts))
    return out


def _scope(m):
    m.query_tables = query_tables


_install("genie_one_eval.generate.semantics", _semantics)
_install("genie_one_eval.generate.measure_sql", _measure_sql)
_install("genie_one_eval.generate.curated_sql", _curated)
_install("genie_one_eval.generate.scope", _scope)


def test_wi_m3g_05_doubles_only_where_the_real_module_is_absent():
    for name in DOUBLED:
        assert sys.modules[name].__name__ == name
    assert set(DOUBLED) <= {"genie_one_eval.generate.semantics", "genie_one_eval.generate.measure_sql",
                            "genie_one_eval.generate.curated_sql", "genie_one_eval.generate.scope"}
