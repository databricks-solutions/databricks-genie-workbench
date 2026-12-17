"""Curated SQL from a Genie Agent's benchmarks and a dashboard's datasets (F-076,
AC-WI-M3G-03.3; package/benchmark.yaml 1.0 ``curated_sources``, ``GoldenRoute.curated``,
``Provenance.source``).

The inputs are handed in as read by the scope resolver, with the defining user's token:
the serialized Genie space (its top-level ``benchmarks.questions``) and the serialized dashboard (its
``datasets``). This module takes no client.

A curated statement counts only when ``sqlcheck`` reads it as exactly one read-only SELECT or WITH
. Anything else, anything unparseable, and a statement with a ``:parameter`` (it
can't run as written) is refused, item by item, with its provenance. An input that can't be read at all
raises ``CuratedSqlError``: it is never read as no benchmarks.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Any, Mapping

from genie_one_eval.sqlcheck import SqlParseError, is_read_only, single_statement, statements

CURATED_SOURCES = ("agent_benchmark", "dashboard_dataset")
AGENT_BENCHMARK, DASHBOARD_DATASET = CURATED_SOURCES
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")  # never a "/" or whitespace, which would forge a ref

CODES = (
    "not_a_mapping", "bad_id", "no_benchmarks", "no_datasets",  # the whole input
    "no_id", "duplicate_id", "no_sql", "several_answers", "ambiguous_query", "unparseable", "not_read_only",
    "parameterized",  # one item
)


class CuratedSqlError(ValueError):
    """The whole input can't be read; ``args[0]`` is a code from ``CODES``."""


@dataclass(frozen=True)
class CuratedSource:
    source: str  # agent_benchmark | dashboard_dataset
    ref: str  # <agent or dashboard ID>/<benchmark question or dataset ID>
    sql: str  # as written (a dashboard's arrives with its bare names completed: scope.qualified_dashboard, 1.69)
    provenance: str  # Provenance.source: <source>:<ref>


@dataclass(frozen=True)
class Refusal:
    source: str
    ref: str | None  # None when the item has no usable ID
    code: str


@dataclass(frozen=True)
class CuratedRead:
    sources: tuple[CuratedSource, ...]
    refusals: tuple[Refusal, ...]


def statement_refusal(sql: Any) -> str | None:
    """None when ``sql`` is exactly one read-only SELECT or WITH; else why it is refused."""
    if not isinstance(sql, str) or not sql.strip():
        return "no_sql"
    tokens = single_statement(sql)
    if tokens is None:
        return "not_read_only" if _parses(sql) else "unparseable"
    depth = 0
    for t in tokens:
        if t.kind == "punct" and t.text in "()":
            depth += 1 if t.text == "(" else -1
            if depth < 0:
                return "unparseable"
    if depth:
        return "unparseable"
    head = next((t for t in tokens if not (t.kind == "punct" and t.text == "(")), None)
    if head is None or head.kind != "word" or head.value not in ("SELECT", "WITH") or not is_read_only(sql):
        return "not_read_only"
    if any(t.kind == "param" for t in tokens):
        return "parameterized"
    return None


def _parses(sql: str) -> bool:
    try:
        statements(sql)
    except SqlParseError:
        return False
    return True


def _item_id(item: Mapping, key: str) -> str | None:
    value = item.get(key)
    return value if isinstance(value, str) and _ID.fullmatch(value) else None


def _lines(value: Any) -> str | None:
    """A text field written as an array of strings (or one string), joined as the API writes it."""
    if isinstance(value, str):
        return value
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        return "".join(value)
    return None


def _read(source: str, owner: str, items: list, item_sql) -> CuratedRead:
    ids = [_item_id(i, "id" if source == AGENT_BENCHMARK else "name") if isinstance(i, Mapping) else None
           for i in items]
    twice = {i for i, n in Counter(x for x in ids if x).items() if n > 1}
    sources, refusals = [], []
    for item, item_id in zip(items, ids):
        if item_id is None:
            refusals.append(Refusal(source, None, "no_id"))
            continue
        ref = f"{owner}/{item_id}"
        if item_id in twice:
            refusals.append(Refusal(source, ref, "duplicate_id"))
            continue
        sql, code = item_sql(item)
        code = code or statement_refusal(sql)
        if code:
            refusals.append(Refusal(source, ref, code))
        else:
            sources.append(CuratedSource(source, ref, sql, f"{source}:{ref}"))
    return CuratedRead(tuple(sources), tuple(refusals))


def _benchmark_sql(item: Mapping) -> tuple[str | None, str | None]:
    answers = item.get("answer")
    if not isinstance(answers, list):
        return None, "no_sql"
    sql_answers = [a for a in answers if isinstance(a, Mapping) and a.get("format") == "SQL"]
    if len(sql_answers) > 1:
        return None, "several_answers"
    if not sql_answers:
        return None, "no_sql"
    sql = _lines(sql_answers[0].get("content"))
    return (sql, None) if sql and sql.strip() else (None, "no_sql")


def _dataset_sql(item: Mapping) -> tuple[str | None, str | None]:
    lines = _lines(item["queryLines"]) if "queryLines" in item else None
    query = item.get("query") if isinstance(item.get("query"), str) else None
    if "queryLines" in item and lines is None:
        return None, "no_sql"
    if lines is not None and query is not None and lines != query:
        return None, "ambiguous_query"
    sql = lines if lines is not None else query
    return (sql, None) if sql and sql.strip() else (None, "no_sql")


def _owner(owner_id: Any) -> str:
    if not isinstance(owner_id, str) or not _ID.fullmatch(owner_id):
        raise CuratedSqlError("bad_id")
    return owner_id


def agent_benchmark_sources(agent_id: str, space: Mapping) -> CuratedRead:
    """One curated source per benchmark question with one SQL answer, from the serialized space."""
    owner = _owner(agent_id)
    if not isinstance(space, Mapping):
        raise CuratedSqlError("not_a_mapping")
    benchmarks = space.get("benchmarks")
    if not isinstance(benchmarks, Mapping) or not isinstance(benchmarks.get("questions"), list):
        raise CuratedSqlError("no_benchmarks")
    return _read(AGENT_BENCHMARK, owner, benchmarks["questions"], _benchmark_sql)


def dashboard_dataset_sources(dashboard_id: str, dashboard: Mapping) -> CuratedRead:
    """One curated source per dataset query, from the serialized dashboard."""
    owner = _owner(dashboard_id)
    if not isinstance(dashboard, Mapping):
        raise CuratedSqlError("not_a_mapping")
    datasets = dashboard.get("datasets")
    if not isinstance(datasets, list):
        raise CuratedSqlError("no_datasets")
    return _read(DASHBOARD_DATASET, owner, datasets, _dataset_sql)


def sources_of(curated) -> tuple[CuratedSource, ...]:
    """The statements a stored resolution holds (scope 1.23, ``resolution.curated``), as route_cell takes them: none
    when the block is absent or null (a resolution stored before 1.23, or one that is an error). Each carries its
    provenance, ``<source>:<ref>`` (benchmark.yaml curated_sources)."""
    if curated is None:
        return ()
    return tuple(CuratedSource(s.source, s.ref, s.sql, f"{s.source}:{s.ref}") for s in curated.statements)
