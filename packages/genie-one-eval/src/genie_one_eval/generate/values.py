"""The low-cardinality values read (benchmark 1.4 literal values; scope 1.27's ``values``), one reader for generate and the
backend's default plan.

A dimension's distinct values reach the caller only when it has at most ``LOW_CARDINALITY`` of them; each is read up
to one more than the cap, so a dimension over the cap is seen as over it. A read that fails or comes back partial is
``ValuesUnread``: a missing dimension would read as a high-cardinality one, so the caller must not guess (benchmark.yaml
§4).

scope 1.29: the read is per asset. ``read_asset_values`` reads all of one asset's candidate
dimensions (``candidate_dimensions``: plain dimensions of type STRING, never a date, timestamp, numeric or untyped
column) in one statement (``asset_values_sql``), and ``read_assets`` reads many assets at most
``VALUES_READ_PARALLEL`` at a time within ``VALUES_READ_BUDGET_S``, naming each asset it didn't read ``timed_out`` or
``read_failed``. Nothing is guessed for an unread asset: it has no values at all. The backend's default plan reads
through ``read_assets``; generate's qualify through ``read_asset_values``, with no budget.
"""

from __future__ import annotations

import contextvars
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, CancelledError, ThreadPoolExecutor, wait
from dataclasses import dataclass, field

from genie_one_eval.contracts.benchmark import Key
from genie_one_eval.generate.semantics import AssetSemantics, is_asset_ref, is_field_name
from genie_one_eval.sqlcheck import is_read_only, single_statement

LOW_CARDINALITY = 50  # a dimension's values reach the caller only when it has at most this many
VALUES_READ_BUDGET_S = 5  # scope.yaml 1.29 values_read_budget_s (Proposed): the backend's whole values read, wall clock
VALUES_READ_PARALLEL = 8  # scope.yaml 1.29 values_read_parallel (Proposed): the backend's statements at a time
TIMED_OUT, READ_FAILED = "timed_out", "read_failed"  # scope 1.29 / api 1.72 values_unread reasons
_STRING = "STRING"


class ValuesUnread(Exception):
    """A low-cardinality values read that failed or came back partial."""


def candidate_dimensions(semantics: AssetSemantics) -> list[str]:
    """scope 1.29: an asset's plain dimensions (not a time dimension) whose type is STRING, in the semantics' order."""
    times = {f.name for f in semantics.time_dimensions}
    return [f.name for f in semantics.dimensions
            if f.name not in times and isinstance(f.type, str) and f.type.strip().upper() == _STRING]


def _literal(value: str) -> str:
    # as measure_sql writes a literal: Databricks SQL reads '' as two adjacent literals, so escape with backslashes
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def asset_values_sql(asset_ref: str, dimensions: Sequence[str]) -> str | None:
    """One statement for all of an asset's ``dimensions`` (scope 1.29): per dimension, its distinct non-null values,
    at most ``LOW_CARDINALITY`` + 1, as rows (dimension, value), the parts joined by UNION ALL. Names are back-quoted
    as ``measure_sql.values_sql`` quotes them; None when there is no dimension or a name can't be quoted."""
    if not dimensions or not is_asset_ref(asset_ref) or not all(is_field_name(d) for d in dimensions):
        return None
    if len(set(dimensions)) != len(dimensions):
        return None
    view = ".".join(f"`{p}`" for p in asset_ref.split("."))
    parts = []
    for d in dimensions:
        q = f"`{d}`"
        inner = f"SELECT {q} FROM {view} WHERE {q} IS NOT NULL GROUP BY {q} LIMIT {LOW_CARDINALITY + 1}"
        parts.append(f"SELECT {_literal(d)} AS `dimension`, {q} AS `value` FROM ({inner})")
    sql = " UNION ALL ".join(parts)
    tokens = single_statement(sql)
    if not is_read_only(sql) or not tokens or [t.value for t in tokens if t.kind == "string"] != list(dimensions):
        return None
    return sql


def read_asset_values(execute: Callable[..., Key], asset_ref: str, dimensions: Sequence[str], *,
                      run_as: str) -> dict[str, list[str]]:
    """One asset's low-cardinality values by dimension, each sorted, from one statement; a dimension with more than
    ``LOW_CARDINALITY`` values, or a value that isn't a string, is left out. ``execute(sql, run_as=...)`` returns the
    statement's ``row_count`` and ``rows_sample``. No dimension reads nothing. Raises ``ValuesUnread`` (the whole
    asset is unread) when a name can't be quoted, the read fails, or the result is partial or not (dimension, value)
    rows of the dimensions asked."""
    if not dimensions:
        return {}
    sql = asset_values_sql(asset_ref, dimensions)
    if sql is None:
        raise ValuesUnread
    try:
        key = execute(sql, run_as=run_as)
    except Exception as exc:  # a failed read is unread, whatever its class
        raise ValuesUnread from exc
    rows = key.rows_sample
    if len(rows) != key.row_count or any(len(r) != 2 for r in rows):
        raise ValuesUnread
    found: dict[str, set] = {d: set() for d in dimensions}
    for dimension, value in rows:
        if dimension not in found:
            raise ValuesUnread
        if value is not None:
            found[dimension].add(value)
    return {d: sorted(vals) for d, vals in found.items()
            if len(vals) <= LOW_CARDINALITY and all(isinstance(v, str) for v in vals)}


@dataclass(frozen=True)
class ValuesRead:
    """The bounded read's answer: each read asset's values by dimension, and each unread asset's reason."""

    values: dict[str, dict[str, list[str]]] = field(default_factory=dict)
    unread: dict[str, str] = field(default_factory=dict)  # asset_ref -> TIMED_OUT or READ_FAILED


def read_assets(execute: Callable[..., Key], assets: Mapping[str, Sequence[str]], *, run_as: str,
                budget_s: float | None = VALUES_READ_BUDGET_S, parallel: int = VALUES_READ_PARALLEL,
                clock: Callable[[], float] = time.monotonic,
                pool: Callable[[int], object] | None = None) -> ValuesRead:
    """Each asset's ``read_asset_values`` (``assets``: ref to its candidate dimensions), at most ``parallel``
    statements at a time, the whole read within ``budget_s`` by ``clock`` (None: no budget beyond the warehouse's).
    An asset not finished when the budget ends is ``timed_out`` and nothing it later returns is kept; one whose read
    fails is ``read_failed``. ``pool(workers)`` builds the executor (a ``ThreadPoolExecutor`` by default); it is shut
    down without waiting, so a statement past the budget never holds the caller."""
    out = ValuesRead()
    todo = {ref: list(dims) for ref, dims in assets.items() if dims}
    out.values.update({ref: {} for ref, dims in assets.items() if not dims})
    if not todo:
        return out
    start = clock()
    deadline = None if budget_s is None else start + budget_s

    def one(ref: str):
        try:
            got = read_asset_values(execute, ref, todo[ref], run_as=run_as)
        except ValuesUnread:
            got = None
        return got, clock()

    executor = (pool or _thread_pool)(min(parallel, len(todo)))
    try:
        futures = {ref: executor.submit(contextvars.copy_context().run, one, ref) for ref in todo}
        pending = {f for f in futures.values() if not f.done()}
        while pending:
            remaining = None if deadline is None else deadline - clock()
            if remaining is not None and remaining <= 0:
                break
            _, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    for ref, future in futures.items():
        if not future.done():
            out.unread[ref] = TIMED_OUT
            continue
        try:
            got, finished = future.result()
        except CancelledError:  # still queued when the budget ended
            out.unread[ref] = TIMED_OUT
            continue
        if deadline is not None and finished > deadline:
            out.unread[ref] = TIMED_OUT
        elif got is None:
            out.unread[ref] = READ_FAILED
        else:
            out.values[ref] = got
    return out


def _thread_pool(workers: int) -> ThreadPoolExecutor:
    return ThreadPoolExecutor(max_workers=workers, thread_name_prefix="g1e-values")
