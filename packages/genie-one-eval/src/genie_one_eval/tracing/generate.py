"""One MLflow trace per item a generate run built (package/mlflow_conventions.yaml 1.16 ``generate_trace``; F-134,
WI-M3G-27).

The generate job calls ``trace_items`` with the items it built, excluded ones included, once its store step has
written; a run whose store step wrote nothing traces nothing. A carried item's rebuild that the gate excluded as its
duplicate isn't stored but is traced; a carried item isn't built again, so its trace is the earlier run's (1.20
``one_per``). Each trace is built after the item's outcome is known, from its
qualification and the model calls ``ModelCalls`` recorded under its cell (``generate_trace.subject``). Every span
and tag goes through ``tracing/emit.py`` with the mirror's members only.

The tree: a CHAIN root (``generate.item``) whose inputs are the cell and item kind and whose outputs are the item's
state, its first reason when excluded, and its question only when the item is kept; one CHAT_MODEL child per call
(``generate.<purpose>``) whose inputs are the prompt's ref and whose outputs are whether it answered, with the call's
tokens only when every attempt reported them; and, for an item with a key, a TOOL child (``generate.route_sql``)
with the route statement's row count and rows hash. Never a key value, a result row, SQL text, a prompt's text, or
any model text but the question the item kept.

Tracing never changes a run: ``trace_items`` never raises. A trace that fails is logged with its class only and
counted in what it returns (``GenerateSummary.traces_unwritten``).

Reading (1.21 ``reader``): ``building_trace`` is the one lookup of a stored row's trace, by its item_id and the run
that built it, so a carried row finds its first run's trace and never a later version's excluded rebuild.
"""

from __future__ import annotations

import logging
import re
import time
from typing import TYPE_CHECKING, Iterable, Sequence

import mlflow

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.tracing import emit, experiment

if TYPE_CHECKING:
    from genie_one_eval.generate.qualify import Qualified
    from genie_one_eval.scorers.ai import CallRecord

log = logging.getLogger("genie_one_eval.tracing.generate")  # tracing/ uses no dunders (WI-M2-27 guard)
Key = conventions.TagKey
KEPT = ("qualified", "ambiguity_test")
DUPLICATE = "duplicate:duplicate_of"
FILTER_VALUE = re.compile(r"[A-Za-z0-9_-]+")


def _span_type(name) -> str:
    member = name.member if isinstance(name, conventions.Patterned) else name
    return conventions.GENERATE_SPANS[member.value]


def item_tags(q: Qualified, *, generate_run_id: str, scope: str, scope_version: int, benchmark_version: int) -> dict:
    """The trace's tags (generate_trace.tags), keyed by TagKey; the first reason on an excluded item only."""
    c, state = q.candidate, q.qualification.state
    tags = {
        Key.JOB: conventions.GENERATE_JOB,
        Key.GENERATE_RUN_ID: generate_run_id,
        Key.SCOPE: scope,
        Key.SCOPE_VERSION: scope_version,
        Key.BENCHMARK_VERSION: benchmark_version,
        Key.ITEM_ID: c.item_id,
        Key.CELL_ID: c.cell_id,
        Key.PATTERN_ID: c.pattern_id or "",
        Key.KEY_STRENGTH: c.key_strength,
        Key.QUALIFICATION: state,
    }
    if state == "excluded":
        tags[Key.FIRST_REASON] = q.qualification.reasons[0]
    return tags


def item_outputs(q: Qualified) -> dict:
    state = q.qualification.state
    return {"state": state, "first_reason": q.qualification.reasons[0] if state == "excluded" else None,
            "question": q.candidate.question if state in KEPT else None}


def call_attributes(r: CallRecord) -> dict:
    out = {"purpose": r.purpose, "prompt": r.prompt, "model": r.model, "attempts": r.attempts}
    if r.prompt_sha256 is not None:  # The pin, and the registry status its text came from (when known)
        out["prompt_sha256"] = r.prompt_sha256
    if r.registry is not None:
        out["prompt_registry"] = r.registry
    if r.usage is not None:  # 1.15 token_usage: unknown sets none, never 0
        out[conventions.TOKEN_USAGE_ATTRIBUTE] = r.usage
    return out


def _build(q: Qualified, calls: Sequence[CallRecord], *, experiment_id: str, tags: dict) -> None:
    c = q.candidate
    root_name = conventions.SpanName.GENERATE_ITEM
    first_ns = min((r.started_ns for r in calls), default=time.time_ns())
    root = emit.start_root(root_name, span_type=_span_type(root_name),
                           inputs={"cell_id": c.cell_id, "item_kind": c.item_kind}, attributes={}, tags=tags,
                           metadata={}, experiment_id=experiment_id, start_time_ns=first_ns)
    ended = False
    try:
        for r in calls:
            name = conventions.generate_call_span_name(r.purpose)
            span = emit.start_child(name, span_type=_span_type(name), parent=root, inputs={"prompt": r.prompt},
                                    attributes=call_attributes(r), start_time_ns=r.started_ns)
            span.end(outputs={"outcome": "answered" if r.answered else "failed"}, end_time_ns=r.ended_ns)
        if c.key is not None:
            sql_name = conventions.SpanName.GENERATE_ROUTE_SQL
            sql = emit.start_child(sql_name, span_type=_span_type(sql_name), parent=root,
                                   inputs={"route_kind": c.route.kind}, attributes={}, start_time_ns=time.time_ns())
            sql.end(outputs={"row_count": c.key.row_count, "rows_hash": c.key.rows_hash})
        root.end(outputs=item_outputs(q))
        ended = True
    finally:
        if not ended:  # end what was started, marked as an error
            root.end(status="ERROR")


def trace_items(*, experiment_id: str | None, generate_run_id: str, scope: str, scope_version: int,
                benchmark_version: int, qualified: Iterable[Qualified], records: Iterable[CallRecord]) -> int:
    """One generate_trace per item the run built, in the scope's experiment; how many weren't written. Never raises.
    With no experiment, or one that isn't the active one, none is written and each is counted: a span never lands
    in another experiment or MLflow's default one."""
    qualified, records = list(qualified), list(records)
    if not experiment.is_active(experiment_id):
        if qualified:
            log.warning("generate traces unwritten: run %s: its experiment isn't active", generate_run_id)
        return len(qualified)
    by_cell: dict[str, list] = {}
    for r in records:  # each span carries its call's own times, so the trace shows them in call order
        by_cell.setdefault(r.subject, []).append(r)
    unwritten = 0
    for q in qualified:
        try:
            tags = item_tags(q, generate_run_id=generate_run_id, scope=scope, scope_version=scope_version,
                             benchmark_version=benchmark_version)
            _build(q, by_cell.get(q.candidate.cell_id, ()), experiment_id=experiment_id, tags=tags)
        except Exception as exc:  # tracing never changes a run (generate_trace.unwritten)
            unwritten += 1
            log.warning("generate trace unwritten: run %s: %s", generate_run_id, type(exc))
    return unwritten


def building_trace_filter(item_id: str) -> str:
    """The contract's search form for an item's generate traces, every version's (1.21 ``search``)."""
    return (f"tag.`{conventions.JOB}` = '{conventions.GENERATE_JOB}' AND "
            f"tag.`{conventions.ITEM_ID}` = '{item_id}'")


def _version(trace) -> int | None:
    try:
        return int(trace.info.tags.get(conventions.BENCHMARK_VERSION, ""))
    except ValueError:
        return None


def building_trace(experiment_id: str, *, item_id: str, benchmark_version: int):
    """The trace of the run that built a stored row of ``benchmark_version`` (1.21 ``reader``): of the item's traces,
    the one that isn't a duplicate rebuild, with the greatest version not above the row's. None when there's none,
    or the item_id isn't one a filter can hold."""
    if not FILTER_VALUE.fullmatch(item_id):
        return None
    found = mlflow.search_traces(locations=[experiment_id], filter_string=building_trace_filter(item_id),
                                 return_type="list")
    built = [(v, t) for t in found if t.info.tags.get(conventions.FIRST_REASON) != DUPLICATE
             and (v := _version(t)) is not None and v <= benchmark_version]
    return max(built, key=lambda vt: vt[0])[1] if built else None
