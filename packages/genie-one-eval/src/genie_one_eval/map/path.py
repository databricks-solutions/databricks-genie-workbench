"""The observed path of one repeat (package/observation.yaml ``path``).

The events in the order the ask produced them: progress steps (no ref), the hand-off agent,
the tables the SQL read (lineage), the citations, then the answer. An errored repeat keeps
only what was recorded before the error, then one ``error`` event. ``at`` is a recorded time
or null, never a guess: progress steps carry no time, so theirs is null; citations and the
answer carry ``completed_at``; a lineage table its lineage ``event_time``.

``missing`` lists the expected sources the answer didn't cite and, for a Missing context
diagnosis, the missing definition, under the domain of the question's expected source when it
is known, else ungrouped (``domain_ref`` null).

Lineage is read only when the read returned, without error, rows in the listed shape and at least
one for every statement the answer ran. Anything else appends a reason to ``path_reasons``:
``no_access:app_sp.system_table_lineage.select`` when refused, ``lineage_unread`` for any other
failure, a malformed row, or a statement with no row. Lineage lags, so a missing row is unknown,
never "read no table"; the rows that were found still give their ``sql_table`` events.
``path_reasons`` is append only: an existing code is never replaced or dropped, nor added twice.
"""

from __future__ import annotations

from typing import Callable

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import MissingSource, Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.lineage import LineageReader, event_time
from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS

LINEAGE_NO_ACCESS = "no_access:app_sp.system_table_lineage.select"  # api 1.7 grant ID
LINEAGE_UNREAD = "lineage_unread"
LABEL_MAX = 200
TOOL_CALL_LABEL = "observed"  # AC-WI-M3-08.4
TRACE_ONLY_LABEL = "observed (trace)"  # observation 1.30: a call only the trace table saw; shown, never scored

DomainOf = Callable[[str], "str | None"]  # "<kind>:<ref>" -> "domain:<name>" or None


def _tool_ref(call) -> str:
    """A tool call's path ref, ``<service>:<tool>``; ``trace:<tool>`` when the trace names no server
    (a turn's own tool span, observation 1.30 and 1.32)."""
    return f"{call.service or 'trace'}:{call.tool}"


def _key(kind: str, ref: str) -> tuple[str, str]:
    return kind, ref.replace("`", "").strip().casefold()


def _blank(value: str | None) -> bool:
    return not (value or "").strip()


def statement_ids(obs: Observation) -> list[str]:
    """Every statement the answer's SQL ran as: query items' and the hand-off's."""
    ids = [i.statement_id for i in obs.query_items if not _blank(i.statement_id)]
    if obs.handoff is not None and not _blank(obs.handoff.statement_id):
        ids.append(obs.handoff.statement_id)
    return list(dict.fromkeys(ids))


def unidentified_sql(obs: Observation) -> bool:
    """SQL the answer ran with no statement ID to look its lineage up by (qa's dev run R6: every
    live MCP query item carries SQL and an empty statement_id). Its tables can't be read."""
    if any(not _blank(i.sql) and _blank(i.statement_id) for i in obs.query_items):
        return True
    h = obs.handoff
    return h is not None and not _blank(h.sql) and _blank(h.statement_id)


def read_lineage(obs: Observation, reader: LineageReader | None) -> tuple[list[dict], str | None]:
    """(lineage rows, reason when unread). No SQL at all: nothing read, no reason. SQL with no
    statement ID is never "no statement ran" (qa's F-050 request, observation 1.5: anything else
    is lineage_unread): its lineage is unread, and the identified statements are still read."""
    ids = statement_ids(obs)
    unidentified = unidentified_sql(obs)
    if not ids:
        return [], (LINEAGE_UNREAD if unidentified else None)
    if reader is None:
        return [], LINEAGE_UNREAD
    try:
        rows = reader.tables_read(ids)
    except PermissionError:  # a refusal: the reader turns 403 / PERMISSION_DENIED into this
        return [], LINEAGE_NO_ACCESS
    except Exception:  # any other failure, not only OSError: unread, never "read no table"
        return [], LINEAGE_UNREAD
    if not isinstance(rows, list):
        return [], LINEAGE_UNREAD
    # Fail closed (architect's lineage-unread ruling): read only when every row is in the shape and
    # every statement the answer ran has at least one row. Lineage lags, so a missing row is
    # unknown, not "read no table": the rows found are kept, and the reason is lineage_unread.
    wanted = set(ids)
    good = [r for r in rows if isinstance(r, dict) and r.get("statement_id") in wanted
            and isinstance(r.get("source_table_full_name"), str) and r["source_table_full_name"].strip()]
    covered = {r["statement_id"] for r in good}
    if len(good) != len(rows) or covered != wanted or unidentified:
        return good, LINEAGE_UNREAD
    return good, None


def path_events(obs: Observation, lineage_rows: list[dict] = ()) -> list[PathEvent]:
    events: list[tuple[str, str | None, str, object]] = []  # (kind, ref, label, at)
    for step in sorted(obs.progress_steps, key=lambda s: s.poll_index):
        events.append(("step", None, step.text[:LABEL_MAX], None))
    if obs.handoff is not None:
        events.append(("handoff", f"agent:{obs.handoff.agent_id}", "Genie Agent", None))
    seen: set[str] = set()
    tables = []
    for row in sorted(lineage_rows, key=lambda r: (event_time(r) is None, event_time(r) or 0, str(r.get("source_table_full_name")))):
        name = str(row.get("source_table_full_name") or "").strip()
        if name and name.casefold() not in seen:
            seen.add(name.casefold())
            tables.append(("sql_table", f"table:{name}", name, event_time(row)))
    # Genie One's own tool calls, labelled "observed"; None (the join pending or unread) shows
    # none. Every timed event, lineage tables, tool calls, citations and the answer, is merged in time
    # order (F-101 review R4: a tool call inside the upper skew sits after the answer). The
    # sort is stable, so a tie keeps that kind order: table, tool call, citation, answer. Untimed events
    # follow the timed ones in the same kind order, then the terminal error.
    calls = obs.genie_one_tool_calls or []
    later = [("tool_call", _tool_ref(t), TOOL_CALL_LABEL, t.at) for t in calls if t.at is not None]
    # observation 1.30: a call the trace table saw that no audit row established is shown on the path,
    # labelled apart, in the same time order; it is never scored (only established calls are, gateway_join). 1.32
    #: a joined trace establishes its calls, so these remain only on observations graded before 1.32.
    trace_only = [t for t in (obs.trace.tool_calls if obs.trace is not None else []) if not t.established]
    later += [("tool_call", _tool_ref(t), TRACE_ONLY_LABEL, t.at) for t in trace_only if t.at is not None]
    for c in obs.citations:
        later.append(("citation", f"{c.kind}:{c.ref}", (c.label or c.ref)[:LABEL_MAX], obs.completed_at))
    if obs.final_answer:
        later.append(("answer", None, obs.final_answer[:LABEL_MAX], obs.completed_at))
    ordered = tables + later
    events += sorted((e for e in ordered if e[3] is not None), key=lambda e: e[3]) + [e for e in ordered if e[3] is None]
    if obs.status == "error":
        code = obs.error.code if obs.error is not None else "error"
        events.append(("error", None, code, None))
    # An untimed tool call sits right after the last timed event (observation 1.7).
    untimed = [("tool_call", _tool_ref(t), TOOL_CALL_LABEL, None) for t in calls if t.at is None]
    untimed += [("tool_call", _tool_ref(t), TRACE_ONLY_LABEL, None) for t in trace_only if t.at is None]
    if untimed:
        last = max((i for i, e in enumerate(events) if e[3] is not None), default=len(events) - 1)
        events[last + 1:last + 1] = untimed
    return [PathEvent(seq=i, kind=k, ref=r, label=label or k, at=at) for i, (k, r, label, at) in enumerate(events, start=1)]


def missing_sources(obs: Observation, question: Question, diagnosis: Diagnosis | None = None,
                    domain_of: DomainOf | None = None) -> list[MissingSource]:
    cited = {_key(c.kind, c.ref) for c in obs.citations}

    def domain(ref: str) -> str | None:
        return domain_of(ref) if domain_of is not None else None

    out: list[MissingSource] = []
    # An expected MCP server or skill is judged by the calls, not the citations: never an uncited source here.
    sources = [s for s in question.expected_sources if s.kind not in TOOL_SOURCE_KINDS]
    for s in sources:
        if _key(s.kind, s.ref) not in cited:
            ref = f"{s.kind}:{s.ref}"
            out.append(MissingSource(ref=ref, label=s.ref.rsplit(".", 1)[-1], reason="uncited", domain_ref=domain(ref)))
    if diagnosis is not None and diagnosis.category == "missing_context":
        first = sources[0] if sources else None
        home = domain(f"{first.kind}:{first.ref}") if first is not None else None
        ref = diagnosis.asset_ref or f"question:{question.id}"
        out.append(MissingSource(ref=ref, label=ref.split(":", 1)[1].rsplit(".", 1)[-1],
                                 reason="missing_definition", domain_ref=home))
    return out


def with_events(obs: Observation, lineage: LineageReader | None = None) -> Observation:
    """The observation with ``path`` built and any lineage reason appended. Grade builds it in its first pass,
    before any check reads the path (route_match), so a run's first grade and a regrade read the
    same path; the path never depends on a diagnosis."""
    rows, reason = read_lineage(obs, lineage)
    reasons = list(obs.path_reasons or [])
    if reason is not None and reason not in reasons:
        reasons.append(reason)
    return obs.model_copy(update={
        "path": path_events(obs, rows),
        "path_reasons": reasons if (reasons or obs.path_reasons is not None) else None,
    })


def with_missing(obs: Observation, question: Question, diagnosis: Diagnosis | None = None,
                 domain_of: DomainOf | None = None) -> Observation:
    """The observation with ``missing`` built, once the run's diagnoses are known."""
    return obs.model_copy(update={"missing": missing_sources(obs, question, diagnosis, domain_of)})


def with_path(obs: Observation, question: Question, lineage: LineageReader | None = None,
              diagnosis: Diagnosis | None = None, domain_of: DomainOf | None = None) -> Observation:
    """The observation with ``path`` and ``missing`` built, and any lineage reason appended."""
    return with_missing(with_events(obs, lineage), question, diagnosis, domain_of)
