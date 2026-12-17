"""One MLflow trace per ask, built after the fact from the recorded Observation (MLflow
practices §4).

``ask`` writes the observation first, then calls ``record_trace``; ``grade`` rebuilds any
observation ``needs_trace`` names before it evaluates. Tracing is never on the call path to
Genie One and never fails a repeat: ``record_trace`` catches every build failure and records
``trace_status = failed``. Nothing here autologs anything: every span is built explicitly, so
the tree is the same whichever transport asked.

The span tree (practices §4, mlflow_conventions 1.29): a ``genie_one.ask`` CHAIN root; one ``poll.<n>``
CHAIN span per distinct progress step (``n`` the poll that first showed it); one ``citations`` RETRIEVER
span, the only retriever, of one ``Document`` per citation, then (only with G1E_TRACE_RESULT_ROWS "true")
up to 20 of the answer's result rows; a ``handoff`` AGENT span only with a
hand-off; one ``sql.<item_id>`` CHAIN span per query item; one ``genie_one.turn`` CHAT_MODEL span whose
``mlflow.chat.tools`` lists the tools Genie One can call; and one ``<tool>`` TOOL span per tool Genie One
called on its own (``genie_one_tool_calls``), in the observation's order. Poll and SQL steps are not
tools: MLflow's tool-call judges read every TOOL span as one.

Span times are the observation's recorded times, never the clock: every span runs from
``asked_at`` to the end ``end_time`` names, ``completed_at``, or for an errored repeat its
``error_at`` (observation 1.6). The observation records no time per poll, so a child span gets the
ask's window rather than a guessed one. A time the observation doesn't hold (no end, a naive
datetime, an end before the start) is an error: the build fails before any span starts. A built trace is read back before its ID is returned, so an
ID always names a trace the experiment holds.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import mlflow
from mlflow.entities import Document, SpanType

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.tracing.storage_form import storage_value  # noqa: F401 - the one storage form
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.targets.genie_one_mcp import GENIE_ONE_TOOLS
from genie_one_eval.tracing import emit
from genie_one_eval.tracing import experiment as experiments
from genie_one_eval.tracing.location import is_uc_trace_id, location_of
from genie_one_eval.tracing.gateway_join import TOOL_CALLS_INGESTING, TOOL_CALLS_UNREAD, UNRECOGNISED

log = logging.getLogger("genie_one_eval.tracing.build")  # tracing/ uses no dunders (WI-M2-27 guard)

ROOT = conventions.SpanName.ROOT
CITATIONS = conventions.SpanName.CITATIONS
HANDOFF = conventions.SpanName.HANDOFF
Key = conventions.TagKey
# Export is asynchronous; flush, then read back. One more read follows each wait: 3 reads in all, the
# waits after the 1st and 2nd (0.5 s, 1.0 s). Read at call time, so a test can set its own schedule.
READ_BACK_DELAYS_DEFAULT = (0.5, 1.0)
READ_BACK_DELAYS = READ_BACK_DELAYS_DEFAULT
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


# Each step a build can fail at, as the log names it (failure_class); never the message.
TRACE_BUILD_CODES = ("no_zoned_time", "stale_not_deleted", "no_experiment", "not_this_observation", "no_end_time",
                     "end_before_asked", "spans_missing", "not_read_back")


class TraceBuildError(Exception):
    """The trace can't be built from this observation, or didn't land in the experiment. ``code`` is the step, one of
    ``TRACE_BUILD_CODES``; the message is for a reader of the code, never for the log."""

    code: str | None = None

    @classmethod
    def at(cls, code: str, message: str = "") -> "TraceBuildError":
        """The error for the step ``code`` (one of TRACE_BUILD_CODES)."""
        exc = cls(message)
        exc.code = code
        return exc


def _failure_classes() -> tuple[tuple[type, str], ...]:
    """The allow-list a build failure is named from, subclasses first (the route_error rule, benchmark 1.38: an
    explicit list, no reflection). Read at call time, so the SDK's error classes aren't imported for nothing. MLflow's
    own errors aren't on it by class (tracing/ may not import mlflow.exceptions, the WI-M2-27 allowlist): one is known
    by its listed ``error_code`` (failure_class)."""
    from databricks.sdk import errors as sdk_errors

    return ((conventions.ConventionError, "ConventionError"),
            (sdk_errors.PermissionDenied, "PermissionDenied"), (sdk_errors.Unauthenticated, "Unauthenticated"),
            (sdk_errors.NotFound, "NotFound"), (sdk_errors.DatabricksError, "DatabricksError"),
            (TimeoutError, "TimeoutError"), (ConnectionError, "ConnectionError"), (PermissionError, "PermissionError"),
            (FileNotFoundError, "FileNotFoundError"), (OSError, "OSError"), (KeyError, "KeyError"),
            (AttributeError, "AttributeError"), (TypeError, "TypeError"), (ValueError, "ValueError"),
            (RuntimeError, "RuntimeError"))


def failure_class(exc: BaseException) -> str:
    """The allow-listed name of a trace build's failure, for its log line: ``TraceBuildError:<code>`` (the code only
    when it is listed), an MLflow error as ``MlflowError:<ErrorCode>`` (an exception whose ``error_code`` is one of
    MLflow's listed ErrorCode names, mlflow_conventions ERROR_CODES), any other listed class by its name, else
    ``other``. Never a message, URL or path."""
    if isinstance(exc, TraceBuildError):
        return f"TraceBuildError:{exc.code}" if exc.code in TRACE_BUILD_CODES else "TraceBuildError"
    listed = next((n for cls, n in _failure_classes() if isinstance(exc, cls)), None)
    if listed is not None:  # a listed class first: the SDK's errors carry an error_code too
        return listed
    try:
        code = exc.error_code
    except Exception:  # not an MLflow error, or a code that can't be read
        code = None
    if type(code) is str and code in conventions.ERROR_CODES:
        return f"MlflowError:{code}"
    return "other"


@dataclass(frozen=True)
class TraceRun:
    run_id: str
    scope: str
    set_kind: str  # questions.kind
    experiment_id: str | None  # None: no MLflow for this run; nothing is built
    model_id: str | None  # the context snapshot (config_json.context_snapshot), None if skipped
    source_run: str | None = None  # the run's MLflow run ID (ask has no active run); None: not linked
    user: str | None = None  # the asking identity's application ID; None: unknown, left out
    target: str = conventions.GENIE_ONE_MCP  # the targets/ module that asked
    session: str | None = None  # Chat 3 (api 1.90): the chat session a live ask belongs to; trace.metadata TRACE_SESSION


def _ns(at: datetime | None, what: str) -> int:
    """A recorded time in epoch nanoseconds. Only a time with its zone is a recorded time."""
    if not isinstance(at, datetime) or at.tzinfo is None or at.utcoffset() is None:
        raise TraceBuildError.at("no_zoned_time", f"{what}: the observation holds no zoned time")
    return (at - EPOCH) // timedelta(microseconds=1) * 1000  # exact: no float rounding


def trace_tags(obs: Observation, question: Question, run: TraceRun) -> dict:
    """The trace's tags (package/mlflow_conventions.yaml trace.tags), keyed by TagKey (emit.py turns
    them into text): one key, one exact value each,
    so every slice is an ``=`` filter; a Genie Agent cited or handed off to is its own tag. The session is not a tag: it
    is trace metadata (``trace_metadata``, TRACE_SESSION), set only for a live ask, so two repeats of one question never
    read as one conversation by their tags."""
    tags = {
        Key.RUN_ID: obs.run_id,
        Key.QUESTION_ID: obs.question_id,
        Key.REPEAT: str(obs.repeat),
        Key.SCOPE: run.scope,
        Key.PERSONA: persona_key(obs.persona),  # The asker (base or the persona_id), not the question's own field
        Key.SET_KIND: run.set_kind,
        Key.TARGET: run.target,
        Key.STATUS: obs.status,
        Key.OBSERVATION_SCHEMA_VERSION: str(obs.schema_version),
    }
    for agent_id in agents_of(obs):
        tags[conventions.agent_tag_key(agent_id)] = conventions.AGENT_TAG_VALUE
    return tags


def agents_of(obs: Observation) -> list[str]:
    """The Genie Agents the answer cited or handed off to, once each, sorted; ``agent_tag`` writes
    each in lower case, so one agent cited and handed off to in two cases is one tag."""
    agents = {c.ref for c in obs.citations if c.kind == "agent"}
    if obs.handoff is not None and obs.handoff.agent_id:
        agents.add(obs.handoff.agent_id)
    return sorted(agents)


def trace_metadata(run: TraceRun) -> dict:
    """The trace's metadata (trace.metadata), keyed by TagKey: each key only when its value is
    known, never guessed."""
    known = {Key.MODEL_ID: run.model_id, Key.SOURCE_RUN: run.source_run, Key.TRACE_USER: run.user,
             Key.TRACE_SESSION: run.session}
    return {k: v for k, v in known.items() if v}


def citation_documents(obs: Observation) -> list:
    """One Document per citation: ``id`` the ref, ``doc_uri`` the link, ``kind`` the citation's
    kind. The observation holds no cited text and no update time, so ``page_content`` is the
    label and ``updated_at`` is left out (practices §4: only "when known")."""
    return [Document(page_content=c.label, id=c.ref, metadata={conventions.DOC_URI: c.url, conventions.DOC_KIND: c.kind}) for c in obs.citations]


def result_rows_on() -> bool:
    """MF3 (mlflow_conventions 1.30): whether the answer's result rows go on the retrieval span. One setting, off
    unless it is exactly "true". Read at call time, here and in ``evidence_fingerprint`` alike, so a trace built under
    the other setting reads out of sync and grade rebuilds it."""
    return os.environ.get(conventions.RESULT_ROWS_SETTING, "").strip() == "true"


def result_row_documents(obs: Observation) -> list:
    """MF3 (trace.document.result_row): the answer's result rows as Documents, after the citations, so MLflow's
    retrieval reader finds the evidence. Up to RESULT_ROWS_CAP per ask, first rows first: query items in the
    observation's order, rows in the stored sample's order (never a new read). A row is one JSON object of column
    name to value; a value JSON can't hold is its text. An item with no stored result adds none."""
    results = {}
    for r in obs.result:
        results.setdefault(r.item_id, r)
    docs: list = []
    for item in obs.query_items:
        r = results.get(item.item_id)
        if r is None:
            continue
        names = [c.name for c in r.columns]
        for n, row in enumerate(r.rows_sample, 1):
            if len(docs) >= conventions.RESULT_ROWS_CAP:
                return docs
            docs.append(Document(page_content=json.dumps(dict(zip(names, row)), default=str), id=f"{item.item_id}#{n}",
                                 metadata={conventions.DOC_URI: obs.deep_link, conventions.DOC_KIND: conventions.DOC_KIND_RESULT_ROW,
                                           conventions.DOC_ITEM_ID: item.item_id}))
    return docs


def declared_tools(obs: Observation) -> list[str]:
    """The tools Genie One can call, once each: ``GENIE_ONE_TOOLS`` (targets/genie_one_mcp.py, the source of truth:
    the Genie One MCP service's tools/list), then any tool this ask's calls named that the list lacks, in
    name order. A called tool is available to Genie One by definition, so the declaration never omits one. The
    extras are sorted, not in call order: the declaration is evidence, and the call order is carried by the tool
    spans' ``seq``, so reordering the calls changes the tool spans and nothing else. ``unrecognised`` (a name that
    isn't a plain identifier) is never declared."""
    names = list(GENIE_ONE_TOOLS)
    extras = {call.tool for call in obs.genie_one_tool_calls or [] if call.tool != UNRECOGNISED}
    return names + sorted(extras - set(names))


def chat_tools(obs: Observation) -> list[dict]:
    """``declared_tools`` in MLflow's ChatTool form, the value of ``mlflow.chat.tools``."""
    return [{"type": "function", "function": {"name": name}} for name in declared_tools(obs)]


# The join's reasons that mean the tool calls it holds may not be all of them (or may be stale): partial.
_OPEN_TOOL_READS = (TOOL_CALLS_INGESTING, TOOL_CALLS_UNREAD)


def tool_calls_state(obs: Observation) -> str:
    """Whether the tool spans are the calls Genie One made (mlflow_conventions 1.29): ``unknown`` when the join
    holds no list (pending, or refused), ``partial`` when its reasons say a call may still be missing or stale,
    else ``observed`` (an empty list is observed: the join read, and found no call). Observation 1.32: who
    established the list is unified_trace.tool_call_source's one rule; a joined trace's calls are partial only when
    its payload is truncated, whatever the fallback join's open reads say."""
    from genie_one_eval.tracing.unified_trace import tool_call_source

    source = tool_call_source(obs)
    if source is None:
        return "unknown"
    if source == "trace":
        return "partial" if obs.trace.payload_truncated else "observed"
    if any(reason in _OPEN_TOOL_READS for reason in obs.path_reasons or []):
        return "partial"
    return "observed"


def _at(call) -> datetime | None:
    """A call's recorded time, only when it has its zone: a naive or absent time is no time."""
    at = call.at
    return at if isinstance(at, datetime) and at.tzinfo is not None and at.utcoffset() is not None else None


def _spans(obs: Observation, question: Question) -> list[dict]:
    """Every child span as (name, type, inputs, outputs, attributes), in tree order. A tool span also
    carries ``at``, its recorded time (None when unknown): build_trace places it, not the fingerprint."""
    spans: list[dict] = []
    seen: set[str] = set()
    for step in obs.progress_steps:
        if step.text in seen:
            continue  # one span per distinct step
        seen.add(step.text)
        spans.append({"name": conventions.poll_span_name(step.poll_index), "type": SpanType.CHAIN, "inputs": {"poll_index": step.poll_index},
                      "outputs": {"progress_text": step.text}, "attributes": {}})
    spans.append({"name": CITATIONS, "type": SpanType.RETRIEVER, "inputs": {"question": question.question},
                  "outputs": citation_documents(obs) + (result_row_documents(obs) if result_rows_on() else []),
                  "attributes": {}})
    if obs.handoff is not None:
        h = obs.handoff
        spans.append({"name": HANDOFF, "type": SpanType.AGENT, "inputs": {"question_as_handed_off": h.question_as_handed_off},
                      "outputs": {"agent_conversation_id": h.agent_conversation_id, "message_id": h.message_id},
                      "attributes": {"agent_id": h.agent_id, "statement_id": h.statement_id}})
    results = {}
    for r in obs.result:
        results.setdefault(r.item_id, r)
    for item in obs.query_items:
        r = results.get(item.item_id)  # an incomplete result was left out at ask: no figures to show
        spans.append({"name": conventions.sql_span_name(item.item_id), "type": SpanType.CHAIN, "inputs": {"sql": item.sql},
                      "outputs": {"row_count": r.row_count if r else None, "rows_hash": r.rows_hash if r else None},
                      "attributes": {"source": item.source, "statement_id": item.statement_id}})
    spans.append({"name": conventions.SpanName.TURN, "type": SpanType.CHAT_MODEL, "inputs": {"question": question.question},
                  "outputs": {"final_answer": obs.final_answer, conventions.TURN_TOOL_CALLS: tool_calls_state(obs)},
                  "attributes": {conventions.CHAT_TOOLS: chat_tools(obs)}})
    for seq, call in enumerate(obs.genie_one_tool_calls or [], 1):  # list order is the observation's order
        spans.append({"name": conventions.tool_span_name(call.tool), "type": SpanType.TOOL,
                      "inputs": {conventions.TOOL_CALL_KEY: {conventions.TOOL_NAME_KEY: call.tool, "service": call.service}},
                      "outputs": {"status": call.status, "latency_ms": call.latency_ms},
                      "attributes": {"source": call.source, conventions.TOOL_SEQ_ATTRIBUTE: seq}, "at": _at(call)})
    return spans


def _root_inputs(question: Question) -> dict:
    return {"question": question.question}


def _root_outputs(obs: Observation) -> dict:
    return {"final_answer": obs.final_answer}


def _root_attributes(obs: Observation) -> dict:
    return {"status": obs.status, "latency_ms": obs.latency_ms, "polls": obs.polls, "deep_link": obs.deep_link}


# --- the evidence a trace carries (W-08 part 2 review r1 #2) ------------------------------------------
# A trace's fingerprint is computed from its own spans, and an observation's from the spans a trace
# built from it now would hold: the same (name, type, inputs, outputs, attributes) per span, so the
# two are equal exactly when the trace holds the evidence being graded. Nothing extra is written
# on the trace (the conventions contract lists every span attribute), and a fingerprint can't
# drift from the spans it describes.
# Citation order is evidence and is kept (W-08 part 2 review r2 #4): the contract parses citations
# from final_answer's links in the order they appear, the path lists them in that order (seq), and
# the retriever span's Documents keep it for MLflow's retrieval scorers. Only the spans are a set
# (they all start at asked_at, so read-back order means nothing).


def _canonical(value):
    """JSON-ready (string keys, lists), so a span built and read back compare equal."""
    if isinstance(value, dict):
        return {str(k): _canonical(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical(v) for v in value]
    return value


def _fingerprint(spans: list[tuple]) -> str:
    # Every span starts at asked_at, so read-back order isn't tree order: the spans are a sorted set.
    rows = sorted(json.dumps(_canonical(list(s)), sort_keys=True, default=str) for s in spans)
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()


def _evidence_attributes(attributes: dict) -> dict:
    """A span's attributes that are evidence: all but MLflow's ``mlflow.``-prefixed bookkeeping, except the
    ones we declare as evidence (``mlflow.chat.tools``, the tools Genie One can call)."""
    return {k: v for k, v in (attributes or {}).items() if not k.startswith("mlflow.") or k in conventions.EVIDENCE_ATTRIBUTES}


def _evidence_rows(obs: Observation, question: Question) -> list[tuple]:
    """The one source of what a trace built from ``obs`` now would hold: the root and every child span, as rows."""
    root = (conventions.span_text(ROOT), SpanType.CHAIN, _root_inputs(question), _root_outputs(obs), _root_attributes(obs))
    # The citations span's outputs are Documents; MLflow stores each as its dict form.
    children = [(conventions.span_text(s["name"]), s["type"], s["inputs"],
                 [d.to_dict() for d in s["outputs"]] if s["name"] is CITATIONS else s["outputs"],
                 _evidence_attributes(s["attributes"]))
                for s in _spans(obs, question)]
    return [root, *children]


def _comparable(trace, obs: Observation, question: Question) -> tuple[list[tuple], list[tuple]]:
    """The one comparison point (P0 W50): the trace's rows and the evidence rows, both in the storage form. The trace keeps
    only the attributes the build writes (the keys of the evidence rows, plus the declared EVIDENCE_ATTRIBUTES), so a key
    MLflow or the storage adds to a span (the trace's user, a bookkeeping key) is never evidence."""
    evidence = _evidence_rows(obs, question)
    declared = {key for row in evidence for key in row[4]} | set(conventions.EVIDENCE_ATTRIBUTES)
    have = [(s.name, s.span_type, s.inputs, s.outputs, {k: v for k, v in (s.attributes or {}).items() if k in declared})
            for s in trace.data.spans]
    return _storage_rows(have), _storage_rows(evidence)


def _storage_rows(rows: list[tuple]) -> list[tuple]:
    return [(name, span_type, storage_value(inputs), storage_value(outputs), storage_value(attributes))
            for name, span_type, inputs, outputs, attributes in rows]


def evidence_fingerprint(obs: Observation, question: Question) -> str:
    """What a trace built from ``obs`` now would hold, the root and every child span, in the storage form."""
    return _fingerprint(_storage_rows(_evidence_rows(obs, question)))


def trace_fingerprint(trace, obs: Observation, question: Question) -> str:
    """What the trace holds of the evidence ``obs`` is graded on, in the storage form (see ``_comparable``)."""
    return _fingerprint(_comparable(trace, obs, question)[0])


# The parts of the evidence a trace can differ in, named by closed words, so a mismatch says which part (never a
# value). A span belongs to one part by its name: the root, the sources (citations), the sql reads (rows_hash, row_count), the
# progress polls, the turn (its answer and its tool state), the hand-off, and any other span (the tools).
PARTS = ("answer", "sources", "reads", "polls", "reply", "hand_off", "tools", "unread")


# The span families by the conventions' own names: a sql span is sql_span_name(<item>), a poll span poll_span_name(<index>).
_SQL_PREFIX = conventions.span_text(conventions.sql_span_name("_"))[:-1]
_POLL_PREFIX = conventions.span_text(conventions.poll_span_name(0))[:-1]


def _part_of(name: str) -> str:
    if name == conventions.span_text(ROOT):
        return "answer"
    if name == conventions.span_text(CITATIONS):
        return "sources"
    if name == conventions.span_text(conventions.SpanName.TURN):
        return "reply"
    if name == conventions.span_text(HANDOFF):
        return "hand_off"
    if name.startswith(_SQL_PREFIX):
        return "reads"
    if name.startswith(_POLL_PREFIX):
        return "polls"
    return "tools"


def mismatch_parts(trace, obs: Observation, question: Question) -> list[str]:
    """The parts of the evidence where ``trace`` differs from what ``obs`` would build (closed words, sorted). ``unread``
    when there is no trace to compare. Each part's hash is over that part's rows only, from the same rows as the fingerprints."""
    if trace is None:
        return ["unread"]

    def hashes(rows: list[tuple]) -> dict[str, str]:
        parts: dict[str, list[tuple]] = {}
        for row in rows:
            parts.setdefault(_part_of(row[0]), []).append(row)
        return {part: _fingerprint(group) for part, group in parts.items()}

    have_rows, want_rows = _comparable(trace, obs, question)
    have, want = hashes(have_rows), hashes(want_rows)
    return sorted(part for part in set(have) | set(want) if have.get(part) != want.get(part))


def in_sync(trace, obs: Observation, question: Question) -> bool:
    """True only when the trace holds exactly the evidence of ``obs`` as it is graded, in the storage form."""
    if trace is None:
        return False
    have_rows, want_rows = _comparable(trace, obs, question)
    return _fingerprint(have_rows) == _fingerprint(want_rows)


def spans_landed(trace, obs: Observation, question: Question) -> bool:
    """True when the read-back trace has every span its observation's build would write. Fewer is not_landed (the spans
    are still on their way, ADR-114 Unity Catalog ingestion), not not_in_sync (landed, and different)."""
    return trace is not None and len(trace.data.spans) >= len(_evidence_rows(obs, question))


class RebuildFailed(Exception):
    """A grade-time trace rebuild that didn't land: ``error_class`` is the allow-listed class (failure_class), never a
    message. Returned by replace_trace for grade to record as grade.trace_rebuild."""

    @property
    def error_class(self) -> str:
        """The allow-listed class it was raised with (``RebuildFailed(<class>)``); the guard forbids a dunder here."""
        return str(self.args[0]) if self.args else "other"


class TraceOwnerError(Exception):
    """The trace to replace isn't the repeat's own; the message names how (no secrets, no text)."""


# (tag key, the observation's value) that make a trace a repeat's own
def _identity(obs: Observation) -> tuple[tuple[str, str], ...]:
    return ((conventions.RUN_ID, obs.run_id), (conventions.QUESTION_ID, obs.question_id),
            (conventions.REPEAT, str(obs.repeat)))


_FILTER_VALUE = re.compile(r"[A-Za-z0-9_-]+")
_IDENTITY_NAMES = {conventions.RUN_ID: "run_id", conventions.QUESTION_ID: "question_id", conventions.REPEAT: "repeat"}


def replace_trace(obs: Observation, question: Question, run: TraceRun, current) -> tuple[Observation, Exception | None]:
    """The one site that replaces or retires a trace (W-08 part 2 review r2, decided past the cap;
    the guard kit admits MLflow's trace deletion here only).

    ``current`` is the trace ``obs.trace_id`` names, as loaded. It must be the repeat's own: read,
    the same ID, in the run's experiment, and its run, question and repeat tags exactly the
    observation's. Otherwise TraceOwnerError (``unreadable``, ``trace_id``, ``experiment``,
    ``no_tags``, ``run_id``, ``question_id`` or ``repeat``) before anything is built or deleted.
    Then a trace is built from ``obs`` as graded; only when it is ok is the old one deleted. Returns
    the observation with the new trace (unchanged when the build failed) and, when the deletion
    failed, its exception (the caller records the class only).

    1.42 (mlflow_conventions trace.retire): a Unity Catalog trace (``trace:/...``) records no
    experiment, so "in the run's experiment" reads as its ID's location being the one the run's experiment is bound to
    (an unread experiment is ``unreadable``). It is never deleted: MLflow has no single-trace delete there, so the stale
    trace stays and in_sync passes it over."""
    if current is None:
        raise TraceOwnerError("unreadable")
    info = current.info
    if info.trace_id != obs.trace_id:
        raise TraceOwnerError("trace_id")
    uc = is_uc_trace_id(obs.trace_id)
    # 1.136: a Unity Catalog trace records no experiment (TraceInfo.experiment_id is None); its home
    # is its ID's location, which must be the one the run's experiment is bound to.
    if uc:
        home = location_of(obs.trace_id)
        try:
            bound = experiments.bound_location(run.experiment_id)
        except Exception:  # noqa: BLE001 - the run's experiment unread: nothing is built or retired
            raise TraceOwnerError("unreadable") from None
        if home is None or home != bound:
            raise TraceOwnerError("experiment")
    if not uc and str(info.experiment_id) != str(run.experiment_id):
        raise TraceOwnerError("experiment")
    tags = info.tags or {}
    if not any(key in tags for key, _ in _identity(obs)):
        raise TraceOwnerError("no_tags")
    for key, value in _identity(obs):
        if tags.get(key) != value:
            raise TraceOwnerError(_IDENTITY_NAMES[key])
    rebuilt, failed = record_trace_outcome(obs.model_copy(update={"trace_id": None, "trace_status": None}), question, run)
    if rebuilt.trace_status != "ok" or not rebuilt.trace_id:
        # G13 (mlflow_conventions): no silent fallback. The repeat is unlinked, never graded as in sync with the old
        # trace, and the failure's class is returned for grade to record (grade.trace_rebuild); the old trace isn't deleted.
        return obs.model_copy(update={"trace_id": None, "trace_status": "failed"}), RebuildFailed(failed or "other")
    if uc:  # 1.136: no single-trace delete in Unity Catalog; the stale trace stays, in_sync passes it over
        return obs.model_copy(update={"trace_id": rebuilt.trace_id, "trace_status": "ok"}), None
    error: Exception | None = None
    try:
        if mlflow.MlflowClient().delete_traces(run.experiment_id, trace_ids=[obs.trace_id]) != 1:
            error = TraceBuildError.at("stale_not_deleted", "the stale trace wasn't deleted")
    except Exception as exc:  # MLflow or its transport: handed back, never raised
        error = exc
    return obs.model_copy(update={"trace_id": rebuilt.trace_id, "trace_status": "ok"}), error


def _child_starts(children: list[dict], start_ns: int, end_ns: int) -> list[int]:
    """Each child's start in epoch ns. A tool span starts at its recorded time, held inside the ask and never
    before the tool span before it, so the tools keep their order in time as well as in ``seq``; a tool with no
    time starts with the ask (then after the span before it). Every other child starts with the ask, as before."""
    out: list[int] = []
    previous = start_ns
    for s in children:
        if "at" not in s:
            out.append(start_ns)
            continue
        when = start_ns if s["at"] is None else _ns(s["at"], "a tool call's time")
        previous = min(max(when, start_ns, previous), end_ns)
        out.append(previous)
    return out


def build_trace(obs: Observation, question: Question, run: TraceRun) -> str:
    """Build the trace from the recorded observation and return its trace_id; may raise."""
    if not run.experiment_id:
        raise TraceBuildError.at("no_experiment", "no experiment for this run")
    if question.id != obs.question_id or run.run_id != obs.run_id:
        raise TraceBuildError.at("not_this_observation", "the question or run isn't the observation's")
    ended_at = end_time(obs)
    if ended_at is None:
        raise TraceBuildError.at("no_end_time", "the observation holds no end time: its failed trace is final")
    start_ns, end = _ns(obs.asked_at, "asked_at"), _ns(ended_at, "the end time")
    if end < start_ns:
        raise TraceBuildError.at("end_before_asked", "the end time: before asked_at")
    children = _spans(obs, question)  # everything is decided before the first span starts
    metadata = trace_metadata(run)
    # The root's state (trace.spans): ERROR for an errored or failed answer, else OK, so the trace's
    # own status filters too.
    root_status = "ERROR" if obs.status in conventions.ROOT_ERROR_STATUSES else "OK"
    root = emit.start_root(
        ROOT, span_type=SpanType.CHAIN, inputs=_root_inputs(question), attributes=_root_attributes(obs),
        tags=trace_tags(obs, question, run), metadata=metadata, experiment_id=run.experiment_id, start_time_ns=start_ns,
    )
    ended = False
    try:
        for s, child_start in zip(children, _child_starts(children, start_ns, end)):
            span = emit.start_child(s["name"], span_type=s["type"], parent=root, inputs=s["inputs"],
                                    attributes=s["attributes"], start_time_ns=child_start)
            span.end(outputs=s["outputs"], end_time_ns=end)
        root.end(outputs=_root_outputs(obs), status=root_status, end_time_ns=end)
        ended = True
    finally:
        if not ended:  # end what was started, marked as an error; its ID is never recorded
            root.end(status="ERROR", end_time_ns=end)
    trace_id = root.trace_id
    delays = tuple(READ_BACK_DELAYS)
    for attempt in range(len(delays) + 1):
        landed = landed_trace(obs, run, trace_id=trace_id, spans=len(children) + 1) if trace_id else None
        if landed is not None:
            return landed
        if attempt < len(delays):
            time.sleep(delays[attempt])
    raise TraceBuildError.at("not_read_back", "the trace isn't in the experiment after the flush")


def _identity_filter(obs: Observation) -> str | None:
    """The search form for the traces tagged with the observation's run, question and repeat; None when a value isn't
    one a filter can hold (letters, digits, ``_`` and ``-`` only, as generate's search takes)."""
    pairs = _identity(obs)
    if not all(_FILTER_VALUE.fullmatch(value) for _, value in pairs):
        return None
    return " AND ".join(f"tag.`{key}` = '{value}'" for key, value in pairs)


def _asked(trace) -> str | None:
    """The question a trace's root span was asked, as build_trace wrote it (its root inputs)."""
    root = next((s for s in trace.data.spans if s.parent_id is None), None)
    inputs = root.inputs if root is not None else None
    text = inputs.get("question") if isinstance(inputs, dict) else None
    return text if isinstance(text, str) and text else None


def landed_trace(obs: Observation, run: TraceRun, *, trace_id: str | None = None, spans: int | None = None) -> str | None:
    """The answer's trace as the run's experiment holds it now, after one flush; None when it isn't there (yet).

    Lane B15 (cause 2 of the MVP readiness report): the one read a live ask's build and a verdict share. The build reads
    back the trace it just ended, by its ID, and a trace there without all ``spans`` is spans_missing. A verdict, seconds
    later, on an answer whose read-back ran out (``not_read_back``: the export was still on its way, and the ID was never
    recorded) finds it by the observation's identity tags in the run's experiment, newest first: only a trace holding
    exactly this observation's evidence (in_sync, with the question its root was asked) is the answer's. A trace that
    never arrived stays None, so the verdict's 409 answer_has_no_trace stands."""
    mlflow.flush_trace_async_logging()
    if trace_id is not None:
        trace = mlflow.get_trace(trace_id, silent=True)
        if trace is None:
            return None
        if spans is not None and len(trace.data.spans) != spans:
            raise TraceBuildError.at("spans_missing", "the trace read back doesn't hold every span")
        return trace_id
    where = _identity_filter(obs)
    if not run.experiment_id or where is None:
        return None
    for trace in mlflow.search_traces(locations=[str(run.experiment_id)], filter_string=where,
                                      order_by=["timestamp_ms DESC"], return_type="list"):
        text = _asked(trace)
        if text is not None and in_sync(trace, obs, Question.model_construct(id=obs.question_id, question=text)):
            return trace.info.trace_id
    return None


def record_trace(obs: Observation, question: Question, run: TraceRun) -> Observation:
    """Never raises. obs with trace_id set and trace_status ok, or trace_status failed (trace_id
    None) when build_trace raised; obs unchanged when run.experiment_id is None. Every other
    field is unchanged."""
    return record_trace_outcome(obs, question, run)[0]


def record_trace_outcome(obs: Observation, question: Question, run: TraceRun) -> tuple[Observation, str | None]:
    """``record_trace`` with the failure's allow-listed class (mlflow_conventions 1.56): (the observation, None) when
    it is built or no experiment is set, else (the failed observation, failure_class). Never raises."""
    try:
        if run.experiment_id is None:
            return obs, None
        trace_id = build_trace(obs, question, run)
        return obs.model_copy(update={"trace_id": trace_id, "trace_status": "ok"}), None
    except Exception as exc:  # tracing never fails a repeat; grade retries the build
        return trace_failed(obs, exc), failure_class(exc)


def trace_failed(obs: Observation, exc: BaseException) -> Observation:
    """A trace that couldn't be built: its one log line, with the allow-listed class that says why (lane M9,
    failure_class), never the message, and the observation marked failed with no trace. Lane B14: the live ask's
    experiment lookup, which runs before the build, logs through here too, so one log read settles any failure."""
    log.warning("trace build failed: run %s question %s repeat %s: %s", obs.run_id, obs.question_id, obs.repeat,
                failure_class(exc))
    return obs.model_copy(update={"trace_id": None, "trace_status": "failed"})


def end_time(obs: Observation):
    """The time the trace ends: ``completed_at``, else for an errored repeat its ``error_at``
    (observation 1.6), so a timeout's trace is built and keeps its Feedback. None: no
    recorded end (an errored repeat written before 1.6), so no trace can be built; its ``failed``
    is final and grade doesn't retry it. Never a made-up time."""
    if obs.completed_at is not None:
        return obs.completed_at
    return obs.error_at if obs.status == "error" else None


def needs_trace(obs: Observation) -> bool:
    """True when grade must (re)build: the trace isn't ok, and the observation holds an end time.
    One with no end time can never be built (no time is made up), so its ``failed`` is final and
    grade doesn't retry it for ever; its rows still count in ``grade.feedback_missing``."""
    return not (obs.trace_status == "ok" and obs.trace_id) and end_time(obs) is not None


def load_traces(trace_ids: list[str]) -> dict:
    """The traces ``evaluate`` reads, by ID, after one flush; an ID that doesn't resolve is left
    out, so its rows get no Feedback and are counted missing."""
    mlflow.flush_trace_async_logging()
    found = {}
    for trace_id in dict.fromkeys(trace_ids):
        trace = mlflow.get_trace(trace_id, silent=True)
        if trace is not None:
            found[trace_id] = trace
    return found
