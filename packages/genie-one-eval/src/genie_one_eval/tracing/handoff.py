"""Genie Agent hand-offs from the Genie Conversation API.

When Genie One hands a question to a Genie Agent, its MCP result carries no SQL. The agent's
own conversation does: the question as handed off, the SQL and its ``statement_id``. The
evaluation identity lists its own conversations on the agent. Nothing in either conversation
names the other, so an observation claims a conversation only when time proves it is its own:
the one unclaimed conversation created while it was in flight (from its ask to Genie One's final
answer; with none, it stays in flight), when no other ask of the run was in flight then, and no other run of the evaluation
identity was going (from its start to its finish; its conversations are listed with this run's).
Any ask counts, cited agent or not: an answer names only its first agent, and an errored ask may
have handed off with no citation.

Where time can't tell, the answers' tables can: Genie One embeds the agent's result in its answer.
A claim by table is a one-to-one account (``_Account``): the ask's answer shows exactly one
conversation of its window, in a table of two cells or more that none of its own queries shows;
every other conversation in its window is shown so by another ask in flight when it was created;
every other ask in flight when the claimed one was created owns another conversation, claimed or
shown so; and no other run was going then. An answer's silence rules nothing out. A read pending,
failed or partial decides nothing until a later grade; every other unproven case is ``ambiguous``,
with no SQL, so the row check abstains rather than grade one answer on another's rows (ADR-011
amendments).

Assumed, not checked: an ask hands off at most once, and before Genie One's final
answer (run 3's record shows no hand-off after one); the evaluation identity asks agents only in
runs; the engine's and the Conversation API's clocks agree. An ask in flight when
a job was killed, or an errored ask asked again, leaves no window, so it can't be counted in flight.

A reader raises ``PermissionError`` on HTTP 403 and ``OSError`` on any other failure; the SDK
adapter converts at the call, so no raw diagnostic reaches an observation.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Protocol, Sequence

from genie_one_eval.contracts.observation import (
    HANDOFF_NO_ACCESS,
    HANDOFF_NO_STEP,
    RESULT_SET_INCOMPLETE,
    Handoff,
    Observation,
    QueryItem,
    QueryResult,
    handoff_no_step,
    handoff_unreadable,
    query_result_from_mcp,
)
from genie_one_eval.tracing.answer_tables import ShownTable, answer_tables, might_show, shows

log = logging.getLogger("genie_one_eval.tracing.handoff")  # tracing/ uses no dunders (WI-M2-27 guard)

NO_ACCESS = HANDOFF_NO_ACCESS  # W75 (api): the one reason, the app service principal's grant
HANDOFF_ITEM_ID = "handoff-1"  # one hand-off per observation; its query item and result share this ID
EVIDENCE_CELLS = 2  # one shown value can be another answer's too; a table of two cells or more is evidence
# path_reasons code (observation 1.13): a hand-off kept ambiguous by another run of the evaluation
# identity with no recorded start or finish, or a start after its finish: without it, the claim would
# have been decided otherwise.
OTHER_RUN_OPEN = "handoff_other_run_open"


@dataclass(frozen=True)
class AgentConversation:
    conversation_id: str
    created_at: datetime
    message_id: str | None
    question: str | None  # the question as handed off
    sql: str | None
    statement_id: str | None
    attachment_id: str | None  # for the query result
    message_status: str | None  # the first message's status name; None when there is none to read

    @property
    def read(self) -> bool:
        """The hand-off is read only from a completed first message with an ID (the allow-list).
        Empty, pending, failed or unknown is unread: never "the agent ran no SQL"."""
        return self.message_status == "COMPLETED" and bool(self.message_id)


class ConversationReader(Protocol):
    def conversations(self, agent_id: str, *, since: datetime) -> list[AgentConversation]:
        """The evaluation identity's conversations with the agent created at or after `since`.
        Raises PermissionError on HTTP 403, OSError on any other failure."""

    def query_result(self, agent_id: str, conv: AgentConversation) -> QueryResult | None: ...


class ResultIncomplete(Exception):
    """The hand-off's query result isn't shown to be complete: some condition of the allow-list in
    ``complete_result`` doesn't hold. The hand-off is still claimed; its rows are unknown, so the
    row check abstains. A later read may complete it, unless it is a ``ResultCut``."""


class ResultCut(ResultIncomplete):
    """A result that reading again won't complete: stated truncated, paged, or a statement that
    ended without succeeding."""


def _name(value) -> str | None:
    """An enum's or a string's upper-case name; None for anything else."""
    if isinstance(value, Enum):
        value = value.name
    return value.upper() if isinstance(value, str) else None


def _count(value) -> int | None:
    """A non-negative int, never a bool; None for anything else."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def complete_result(resp) -> QueryResult:
    """The query result of a ``get_message_attachment_query_result`` response, only when every
    condition below holds (the slice-004 allow-list, interfaces.md). Anything else, absent or
    unknown included, raises ResultIncomplete:

    1. the statement's status says ``SUCCEEDED`` explicitly;
    2. a schema with at least one column;
    3. ``truncated`` stated False (an absent flag is unknown, never read as untruncated);
    4. a declared ``total_row_count``, and at most one chunk, with no chunk to follow and no
       external links;
    5. the rows present equal the declared count (zero only when the count says 0), and the
       result's own ``row_count``, when given, agrees;
    6. every row is a list exactly the schema's width.
    """
    st = resp.statement_response if resp is not None else None
    if st is None:
        raise ResultIncomplete("no statement response")
    state = _name(st.status.state) if st.status is not None else None
    if state in ("FAILED", "CANCELED", "CLOSED"):
        raise ResultCut("the statement ended without succeeding")
    if state != "SUCCEEDED":
        raise ResultIncomplete("the statement isn't shown to have succeeded")
    manifest = st.manifest
    columns = [{"name": c.name, "type_text": c.type_text}
               for c in ((manifest.schema.columns or []) if manifest is not None and manifest.schema else [])]
    if not columns:
        raise ResultIncomplete("no schema")
    if manifest.truncated is not False:  # absent is unknown, never "not truncated" (lead ruling 2026-10-31)
        raise (ResultCut if manifest.truncated is True else ResultIncomplete)("not stated untruncated")
    total = _count(manifest.total_row_count)
    if total is None:
        raise ResultIncomplete("unknown row count")
    if manifest.total_chunk_count is not None and _count(manifest.total_chunk_count) not in (0, 1):
        raise ResultCut("more than one chunk")
    result = st.result
    if result is not None and (result.next_chunk_index is not None or result.next_chunk_internal_link
                               or result.external_links):
        raise ResultCut("more chunks to read")
    data = result.data_array if result is not None else None
    if data is None and total != 0:
        raise ResultIncomplete("missing data")
    rows = list(data or [])
    if len(rows) != total or (result is not None and result.row_count is not None and result.row_count != total):
        raise ResultIncomplete("row count differs from the rows returned")
    if any(not isinstance(r, list) or len(r) != len(columns) for r in rows):
        raise ResultIncomplete("a row isn't the schema's width")
    return query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, "columns": columns, "rows": rows})


def _utc_ms(ms) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)


def _converted(exc: OSError) -> OSError:
    """The domain error for one SDK or transport failure: a fixed message, never its text."""
    from databricks.sdk.errors import PermissionDenied

    if isinstance(exc, (PermissionError, PermissionDenied)):
        return PermissionError("genie_agents")
    return OSError("genie conversation api: read failed")


class SdkConversationReader:
    """The Genie Conversation API through the Databricks SDK (``w.genie``), as the app service principal (grade).
    The hand-off's conversation is the asking group's, so the listing includes every principal's conversations in
    the agent (include_all, which needs CAN MANAGE on the space: api app_sp.genie_agents.can_manage); a refusal is
    HANDOFF_NO_ACCESS. Whose conversation it is stays the claim's to decide (time, then the answer's tables)."""

    def __init__(self, workspace_client):
        self.w = workspace_client

    def conversations(self, agent_id: str, *, since: datetime) -> list[AgentConversation]:
        try:
            return self._conversations(agent_id, since)
        except OSError as exc:  # every databricks-sdk error, and socket, timeout and permission errors
            raise _converted(exc) from None

    def query_result(self, agent_id: str, conv: AgentConversation) -> QueryResult | None:
        if not (conv.message_id and conv.attachment_id):
            return None
        try:
            resp = self.w.genie.get_message_attachment_query_result(
                agent_id, conv.conversation_id, conv.message_id, conv.attachment_id
            )
        except OSError as exc:
            raise _converted(exc) from None
        return complete_result(resp)

    def _conversations(self, agent_id: str, since: datetime) -> list[AgentConversation]:
        out, token = [], None
        while True:
            page = self.w.genie.list_conversations(agent_id, include_all=True, page_token=token)
            for c in page.conversations or []:
                if c.created_timestamp is None or not c.conversation_id:
                    # A conversation of unknown time could be in any ask's window, so no claim
                    # made without it is shown right: the whole listing is unread (fail closed).
                    raise OSError("genie conversation api: a conversation has no creation time or ID")
                created = _utc_ms(c.created_timestamp)
                if created >= since:
                    out.append(self._read(agent_id, c.conversation_id, created))
            token = page.next_page_token
            if not token:
                return out

    def _read(self, agent_id: str, conversation_id: str, created: datetime) -> AgentConversation:
        messages, token = [], None
        while True:
            page = self.w.genie.list_conversation_messages(agent_id, conversation_id, page_token=token)
            messages += page.messages or []
            token = page.next_page_token
            if not token:
                break
        # The hand-off is the conversation's first message: the question Genie One sent. With a
        # message of unknown time, or two first messages, which one is first isn't shown: unread.
        times = [m.created_timestamp for m in messages]
        if not messages or None in times or times.count(min(times)) > 1:
            return AgentConversation(conversation_id=conversation_id, created_at=created, message_id=None,
                                     question=None, sql=None, statement_id=None, attachment_id=None,
                                     message_status=None)
        first = min(messages, key=lambda m: m.created_timestamp)
        sql = statement_id = attachment_id = None
        for a in first.attachments or []:
            if a.query is not None and a.query.query:
                sql, statement_id, attachment_id = a.query.query, a.query.statement_id, a.attachment_id
                break
        return AgentConversation(
            conversation_id=conversation_id,
            created_at=created,
            message_id=first.message_id or first.id,
            question=first.content,
            sql=sql,
            statement_id=statement_id,
            attachment_id=attachment_id,
            message_status=_name(first.status),
        )


def _as_datetime(value) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))


class FakeConversationReader:
    """In-memory conversations for tests: ``{agent_id: [conversation dict, ...]}`` in, ``calls`` recorded.

    A conversation dict has the AgentConversation fields (``created_at`` a datetime or ISO text;
    ``message_status`` "COMPLETED" when left out, so a test states a pending one explicitly).
    ``results`` maps a conversation ID to an MCP-shaped result (``columns``, ``rows``), hashed the
    MCP target's way. ``errors`` maps an agent ID to the exception its calls raise.
    """

    def __init__(self, conversations: dict[str, list[dict]] | None = None, *, results: dict[str, dict] | None = None,
                 errors: dict[str, BaseException] | None = None):
        self._conversations = {
            agent: [AgentConversation(**{"message_status": "COMPLETED", **c, "created_at": _as_datetime(c["created_at"])})
                    for c in convs]
            for agent, convs in (conversations or {}).items()
        }
        self._results = results or {}
        self._errors = errors or {}
        self.calls: list[tuple] = []

    def conversations(self, agent_id: str, *, since: datetime) -> list[AgentConversation]:
        self.calls.append(("conversations", agent_id, since))
        if agent_id in self._errors:
            raise self._errors[agent_id]
        return [c for c in self._conversations.get(agent_id, []) if c.created_at >= since]

    def query_result(self, agent_id: str, conv: AgentConversation) -> QueryResult | None:
        self.calls.append(("query_result", agent_id, conv.conversation_id))
        payload = self._results.get(conv.conversation_id)
        if isinstance(payload, BaseException):  # ResultIncomplete, PermissionError, OSError ...
            raise payload
        return None if payload is None else query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **payload})


def cited_agent(obs: Observation) -> str | None:
    """The first Genie Agent the answer cites, or None."""
    return next((c.ref for c in obs.citations if c.kind == "agent"), None)


def in_flight(obs: Observation, at: datetime) -> bool:
    """Whether the ask was in flight at ``at``: from its ask to Genie One's final answer. An ask
    stopped before one (a timeout, a transport error) may still hand off after its recorded error,
    so it stays in flight until a poll after the stop showed its response final (``settled_at``,
    observation 1.14), and with neither, with no end."""
    end = obs.completed_at or obs.settled_at
    return obs.asked_at <= at and (end is None or at <= end)


@dataclass(frozen=True)
class RunWindow:
    """Another run of the evaluation identity, from its start to its finish (report/cost.py's rule).
    With no start it can't be ruled out at any time; with no finish it may still be asking."""

    started_at: datetime | None
    finished_at: datetime | None

    @property
    def open_ended(self) -> bool:
        """No start, no finish, or a start after its finish: it may cover any time."""
        return (self.started_at is None or self.finished_at is None
                or self.started_at > self.finished_at)

    def covers(self, at: datetime) -> bool:
        """Inclusive at both ends. A start after its finish isn't a window: unknown, so it covers."""
        if self.started_at is None or (self.finished_at is not None and self.started_at > self.finished_at):
            return True
        return self.started_at <= at and (self.finished_at is None or at <= self.finished_at)


def _other_run_kept_it(time_would_tell: bool, claim_without) -> bool:
    """Whether the runs with unknown bounds are what kept a hand-off ambiguous: without them, time
    or the table would decide otherwise. A fault in asking again adds no reason."""
    if time_would_tell:
        return True
    try:
        return claim_without()[0] != "ambiguous"
    except Exception:
        log.warning("a hand-off's table account failed; no open-run reason added", exc_info=True)
        return False


def _with_reason(obs: Observation, reason: str) -> list[str]:
    reasons = list(obs.path_reasons or [])
    return reasons if reason in reasons else [*reasons, reason]


def _ask_order(observations: list[Observation], i: int) -> tuple:
    o = observations[i]
    return o.asked_at, o.question_id, o.repeat, i


def attach_handoffs(observations: list[Observation], reader: ConversationReader | None, *,
                    other_runs: Sequence[RunWindow]) -> list[Observation]:
    """Every observation in, the same order out, with hand-offs attached.

    ``other_runs`` are the evaluation identity's other runs: a conversation created while one was
    going is claimed by no one; it is required, so a caller can't skip the rule by leaving it out. A
    changed observation carries ``handoff``, a ``query_items`` entry with ``source = handoff`` and
    its ``result``, or, on HTTP 403, ``path_reasons`` with the no-access reason (append-only, so it
    stays after a later read succeeds; observation 1.13). An
    observation that already has a hand-off is left alone and its conversation stays claimed, so
    a re-run claims nothing twice. A read that fails another way leaves the observation unchanged
    for the next grade to try again. ``reader`` None: unchanged.
    """
    if reader is None:
        return list(observations)
    out = list(observations)
    # A claimed hand-off whose result wasn't read complete, or one claimed with no message read (an
    # earlier build's): its conversation is read again by ID (the observation keeps no attachment
    # ID) and its result retried; nothing is claimed anew.
    for i, o in enumerate(observations):
        if needs_result(o) or needs_reread(o):
            try:
                again = [c for c in reader.conversations(o.handoff.agent_id, since=o.asked_at)
                         if c.conversation_id == o.handoff.agent_conversation_id]
            except Exception:  # unread now: it stays without a result, and the row check abstains
                log.warning("hand-off conversation unread on retry", exc_info=True)
                continue
            if len(again) != 1 or not again[0].read:
                continue
            if needs_reread(o):
                out[i] = _matched(o.model_copy(update={"handoff": None}), o.handoff.agent_id, again[0], reader,
                                  claimed_by=o.handoff.claimed_by)
            else:
                out[i] = _with_result(o, o.handoff.agent_id, again[0], reader)
    observations = out
    owner = {(o.handoff.agent_id, o.handoff.agent_conversation_id): j for j, o in enumerate(observations)
             if o.handoff is not None and o.handoff.agent_conversation_id}
    todo = sorted(
        (i for i, o in enumerate(observations)
         if o.handoff is None and cited_agent(o) and HANDOFF_NO_STEP not in (o.path_reasons or [])),
        key=lambda i: _ask_order(observations, i),
    )
    out = list(observations)
    listed: dict[str, list[AgentConversation] | BaseException] = {}
    results: dict[tuple[str, str], QueryResult | None | BaseException] = {}
    for i in todo:
        obs = observations[i]
        agent = cited_agent(obs)
        if agent not in listed:
            since = min(observations[j].asked_at for j in todo if cited_agent(observations[j]) == agent)
            try:
                listed[agent] = sorted(reader.conversations(agent, since=since), key=lambda c: c.created_at)
            except Exception as exc:  # a reader raises PermissionError or OSError; anything else is unread too
                log.warning("hand-off conversations for an agent unread", exc_info=True)  # text to the log only
                listed[agent] = exc
        convs = listed[agent]
        if isinstance(convs, PermissionError):
            out[i] = obs.model_copy(update={"path_reasons": _with_reason(obs, NO_ACCESS)})
            continue
        if isinstance(convs, BaseException):
            continue
        open_ = [c for c in convs if in_flight(obs, c.created_at) and (agent, c.conversation_id) not in owner]
        if not open_:
            if handoff_no_step(obs):  # The path never handed off, so none is coming; recorded, not silently passed
                out[i] = obs.model_copy(update={"path_reasons": _with_reason(obs, HANDOFF_NO_STEP)})
            continue  # not there yet; a later grade looks again (a path with a hand-off step)

        def time_tells(runs: Sequence[RunWindow]) -> bool:
            return not (len(open_) > 1 or any(r.covers(open_[0].created_at) for r in runs)
                        or any(in_flight(o, open_[0].created_at) for j, o in enumerate(observations) if j != i))

        if not time_tells(other_runs):
            # Two conversations in its window, or another ask in flight or another run going when
            # it was created: time can't tell whose it is, so the answers' tables are asked.
            try:
                verdict, found = _Account(agent, convs, out, owner, other_runs, reader, results).claim(i)
            except Exception:  # a fault in the account decides nothing for this ask; the grade goes on
                log.warning("a hand-off's table account failed; left for the next grade", exc_info=True)
                continue
            if verdict == "no_access":
                out[i] = obs.model_copy(update={"path_reasons": _with_reason(obs, NO_ACCESS)})
            elif verdict == "ambiguous":
                update: dict = {"handoff": Handoff(status="ambiguous", agent_id=agent)}
                known = [w for w in other_runs if not w.open_ended]
                if len(known) < len(other_runs) and _other_run_kept_it(
                        time_tells(known), lambda: _Account(agent, convs, out, owner, known, reader, results).claim(i)):
                    update["path_reasons"] = _with_reason(obs, OTHER_RUN_OPEN)
                out[i] = obs.model_copy(update=update)
            elif verdict == "claimed":
                conv, result = found
                owner[(agent, conv.conversation_id)] = i
                out[i] = _matched(obs, agent, conv, reader, claimed_by="answer_table", result=result)
            continue  # "unread": a read in the account is pending or failed; the next grade asks again
        conv = open_[0]
        owner[(agent, conv.conversation_id)] = i
        if not conv.read:
            # This ask's conversation, its message not completed (empty, pending, failed, unknown):
            # reserved here so no later ask takes it, never stored, so the next grade reads it again.
            continue
        out[i] = _matched(obs, agent, conv, reader, claimed_by="time")
    return out


def evidence_tables(obs: Observation) -> list[ShownTable]:
    """The answer's tables that can show an agent's result: two cells or more, and none that one of
    its own query results may show, in any row order. None at all unless the answer completed (text
    from an answer that errored, failed or stopped is no proof, G-ASK-03) and every own query item has
    its one result: a table from its own SQL whose result wasn't kept could be taken for an agent's."""
    items = [q.item_id for q in obs.query_items if q.sql.strip() and q.source != "handoff"]
    kept = Counter(r.item_id for r in obs.result)
    if (obs.status != "completed" or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])
            or any(kept[k] != 1 for k in items)):
        return []
    return [t for t in answer_tables(obs.final_answer)
            if len(t.rows) * len(t.headers) >= EVIDENCE_CELLS and not any(might_show(t, r) for r in obs.result)]


class _Account:
    """Claims by answer table among one agent's conversations, for one ask (ADR-011 amendment
    2026-11-10): a one-to-one account, never an inference from an answer's silence.
    Ask ``i`` claims conversation ``c`` only when all of these hold:

    1. its evidence tables show exactly one conversation of its window, ``c``, in order, and no other
       one even re-sorted; every one read;
    2. no other run of the evaluation identity was going when ``c`` was created;
    3. every other conversation in its window is shown so, by another ask in flight when it was created;
    4. every other ask in flight when ``c`` was created owns a different conversation of the agent,
       each its own: claimed already, or shown so by its own answer and by no other ask in flight
       then. An ask with nothing to show (prose, an error, no answer, a table from its own SQL) can't
       be ruled out, whatever it cites.

    It assumes an answer's table that shows one conversation is that ask's own copy (third
    amendment): two answers that each show the other's result can't be told from two that don't.

    An ask's window is every listed conversation created while it was in flight that no other ask
    has claimed. A conversation not read yet, a read that failed, or one that came back partial
    decides nothing until a later grade (``unread``, or ``no_access`` when a 403 is what it waits on);
    a result stated truncated or paged, a statement that ended without succeeding, or a conversation
    with no SQL can't be ruled out (``ambiguous``). ``results`` keeps each read for
    the grade's later asks."""

    def __init__(self, agent: str, convs: list[AgentConversation], observations: list[Observation],
                 owner: dict, other_runs: Sequence[RunWindow], reader: ConversationReader, results: dict):
        self.agent, self.convs, self.obs, self.owner = agent, convs, observations, owner
        self.other_runs, self.reader, self.results = other_runs, reader, results
        self._shown: dict[int, tuple[str, AgentConversation | None]] = {}

    def read(self, conv: AgentConversation) -> QueryResult | str:
        """The conversation's complete result, or ``unread``, ``no_access`` or ``unknown``."""
        if not conv.read:
            return "unread"
        if not conv.sql:
            return "unknown"
        key = (self.agent, conv.conversation_id)
        if key not in self.results:
            try:
                self.results[key] = self.reader.query_result(self.agent, conv)
            except Exception as exc:  # PermissionError, ResultIncomplete, OSError or anything else
                log.warning("a hand-off candidate's query result unread", exc_info=True)  # text to the log only
                self.results[key] = exc
        got = self.results[key]
        if isinstance(got, PermissionError):
            return "no_access"
        if isinstance(got, ResultCut):
            return "unknown"
        if isinstance(got, ResultIncomplete):
            return "unread"
        if isinstance(got, BaseException):
            return "unread"
        return "unknown" if got is None else got

    def window(self, j: int) -> list[AgentConversation]:
        return [c for c in self.convs if in_flight(self.obs[j], c.created_at)
                and self.owner.get((self.agent, c.conversation_id), j) == j]

    def in_flight_at(self, conv: AgentConversation, but: int) -> list[int]:
        """The other asks in flight when ``conv`` was created, in the grade's own order, never the input's:
        a walk that stops at its first "no" stops at the same ask whatever order the asks came in (D-ORDER)."""
        return sorted((j for j, o in enumerate(self.obs) if j != but and in_flight(o, conv.created_at)),
                      key=lambda j: _ask_order(self.obs, j))

    def shown_by(self, j: int) -> tuple[str, AgentConversation | None]:
        """``("one", c)`` when ask j's evidence shows exactly one conversation of its window, ``c``, in
        order, and no other one even re-sorted. Otherwise ``no_access``, ``unread``
        or ``none``, in that order over every read in it."""
        if j not in self._shown:
            evidence, window = evidence_tables(self.obs[j]), self.window(j)
            reads = [(c, self.read(c)) for c in window] if evidence else []
            states = {r for _, r in reads if isinstance(r, str)}
            if not reads:
                self._shown[j] = ("none", None)
            elif states & {"no_access", "unread"}:
                self._shown[j] = ("no_access" if "no_access" in states else "unread", None)
            elif states:
                self._shown[j] = ("none", None)
            else:
                shown = [c for c, r in reads if any(shows(t, r) for t in evidence)]
                may = [c for c, r in reads if any(might_show(t, r) for t in evidence)]
                self._shown[j] = ("one", shown[0]) if len(shown) == 1 and len(may) == 1 else ("none", None)
        return self._shown[j]

    def owned(self, j: int, conv: AgentConversation) -> tuple[str, str | None]:
        """``("yes", id)`` when ask j owns one of the agent's conversations other than ``conv``: its
        stored claim, or the one its answer shows when no other ask in flight then shows it too (two
        that do contradict each other, so neither owns it). ``unread`` or ``no_access`` when a read it
        rests on isn't done; else ``no``."""
        h = self.obs[j].handoff
        if (h is not None and h.status == "matched" and h.agent_id == self.agent
                and h.agent_conversation_id and h.agent_conversation_id != conv.conversation_id):
            return "yes", h.agent_conversation_id
        state, shown = self.shown_by(j)
        if state in ("unread", "no_access"):
            return state, None
        if state != "one" or shown.conversation_id == conv.conversation_id:
            return "no", None
        if any(s == "one" and e.conversation_id == shown.conversation_id
               for s, e in (self.shown_by(k) for k in self.in_flight_at(shown, but=j))):
            return "no", None
        return "yes", shown.conversation_id

    def claim(self, i: int) -> tuple[str, tuple[AgentConversation, QueryResult] | None]:
        """``claimed`` with the conversation and its result, ``ambiguous``, ``unread`` or ``no_access``."""
        state, c = self.shown_by(i)
        if state != "one":
            return ("no_access" if state == "no_access" else "unread" if state == "unread" else "ambiguous"), None
        if any(w.covers(c.created_at) for w in self.other_runs):
            return "ambiguous", None  # another run's answers aren't read here, so its asks can't be ruled out
        waits: set[str] = set()
        for d in self.window(i):
            if d.conversation_id == c.conversation_id:
                continue
            accounts = [self.shown_by(j) for j in self.in_flight_at(d, but=i)]
            if any(s == "one" and e.conversation_id == d.conversation_id for s, e in accounts):
                continue
            pending = {s for s, _ in accounts if s in ("unread", "no_access")}
            if not pending:
                return "ambiguous", None  # another conversation in its window is no one's shown
            waits |= pending
        owned: list[str] = []
        for j in self.in_flight_at(c, but=i):
            state, cid = self.owned(j, c)
            if state == "no":
                return "ambiguous", None  # an ask in flight when it was created may have made it
            if state == "yes":
                owned.append(cid)
            else:
                waits.add(state)
        if len(owned) != len(set(owned)):
            return "ambiguous", None  # two asks can't own one conversation
        if waits:
            return ("no_access" if "no_access" in waits else "unread"), None
        return "claimed", (c, self.read(c))


def _matched(obs: Observation, agent: str, conv: AgentConversation, reader: ConversationReader, *,
             claimed_by: str | None, result: QueryResult | None = None) -> Observation:
    """The claimed hand-off; ``result`` when its query result is already read (the content claim)."""
    handoff = Handoff(
        status="matched",
        agent_id=agent,
        agent_conversation_id=conv.conversation_id,
        message_id=conv.message_id,
        question_as_handed_off=conv.question,
        sql=conv.sql,
        statement_id=conv.statement_id,
        claimed_by=claimed_by,
    )
    update: dict = {"handoff": handoff}
    if conv.sql:
        update["query_items"] = [
            *obs.query_items,
            QueryItem(item_id=HANDOFF_ITEM_ID, sql=conv.sql, source="handoff", statement_id=conv.statement_id),
        ]
    claimed = obs.model_copy(update=update)
    if result is not None:
        return claimed.model_copy(update={"result": [*claimed.result, result.model_copy(update={"item_id": HANDOFF_ITEM_ID})]})
    return _with_result(claimed, agent, conv, reader) if conv.sql else claimed


def _with_result(obs: Observation, agent: str, conv: AgentConversation, reader: ConversationReader) -> Observation:
    """The claimed hand-off with its query result attached when it is read and shown complete.
    Otherwise the hand-off stays claimed with no result (its conversation is never claimed twice),
    and the row check abstains on it: ``handoff_result_incomplete``, or the no-access reason on a 403.
    A later grade reads the result again (``attach_handoffs``)."""
    try:
        result = reader.query_result(agent, conv)
    except PermissionError:
        return obs.model_copy(update={"path_reasons": _with_reason(obs, NO_ACCESS)})
    except ResultIncomplete:
        log.warning("hand-off query result not shown complete")
        return obs
    except Exception:  # unread now (OSError, or anything else): the next grade tries again
        log.warning("hand-off query result unread", exc_info=True)  # text to the log only
        return obs
    if result is None:  # no attachment to read: the rows stay unknown
        return obs
    return obs.model_copy(update={"result": [*obs.result, result.model_copy(update={"item_id": HANDOFF_ITEM_ID})]})


def needs_result(obs: Observation) -> bool:
    """A claimed hand-off with SQL whose complete result isn't attached, and no 403 on it."""
    h = obs.handoff
    return (h is not None and h.status == "matched" and bool(h.sql) and not handoff_unreadable(obs.path_reasons)
            and not any(r.item_id == HANDOFF_ITEM_ID for r in obs.result))


def still_unread(obs: Observation) -> bool:
    """Whether a later read may still settle the hand-off (HANDOFF-REREAD): an agent
    cited and nothing attached, or one claimed with its message or complete result not read. Never
    with no access, and never an ambiguous one."""
    if handoff_unreadable(obs.path_reasons) or HANDOFF_NO_STEP in (obs.path_reasons or []):
        return False
    if obs.handoff is None:
        return cited_agent(obs) is not None
    return needs_result(obs) or needs_reread(obs)


def needs_reread(obs: Observation) -> bool:
    """A hand-off claimed with no message read (no message ID): stored by an earlier build from an
    empty or pending listing. Its conversation is read again; until then it is ``handoff_unread``."""
    h = obs.handoff
    return (h is not None and h.status == "matched" and bool(h.agent_conversation_id) and not h.message_id
            and not handoff_unreadable(obs.path_reasons))


def handoff_access_record(observations: Sequence[Observation]) -> list[dict]:
    """W75 (uc runs.config_json.preflight.handoff_access): one entry per Genie Agent the run's hand-offs reached,
    in first-reached order: no_access when any read of it was refused, ok when a hand-off of it was read, and nothing for
    an agent no read decided yet. Setup's app_sp.genie_agents.can_manage row reads it (api)."""
    status: dict[str, str] = {}
    for obs in observations:
        agent = (obs.handoff.agent_id if obs.handoff is not None else None) or cited_agent(obs)
        if not agent:
            continue
        if handoff_unreadable(obs.path_reasons):
            status[agent] = "no_access"
        elif obs.handoff is not None and obs.handoff.status == "matched" and status.get(agent) != "no_access":
            status[agent] = "ok"
    return [{"agent_id": a, "status": s} for a, s in status.items()]
