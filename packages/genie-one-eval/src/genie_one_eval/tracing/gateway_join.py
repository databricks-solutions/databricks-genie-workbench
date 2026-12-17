"""Gateway, audit and query-history joins, filled in grade.

- Audit: the ``genieChat`` ``createGenieChatResponse`` row with the observation's ``conversation_id``.
- Usage: ``system.ai_gateway.usage`` rows carrying the observation's User-Agent marker
  (``targets.genie_one_mcp.user_agent``). Only when none do, the window fallback: a row with no
  marker, the evaluation identity as requester, the Genie One service, a Genie One tool, and a
  time within ``window_s`` of ``[asked_at, completed_at]``. More rows of a tool than the call
  made, or a row that fits two observations, is ``ambiguous``; every fitting row is kept.
- Query history: rows with the hand-off's ``statement_id``.

System tables lag (about 18 minutes), so a join with rows still missing is ``pending``
and a later grade fills it in. An unreadable table is ``not_evaluable`` with its grant reason.
Only ``gateway`` changes on an observation, and with it ``genie_one_tool_calls`` (below).

Genie One's own tool calls (lanes/contracts/requirements-f101.md):
- Exact or nothing: only a ``genieChat`` ``mcpToolInvocation`` audit row with the ask's
  conversation and run marker establishes a call. Gateway usage rows (``invocation_metadata.source =
  'GENIE_ONE'``, ``tools/call``) carry no run marker (P-02), so one is never attributed on its own: two
  runs of one principal would both claim it. A gateway row of the evaluation identity matching an
  established call (same service and tool, within ``TOOL_MATCH_S``) is that call, and gives its latency
  and status.
- The ask: ``[asked_at, completed_at or error_at]``, ``TOOL_SKEW_S`` either side. With
  neither end recorded, nothing is attributed (``genie_one_tool_calls_window_unknown``). An audit row of
  the ask outside it is ``genie_one_tool_call_outside_ask``. A call whose other source hasn't landed
  yet, or a gateway row inside the ask that no audit row establishes, is ``genie_one_tool_calls_ingesting``.
- Upstream text: the reads select only the columns below, and an entry holds only allow-listed
  values (a plain identifier, by fullmatch, or ``unrecognised``; status ``ok | error | denied |
  unknown``). Nothing from a row is logged, and the SDK's and transport's own diagnostics are withheld
  at every read (``diagnostics.install``).
- ``genie_one_tool_calls`` is None while the join is pending or a table is refused (the reason goes to
  ``path_reasons``), else the list, maybe empty. A failed read keeps what an earlier grade found.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, NamedTuple, Protocol

from genie_one_eval import diagnostics
from genie_one_eval.contracts.observation import Gateway, Observation, ToolCall
from genie_one_eval.scorers.reference import is_no_access
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor
from genie_one_eval.targets.genie_one_mcp import GATEWAY_PATH, GENIE_ONE_TOOLS, user_agent

log = logging.getLogger("genie_one_eval.tracing.gateway_join")  # tracing/ uses no dunders (WI-M2-27 guard)

# Proposed: SPK-02 measured the lag, not a width. Seconds on each side of [asked_at, completed_at];
# a request to architect asks for the number (Q-01).
DEFAULT_WINDOW_S: float = 30.0

SERVICE_NAME = GATEWAY_PATH.rsplit("/", 1)[-1]  # the Genie One MCP service, as usage rows name it
AUDIT_TABLE = "system.access.audit"
USAGE_TABLE = "system.ai_gateway.usage"
HISTORY_TABLE = "system.query.history"
REASONS = {  # api 1.7 grant IDs
    AUDIT_TABLE: "no_access:app_sp.system_access_audit.select",
    USAGE_TABLE: "no_access:app_sp.system_ai_gateway_usage.select",
    HISTORY_TABLE: "no_access:app_sp.system_query_history.select",
}
_ANY_MARKER = re.compile(r"genie-one-eval/\S* \(run=")
IN_CHUNK = 200  # IDs per statement

_AUDIT_SQL = (
    "SELECT event_time, service_name, action_name, request_id, user_agent, "
    "request_params['conversation_id'] AS conversation_id, request_params['source'] AS source, "
    "response.status_code AS status_code, identity_metadata.run_as AS run_as "
    "FROM system.access.audit WHERE service_name = 'genieChat' AND action_name = 'createGenieChatResponse' "
    "AND event_date >= to_date(:since) AND event_time >= :since "
    "AND request_params['conversation_id'] IN ({ids})"
)
_USAGE_SQL = (
    "SELECT request_id, event_time, requester, service_name, user_agent, status_code, latency_ms, "
    "mcp_metadata.tool_name AS tool_name, mcp_metadata.json_rpc_method AS json_rpc_method "
    "FROM system.ai_gateway.usage WHERE service_name = :service_name AND event_time >= :since AND event_time <= :until"
)
_HISTORY_SQL = (
    "SELECT statement_id, executed_by, execution_status, statement_type, start_time, end_time, "
    "total_duration_ms, produced_rows, query_source.genie_space_id AS genie_space_id "
    "FROM system.query.history WHERE statement_id IN ({ids})"
)

# Genie One's own tool calls. Only these columns are ever selected: never arguments,
# URLs, request tags or bodies. user_agent and conversation_id are read for matching, never stored.
TOOL_USAGE_COLUMNS = ("event_time", "requester", "service_name", "status_code", "latency_ms", "tool_name")
TOOL_AUDIT_COLUMNS = ("event_time", "user_agent", "conversation_id", "mcp_server_name", "tool_name", "status")
_TOOL_USAGE_SQL = (
    "SELECT event_time, requester, service_name, status_code, latency_ms, mcp_metadata.tool_name AS tool_name "
    "FROM system.ai_gateway.usage WHERE invocation_metadata.source = 'GENIE_ONE' "
    "AND mcp_metadata.json_rpc_method = 'tools/call' AND event_time >= :since AND event_time <= :until"
)
_TOOL_AUDIT_SQL = (
    "SELECT event_time, user_agent, request_params['conversation_id'] AS conversation_id, "
    "request_params['mcp_server_name'] AS mcp_server_name, request_params['tool_name'] AS tool_name, "
    "request_params['status'] AS status "
    "FROM system.access.audit WHERE service_name = 'genieChat' AND action_name = 'mcpToolInvocation' "
    "AND event_date >= to_date(:since) AND event_time >= :since "
    "AND request_params['conversation_id'] IN ({ids})"
)
TOOL_CALL_STATUSES = ("ok", "error", "denied", "unknown")
_AUDIT_STATUS = {"OK": "ok", "ERROR": "error", "DENIED_AUTOMATICALLY": "denied", "DENIED_BY_USER": "denied"}  # P-04
UNRECOGNISED = "unrecognised"  # a service or tool name that isn't a plain identifier
_SERVICE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}")  # used with fullmatch: no trailing newline passes
_TOOL = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
TOOL_MATCH_S = 5.0  # Proposed: a gateway and an audit row this close, same service and tool, are one call
TOOL_SKEW_S = 5.0  # Proposed: clock difference allowed between the ask's recorded times and a system table's
TOOL_CALLS_UNREAD = "genie_one_tool_calls_unread"
TOOL_CALLS_WINDOW_UNKNOWN = "genie_one_tool_calls_window_unknown"  # no completed_at or error_at: abstain
TOOL_CALL_OUTSIDE_ASK = "genie_one_tool_call_outside_ask"  # the ask's marker, at a time outside the ask
TOOL_CALLS_INGESTING = "genie_one_tool_calls_ingesting"  # a call's other source hasn't landed yet
# Page changes (scorers' PageAudit): the pages service's actions that change a Page or its asset
# links. updatePage and createPageAssetLink carry the Page ID inside a JSON parameter.
PAGE_CHANGE_ACTIONS = ("updatePage", "deletePage", "createPageAssetLink", "deletePageAssetLink")
# The audit table's documented free retention. An account can configure another; an event outside the
# bound reads as no event (time unknown, no author), as one the table no longer holds does.
AUDIT_RETENTION_DAYS = 365
_RETAINED = f"event_date >= date_sub(current_date(), {AUDIT_RETENTION_DAYS})"
_PAGE_SQL = (
    "SELECT max(event_time) AS changed_at FROM system.access.audit WHERE service_name = 'pages' "
    f"AND {_RETAINED} "
    "AND action_name IN ({actions}) AND (response.status_code IS NULL OR response.status_code = 200) "
    "AND :page_id IN (request_params['page_id'], get_json_object(request_params['page'], '$.page_id'), "
    "get_json_object(request_params['page_asset_link'], '$.page_id'))"
)
# A Page's author (recommend/owners.py): the user on its latest createPage or
# updatePage within the retention bound above. createPage names the new Page only in its response
# (`response.result.page_id`; dev); updatePage in its request, as above. Every user at the latest time is read,
# so a tie between two users is seen and gives no author.
PAGE_AUTHOR_ACTIONS = ("createPage", "updatePage")
_PAGE_AUTHOR_SQL = (
    "WITH e AS (SELECT event_time, user_identity.email AS author FROM system.access.audit "
    f"WHERE service_name = 'pages' AND {_RETAINED} AND action_name IN ({{actions}}) "
    "AND (response.status_code IS NULL OR response.status_code = 200) "
    "AND :page_id IN (request_params['page_id'], get_json_object(request_params['page'], '$.page_id'), "
    "get_json_object(response.result, '$.page_id'))) "
    "SELECT DISTINCT author FROM e WHERE event_time = (SELECT max(event_time) FROM e)"
)
# Both, for many Pages in one read (pilot finding 3: per-Page reads took most of grade). The rows are
# the events; changed_at and the author are found from them by the two reads' rules above.
_PAGE_ID_AT = {
    "p_request": "request_params['page_id']",
    "p_page": "get_json_object(request_params['page'], '$.page_id')",
    "p_link": "get_json_object(request_params['page_asset_link'], '$.page_id')",
    "p_response": "get_json_object(response.result, '$.page_id')",
}
_CHANGE_ID_AT = ("p_request", "p_page", "p_link")  # as _PAGE_SQL
_AUTHOR_ID_AT = ("p_request", "p_page", "p_response")  # as _PAGE_AUTHOR_SQL
_PAGE_ACTIONS = tuple(dict.fromkeys(PAGE_CHANGE_ACTIONS + PAGE_AUTHOR_ACTIONS))
_PAGES_SQL = (
    "SELECT event_time, action_name, user_identity.email AS author, "
    + ", ".join(f"{path} AS {name}" for name, path in _PAGE_ID_AT.items())
    + f" FROM system.access.audit WHERE service_name = 'pages' AND {_RETAINED} AND action_name IN ({{actions}}) "
    "AND (response.status_code IS NULL OR response.status_code = 200) AND ("
    + " OR ".join(f"{path} IN ({{ids}})" for path in _PAGE_ID_AT.values()) + ")"
)


class _Failed(NamedTuple):
    """A read's error, kept so a later lookup raises it again without reading."""

    kind: type
    args: tuple


def _remember(cache: dict, key: str, read: Callable[[], object]):
    if key not in cache:
        try:
            cache[key] = read()
        except OSError as exc:  # PermissionError included: each is its reader's contract
            cache[key] = _Failed(type(exc), exc.args)
    hit = cache[key]
    if isinstance(hit, _Failed):
        raise hit.kind(*hit.args)
    return hit


def _one_author(authors: list) -> str | None:
    if len(authors) != 1 or not isinstance(authors[0], str) or not authors[0].strip():
        return None
    return authors[0].strip()


class SystemTables(Protocol):
    def audit_turns(self, conversation_ids: list[str], *, since: datetime) -> list[dict]: ...
    # since bounds the scan (event_date prunes it): a turn's audit event is never before its ask

    def usage_rows(self, *, since: datetime, until: datetime) -> list[dict]: ...

    def query_history(self, statement_ids: list[str]) -> list[dict]: ...

    def genie_one_tool_rows(self, *, since: datetime, until: datetime) -> list[dict]: ...

    def genie_one_tool_audit(self, conversation_ids: list[str], *, since: datetime) -> list[dict]: ...

    # each raises PermissionError(<table>) when its table is unreadable, OSError otherwise

    def prefetch_pages(self, page_ids) -> None: ...

    # never raises: the Page lookups (scorers' PageAudit, owners' page_author) report what it couldn't read;
    # grade still catches anything it does raise, since the prefetch is a speed-up only


def _ts(value) -> datetime | None:
    """A timezone-aware UTC time from a row value (ISO text, as the Statement Execution API returns it)."""
    if value is None:
        return None
    try:
        t = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SqlSystemTables:
    """The system tables over SQL as the app service principal; also scorers' ``PageAudit``.

    A Page's change time and author are read once per instance, which lives for one run's task, and
    kept, errors included; ``prefetch_pages`` reads many Pages' at once."""

    def __init__(self, executor: SqlExecutor):
        self.executor = executor
        self._changed_at: dict[str, object] = {}  # page_id -> datetime | None | _Failed
        self._author: dict[str, object] = {}  # page_id -> str | None | _Failed

    def _rows(self, table: str, sql: str, params: list[Param] = ()) -> list[dict]:
        # The SDK and its transport log a refused request's body and URL at DEBUG: withheld at the source
        # for every read, whoever calls it (F-048's boundary, idempotent).
        diagnostics.install()
        try:
            result = self.executor.execute(sql, list(params))
        except SqlError as exc:  # the executor's one error, with the SDK's and transport's converted to it
            if exc.access_denied or is_no_access(str(exc)):
                raise PermissionError(table) from None
            raise OSError(f"{table}: read failed") from None
        except OSError as exc:  # an executor that doesn't convert: the SDK's errors are OSErrors
            from databricks.sdk.errors import PermissionDenied

            if isinstance(exc, (PermissionError, PermissionDenied)):
                raise PermissionError(table) from None
            raise OSError(f"{table}: read failed") from None
        if result.incomplete is not None:
            # A partial read is never every row (read_lineage review r1): truncated, short of its
            # declared count, or an advertised chunk with no data. The callers read OSError as unread.
            raise OSError(f"{table}: read incomplete")
        return result.dicts()

    def _by_ids(self, table: str, sql: str, ids: list[str], extra: list[Param] = ()) -> list[dict]:
        out = []
        ids = sorted(set(ids))
        for start in range(0, len(ids), IN_CHUNK):
            chunk = ids[start : start + IN_CHUNK]
            params = [Param(f"id{k}", v) for k, v in enumerate(chunk)]
            out += self._rows(table, sql.format(ids=", ".join(f":{p.name}" for p in params)), [*extra, *params])
        return out

    def audit_turns(self, conversation_ids: list[str], *, since: datetime) -> list[dict]:
        if not conversation_ids:
            return []
        return self._by_ids(AUDIT_TABLE, _AUDIT_SQL, conversation_ids, [Param("since", _iso(since), "TIMESTAMP")])

    def usage_rows(self, *, since: datetime, until: datetime) -> list[dict]:
        params = [Param("service_name", SERVICE_NAME), Param("since", _iso(since), "TIMESTAMP"),
                  Param("until", _iso(until), "TIMESTAMP")]
        return self._rows(USAGE_TABLE, _USAGE_SQL, params)

    def genie_one_tool_rows(self, *, since: datetime, until: datetime) -> list[dict]:
        params = [Param("since", _iso(since), "TIMESTAMP"), Param("until", _iso(until), "TIMESTAMP")]
        return self._rows(USAGE_TABLE, _TOOL_USAGE_SQL, params)

    def genie_one_tool_audit(self, conversation_ids: list[str], *, since: datetime) -> list[dict]:
        if not conversation_ids:
            return []
        return self._by_ids(AUDIT_TABLE, _TOOL_AUDIT_SQL, conversation_ids, [Param("since", _iso(since), "TIMESTAMP")])

    def query_history(self, statement_ids: list[str]) -> list[dict]:
        return self._by_ids(HISTORY_TABLE, _HISTORY_SQL, statement_ids) if statement_ids else []

    def page_changed_at(self, page_id: str) -> datetime | None:
        """Latest ``pages`` audit event that changed the Page within the audit's 365-day retention
        (``AUDIT_RETENTION_DAYS``); None if none. PermissionError when the audit table is unreadable,
        OSError on any other failure."""
        return _remember(self._changed_at, page_id, lambda: self._read_changed_at(page_id))

    def page_author(self, page_id: str) -> str | None:
        """The user on the Page's latest createPage or updatePage within the audit's 365-day retention;
        None when there's no such event, the latest names no user, or two users share the latest time.
        PermissionError when the audit table is unreadable, OSError on any other failure."""
        return _remember(self._author, page_id, lambda: self._read_author(page_id))

    def prefetch_pages(self, page_ids) -> None:
        """Both lookups for every Page given, in one read (chunked like every IN list), within the audit's
        365-day retention. A refusal is kept for each of them; any other failure keeps nothing, is logged
        with the Page count only, and each lookup then reads its own."""
        ids = sorted({p for p in page_ids if isinstance(p, str) and p} - (self._changed_at.keys() & self._author.keys()))
        if not ids:
            return
        actions = [Param(f"a{k}", a) for k, a in enumerate(_PAGE_ACTIONS)]
        sql = _PAGES_SQL.format(actions=", ".join(f":{p.name}" for p in actions), ids="{ids}")
        try:
            rows = self._by_ids(AUDIT_TABLE, sql, ids, actions)
        except PermissionError as exc:
            for p in ids:
                self._changed_at[p] = self._author[p] = _Failed(PermissionError, exc.args)
            return
        except OSError:
            log.warning("pages prefetch: the batched read failed for %d Pages; each lookup reads its own", len(ids))
            return
        wanted = set(ids)
        changed: dict[str, datetime] = {}
        latest: dict[str, tuple[datetime, set]] = {}
        for r in rows:
            at = _ts(r.get("event_time"))
            if at is None:
                continue
            if r.get("action_name") in PAGE_CHANGE_ACTIONS:
                for p in {r.get(k) for k in _CHANGE_ID_AT} & wanted:
                    if p not in changed or at > changed[p]:
                        changed[p] = at
            if r.get("action_name") in PAGE_AUTHOR_ACTIONS:
                for p in {r.get(k) for k in _AUTHOR_ID_AT} & wanted:
                    if p not in latest or at > latest[p][0]:
                        latest[p] = (at, {r.get("author")})
                    elif at == latest[p][0]:
                        latest[p][1].add(r.get("author"))
        for p in ids:
            self._changed_at[p] = changed.get(p)
            self._author[p] = _one_author(list(latest[p][1])) if p in latest else None

    def _read_changed_at(self, page_id: str) -> datetime | None:
        actions = [Param(f"a{k}", a) for k, a in enumerate(PAGE_CHANGE_ACTIONS)]
        sql = _PAGE_SQL.format(actions=", ".join(f":{p.name}" for p in actions))
        rows = self._rows(AUDIT_TABLE, sql, [*actions, Param("page_id", page_id)])
        return _ts(rows[0].get("changed_at")) if rows else None

    def _read_author(self, page_id: str) -> str | None:
        actions = [Param(f"a{k}", a) for k, a in enumerate(PAGE_AUTHOR_ACTIONS)]
        sql = _PAGE_AUTHOR_SQL.format(actions=", ".join(f":{p.name}" for p in actions))
        rows = self._rows(AUDIT_TABLE, sql, [*actions, Param("page_id", page_id)])
        return _one_author([r.get("author") for r in rows])


class FakeSystemTables:
    """System-table rows in memory, as ``SqlSystemTables`` returns them; ``calls`` recorded.

    ``denied`` names tables that raise PermissionError, ``failing`` tables that raise OSError.
    ``from_dir`` reads the recorded fixtures (``audit.json``, ``usage.json``, ``query_history.json``).
    """

    def __init__(self, *, audit: list[dict] = (), usage: list[dict] = (), history: list[dict] = (),
                 pages: dict[str, datetime] | None = None, denied: set[str] = frozenset(), failing: set[str] = frozenset(),
                 authors: dict[str, str] | None = None, tool_usage: list[dict] = (), tool_audit: list[dict] = (),
                 tool_failing: set[str] = frozenset()):
        self.audit, self.usage, self.history = list(audit), list(usage), list(history)
        # Genie One's own calls; tool_failing names a read ("tool_usage", "tool_audit") that
        # raises OSError on its own, the table's other reads unaffected.
        self.tool_usage, self.tool_audit, self.tool_failing = list(tool_usage), list(tool_audit), set(tool_failing)
        self.pages = dict(pages or {})
        self.authors = dict(authors or {})  # page_id -> the user on its latest createPage or updatePage
        self.denied, self.failing = set(denied), set(failing)
        self.calls: list[tuple] = []

    @classmethod
    def from_dir(cls, directory, **kw) -> "FakeSystemTables":
        d = Path(directory)
        rows = {key: json.loads((d / name).read_text())["rows"]
                for key, name in (("audit", "audit.json"), ("usage", "usage.json"), ("history", "query_history.json"))}
        return cls(**{**rows, **kw})

    def _check(self, table: str) -> None:
        if table in self.denied:
            raise PermissionError(table)
        if table in self.failing:
            raise OSError(f"{table}: TimeoutError")

    def audit_turns(self, conversation_ids: list[str], *, since: datetime) -> list[dict]:
        self.calls.append(("audit_turns", sorted(conversation_ids)))
        self._check(AUDIT_TABLE)
        return [r for r in self.audit if r.get("conversation_id") in set(conversation_ids)
                and (t := _ts(r.get("event_time"))) is not None and t >= since]

    def usage_rows(self, *, since: datetime, until: datetime) -> list[dict]:
        self.calls.append(("usage_rows", since, until))
        self._check(USAGE_TABLE)
        return [r for r in self.usage if (t := _ts(r.get("event_time"))) is not None and since <= t <= until]

    def genie_one_tool_rows(self, *, since: datetime, until: datetime) -> list[dict]:
        self.calls.append(("genie_one_tool_rows", since, until))
        self._check(USAGE_TABLE)
        if "tool_usage" in self.tool_failing:
            raise OSError(f"{USAGE_TABLE}: read failed")
        # a row with no time is passed through, so the join's own check sees it
        return [r for r in self.tool_usage if (t := _ts(r.get("event_time"))) is None or since <= t <= until]

    def genie_one_tool_audit(self, conversation_ids: list[str], *, since: datetime) -> list[dict]:
        self.calls.append(("genie_one_tool_audit", sorted(conversation_ids)))
        self._check(AUDIT_TABLE)
        if "tool_audit" in self.tool_failing:
            raise OSError(f"{AUDIT_TABLE}: read failed")
        return [r for r in self.tool_audit if r.get("conversation_id") in set(conversation_ids)
                and ((t := _ts(r.get("event_time"))) is None or t >= since)]

    def query_history(self, statement_ids: list[str]) -> list[dict]:
        self.calls.append(("query_history", sorted(statement_ids)))
        self._check(HISTORY_TABLE)
        return [r for r in self.history if r.get("statement_id") in set(statement_ids)]

    def page_changed_at(self, page_id: str) -> datetime | None:
        self.calls.append(("page_changed_at", page_id))
        self._check(AUDIT_TABLE)
        return self.pages.get(page_id)

    def page_author(self, page_id: str) -> str | None:
        self.calls.append(("page_author", page_id))
        self._check(AUDIT_TABLE)
        return self.authors.get(page_id)

    def prefetch_pages(self, page_ids) -> None:
        self.calls.append(("prefetch_pages", sorted(set(page_ids))))


# --- the join ---------------------------------------------------------------------------------


def _marker_tail(obs: Observation) -> str:
    """The run, question and repeat part of the observation's User-Agent; the version may differ."""
    marker = user_agent(obs.run_id, obs.question_id, obs.repeat)
    return marker[marker.index(" (") :]


def _carries(row: dict, tail: str) -> bool:
    return re.search(r"genie-one-eval/\S*" + re.escape(tail), row.get("user_agent") or "") is not None


def _window(obs: Observation, window_s: float) -> tuple[datetime, datetime]:
    w = timedelta(seconds=window_s)
    return obs.asked_at - w, (obs.completed_at or obs.asked_at) + w


def _fits(row: dict, obs: Observation, eval_identity: str, window_s: float) -> bool:
    if _ANY_MARKER.search(row.get("user_agent") or ""):
        return False  # a marked row belongs to the call its marker names
    t = _ts(row.get("event_time"))
    start, end = _window(obs, window_s)
    requester = str(row.get("requester") or "").strip()
    if not requester or not (eval_identity or "").strip():
        return False  # an unknown identity on either side attributes nothing (slice-004 invariant)
    return (
        requester.casefold() == eval_identity.strip().casefold()
        and row.get("service_name") == SERVICE_NAME
        and row.get("tool_name") in GENIE_ONE_TOOLS
        and t is not None
        and start <= t <= end
    )


def _calls_made(obs: Observation) -> dict[str, int]:
    """How many calls of each Genie One tool this ask made."""
    mcp_results = sum(1 for r in obs.result if r.item_id in {q.item_id for q in obs.query_items if q.source == "mcp"})
    return {"genie_ask": 1, "genie_poll_response": obs.polls, "genie_get_query_result": mcp_results,
            "genie_cancel_response": 1}


def _read(table: str, fn: Callable[[], list[dict]]) -> tuple[list[dict] | None, str | None]:
    """(rows, reason): rows None when the read failed, reason set when the table is unreadable."""
    try:
        return fn(), None
    except PermissionError:
        return None, REASONS[table]
    except Exception:  # OSError from a reader, or anything else: rows not known yet, so pending
        log.warning("system table %s unread", table, exc_info=True)  # the text goes to the log only
        return None, None


def fill_gateway(observations: list[Observation], tables: SystemTables | None, *, eval_identity: str,
                 window_s: float = DEFAULT_WINDOW_S) -> list[Observation]:
    """Every observation in, the same order out, with ``gateway`` filled. ``tables`` None:
    unchanged. Only ``gateway`` changes.

    Nothing is frozen: system tables ingest rows over time (about 18 minutes), so a join
    found on one grade isn't shown complete. Every grade joins every observation again, so a row
    that lands later is attached, and one that makes a match ambiguous flags it. When a read fails
    now (not a missing grant), an observation keeps the join it had, so a transient failure never
    drops rows it already found."""
    out = list(observations)
    todo = list(range(len(observations))) if tables is not None else []
    if not todo:
        return out
    pending = [observations[i] for i in todo]
    conv_ids = sorted({o.conversation_id for o in pending if o.conversation_id})
    stmt_ids = sorted({o.handoff.statement_id for o in pending if o.handoff is not None and o.handoff.statement_id})
    since = min(_window(o, window_s)[0] for o in pending)
    until = max(_window(o, window_s)[1] for o in pending)

    audit, audit_reason = _read(AUDIT_TABLE, lambda: tables.audit_turns(conv_ids, since=since)) if conv_ids else ([], None)
    usage, usage_reason = _read(USAGE_TABLE, lambda: tables.usage_rows(since=since, until=until))
    history, history_reason = _read(HISTORY_TABLE, lambda: tables.query_history(stmt_ids)) if stmt_ids else ([], None)

    # A fallback row that fits more than one observation's window can't be told apart.
    shared: set[int] = set()
    if usage:
        for k, row in enumerate(usage):
            if sum(1 for o in observations if _fits(row, o, eval_identity, window_s)) > 1:
                shared.add(k)

    # The tool reads reach every ask's recorded end (error_at too), not only the F-030 window.
    ends = [iv[1] + timedelta(seconds=TOOL_SKEW_S) for iv in map(ask_interval, pending) if iv is not None]
    tool_until = max([until, *ends])
    tools = _ToolRows(
        *_read(USAGE_TABLE, lambda: tables.genie_one_tool_rows(since=since, until=tool_until)),
        *(_read(AUDIT_TABLE, lambda: tables.genie_one_tool_audit(conv_ids, since=since)) if conv_ids else ([], None)),
    )

    unread = (usage is None and usage_reason is None) or (audit is None and audit_reason is None) or (
        history is None and history_reason is None)
    for i in todo:
        obs = observations[i]
        if unread and obs.gateway is not None:
            continue  # a read failed now: keep what an earlier grade found
        gateway = _join(obs, audit, audit_reason, usage, usage_reason, history, history_reason, shared, eval_identity,
                        window_s)
        calls, reasons = tools.calls_for(obs, gateway, eval_identity, window_s)
        update = {"gateway": gateway, "genie_one_tool_calls": calls}
        if reasons:
            merged = list(obs.path_reasons or [])
            merged += [r for r in dict.fromkeys(reasons) if r not in merged]  # append only, never twice
            update["path_reasons"] = merged
        out[i] = obs.model_copy(update=update)
    return out


# --- Genie One's own tool calls ---------------------------------------------------------


def _text(value, pattern: re.Pattern) -> str:
    return value if isinstance(value, str) and pattern.fullmatch(value) else UNRECOGNISED


def _count(value) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return int(value) if isinstance(value, str) and re.fullmatch(r"[0-9]{1,12}", value) else None


def _gateway_status(value) -> str:
    code = _count(value)
    return "unknown" if code is None else "ok" if 200 <= code < 300 else "error"


def _blank_any(row: dict, keys: tuple[str, ...]) -> bool:
    return any(not isinstance(row.get(k), str) or not row[k].strip() for k in keys)


def _same_call(a: ToolCall, b: ToolCall) -> bool:
    # An unrecognised name or an unknown time can't tell two calls apart, so it never matches.
    return (a.service == b.service and a.tool == b.tool and UNRECOGNISED not in (a.service, a.tool)
            and a.at is not None and b.at is not None
            and abs((a.at - b.at).total_seconds()) <= TOOL_MATCH_S)


def _take(call: ToolCall, pool: list[ToolCall]) -> ToolCall | None:
    """The nearest call in ``pool`` that is ``call`` (``_same_call``), removed from it; None if none is."""
    found = [c for c in pool if _same_call(call, c)]
    if not found:
        return None
    best = min(found, key=lambda c: abs((c.at - call.at).total_seconds()))
    pool.remove(best)
    return best


def ask_interval(obs: Observation) -> tuple[datetime, datetime] | None:
    """[asked_at, the recorded terminal time]: completed_at, else error_at. None (unknown) when the ask
    recorded neither, and then nothing is attributed to it."""
    end = obs.completed_at or obs.error_at
    return (obs.asked_at, end) if end is not None and end >= obs.asked_at else None


class _ToolRows:
    """One fill's two tool-call reads. ``calls_for`` builds an observation's entries from them.

    Attribution is exact or nothing: a gateway row carries no run marker, so it is never
    an ask's on its own (two runs of one principal would both claim it). Only an audit
    ``mcpToolInvocation`` row with the ask's conversation and run marker establishes a call. A gateway
    row matching that call (same service and tool, within ``TOOL_MATCH_S``) adds its latency and status.
    """

    def __init__(self, rows, rows_reason, audit, audit_reason):
        self.rows, self.rows_reason, self.audit, self.audit_reason = rows, rows_reason, audit, audit_reason
        # A row missing what matching needs is never shown with a default.
        self.rows_incomplete = any(_blank_any(r, ("event_time", "requester", "service_name", "tool_name"))
                                   or _ts(r.get("event_time")) is None for r in rows or [])

    @staticmethod
    def _inside(t: datetime, interval: tuple[datetime, datetime]) -> bool:
        skew = timedelta(seconds=TOOL_SKEW_S)
        return interval[0] - skew <= t <= interval[1] + skew

    def _candidates(self, obs: Observation, interval, eval_identity: str) -> list[ToolCall]:
        """Gateway rows that could be this ask's: its identity, Genie One's own service, inside the ask."""
        out = []
        identity = (eval_identity or "").strip().casefold()
        for row in self.rows or []:
            if _blank_any(row, ("event_time", "requester", "service_name", "tool_name")):
                continue
            t = _ts(row["event_time"])
            if (identity and row["requester"].strip().casefold() == identity and row["service_name"] != SERVICE_NAME
                    and t is not None and self._inside(t, interval)):
                out.append(ToolCall(service=_text(row["service_name"], _SERVICE), tool=_text(row["tool_name"], _TOOL),
                                    latency_ms=_count(row.get("latency_ms")),
                                    status=_gateway_status(row.get("status_code")), at=t, source="gateway"))
        return out

    def calls_for(self, obs: Observation, gateway: Gateway, eval_identity: str,
                  window_s: float) -> tuple[list[ToolCall] | None, list[str]]:
        """(``genie_one_tool_calls``, reasons to append to ``path_reasons``)."""
        usage_denied = REASONS[USAGE_TABLE]
        if self.rows_reason or (gateway.join_status == "not_evaluable" and gateway.reason == usage_denied):
            return None, [self.rows_reason or usage_denied]
        if gateway.join_status == "pending":
            return None, []  # nothing is shown until the join is, whatever the tool reads did
        if self.audit_reason:
            return None, [self.audit_reason]  # refused: nothing can establish a call
        if self.rows is None or self.audit is None:
            return obs.genie_one_tool_calls, [TOOL_CALLS_UNREAD]  # a failed read keeps an earlier grade's
        interval = ask_interval(obs)
        if interval is None:
            return None, [TOOL_CALLS_WINDOW_UNKNOWN]  # abstain: the ask's end isn't recorded
        reasons = [TOOL_CALLS_UNREAD] if self.rows_incomplete else []
        tail = _marker_tail(obs)
        established = []
        for row in self.audit:
            conv = row.get("conversation_id")
            if not isinstance(conv, str) or not conv.strip():
                reasons.append(TOOL_CALLS_UNREAD)  # can't tell whose it is
                continue
            if conv != obs.conversation_id or not _carries(row, tail):
                continue
            t = _ts(row.get("event_time"))
            if _blank_any(row, ("event_time", "mcp_server_name", "tool_name")) or t is None:
                reasons.append(TOOL_CALLS_UNREAD)
                continue
            if not self._inside(t, interval):
                reasons.append(TOOL_CALL_OUTSIDE_ASK)  # the ask's marker, but not during the ask
                continue
            status = row.get("status")
            established.append(ToolCall(
                service=_text(row["mcp_server_name"], _SERVICE), tool=_text(row["tool_name"], _TOOL), latency_ms=None,
                status=_AUDIT_STATUS.get(status, "unknown") if isinstance(status, str) else "unknown", at=t,
                source="audit"))
        candidates = self._candidates(obs, interval, eval_identity)
        calls = []
        for call in sorted(established, key=lambda c: c.at):
            match = _take(call, candidates)
            if match is not None:
                calls.append(match)  # one call, seen in both: the gateway row gives its latency and status
            else:
                calls.append(call)
                reasons.append(TOOL_CALLS_INGESTING)  # its gateway row hasn't landed yet
        if candidates:
            reasons.append(TOOL_CALLS_INGESTING)  # gateway rows no audit row establishes (yet): never attributed
        return sorted(calls, key=lambda c: c.at), reasons


def _join(obs, audit, audit_reason, usage, usage_reason, history, history_reason, shared, eval_identity, window_s) -> Gateway:
    audit_turn = None
    if audit and obs.conversation_id:
        turns = [r for r in audit if r.get("conversation_id") == obs.conversation_id
                 and r.get("service_name") == "genieChat" and r.get("action_name") == "createGenieChatResponse"]
        audit_turn = min(turns, key=lambda r: _ts(r.get("event_time")) or datetime.max.replace(tzinfo=timezone.utc),
                         default=None)

    usage_rows, ambiguous = [], False
    if usage:
        tail = _marker_tail(obs)
        usage_rows = [r for r in usage if _carries(r, tail)]
        if not usage_rows:
            fitted = [(k, r) for k, r in enumerate(usage) if _fits(r, obs, eval_identity, window_s)]
            usage_rows = [r for _, r in fitted]
            made = _calls_made(obs)
            per_tool: dict[str, int] = {}
            for _, r in fitted:
                per_tool[r["tool_name"]] = per_tool.get(r["tool_name"], 0) + 1
            ambiguous = any(n > made.get(t, 0) for t, n in per_tool.items()) or any(k in shared for k, _ in fitted)

    statement_id = obs.handoff.statement_id if obs.handoff is not None else None
    query_history = [r for r in history or [] if statement_id and r.get("statement_id") == statement_id]

    reason = usage_reason or audit_reason or (history_reason if statement_id else None)
    if reason:
        status = "not_evaluable"
    else:
        complete = (
            usage is not None and bool(usage_rows)
            and (not obs.conversation_id or audit_turn is not None)
            and (not statement_id or bool(query_history))
        )
        status = "joined" if complete else "pending"
    return Gateway(join_status=status, reason=reason, ambiguous=ambiguous, usage_rows=[dict(r) for r in usage_rows],
                   audit_turn=dict(audit_turn) if audit_turn else None, query_history=[dict(r) for r in query_history])
