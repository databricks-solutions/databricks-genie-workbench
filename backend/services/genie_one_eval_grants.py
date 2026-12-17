"""The Genie One Eval setup checklist: one probe per grant.

``GRANTS`` is the grants catalog in code: one entry per row of permissions.md §3, in
the order of ``x-grant-ids`` in api/openapi.yaml@1. Probes run as the app service
principal and are read-only (``get`` calls, ``grants.get_effective``, a directory
listing and one ``SELECT 1``); they never write and never grant. The Genie One row is
read from the probe ``prepare`` recorded on the latest run. A probe answers
``ok`` or ``missing`` only when it can decide; anything else is ``unknown``, never
``ok``. Results are cached in process for 60 seconds (Proposed); ``refresh`` skips it.

From api 1.12 the rows show once the job declares the parameters,
each probed as its ``x-probe`` says. the evaluation identity (the eval_sp mode,
its secret scope and its rows) is removed; a run asks as its asking group, which holds no grant row
here. The backend never reads a secret value.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from dataclasses import dataclass, field
from datetime import UTC, datetime

from backend.models import GrantStatus, NotUsedCheck
from backend.services import genie_one_eval_store as store
from backend.services.auth import get_service_principal_client
from backend.services.genie_one_eval_jobs import M2_JOB_PARAMETER_KEYS
from backend.services.genie_one_eval_settings import JOB_NAME, EvalSettings

logger = logging.getLogger(__name__)

CACHE_TTL_S = 60.0
STALE_MAX_S = 600.0
APP_SP_PLACEHOLDER = "<app-sp-application-id>"
# A statement for the app's own principal names its application ID; only when
# the app can't resolve it is the placeholder kept, with this line first. The engine's scope check says the same
# (genie_one_eval.generate.scope_check.REPLACE_APP_SP_COMMENT; a test holds them equal).
REPLACE_APP_SP_COMMENT = (f"-- Replace {APP_SP_PLACEHOLDER} with the app's service principal application ID "
                          "(Setup and access shows it)")
UNKNOWN_INSTRUCTION = "No grant needed beyond workspace access; the first ask tests it."

# A complete application ID: 8-4-4-4-12 hex digits, either case, matched in full (no
# trailing newline, no other separators).
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def is_application_id(value: object) -> bool:
    return isinstance(value, str) and _UUID.fullmatch(value) is not None
_SCHEMA_READ_WRITE = ("USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY")
_VOLUME_READ_WRITE = ("READ_VOLUME", "WRITE_VOLUME")
_JOB_MANAGE = {"CAN_MANAGE", "IS_OWNER"}

OK, MISSING, UNKNOWN = "ok", "missing", "unknown"


class Undecided(Exception):
    """The probe ran but can't tell ``ok`` from ``missing``."""


@dataclass
class ProbeContext:
    settings: EvalSettings
    ws: object
    app_id: str  # "" when unresolved
    _effective: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # This pass's statuses so far, by grant ID: a later probe may depend on an earlier row.
    results: dict[str, str] = field(default_factory=dict)
    _groups: frozenset[str] | None = None
    _groups_read: bool = False

    def app_groups(self) -> frozenset[str] | None:
        """The app SP's group names, lower-cased, read once; None when they can't be read
        (the read fails, the response has no group list, or an entry has no name), which
        is never "no groups"."""
        if not self._groups_read:
            self._groups_read = True
            try:
                groups = getattr(self.ws.current_user.me(), "groups", None)
                names = [getattr(g, "display", None) for g in groups] if isinstance(
                    groups, list) else None
                if names is not None and all(isinstance(n, str) and n.strip() for n in names):
                    self._groups = frozenset(n.strip().lower() for n in names)
            except Exception as exc:  # noqa: BLE001 - unreadable membership is unknown
                logger.info("Could not read the app SP's groups (%s)", type(exc).__name__)
        return self._groups

    def effective_privileges(self, securable_type: str, full_name: str) -> set[str]:
        """The app SP's effective privileges on one securable, one read per securable."""
        key = (securable_type, full_name)
        if key not in self._effective:
            if not self.app_id:
                raise Undecided("app service principal application ID unresolved")
            response = self.ws.grants.get_effective(
                securable_type=securable_type, full_name=full_name, principal=self.app_id)
            privileges: set[str] = set()
            for assignment in getattr(response, "privilege_assignments", None) or []:
                principal = (getattr(assignment, "principal", "") or "").lower()
                if principal and principal != self.app_id.lower():
                    continue
                for entry in getattr(assignment, "privileges", None) or []:
                    privilege = getattr(entry, "privilege", None)
                    name = getattr(privilege, "value", None) or privilege
                    if name:
                        privileges.add(str(name).upper().replace(" ", "_"))
            self._effective[key] = privileges
        return self._effective[key]


@dataclass(frozen=True)
class GrantSpec:
    id: str
    identity: str
    privilege: str
    required: bool
    needed_for: tuple[str, ...]
    object: Callable[[EvalSettings], str]
    grant_sql: Callable[[EvalSettings, str], str]
    probe: Callable[[ProbeContext], str | Recorded]
# The row in permissions.md §3 this probes: its Object as (securable type, name
    # template) and the identity table it sits in. The table test compares both.
    securable: tuple[str, str]
    table: str
    # "config": GET /config probes it now. "run": read from the newest run's record; such
    # a row never blocks Start (api 1.6, amendment).
    source: str = "config"
    # When a record names the objects behind a missing (reference data), the row's object
    # is those names and its SQL comes from this, with the app SP's application ID.
    objects_sql: Callable[[tuple[str, ...], str], str] | None = None
    # api 1.12: the row's x-milestone; m2_gate rows show only when is installed
    # (the job declares the parameters).
    milestone: str = "M1"
    m2_gate: bool = False
    # api 1.146: the contract's x-not-used: the row is never listed, and not_used says why.
    not_used_why: str | None = None
    # W69 (api 1.189): the row's own probe bound, in seconds, when its x-probe names one (None: PROBE_TIMEOUT_S); read
    # through the probe's module, which defines it once.
    bound: Callable[[], float] | None = None
    # The probe reads no other row's status, so it starts with the SQL warehouse row's (PROBED_FIRST) and its bound
    # runs from the start of the check.
    starts_first: bool = False


def _decisive_errors() -> tuple[type[Exception], ...]:
    from databricks.sdk.errors import NotFound, PermissionDenied

    return NotFound, PermissionDenied


def _catalog(settings: EvalSettings) -> str:
    return settings.catalog or "<catalog>"


def _schema(settings: EvalSettings) -> str:
    return f"{_catalog(settings)}.{settings.schema or 'genie_one_eval'}"


def _schema_sql(settings: EvalSettings) -> str:
    return f"`{_catalog(settings)}`.`{settings.schema or 'genie_one_eval'}`"


def _uc_grant(privilege: str, on: Callable[[EvalSettings], str]):
    def build(settings: EvalSettings, app_id: str) -> str:
        return f"GRANT {privilege} ON {on(settings)} TO `{app_id or APP_SP_PLACEHOLDER}`;"
    return build


# Unity Catalog's ALL PRIVILEGES leaves these out (docs, "Unity Catalog privileges"): each counts only when held.
_NOT_IN_ALL_PRIVILEGES = frozenset({"MANAGE", "EXTERNAL_USE_SCHEMA", "EXTERNAL_USE_LOCATION", "READ_METADATA"})


def _has_all(privileges: set[str], wanted: tuple[str, ...]) -> bool:
    every = "ALL_PRIVILEGES" in privileges
    return all(p in privileges or (every and p not in _NOT_IN_ALL_PRIVILEGES) for p in wanted)


# ── probes ────────────────────────────────────────────────────────────────────

def _probe_catalog_get(name: str) -> Callable[[ProbeContext], str]:
    def probe(ctx: ProbeContext) -> str:
        if not name and not ctx.settings.catalog:
            return MISSING
        try:
            ctx.ws.catalogs.get(name or ctx.settings.catalog)
        except _decisive_errors():
            return MISSING
        return OK
    return probe


def _probe_schema_privileges(wanted: tuple[str, ...]) -> Callable[[ProbeContext], str]:
    def probe(ctx: ProbeContext) -> str:
        settings = ctx.settings
        if not (settings.catalog and settings.schema):
            return MISSING
        try:
            privileges = ctx.effective_privileges("SCHEMA", settings.schema_full_name)
        except _decisive_errors():
            return MISSING
        if _has_all(privileges, wanted):
            return OK
        # An owner holds every privilege without a listed grant. A refused lookup is
        # decisive; any other failure reaches _run_probe and reports unknown.
        try:
            owner = getattr(ctx.ws.schemas.get(settings.schema_full_name), "owner", None)
        except _decisive_errors():
            return MISSING
        return OK if owner and owner.lower() == ctx.app_id.lower() else MISSING
    return probe


def _probe_volumes(ctx: ProbeContext) -> str:
    settings = ctx.settings
    if not (settings.catalog and settings.schema):
        return MISSING
    try:
        next(iter(ctx.ws.files.list_directory_contents(settings.question_sets_dir, page_size=1)),
             None)
        privileges = ctx.effective_privileges(
            "VOLUME", f"{settings.schema_full_name}.question_sets")
    except _decisive_errors():
        return MISSING
    return OK if _has_all(privileges, _VOLUME_READ_WRITE) else MISSING


def _probe_warehouse(ctx: ProbeContext) -> str:
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

    if not ctx.settings.warehouse_id:
        return MISSING
    try:
        response = ctx.ws.statement_execution.execute_statement(
            statement="SELECT 1",
            warehouse_id=ctx.settings.warehouse_id,
            wait_timeout="10s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
        )
    except _decisive_errors():
        return MISSING
    state = getattr(getattr(response, "status", None), "state", None)
    if str(getattr(state, "value", state)) == "SUCCEEDED":
        return OK
    raise Undecided(f"SELECT 1 ended {state}")  # a cold or stopped warehouse can't decide


def _probe_job(ctx: ProbeContext) -> str:
    job_id = ctx.settings.job_id
    if job_id is None:
        return MISSING
    try:
        ctx.ws.jobs.get(job_id)
        # Reading a job's permissions needs CAN_MANAGE, so a refusal is decisive.
        permissions = ctx.ws.jobs.get_permissions(str(job_id))
    except _decisive_errors():
        return MISSING
    if not ctx.app_id:
        raise Undecided("app service principal application ID unresolved")
    for acl in getattr(permissions, "access_control_list", None) or []:
        if (getattr(acl, "service_principal_name", "") or "").lower() != ctx.app_id.lower():
            continue
        levels = {
            str(getattr(p.permission_level, "value", p.permission_level))
            for p in (getattr(acl, "all_permissions", None) or [])
        }
        if levels & _JOB_MANAGE:
            return OK
    return MISSING


@dataclass(frozen=True)
class Recorded:
    """A status read from a run's record (``source: run``), with the run it came from,
    and the objects a ``missing`` names (the reference-data row)."""

    status: str
    run_id: str | None = None
    at: datetime | None = None
    objects: tuple[str, ...] = ()
    # api 1.51: the domains the app service principal's Domains list returns, on that row's ok.
    domains: int | None = None
    # api 1.134: the status's reason code, where the row's x-probe names one.
    reason: str | None = None
    # api 1.197: the newest span of the engine's asks in the trace view (trace table row, status ok only).
    observed_at: datetime | None = None


def _probe_recorded(key: str, read: Callable[[EvalSettings], list[dict]],
                    decide: Callable[[object], tuple[str, tuple[str, ...]] | None]):
    """The record ``prepare`` wrote as ``runs.config_json.preflight.<key>`` on the newest
    run that has one; ``unknown`` before any. The newest matching run decides: an
    unreadable or malformed record is ``unknown`` for that run, never a fall back to an
    older run's record, which may be ok. Only a well-formed record that ``decide`` passes
    over (None: the run didn't try, as an opted-out clearing) moves on to an older run."""
    def probe(ctx: ProbeContext) -> Recorded:
        settings = ctx.settings
        if not (settings.catalog and settings.schema):
            return Recorded(UNKNOWN)
        for row in read(settings):
            run_id, at = row.get("run_id"), store.as_datetime(row.get("started_at"))
            try:
                config = json.loads(row.get("config_json") or "")
            except (TypeError, ValueError):
                return Recorded(UNKNOWN, run_id, at)  # e.g. truncated mid-record
            preflight = config.get("preflight") if isinstance(config, dict) else None
            if not isinstance(preflight, dict) or key not in preflight:
                continue  # readable, and no record: the LIKE matched the name elsewhere
            decided = decide(preflight[key])
            if decided is None:
                continue
            status, objects = decided
            if status not in (OK, MISSING, UNKNOWN):
                status, objects = UNKNOWN, ()
            return Recorded(status, run_id, at, objects)
        return Recorded(UNKNOWN)
    return probe


def _decide_reference_access(record: object) -> tuple[str, tuple[str, ...]]:
    """A list of ``{question_id, status: ok | no_access | failed, object}``.
    ``missing`` naming the objects when any is ``no_access``; ``ok`` only when every entry
    is ``ok``; anything else (failed, an empty or malformed list) can't tell."""
    if not isinstance(record, list) or not record:
        return UNKNOWN, ()
    if not all(isinstance(e, dict) for e in record):
        return UNKNOWN, ()
    denied = sorted({e["object"].strip() for e in record if e.get("status") == "no_access"
                     and isinstance(e.get("object"), str) and e["object"].strip()})
    if any(e.get("status") == "no_access" for e in record):
        return MISSING, tuple(denied)
    if all(e.get("status") == "ok" for e in record):
        return OK, ()
    return UNKNOWN, ()


# Each reader is looked up on the store module at call time, so a test's fake of it holds.
_probe_recorded_reference_data = _probe_recorded(
    "reference_access", lambda s: store.recent_preflight_records(s, "reference_access"),
    _decide_reference_access)


def _decide_handoff_access(record: object) -> tuple[str, tuple[str, ...]] | None:
    """W75 (uc preflight.handoff_access, written by grade): a list of ``{agent_id, status: ok | no_access}``.
    ``missing`` naming the agents a read was refused on; ``ok`` when every agent's read succeeded; an empty list (a run
    with no hand-off) says nothing, so an older run decides; anything malformed can't tell."""
    if isinstance(record, list) and not record:
        return None
    if not isinstance(record, list) or not all(isinstance(e, dict) for e in record):
        return UNKNOWN, ()
    refused = tuple(sorted({e["agent_id"].strip() for e in record if e.get("status") == "no_access"
                            and isinstance(e.get("agent_id"), str) and e["agent_id"].strip()}))
    if any(e.get("status") == "no_access" for e in record):
        return MISSING, refused
    if all(e.get("status") == "ok" for e in record):
        return OK, ()
    return UNKNOWN, ()


_probe_recorded_handoff_access = _probe_recorded(
    "handoff_access", lambda s: store.recent_preflight_records(s, "handoff_access"), _decide_handoff_access)

# W75 (api): a Genie Agent's permission is a workspace permission (its Share), not SQL, so the row gives the UI
# path, and Run these grants as me (SQL GRANT statements only) never offers it.
HANDOFF_GRANT_WORDS = (
    "No SQL grant: in each Genie Agent the run's hand-offs reach, open Share and give the app's service principal "
    "`{app}` Can Manage. The Genie API lists the asking group's hand-off conversation only at Can Manage, and without it "
    "a hand-off's answer can't be read, so its row check is not evaluable.")


def _handoff_grant_words(agents: tuple[str, ...], app_id: str) -> str:
    """The row's words naming the agents the newest run's hand-off reads were refused on (the objects of its missing)."""
    named = ", ".join(f"`{a}`" for a in agents)
    return HANDOFF_GRANT_WORDS.format(app=app_id or APP_SP_PLACEHOLDER) + (f" The agents: {named}." if named else "")

# ── probes (api 1.12) ───────────────────────────────────────────────

# The SQL error classes that decide a LIMIT 0 probe as missing: refused, or no such object.
_SQL_MISSING_CLASSES = frozenset({
    "INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED", "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND"})
_SQL_ERROR_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]*)(?:\.[A-Z0-9_]+)*\]")


def _sql_error_class(message: object) -> str | None:
    """The error class a Databricks SQL message starts with (``[CLASS] ...`` or
    ``[CLASS.SUBCLASS] ...``); None for any other shape."""
    if not isinstance(message, str):
        return None
    match = _SQL_ERROR_CLASS.match(message.lstrip())
    return match[1] if match else None


def _limit_zero(ctx: ProbeContext, table: str) -> str:
    """``SELECT 1 FROM <table> LIMIT 0`` as the app SP: ok, missing, or Undecided."""
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

    # A warehouse this pass couldn't use would only time out again, once per table.
    if ctx.results.get("app_sp.sql_warehouse.can_use") != OK:
        raise Undecided("the SQL warehouse row isn't ok")
    try:
        response = ctx.ws.statement_execution.execute_statement(
            statement=f"SELECT 1 FROM {table} LIMIT 0",
            warehouse_id=ctx.settings.warehouse_id,
            wait_timeout="10s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
        )
    except _decisive_errors():
        return MISSING  # api 1.12 x-probe: a permission or not-found error gives missing
    status = getattr(response, "status", None)
    state = getattr(status, "state", None)
    state = str(getattr(state, "value", state))
    if state == "SUCCEEDED":
        return OK
    if state == "FAILED" and _sql_error_class(
            getattr(getattr(status, "error", None), "message", None)) in _SQL_MISSING_CLASSES:
        return MISSING
    raise Undecided(f"SELECT 1 FROM {table} LIMIT 0 ended {state}")


def _probe_tables(*tables: str) -> Callable[[ProbeContext], str]:
    """ok only when every table reads; missing when any is refused or absent; else unknown."""
    def probe(ctx: ProbeContext) -> str:
        results = []
        for table in tables:
            try:
                results.append(_limit_zero(ctx, table))
            except Exception as exc:  # noqa: BLE001 - one undecided table makes the row unknown
                logger.info("LIMIT 0 probe on %s couldn't decide (%s)", table, type(exc).__name__)
                results.append(UNKNOWN)
        if MISSING in results:
            return MISSING
        if all(r == OK for r in results):
            return OK
        raise Undecided("a table probe couldn't decide")
    return probe


_CAN_MANAGE = "CAN_MANAGE"


def _probe_experiment_folder(ctx: ProbeContext) -> str:
    """``workspace.get_permissions`` on the folder: ok with CAN_MANAGE for the app SP,
    directly or through a group of its own; missing without it or with no such folder."""
    from databricks.sdk.errors import NotFound

    folder = ctx.settings.experiment_folder
    if not folder:
        raise Undecided("no experiment folder set")
    try:
        info = ctx.ws.workspace.get_status(folder)
    except NotFound:
        return MISSING
    object_type = getattr(info, "object_type", None)
    if str(getattr(object_type, "value", object_type)) != "DIRECTORY":
        return MISSING  # something else at the path: no such folder
    if not ctx.app_id:
        raise Undecided("app service principal application ID unresolved")
    permissions = ctx.ws.workspace.get_permissions("directories", str(info.object_id))
    membership_unknown = False
    for acl in getattr(permissions, "access_control_list", None) or []:
        levels = {
            str(getattr(p.permission_level, "value", p.permission_level))
            for p in (getattr(acl, "all_permissions", None) or [])
        }
        if _CAN_MANAGE not in levels:
            continue
        principal = getattr(acl, "service_principal_name", None)
        if isinstance(principal, str) and principal.lower() == ctx.app_id.lower():
            return OK  # direct evidence needs no membership read
        group = getattr(acl, "group_name", None)
        if isinstance(group, str) and group.strip():
            groups = ctx.app_groups()
            if groups is None:
                membership_unknown = True  # a later direct entry can still decide ok
            elif group.strip().lower() in groups:
                return OK
    if membership_unknown:
        raise Undecided("CAN_MANAGE through a group whose membership can't be read")
    return MISSING


# api 1.161: the trace table or view G1E_TRACE_TABLE names, read as the app SP and never granted by the app
# The ID keeps its first name; the object may be a table or a filtered view.
TRACE_TABLE_GRANT = "app_sp.trace_table.select"
TRACE_TABLE_UNSET = "the trace table or view"  # api 1.197: the words name no environment variable
NOT_CONFIGURED = "not_configured"
# api 1.197, api 1.201: the reason codes on an ok trace row. What arrived is the newest run's record
# (runs.config_json.preflight.trace_arrival, uc 1.78, written by the grade from the view it read): no view is read here.
TRACE_TURN_ARRIVED = "trace_turn_arrived"
TRACE_NO_TURN_ARRIVED = "trace_no_turn_arrived"
TRACE_NO_SPAN_ARRIVED = "trace_no_span_arrived"
TRACE_ARRIVAL_UNREAD = "trace_arrival_unread"
TRACE_ARRIVAL_NOT_CHECKED = "trace_arrival_not_checked"
TRACE_ARRIVAL_KEY = "trace_arrival"


def _utc(value) -> datetime | None:
    """A timestamp as a record or the warehouse gives it (text), in UTC; None for nothing or for text that isn't one."""
    if value in (None, ""):
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _decide_trace_arrival(record: object, table: str) -> Recorded | None:
    """api 1.201: one run's trace_arrival record, {table, observed_at, turn_seen} (uc 1.78). None when the record is
    for another trace table (an older setting's, so an older run of this table decides); otherwise the row's reading."""
    if not isinstance(record, dict):
        return Recorded(OK, reason=TRACE_ARRIVAL_UNREAD)
    if record.get("table") != table:
        return None
    raw = record.get("observed_at")
    observed = _utc(raw) if raw is not None else None
    turn_seen = record.get("turn_seen")
    if not isinstance(turn_seen, bool) or (raw is not None and observed is None):
        return Recorded(OK, reason=TRACE_ARRIVAL_UNREAD)
    if observed is None:
        return Recorded(OK, reason=TRACE_NO_SPAN_ARRIVED)
    return Recorded(OK, reason=TRACE_TURN_ARRIVED if turn_seen else TRACE_NO_TURN_ARRIVED, observed_at=observed)


def _recorded_trace_arrival(ctx: ProbeContext, table: str) -> Recorded:
    """api 1.201: the newest run's record of what its grade's trace read saw,
    read from runs.config_json.preflight.trace_arrival (the newest record for this table decides). Setup scans no view:
    before any run has recorded one, the row says so. Readable stays ok whatever the record says."""
    for row in store.recent_preflight_records(ctx.settings, TRACE_ARRIVAL_KEY):
        try:
            config = json.loads(row.get("config_json") or "")
        except (TypeError, ValueError):
            return Recorded(OK, reason=TRACE_ARRIVAL_UNREAD)  # e.g. truncated mid-record: the newest run says unread
        preflight = config.get("preflight") if isinstance(config, dict) else None
        if not isinstance(preflight, dict) or TRACE_ARRIVAL_KEY not in preflight:
            continue  # readable, and no record: the LIKE matched the name elsewhere
        decided = _decide_trace_arrival(preflight[TRACE_ARRIVAL_KEY], table)
        if decided is None:
            continue
        return Recorded(decided.status, row.get("run_id"), store.as_datetime(row.get("started_at")),
                        reason=decided.reason, observed_at=decided.observed_at)
    return Recorded(OK, reason=TRACE_ARRIVAL_NOT_CHECKED)


def _trace_reads(settings: EvalSettings) -> str | None:
    """TS-1 (api 1.194, uc 1.74): the object the app reads, from the trace table setting (its one home; app.yaml's
    G1E_TRACE_TABLE only its starting value)."""
    from backend.services import genie_one_eval_trace_setting as trace_setting

    return trace_setting.reads(settings)


def _probe_trace_table(ctx: ProbeContext) -> str:
    """api 1.159: not_configured with no read while the setting is off; else one LIMIT 0 read as the app SP."""
    table = _trace_reads(ctx.settings)
    if not table:
        return NOT_CONFIGURED
    readable = _probe_tables(table)(ctx)  # OK or MISSING; raises Undecided when the read can't decide
    if readable != OK:
        return readable
    return _recorded_trace_arrival(ctx, table)  # api 1.201: once readable, the newest run's record of what arrived


TRACE_TABLE_TRADE_OFF = (
    "-- The default object is a view over the Genie One turns of the conversations the engine recorded, so the app reads "
    "only those. Naming the trace table itself would give the app every span on it (about 80 services in the sandbox).")
TRACE_TABLE_VIEW_NOTE = (
    "-- The view runs with its owner's rights on the trace table and the engine's observations: the admin needs SELECT "
    "on the trace table itself to create it, and the app needs SELECT on the view only.")


def _trace_table_sql(settings: EvalSettings, app_id: str) -> str:
    """api 1.159: the GRANT for the object G1E_TRACE_TABLE names (the app never grants). The default is a filtered view
    (the coordinator's TT-1 and its sandbox addendum); the GRANT is ON VIEW for it, and ON TABLE only if the setting names
    the trace table itself (the object's kind decides, so the installer checks which it is)."""
    table = _trace_reads(settings)
    if not table:
        return ("Set the trace table under Setup, Trace table: the catalog.schema.name of the trace table or of the "
                "filtered view over it. For a table, Setup shows the "
                "statements that create the filtered view and grant the app's service principal USE CATALOG, USE SCHEMA "
                "and SELECT on it, which an admin runs as themselves. Until it is set, the system tables (audit, gateway "
                "usage, query history) are used, and they fill in later.")
    from backend.services import genie_one_eval_trace_setting as trace_setting

    try:
        shown = trace_setting.statements(settings, trace_setting.current(settings), app_id, "<admin>")
    except Exception:  # noqa: BLE001 - the row unread: the GRANT for the object as named below
        shown = []
    if shown:  # TS-1 (api 1.194): a table's filtered view and its grants, from the installer's one template
        return "\n".join([f"{s.sql};" for s in shown] + [TRACE_TABLE_VIEW_NOTE])
    catalog, schema, _ = table.split(".")
    to = f"`{app_id or APP_SP_PLACEHOLDER}`"
    name = ".".join(f"`{p}`" for p in table.split("."))
    return "\n".join([
        f"GRANT USE CATALOG ON CATALOG `{catalog}` TO {to};",
        f"GRANT USE SCHEMA ON SCHEMA `{catalog}`.`{schema}` TO {to};",
        f"GRANT SELECT ON VIEW {name} TO {to};",
        TRACE_TABLE_VIEW_NOTE,
        TRACE_TABLE_TRADE_OFF,
    ])


# Unity Catalog domains have no SQL GRANT; MANAGE DISCOVER (every
# domain) and MANAGE DOMAIN (one domain) are granted in Discover (https://docs.databricks.com/aws/en/uc-semantics/domains).
# So the row is the documented UI steps, a numbered list, with the app's service principal named, never prose as SQL.
DOMAINS_GRANT_STEPS = (
    "No SQL grant exists for domains: an account or workspace admin grants it in Discover.\n"
    "1. Open Discover, open its ⋮ menu and choose Manage Domains.\n"
    "2. Open the Permissions tab and click Grant Permissions.\n"
    "3. Choose the principal {app} and grant MANAGE DISCOVER.\n"
    "For chosen domains only, instead: open each domain in Discover, choose Domain permissions from its ⋮ menu, "
    "click Grant Permissions, choose {app} and grant MANAGE DOMAIN.\n"
    "Without either, no domains are listed and Genie One answers without domain context.")


TRACE_STORE_OBJECT = "MLflow trace storage"  # api 1.134 x-grant-ids app_sp.trace_store.write
TRACE_STORE_INSTRUCTION = (
    "No grant: the app writes each answer's trace to the evaluation's MLflow experiment, and the trace's data goes to "
    "the workspace's storage host. A workspace admin allows the app's outbound network access to that host, then "
    "checks again here. Until then a Right or Wrong on an answer can't be recorded.")


def trace_store_check(settings: EvalSettings) -> tuple[str, str | None]:
    """The live ask's trace-store probe (genie_one_eval_live_ask.trace_store_check) on the job's experiment folder,
    with the app's settings, so the chat experiment is bound to the engine schema's trace tables."""
    from backend.services.genie_one_eval_live_ask import trace_store_check as check

    return check(settings.experiment_folder, settings=settings)


def _trace_store_bound() -> float:
    """The trace store probe's own bound (api 1.134), from the module that defines and applies it."""
    from backend.services.genie_one_eval_live_ask import TRACE_STORE_PROBE_SECONDS

    return TRACE_STORE_PROBE_SECONDS


def _probe_trace_store(ctx: ProbeContext) -> Recorded:
    """api 1.134: one bounded probe trace, written and read back (never deleted),
    as the live ask writes its trace: ok, or missing with reason trace_store_unreachable; anything else unknown."""
    status, reason = trace_store_check(ctx.settings)
    if status not in (OK, MISSING):
        raise Undecided("the trace store probe couldn't decide")
    return Recorded(status, reason=reason if status == MISSING else None)


# api 1.136: MLflow's four trace tables in the engine schema, shared by every
# experiment the app and the jobs create (mlflow_conventions experiment.trace_location). Databricks' docs: a writer
# needs USE CATALOG, USE SCHEMA, and MODIFY and SELECT granted on each table itself; ALL PRIVILEGES isn't enough. So a
# privilege counts only by name and only when held on the table (never inherited from the schema), or as its owner.
TRACE_TABLES_NOT_CREATED = "trace_tables_not_created"
TRACE_TABLES_NO_GRANT = "trace_tables_no_grant"
_TRACE_TABLE_PRIVILEGES = ("MODIFY", "SELECT")


def _trace_table_names(settings: EvalSettings) -> tuple[str, ...]:
    from genie_one_eval.contracts.mlflow_conventions import TRACE_TABLES

    return tuple(f"{_schema(settings)}.{table}" for table in TRACE_TABLES)


def _trace_tables_object(settings: EvalSettings) -> str:
    from genie_one_eval.contracts.mlflow_conventions import TRACE_TABLE_PREFIX

    return f"{_schema(settings)}.{TRACE_TABLE_PREFIX}_otel_*"


def _trace_tables_sql(settings: EvalSettings, principal: str) -> str:
    """The GRANT text for the four trace tables, to ``principal``."""
    from genie_one_eval.contracts.mlflow_conventions import TRACE_TABLES

    to = f"`{principal}`"
    return "\n".join(f"GRANT MODIFY, SELECT ON TABLE {_schema_sql(settings)}.`{table}` TO {to};"
                     for table in TRACE_TABLES)


def _existing_trace_tables(ctx: ProbeContext) -> list[str]:
    """The trace tables that exist (tables.exists, as the app service principal). Its failure raises."""
    if not (ctx.settings.catalog and ctx.settings.schema):
        raise Undecided("no engine schema")
    return [t for t in _trace_table_names(ctx.settings)
            if getattr(ctx.ws.tables.exists(full_name=t), "table_exists", False) is True]


def _held_on_table(ctx: ProbeContext, table: str, principal: str) -> set[str]:
    """The privileges ``principal`` holds on the table itself (grants.get_effective), never inherited ones."""
    response = ctx.ws.grants.get_effective(securable_type="TABLE", full_name=table, principal=principal)
    held: set[str] = set()
    for assignment in getattr(response, "privilege_assignments", None) or []:
        name = (getattr(assignment, "principal", "") or "").lower()
        if name and name != principal.lower():
            continue
        for entry in getattr(assignment, "privileges", None) or []:
            if getattr(entry, "inherited_from_type", None) is not None or getattr(entry, "inherited_from_name", None):
                continue
            privilege = getattr(entry, "privilege", None)
            value = getattr(privilege, "value", None) or privilege
            if value:
                held.add(str(value).upper().replace(" ", "_"))
    return held


def _probe_app_trace_tables(ctx: ProbeContext) -> Recorded:
    """api 1.136: after app_sp.trace_store.write, whose probe binds the chat experiment (so MLflow has made
    the tables): none there is missing, trace_tables_not_created; each one there needs MODIFY and SELECT on the table
    for the app service principal, or its ownership, else missing, trace_tables_no_grant. Anything else unknown."""
    existing = _existing_trace_tables(ctx)
    if not existing:
        return Recorded(MISSING, reason=TRACE_TABLES_NOT_CREATED)
    if not ctx.app_id:
        raise Undecided("app service principal application ID unresolved")
    for table in existing:
        if all(p in _held_on_table(ctx, table, ctx.app_id) for p in _TRACE_TABLE_PRIVILEGES):
            continue
        owner = getattr(ctx.ws.tables.get(full_name=table), "owner", None)
        if not (isinstance(owner, str) and owner.lower() == ctx.app_id.lower()):
            return Recorded(MISSING, reason=TRACE_TABLES_NO_GRANT)
    return Recorded(OK)


DOMAIN_PAGES_MAX = 20  # api 1.51 x-probe


def _probe_domains(ctx: ProbeContext) -> Recorded:
    """api 1.51: every page of ``GET /api/2.0/domains``, GET only and at most ``DOMAIN_PAGES_MAX``: ok with the
    count of domains listed, 401 or 403 missing. A page off the listed shape, a page token seen twice or more
    pages than the cap is unknown, as is anything else. Nothing of a domain is kept but the count."""
    from databricks.sdk.errors import PermissionDenied, Unauthenticated

    count, seen, token = 0, set(), None
    for _ in range(DOMAIN_PAGES_MAX):
        try:
            page = ctx.ws.api_client.do("GET", "/api/2.0/domains", query={"page_token": token} if token else None)
        except (PermissionDenied, Unauthenticated):
            return Recorded(MISSING)
        domains = page.get("domains", []) if isinstance(page, dict) else None
        if not isinstance(domains, list) or not all(isinstance(d, dict) for d in domains):
            raise Undecided("a Domains page off the listed shape")
        count += len(domains)
        token = page.get("next_page_token")
        if token is None or token == "":
            return Recorded(OK, domains=count)
        if not isinstance(token, str) or token in seen:
            raise Undecided("a Domains page token off the shape or seen twice")
        seen.add(token)
    raise Undecided(f"more than {DOMAIN_PAGES_MAX} Domains pages")


def _probe_no_asset(ctx: ProbeContext) -> str:
    """api 1.12: GET /config holds no asset to probe, and never takes one from citations."""
    raise Undecided("no asset to probe (F-071 Q-01)")


def m2_installed(ctx: ProbeContext) -> bool | None:
    """api 1.12: the job declares all three parameters (``jobs.get``, exact names). None (api
    1.25) when the job couldn't be read: no app SP client, no job set, or ``jobs.get`` failed.
    Unknown lists no row, so none blocks Start, but never reads as not installed."""
    if ctx.ws is None or ctx.settings.job_id is None:
        return None
    try:
        job = ctx.ws.jobs.get(ctx.settings.job_id)
    except Exception as exc:  # noqa: BLE001
        logger.info("Could not read the job for the M2 rows (%s)", type(exc).__name__)
        return None
    parameters = getattr(getattr(job, "settings", None), "parameters", None) or []
    names = {getattr(p, "name", None) for p in parameters}
    return all(key in names for key in M2_JOB_PARAMETER_KEYS)


REFERENCE_OBJECT = "objects read by each question set's reference_sql"  # the contract's text
_PLAIN_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def _reference_grant_sql(objects: tuple[str, ...], app_id: str) -> str:
    """Copyable SQL for the objects the app SP couldn't read: per catalog, then per
schema, as permissions.md §4 grants them. A name that isn't a plain three-part
    table name gets an instruction instead of SQL."""
    to = f"`{app_id or APP_SP_PLACEHOLDER}`"
    if not objects:
        return (f"GRANT USE CATALOG ON CATALOG `<reference-catalog>` TO {to};\n"
                f"GRANT USE SCHEMA, SELECT ON SCHEMA `<reference-catalog>`.`<reference-schema>` "
                f"TO {to};")
    catalogs, schemas, other = [], [], []
    for name in objects:
        parts = [p.strip("`") for p in name.split(".")]
        if len(parts) != 3 or not all(_PLAIN_NAME.match(p) for p in parts):
            other.append(name)
            continue
        if parts[0] not in catalogs:
            catalogs.append(parts[0])
        if (parts[0], parts[1]) not in schemas:
            schemas.append((parts[0], parts[1]))
    lines = [f"GRANT USE CATALOG ON CATALOG `{c}` TO {to};" for c in catalogs]
    lines += [f"GRANT USE SCHEMA, SELECT ON SCHEMA `{c}`.`{s}` TO {to};" for c, s in schemas]
    # One comment line per name, whitespace collapsed: a newline in a stored name would
    # otherwise end the comment and put the rest into the SQL an admin copies.
    lines += [f"-- Give the app service principal USE CATALOG, USE SCHEMA and SELECT on "
              f"{' '.join(n.split())}." for n in other]
    return "\n".join(lines)


_APP_SP_TABLE = "App service principal"
_EVAL_TABLE = "Evaluation service principal"


def _system_table_spec(grant_id: str, tables: tuple[str, ...], privilege: str, need: str,
                       sql: str | None = None) -> GrantSpec:
    """An row probed with ``SELECT 1 ... LIMIT 0`` on each of ``tables`` (api 1.12)."""
    def grant_sql(settings: EvalSettings, app_id: str) -> str:
        if sql is not None:
            return sql
        to = f"`{app_id or APP_SP_PLACEHOLDER}`"
        schemas = list(dict.fromkeys(t.rsplit(".", 1)[0] for t in tables))
        lines = [f"GRANT USE SCHEMA ON SCHEMA {s} TO {to};" for s in schemas]
        lines += [f"GRANT SELECT ON TABLE {t} TO {to};" for t in tables]
        return "\n".join(lines)

    return GrantSpec(
        id=grant_id, identity="app_sp", privilege=privilege, required=False,
        needed_for=(need,), object=lambda s: ", ".join(tables), grant_sql=grant_sql,
        probe=_probe_tables(*tables), securable=("table", ", ".join(tables)),
        table=_APP_SP_TABLE, milestone="M2", m2_gate=True,
    )

# ── the asking run's notebook folder must let users read it ──────────────────────────────
# The asking run's child notebook sits beside its job's notebook (group_ask.runner_context), so the folder is the
# job's notebook folder, read from the job, never hard-coded. A full install grants users CAN READ on it; an --update
# doesn't (ID-5 item 7), so Setup checks it and a start with it missing is refused with the fix in words.
CODE_READ_GRANT = "asking_group.code_read"
_ASKING_TABLE = "Asking group"
_READABLE_LEVELS = frozenset({"CAN_READ", "CAN_RUN", "CAN_EDIT", "CAN_MANAGE"})


def job_read_paths(job: object) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """What the asking run reads, from the job itself: the folders of its notebook tasks and of each workspace
    dependency (the engine wheel, the requirements file: "-r <path>" or a bare path), and the volume paths among its
    dependencies (read with READ VOLUME, a UC grant this check doesn't read)."""
    settings = getattr(job, "settings", None)
    folders: list[str] = []
    volumes: list[str] = []
    for task in getattr(settings, "tasks", None) or []:
        path = getattr(getattr(task, "notebook_task", None), "notebook_path", None)
        if isinstance(path, str) and "/" in path and path.rsplit("/", 1)[0] not in folders:
            folders.append(path.rsplit("/", 1)[0])
    for environment in getattr(settings, "environments", None) or []:
        for dependency in getattr(getattr(environment, "spec", None), "dependencies", None) or []:
            if not isinstance(dependency, str):
                continue
            path = dependency[3:].strip() if dependency.startswith("-r ") else dependency.strip()
            if path.startswith("/Workspace/") and "/" in path:
                folder = path.rsplit("/", 1)[0]
                if folder not in folders:
                    folders.append(folder)
            elif path.startswith("/Volumes/") and path not in volumes:
                volumes.append(path)
    return tuple(folders), tuple(volumes)


def _users_can_read(acl: object) -> bool:
    for entry in getattr(acl, "access_control_list", None) or []:
        if (getattr(entry, "group_name", "") or "").lower() != "users":
            continue
        levels = {str(getattr(p.permission_level, "value", p.permission_level))
                  for p in (getattr(entry, "all_permissions", None) or [])}
        if levels & _READABLE_LEVELS:
            return True
    return False


def _probe_code_read(ctx: ProbeContext) -> str | Recorded:
    """users holds CAN_READ or more on every workspace folder the asking run reads (read-only: each folder's object ID and
    its permissions). Missing names each folder that lacks it, and the volume paths the group needs READ VOLUME on; an
    unreadable folder, job or ACL is unknown, never missing."""
    job_id = ctx.settings.job_id
    if job_id is None:
        raise Undecided("no job is configured, so no notebook folder is known")
    folders, volumes = job_read_paths(ctx.ws.jobs.get(job_id))
    if not folders:
        raise Undecided("the job names no workspace folder")
    missing: list[str] = []
    unknown = False
    for folder in folders:
        try:
            object_id = getattr(ctx.ws.workspace.get_status(folder), "object_id", None)
            if object_id is None:
                unknown = True
                continue
            acl = ctx.ws.workspace.get_permissions(workspace_object_type="directories", workspace_object_id=str(object_id))
        except Exception:  # noqa: BLE001 - an unreadable folder is unknown for that folder
            unknown = True
            continue
        if not _users_can_read(acl):
            missing.append(folder)
    if missing:
        return Recorded(MISSING, objects=(*missing, *volumes))
    if unknown:
        raise Undecided("a folder's permissions can't be read")
    if volumes:
        # READ VOLUME is a Unity Catalog grant this check doesn't read: not ready, not a refusal.
        return Recorded(UNKNOWN, objects=volumes)
    return OK


def _code_read_words(objects: tuple[str, ...], app_id: str) -> str:
    """The fix in words: each folder that lacks users CAN READ, who can grant it, and the volume paths that need READ VOLUME."""
    folders = [o for o in objects if not o.startswith("/Volumes/")]
    volumes = [o for o in objects if o.startswith("/Volumes/")]
    text = (f"Give the group users CAN READ on {', '.join(folders)}: open each folder in the workspace, Permissions, and add "
            "users with Can read. A workspace admin or the folder's owner can do it; a full install does it, an --update "
            "doesn't.")
    if volumes:
        text += (f" The group also needs READ VOLUME on {', '.join(volumes)} (a Unity Catalog grant, which this check doesn't "
                 "read).")
    return text + " Without it, the asking run fails at its first task."


# The engine's prompts are in the Prompt Registry, a preview the workspace can
# turn off and customers often can't. The row is optional: its FEATURE_DISABLED refusal is the row's not_configured
# reason (api 1.191, lane TT1: PR-1 applied to the status, so Setup reads it 'Not turned on (optional)'; words, never
# SQL), and the app's pinned prompts run without it. Every other refusal is unknown.
PROMPT_REGISTRY_ROW = "app_sp.engine_schema.prompt_registry"
PROMPT_REGISTRY_FEATURE_DISABLED = "prompt_registry_feature_disabled"
PROMPT_REGISTRY_OFF_WORDS = ("Prompt Registry: off (optional). Prompts run from the app's pinned versions; turn the "
                             "preview on to see them in MLflow.")
_PROMPT_SERVICE_NOT_FOUND = frozenset({"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"})


def prompt_service_check(settings: EvalSettings) -> tuple[str, str | None]:
    """One read-only search of the engine schema's prompts as the app service principal, one result: the same search the
    engine's registry reads. (ok, None) when the service answers, a prompt absent included; (missing, the reason) on
    FEATURE_DISABLED (read from the error's code, never its message); (unknown, None) on any other refusal."""
    from genie_one_eval.contracts.mlflow_conventions import PROMPT_IDS, prompt_name

    from backend.services.genie_one_eval_live_ask import _app_mlflow

    if not (settings.catalog and settings.schema):
        return UNKNOWN, None
    try:
        import mlflow

        _app_mlflow(settings)
        mlflow.MlflowClient().search_prompt_versions(prompt_name(settings.catalog, settings.schema, PROMPT_IDS[0]),
                                                     max_results=1)
    except Exception as exc:  # noqa: BLE001 -- the error's code decides; its message is never kept
        code = getattr(exc, "error_code", None)
        if type(code) is str and code == "FEATURE_DISABLED":
            # api 1.191: optional and blocking nothing, so not_configured, which
            # Setup reads 'Not turned on (optional)'; missing would read as a problem to fix
            return NOT_CONFIGURED, PROMPT_REGISTRY_FEATURE_DISABLED
        if type(code) is str and code in _PROMPT_SERVICE_NOT_FOUND:
            return OK, None
        return UNKNOWN, None
    return OK, None


def _probe_prompt_registry(ctx: ProbeContext) -> str | Recorded:
    """The schema privileges first (the row's grants, as before); with them held, the service's check. A FEATURE_DISABLED
    service is not_configured with its reason (api 1.191); any other refusal of the service is unknown."""
    privileges = _probe_schema_privileges(("CREATE_FUNCTION", "EXECUTE", "MANAGE"))(ctx)
    if privileges != OK:
        return privileges
    status, reason = prompt_service_check(ctx.settings)
    if status == UNKNOWN:
        raise Undecided("the Prompt Registry service couldn't decide")
    return Recorded(status, reason=reason if status in (MISSING, NOT_CONFIGURED) else None)


# FX-17 slice 1 (audit gap 1): the Genie One API preview and the Genie One MCP service are probed now, run-free, as the app's
# service principal, and never send an ask. They're config-sourced, so a missing one blocks Start. The words say whose access
# was tested; the asking group's own access is confirmed when the run starts.
PREVIEW_OFF = "preview_off"
FORBIDDEN = "forbidden"
TOOLS_MISSING = "tools_missing"
_RUN_FREE_TESTED = ("Tested as the app's service principal, with no ask sent; the asking group's own access is confirmed "
                    "when the run starts.")
RUN_FREE_WORDS: dict[tuple[str, str], str] = {
    ("eval_identity.genie_one_api.preview", PREVIEW_OFF): (
        "The workspace's Genie One API preview is off, so history clearing can't run and a run stops before its first "
        "question. Turn the preview on under Settings → Previews. Or an admin can set clear_history to false for this "
        "deployment's runs (the existing opt-out): earlier chats are then not cleared, so a run can read them "
        "(contamination risk). " + _RUN_FREE_TESTED),
    ("eval_identity.genie_one_api.preview", FORBIDDEN): (
        "The app's service principal can't read the Genie One conversations. " + _RUN_FREE_TESTED),
    ("eval_identity.genie_one_mcp.access", FORBIDDEN): (
        "The Genie One MCP service refuses the app's service principal. " + _RUN_FREE_TESTED),
    ("eval_identity.genie_one_mcp.access", TOOLS_MISSING): (
        "The Genie One MCP service doesn't list its Genie One tools for the app's service principal. " + _RUN_FREE_TESTED),
}


def _probe_genie_one_api_preview(ctx: ProbeContext) -> str | Recorded:
    """The listing history clearing makes, with its one classifier (the engine's listing_check). Its reason
    travels with an unknown status, so Setup never shows a bare null."""
    if ctx.ws is None:
        raise Undecided("no app service principal client")
    from genie_one_eval.targets.genie_one_api import listing_check

    try:
        status, reason = listing_check(ctx.ws)
    except Exception as exc:  # noqa: BLE001 -- no client, no config: the failure's class, never its text
        return Recorded(UNKNOWN, reason=f"unexpected:{type(exc).__name__}")
    if status == "ok":
        return OK
    if status == "missing":
        return Recorded(MISSING, reason=reason)
    return Recorded(UNKNOWN, reason=reason)


def _probe_genie_one_mcp(ctx: ProbeContext) -> str | Recorded:
    """The engine's read-only MCP probe as the app's service principal: initialize, then tools/list, never an ask. ok when
    the four Genie One tools are listed; missing on a 401 or 403 (forbidden) or on an absent tool (tools_missing); else
    unknown."""
    if ctx.ws is None:
        raise Undecided("no app service principal client")
    from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget

    result = GenieOneMcpTarget.from_workspace_client(ctx.ws).probe(run_id="-")
    status = result.get("status")
    if status == "ok":
        return OK
    if status == "missing":
        return Recorded(MISSING, reason=FORBIDDEN if result.get("http_status") in (401, 403) else TOOLS_MISSING)
    raise Undecided("the Genie One MCP probe couldn't decide")


# FX-17 slice 2 (audit gap 2): the app's Act-as on the deployment's default asking group, and the user authorization scopes.
# Both are deployment facts, read as the app's service principal; the 60 s cache applies.
ACT_AS_DEFAULT_GRANT = "eval_identity.app_sp.act_as_default"
USER_SCOPES_GRANT = "user_authorization.scopes"
NOT_APPLICABLE = "not_applicable"
# The user API scopes the code needs: Chat (genie, the Genie API's scope; SC-1 retired dashboards.genie) and Run these grants as me (sql).
OBO_REQUIRED_SCOPES: tuple[str, ...] = ("genie", "sql")


def _probe_act_as_default(ctx: ProbeContext) -> str | Recorded:
    """The app's Act-as on the default asking group, read the way the scope's Access check reads a group's: the one
    function over the newest asking runs (asking.app_can_act_from). not_applicable with no default group; unknown
    before any submit of that group."""
    from backend.services import genie_one_eval_default_group as default_group

    group = (default_group.group(ctx.settings) or "").strip()
    if not group:
        return Recorded(NOT_APPLICABLE)
    from backend.services import genie_one_eval_asking as asking

    configs = store.recent_run_configs(ctx.settings, None, limit=200) if ctx.settings.configured else []
    status = asking.app_can_act_from(asking.asking_runs(configs), group)
    if status == "ok":
        return OK
    if status == "missing":
        return Recorded(MISSING, objects=(group,))
    raise Undecided("no submit of the default asking group to read the app's Act-as from")


def _act_as_words(objects: tuple[str, ...], app_id: str) -> str:
    return (f"The app's service principal can't act as {objects[0]}, the default asking group: its newest submit was "
            "refused. Choose a group it can act as on the scope's Access step; a run asks as its group.")


def _probe_user_scopes(ctx: ProbeContext) -> str | Recorded:
    """The app's declared user API scopes (the Apps API's user_api_scopes, as the app's service principal). Missing names
    the scopes the code needs and the app doesn't declare. Unknown when the app or its declaration can't be read."""
    import os

    app_name = os.environ.get("DATABRICKS_APP_NAME", "").strip()
    if not app_name or ctx.ws is None:
        raise Undecided("the app's name or its client is unknown")
    try:
        declared = set(getattr(ctx.ws.apps.get(app_name), "user_api_scopes", None) or [])
    except Exception:  # noqa: BLE001 -- an unreadable declaration is unknown, never missing
        raise Undecided("the app's declared scopes can't be read") from None
    missing = tuple(scope for scope in OBO_REQUIRED_SCOPES if scope not in declared)
    return Recorded(MISSING, objects=missing) if missing else OK


def _user_scopes_words(objects: tuple[str, ...], app_id: str) -> str:
    return (f"The app doesn't declare {', '.join(objects)} in its user API scopes. Chat needs genie, and Run these "
            "grants as me needs sql (ADR-119). Declare them in the app's user_api_scopes and deploy the app again; "
            "Chat and the grants stay off until then.")


# FX-17 slice 3 (audit gap 2): Lakebase, for Chat's drafts, and the AI Gateway route. Both are optional: neither blocks Start.
LAKEBASE_GRANT = "app_sp.lakebase.pool"
AI_GATEWAY_GRANT = "app_sp.ai_gateway.route"


def _probe_lakebase(ctx: ProbeContext) -> str | Recorded:
    """The app's Lakebase pool, from its own state: ok when connected. No network read."""
    from backend.services import lakebase

    return OK if lakebase.connected_pool() is not None else MISSING


def _probe_ai_gateway(ctx: ProbeContext) -> str | Recorded:
    """No probe : the row states the configured LLM route. A route is always configured (the gateway
    by default), so the row is ok; the words say what the configured route is. Never blocks Start."""
    from backend.services.llm_route import get_llm_route

    get_llm_route()  # the same choice the LLM client makes; an unknown value is already warned about there
    return OK


def _ai_gateway_words(settings: EvalSettings, app_id: str) -> str:
    """The words for the configured LLM route, from the same function the LLM client chooses with."""
    from backend.services.llm_route import LLMRoute, get_llm_route

    if get_llm_route() is LLMRoute.CLASSIC:
        return ("LLM calls use the classic serving endpoints (GENIE_LLM_ROUTE classic). The AI Gateway isn't used, so its "
                "request tags and usage aren't recorded. Set GENIE_LLM_ROUTE to gateway to route calls through it.")
    return ("LLM calls go through the AI Gateway (the default route). If the gateway fails, that call fails with its own "
            "error. Set GENIE_LLM_ROUTE to classic to use the serving endpoints instead.")


def start_refusal_words(checklist: list[GrantStatus], missing: list[str]) -> str | None:
    """A refused start's words for the code row: the fix itself, not the row's ID, when that row is missing."""
    for status in checklist:
        if status.id == CODE_READ_GRANT and status.id in missing:
            return status.grant_sql
    return None


# FD-16 slice 4: each row's feature stage, mirrored from the contract's x-stage (info.x-grant-ids): the one table is the
# contract, and a test holds this copy to it. A row the audit names no stage for is absent here, never guessed.
STAGES: dict[str, str] = {
    "eval_identity.genie_one_api.preview": "beta",
    "app_sp.trace_store.write": "beta",
    "app_sp.trace_tables.read_write": "beta",
    "app_sp.trace_table.select": "beta",
    "app_sp.domains_api.read": "beta",
    "eval_identity.app_sp.act_as_default": "public_preview",
    "user_authorization.scopes": "public_preview",
    "app_sp.system_access_audit.select": "public_preview",
    "app_sp.engine_schema.prompt_registry": "public_preview",
    "eval_identity.genie_one_mcp.access": "ga",
    "app_sp.sql_warehouse.can_use": "ga",
    "app_sp.job.can_manage": "ga",
    "app_sp.catalog.use_catalog": "ga",
    "app_sp.engine_schema.read_write": "ga",
    "app_sp.engine_schema.create_volume": "ga",
    "app_sp.engine_volumes.read_write": "ga",
    "app_sp.system_catalog.use_catalog": "ga",
    "app_sp.system_ai_gateway_usage.select": "ga",
    "app_sp.system_query_history.select": "ga",
    "app_sp.system_billing.select": "ga",
    "app_sp.system_table_lineage.select": "ga",
    "app_sp.scope_catalog.browse": "ga",
    "app_sp.table_tags.select": "ga",
}
# The words for a stage the server shows; GA shows no label.
STAGE_LABELS: dict[str, str] = {"beta": "Beta", "public_preview": "Public Preview"}


GRANTS: tuple[GrantSpec, ...] = (
    GrantSpec(
        id="app_sp.catalog.use_catalog", identity="app_sp", privilege="USE CATALOG",
        required=True, needed_for=("every run",),
        object=_catalog,
        grant_sql=_uc_grant("USE CATALOG", lambda s: f"CATALOG `{_catalog(s)}`"),
        probe=_probe_catalog_get(""),
        securable=("catalog", "<catalog>"), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.engine_schema.read_write", identity="app_sp",
        privilege="USE SCHEMA, CREATE TABLE, SELECT, MODIFY",
        required=True, needed_for=("writing run tables", "reading results"),
        object=_schema,
        grant_sql=_uc_grant("USE SCHEMA, CREATE TABLE, SELECT, MODIFY",
                            lambda s: f"SCHEMA {_schema_sql(s)}"),
        probe=_probe_schema_privileges(_SCHEMA_READ_WRITE),
        securable=("schema", "<catalog>.genie_one_eval"), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.engine_schema.create_volume", identity="app_sp", privilege="CREATE VOLUME",
        required=True, needed_for=("creating the question_sets and raw volumes",),
        object=_schema,
        grant_sql=_uc_grant("CREATE VOLUME", lambda s: f"SCHEMA {_schema_sql(s)}"),
        probe=_probe_schema_privileges(("CREATE_VOLUME",)),
        securable=("schema", "<catalog>.genie_one_eval"), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.engine_volumes.read_write", identity="app_sp",
        privilege="READ VOLUME, WRITE VOLUME",
        required=True, needed_for=("reading question sets", "writing raw payloads"),
        object=lambda s: f"volumes in {_schema(s)}",
        grant_sql=_uc_grant("READ VOLUME, WRITE VOLUME", lambda s: f"SCHEMA {_schema_sql(s)}"),
        probe=_probe_volumes,
        securable=("volumes", "<catalog>.genie_one_eval"), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.sql_warehouse.can_use", identity="app_sp", privilege="CAN_USE",
        required=True, needed_for=("reference SQL", "Delta writes", "reading results"),
        object=lambda s: "SQL warehouse",
        grant_sql=lambda s, a: (
            "Give the app service principal Can use on the SQL warehouse: add it as the "
            "app's sql-warehouse resource."),
        probe=_probe_warehouse,
        securable=("sql_warehouse", ""), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.job.can_manage", identity="app_sp", privilege="CAN_MANAGE",
        required=True, needed_for=("starting a run",),
        object=lambda s: f"job {JOB_NAME}",
        grant_sql=lambda s, a: (
            f"Give the app service principal Can manage on job {JOB_NAME}; both installers "
            "set it after deploying the job. If the job can't start a run, check that it runs on serverless compute."),
        probe=_probe_job,
        securable=("job", JOB_NAME), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="app_sp.system_catalog.use_catalog", identity="app_sp", privilege="USE CATALOG",
        required=False, needed_for=("system table joins",),  # No milestone code
        object=lambda s: "system",
        grant_sql=_uc_grant("USE CATALOG", lambda s: "CATALOG system"),
        probe=_probe_catalog_get("system"),
        securable=("catalog", "system"), table=_APP_SP_TABLE,
    ),
    GrantSpec(
        id="eval_identity.genie_one_mcp.access", identity="app_sp", privilege="workspace access",
        required=True, needed_for=("asking Genie One",),
        object=lambda s: "Genie One MCP service",
        grant_sql=lambda s, a: UNKNOWN_INSTRUCTION,
        probe=_probe_genie_one_mcp,  # Run-free, as the app's service principal; config-sourced, so it blocks Start
        securable=("service", "Genie One MCP"), table=_EVAL_TABLE,
    ),
    # Prepare's clearing record, from the newest run that tried.
    GrantSpec(
        id="eval_identity.genie_one_api.preview", identity="app_sp", privilege="preview on",
        required=True, needed_for=("clearing history before each run",),
        object=lambda s: "Workspace preview Genie One API (Beta)",
        grant_sql=lambda s, a: (
            'No grant: a workspace admin turns on the preview "Genie One API" under Previews.'),
        probe=_probe_genie_one_api_preview,  # Run-free, as the app's service principal; config-sourced
        securable=("preview", "Genie One API"), table=_EVAL_TABLE,
        milestone="M2",
    ),
    # api 1.12: the rows, shown only when is installed, in x-grant-ids order.
    # api 1.191: the trace table is the primary source of the turn and its tool calls; these
    # rows are its fallback, and say so. They ingest late, so a later grade completes their join (observation 1.32).
    _system_table_spec(
        "app_sp.system_access_audit.select", ("system.access.audit",), "USE SCHEMA, SELECT",
        "Genie One's tool calls when the trace table is off or hasn't delivered the turn (the fallback; it ingests "
        "late, so a later run's grade fills them in); Pages, hand-offs and change signals"),
    _system_table_spec(
        "app_sp.system_ai_gateway_usage.select", ("system.ai_gateway.usage",),
        "USE SCHEMA, SELECT", "the tool calls' latency and status when the trace table is off (the fallback); Genie "
        "usage cost"),
    _system_table_spec(
        "app_sp.system_query_history.select", ("system.query.history",), "USE SCHEMA, SELECT",
        "matching a hand-off's SQL to warehouse statements"),
    _system_table_spec(
        "app_sp.system_billing.select", ("system.billing.usage", "system.billing.list_prices"),
        "USE SCHEMA, SELECT", "cost per run"),
    _system_table_spec(
        "app_sp.system_table_lineage.select", ("system.access.table_lineage",), "SELECT",
        "the tables Genie One's SQL read (observed path)"),
    # api 1.161: the unified trace table G1E_TRACE_TABLE names. Empty is off: nothing is probed.
    GrantSpec(
        id=TRACE_TABLE_GRANT, identity="app_sp", privilege="USE CATALOG, USE SCHEMA, SELECT",
        # api 1.191: the primary source; the system tables are used until it is set
        required=False, needed_for=("Genie One's turn, tool calls, SQL attempts and hand-offs for each ask (the primary "
                                    "source; without it the system tables are used, and they fill in later)",),
        object=lambda s: _trace_reads(s) or TRACE_TABLE_UNSET,
        grant_sql=lambda s, a: _trace_table_sql(s, a),
        probe=_probe_trace_table,
        securable=("table", "<trace table>"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    GrantSpec(
        id="app_sp.experiment_folder.can_manage", identity="app_sp", privilege="CAN_MANAGE",
        required=False, needed_for=("one MLflow experiment per scope",),
        object=lambda s: s.experiment_folder or "<experiment-folder>",
        grant_sql=lambda s, a: (
            f"Give the app service principal Can manage on folder "
            f"{s.experiment_folder or '<experiment-folder>'}; the notebook installer sets it."),
        probe=_probe_experiment_folder,
        securable=("folder", "<experiment-folder>"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # api 1.134: whether an answer's trace can be saved at all (dev's storage egress).
    GrantSpec(
        id="app_sp.trace_store.write", identity="app_sp", privilege="write and read a trace",
        required=False, needed_for=("answer traces can be saved",),
        object=lambda s: TRACE_STORE_OBJECT,
        grant_sql=lambda s, a: TRACE_STORE_INSTRUCTION,
        probe=_probe_trace_store,
        # W69 (api 1.189): its own 20 s, defined once by the probe; it reads no other row's status.
        bound=_trace_store_bound, starts_first=True,
        securable=("trace_store", TRACE_STORE_OBJECT), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # api 1.136: MLflow's trace tables in the engine schema, after the probe
    # that binds the chat experiment (so the tables exist).
    GrantSpec(
        id="app_sp.trace_tables.read_write", identity="app_sp", privilege="MODIFY, SELECT",
        #: Setup's sentence names what is lost, and a run's traces are written with this grant
        required=False, needed_for=("a Right or Wrong on an answer", "the AI checks on evaluation runs"),
        object=_trace_tables_object,
        grant_sql=lambda s, a: _trace_tables_sql(s, a or APP_SP_PLACEHOLDER),
        probe=_probe_app_trace_tables,
        securable=("table", "<catalog>.genie_one_eval.g1e_trace_otel_*"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    GrantSpec(
        id="app_sp.scope_catalog.browse", identity="app_sp", privilege="BROWSE",
        required=False, needed_for=("finding expected and defining assets",),
        object=lambda s: "<scope-catalog>",
        grant_sql=lambda s, a: (
            f"GRANT BROWSE ON CATALOG `<scope-catalog>` TO `{a or APP_SP_PLACEHOLDER}`;"),
        probe=_probe_no_asset,
        securable=("catalog", "<scope-catalog>"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    _system_table_spec(
        "app_sp.table_tags.select", ("system.information_schema.table_tags",),
        "none beyond catalog access", "domain containment from governed tags",
        sql="No grant beyond catalog access: the app service principal reads the tags of "
            "tables it can see."),
    GrantSpec(
        id="app_sp.domains_api.read", identity="app_sp", privilege="domain read",
        required=False, needed_for=("domain descriptions in recommendations and the maps",),
        object=lambda s: "Domains API",
        grant_sql=lambda s, a: DOMAINS_GRANT_STEPS.format(app=a or "the app's service principal"),
        probe=_probe_domains,
        securable=("api", "Domains API"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    GrantSpec(
        id="app_sp.effective_permissions.read_metadata", identity="app_sp",
        privilege="READ METADATA",
        required=False, needed_for=('telling "hidden from this identity" from "missing"',),
        object=lambda s: "checked assets",
        grant_sql=lambda s, a: (
            f"GRANT READ METADATA ON CATALOG `<scope-catalog>` TO `{a or APP_SP_PLACEHOLDER}`;"),
        probe=_probe_no_asset,
        securable=("catalog", "<scope-catalog>"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # Prepare's EXPLAIN preflight, read from the newest run.
    GrantSpec(
        id="app_sp.reference_data.select", identity="app_sp",
        privilege="USE CATALOG, USE SCHEMA, SELECT",
        required=False, needed_for=("the row check (reference queries)",),
        object=lambda s: REFERENCE_OBJECT,
        grant_sql=lambda s, a: _reference_grant_sql((), a),
        probe=_probe_recorded_reference_data,
        securable=("reference_data", ""), table=_APP_SP_TABLE, source="run",
        objects_sql=_reference_grant_sql, milestone="M2",
    ),
    # W75 (api): grade reads the asking group's hand-off as the app service principal,
    # which the Genie API allows only with CAN MANAGE on the space; read from the newest run's record (grade writes it).
    GrantSpec(
        id="app_sp.genie_agents.can_manage", identity="app_sp", privilege="CAN_MANAGE",
        required=False, needed_for=("grading a hand-off's answer (the row check on a question Genie One handed off)",),
        object=lambda s: "the Genie Agents a run's hand-offs reach",
        grant_sql=lambda s, a: _handoff_grant_words((), a),
        probe=_probe_recorded_handoff_access,
        securable=("genie_agent", ""), table=_APP_SP_TABLE, source="run",
        objects_sql=_handoff_grant_words, milestone="M2", m2_gate=True,
    ),
    # api 1.20: the engine's prompts live in the schema's Prompt Registry, which refuses
    # every call, a read included, without MANAGE. PR-1: optional, never blocking. Missing, the
    # AI checks and the generate run send the package's pinned text (status off); no start is refused for it.
    GrantSpec(
        id="app_sp.engine_schema.prompt_registry", identity="app_sp", privilege="CREATE FUNCTION, EXECUTE, MANAGE",
        required=False, needed_for=("seeing the app's prompts in MLflow",),
        object=_schema,
        grant_sql=_uc_grant("CREATE FUNCTION, EXECUTE, MANAGE", lambda s: f"SCHEMA {_schema_sql(s)}"),
        probe=_probe_prompt_registry,  # The privileges, and the service's own check (FEATURE_DISABLED is missing)
        securable=("schema", "<catalog>.genie_one_eval"), table=_APP_SP_TABLE,
        milestone="M3-G", m2_gate=True,
    ),
    # the asking group reads the job's notebook folder (contract x-grant-ids, permissions.md).
    GrantSpec(
        id=CODE_READ_GRANT, identity="asking_group", privilege="CAN READ",
        required=True, needed_for=("the asking run's notebook",),
        object=lambda s: "the job's code folder",
        grant_sql=lambda s, a: "Give the group users CAN READ on the job's code folder, the folder of its notebooks.",
        probe=_probe_code_read, objects_sql=_code_read_words,
        securable=("code_folder", ""), table=_ASKING_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # FX-17 slice 2 (audit gap 2): the app's Act-as on the default asking group (optional; never blocks Start).
    GrantSpec(
        id=ACT_AS_DEFAULT_GRANT, identity="app_sp", privilege="Act-as",
        required=False, needed_for=("the default asking group's runs",),
        # The probe's words are pinned by the contract's x-grant-ids (openapi eval_identity.app_sp.act_as_default); the
        # default's setting lives in Setup (SU-1 (b)), and the words name it by its starting value's name.
        object=lambda s: "the deployment's default asking group (G1E_DEFAULT_ASK_GROUP)",
        grant_sql=lambda s, a: ("No default asking group is set (G1E_DEFAULT_ASK_GROUP). Choose a group for each scope on "
                                "its Access step; a run asks as that group."),
        probe=_probe_act_as_default, objects_sql=_act_as_words,
        securable=("group", "<default asking group>"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # FX-17 slice 2 (audit gap 2): the app's declared user API scopes, for Chat and Run these grants as me (required).
    GrantSpec(
        id=USER_SCOPES_GRANT, identity="app_sp", privilege="genie, sql",
        required=True, needed_for=("Chat", "Run these grants as me (ADR-119)"),
        object=lambda s: "the app's user API scopes",
        grant_sql=lambda s, a: ("Declare genie and sql in the app's user_api_scopes and deploy the app again."),
        probe=_probe_user_scopes, objects_sql=_user_scopes_words,
        securable=("app", "this app"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    # FX-17 slice 3 (audit gap 2): optional, never blocking. Lakebase is Chat's drafts' store only.
    GrantSpec(
        id=LAKEBASE_GRANT, identity="app_sp", privilege="connected",
        required=False, needed_for=("Chat drafts",),
        object=lambda s: "Lakebase, the app's database",
        grant_sql=lambda s, a: "Lakebase isn't connected. Only Chat drafts need it; runs don't.",
        probe=_probe_lakebase,
        securable=("database", "Lakebase"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
    GrantSpec(
        id=AI_GATEWAY_GRANT, identity="app_sp", privilege="query the gateway",
        required=False, needed_for=("the AI checks",),
        object=lambda s: "the AI Gateway route",
        grant_sql=_ai_gateway_words,
        probe=_probe_ai_gateway,
        securable=("route", "AI Gateway"), table=_APP_SP_TABLE,
        milestone="M2", m2_gate=True,
    ),
)


def app_sp_application_id(ws) -> str:
    """The app SP's application ID (UUID), resolved like Auto-Optimize's; "" if unresolved."""
    app_id = getattr(ws.config, "client_id", None) or os.getenv("DATABRICKS_CLIENT_ID", "")
    if not app_id:
        try:
            app_id = getattr(ws.current_user.me(), "application_id", "") or ""
        except Exception as exc:  # noqa: BLE001 - grant SQL falls back to a placeholder
            logger.info("Could not resolve the app SP application ID (%s)", type(exc).__name__)
            app_id = ""
    return app_id if is_application_id(app_id) else ""


def _run_probe(spec: GrantSpec, ctx: ProbeContext) -> Recorded:
    try:
        result = spec.probe(ctx)
    except Exception as exc:  # noqa: BLE001 - a probe that errors is unknown, never ok
        logger.info("Grant probe %s couldn't decide (%s)", spec.id, type(exc).__name__)
        return Recorded(UNKNOWN)
    if not isinstance(result, Recorded):
        result = Recorded(result)
    # Not_yet_observed belongs to the asking group's rows, replaced the eval_sp rows); api 1.161
    #: not_configured belongs to the trace-table row, an optional setting left empty.
    allowed = (OK, MISSING, UNKNOWN, "not_yet_observed") if spec.identity == "asking_group" else (OK, MISSING, UNKNOWN)
    if spec.id == ACT_AS_DEFAULT_GRANT:  # FX-17 slice 2: not_applicable with no default group
        allowed = (*allowed, NOT_APPLICABLE)
    if spec.id in (TRACE_TABLE_GRANT, PROMPT_REGISTRY_ROW):  # api 1.191: the registry's preview off too
        allowed = (*allowed, NOT_CONFIGURED)
    if result.status not in allowed:
        return Recorded(UNKNOWN, result.run_id, result.at)
    return result


def shown_specs(settings: EvalSettings, installed: bool | None) -> list[GrantSpec]:
    """The rows GET /config lists (api 1.12 x-grant-ids): M2-gated rows only when is
    installed, scope rows only with a scope set."""
    return [s for s in GRANTS
            if (installed is True or not s.m2_gate)
            and s.not_used_why is None]  # A row the contract marks x-not-used is never listed


def not_used(settings: EvalSettings, checklist: list[GrantStatus], installed: bool | None) -> list[NotUsedCheck]:
    """api 1.25: every row ``checklist`` doesn't list, and why. Read from the listed rows and the
    install state they were probed with, not probed again, so the two always split GRANTS."""
    listed = {g.id for g in checklist}
    out = []
    for spec in GRANTS:
        if spec.id in listed:
            continue
        if spec.m2_gate and installed is not True:
            why = "m2_not_installed" if installed is False else "install_unknown"
        elif spec.not_used_why is not None:
            why = spec.not_used_why  # api 1.146: e.g. runs_trace_as_app, on an install that has M2
        else:
            continue  # shown_specs leaves out no other row
        out.append(NotUsedCheck(id=spec.id, needed_for=list(spec.needed_for), why=why))
    return out


def probe_grants(settings: EvalSettings) -> list[GrantStatus]:
    """``probe_with_install_state``'s checklist."""
    return probe_with_install_state(settings)[0]


def start_checklist(settings: EvalSettings) -> list[GrantStatus]:
    """A start's own fresh check: the required rows only, probed now and never cached. A start refuses on the
    required rows alone (missing_required, start_refusal_words), so the optional rows' probes (the system tables, the
    optional reads) aren't run before it. The rows a probe depends on are required, so every probe still has its input."""
    return probe_with_install_state(settings, required_only=True)[0]


# Every probe runs at once, each bounded from its start. A probe past its bound is unknown with reason
# probe_timed_out (GrantStatus.reason), never ok: its thread may still finish, but its answer is never read. The table
# probes read the SQL warehouse row's result this pass (_limit_zero), so that row's probe runs first and the rest after
# it. W69 (api 1.189): the bound is the row's own (GrantSpec.bound, its x-probe's), else PROBE_TIMEOUT_S; a row that
# reads no other row's status (starts_first) starts with the warehouse row's, so its bound runs from the check's start.
PROBE_TIMEOUT_S = 10.0
PROBE_TIMED_OUT = "probe_timed_out"
PROBED_FIRST = ("app_sp.sql_warehouse.can_use",)


def bound_of(spec: GrantSpec) -> float:
    """W69 (api 1.189): a row's probe bound: its own (its x-probe's), else the checklist's PROBE_TIMEOUT_S."""
    return spec.bound() if spec.bound is not None else PROBE_TIMEOUT_S


def _started(pool: ThreadPoolExecutor, specs: list[GrantSpec], ctx: ProbeContext) -> dict[str, tuple]:
    """Each spec's probe, started now, with its deadline: now plus its own bound."""
    now = time.monotonic()
    return {spec.id: (pool.submit(_run_probe, spec, ctx), now + bound_of(spec)) for spec in specs}


def _collected(started: dict[str, tuple]) -> dict[str, Recorded]:
    """Each started probe's answer by its deadline; past it, unknown with reason probe_timed_out (never read later)."""
    out: dict[str, Recorded] = {}
    for grant_id, (future, deadline) in started.items():
        try:
            out[grant_id] = future.result(timeout=max(0.0, deadline - time.monotonic()))
        except FutureTimeout:
            logger.info("Grant probe %s didn't answer in time", grant_id)
            out[grant_id] = Recorded(UNKNOWN, reason=PROBE_TIMED_OUT)
    return out


def _probe_all(specs: list[GrantSpec], ctx: ProbeContext) -> dict[str, Recorded]:
    """The probes of ``specs`` by grant ID, each bounded by its own bound from when it starts (bound_of). The warehouse
    row's probe and the rows that read no other row's status (starts_first) start at once; the warehouse row's status
    is put in ``ctx.results`` when it answers, then the rest start, so a table probe reads it."""
    first = [s for s in specs if s.id in PROBED_FIRST]
    early = [s for s in specs if s.starts_first and s.id not in PROBED_FIRST]
    rest = [s for s in specs if s not in first and s not in early]
    if not specs:
        return {}
    pool = ThreadPoolExecutor(max_workers=len(specs), thread_name_prefix="g1e-probe")
    try:
        going = _started(pool, early, ctx)
        out = _collected(_started(pool, first, ctx))
        for grant_id, result in out.items():
            ctx.results[grant_id] = result.status
        going.update(_started(pool, rest, ctx))
        out.update(_collected(going))
        return out
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def probe_row(settings: EvalSettings, grant_id: str) -> GrantStatus | None:
    """TS-1 (api 1.194): one Setup row probed now (with the rows its probe reads first), as GET /config would show it;
    None when the row isn't shown. The checklist's cache is cleared, so the next GET /config probes afresh."""
    clear_cache()
    rows, _ = probe_with_install_state(settings, only=(grant_id,))
    return next((r for r in rows if r.id == grant_id), None)


def probe_with_install_state(settings: EvalSettings, *, required_only: bool = False,
                             only: tuple[str, ...] | None = None) -> tuple[list[GrantStatus], bool | None]:
    """Run the probe of every row GET /config shows, now, as the app SP, with whether is
    installed (``m2_installed``). ``required_only``: the required rows alone (start_checklist). ``only``: those
    rows and the ones probed first, whose results they read. Never raises: GET /config has no 502."""
    try:
        ws = get_service_principal_client()
        app_id = app_sp_application_id(ws)
    except Exception as exc:  # noqa: BLE001 - every probe then reports unknown
        logger.warning("No app SP client for the grant probes (%s)", type(exc).__name__)
        ws, app_id = None, ""
    ctx = ProbeContext(settings=settings, ws=ws, app_id=app_id)
    installed = m2_installed(ctx)
    checklist = []
    specs = [s for s in shown_specs(settings, installed) if not (required_only and not s.required)]
    if only is not None:
        specs = [s for s in specs if s.id in only or s.id in PROBED_FIRST]
    probed = _probe_all(specs, ctx)  # At once, each bounded; the checklist keeps the rows' order
    for spec in specs:
        result = probed[spec.id]
        from_run = spec.source == "run"
        named = result.status == MISSING and bool(result.objects) and spec.objects_sql is not None
        if result.reason == PROMPT_REGISTRY_FEATURE_DISABLED:  # api 1.191: not_configured (the preview off)
            grant_sql = PROMPT_REGISTRY_OFF_WORDS  # The preview is off; no grant fixes it
        elif result.status == MISSING and (spec.id, result.reason or "") in RUN_FREE_WORDS:
            grant_sql = RUN_FREE_WORDS[(spec.id, result.reason or "")]  # The words say whose access was tested
        elif named:
            grant_sql = spec.objects_sql(result.objects, ctx.app_id)
        else:
            grant_sql = spec.grant_sql(settings, ctx.app_id)
        if not ctx.app_id and grant_sql.startswith("GRANT") and APP_SP_PLACEHOLDER in grant_sql:
            grant_sql = f"{REPLACE_APP_SP_COMMENT}\n{grant_sql}"  # What to replace, said once, first
        checklist.append(GrantStatus(
            id=spec.id,
            identity=spec.identity,
            object=", ".join(result.objects) if named else spec.object(settings),
            privilege=spec.privilege,
            status=result.status,
            required=spec.required,
            grant_sql=grant_sql,
            needed_for=list(spec.needed_for),
            source=spec.source,
            recorded_run_id=result.run_id if from_run else None,
            recorded_at=result.at if from_run else None,
            observed_at=result.observed_at,  # api 1.197: set only on the trace row's ok
            domains_readable=result.domains if result.status == OK else None,
            reason=result.reason,
            # FD-16 slice 4: the stage and its label only where the table names one; absent otherwise.
            **({"stage": named, **({"stage_label": STAGE_LABELS[named]} if named in STAGE_LABELS else {})}
               if (named := STAGES.get(spec.id)) else {}),
        ))
    return checklist, installed


# Each entry: (the probe's monotonic start, its wall-clock start in UTC, the checklist, the install state, and
# 's owner sources, api 1.70 owner_sources, read once in the probe so a cached /config reads nothing).
_cache: dict[EvalSettings, tuple[float, datetime, list[GrantStatus], bool | None, list]] = {}
_cache_lock = threading.Lock()
_probing: dict[EvalSettings, threading.Event] = {}
_generation = [0]
_WAIT_FOR_PROBE_S = 90.0


def _owner_sources_now(settings: EvalSettings) -> list:
    """The owner sources, one read of the Owners setting; never raises."""
    from backend.services import genie_one_eval_owner_entries as owner_entries

    try:
        return owner_entries.owner_sources(settings)
    except Exception as exc:  # noqa: BLE001 - GET /config has no 502; the sources are then left out
        logger.warning("Owner sources not read (%s)", type(exc).__name__)
        return []


def _probe_and_keep(settings: EvalSettings) -> tuple[list[GrantStatus], bool | None, datetime, list]:
    """Probe now and cache the result, dated from the probe's start; a probe that started
    before the cached one, or before clear_cache, never replaces it."""
    with _cache_lock:
        generation = _generation[0]
    started = time.monotonic()
    started_at = datetime.now(UTC)
    grants, installed = probe_with_install_state(settings)
    sources = _owner_sources_now(settings)
    with _cache_lock:
        cached = _cache.get(settings)
        if generation == _generation[0] and (cached is None or started >= cached[0]):
            _cache[settings] = (started, started_at, grants, installed, sources)
    return grants, installed, started_at, sources


def _probe_in_background(settings: EvalSettings) -> None:
    """One probe of ``settings`` at a time in the background; a no-op while one is going."""
    with _cache_lock:
        if settings in _probing:
            return
        done = _probing[settings] = threading.Event()

    def probe() -> None:
        try:
            _probe_and_keep(settings)
        except Exception as exc:  # noqa: BLE001 - the cache stays as it was
            logger.warning("Background grant probe failed (%s)", type(exc).__name__)
        finally:
            with _cache_lock:
                if _probing.get(settings) is done:
                    del _probing[settings]
            done.set()

    threading.Thread(target=probe, name="g1e-grants", daemon=True).start()


def check_setup_full(
    settings: EvalSettings, *, refresh: bool = False,
) -> tuple[list[GrantStatus], bool | None, datetime, list]:
    """``check_setup_dated``'s three and, the owner sources read with that probe (api 1.70)."""
    if not refresh:
        with _cache_lock:
            cached = _cache.get(settings)
            going = _probing.get(settings)
        age = time.monotonic() - cached[0] if cached else None
        if cached and age < STALE_MAX_S:
            if age >= CACHE_TTL_S:
                _probe_in_background(settings)
            return [g.model_copy() for g in cached[2]], cached[3], cached[1], list(cached[4])
        if going is not None and going.wait(_WAIT_FOR_PROBE_S):
            with _cache_lock:
                cached = _cache.get(settings)
            if cached and time.monotonic() - cached[0] < STALE_MAX_S:
                return [g.model_copy() for g in cached[2]], cached[3], cached[1], list(cached[4])
    grants, installed, started_at, sources = _probe_and_keep(settings)
    return [g.model_copy() for g in grants], installed, started_at, list(sources)


def check_setup_dated(
    settings: EvalSettings, *, refresh: bool = False,
) -> tuple[list[GrantStatus], bool | None, datetime]:
    """The checklist, the install state it was probed with, and when that probe started (UTC). Unless
    ``refresh``: fresh (CACHE_TTL_S), from the cache; up to STALE_MAX_S old, from the cache while one
    background probe replaces it; else after the probe already going, if one is, or a probe now. The time
    always belongs to the checklist returned with it (api 1.54)."""
    grants, installed, started_at, _ = check_setup_full(settings, refresh=refresh)
    return grants, installed, started_at


def check_setup(settings: EvalSettings, *, refresh: bool = False) -> tuple[list[GrantStatus], bool | None]:
    """The checklist and the install state it was probed with (``check_setup_dated`` without the time)."""
    grants, installed, _ = check_setup_dated(settings, refresh=refresh)
    return grants, installed


def warm(settings: EvalSettings) -> None:
    """At startup: probe once in the background, so the first GET /config needn't wait as long."""
    if settings.enabled and settings.configured:
        _probe_in_background(settings)


def check_grants(settings: EvalSettings, *, refresh: bool = False) -> list[GrantStatus]:
    """The checklist, as ``check_setup`` gives it."""
    return check_setup(settings, refresh=refresh)[0]


def clear_cache() -> None:
    with _cache_lock:
        _cache.clear()
        _probing.clear()
        _generation[0] += 1


def missing_required(grants: list[GrantStatus]) -> list[str]:
    """Required grants ``/config`` probed ``missing``; ``unknown`` doesn't block,
    and neither does a row read from a run's record (``source: run``): ``prepare`` probes
    again and fails the run before any ask (amendment, api 1.6)."""
    return [g.id for g in grants if g.required and g.source == "config" and g.status == MISSING]
