"""The unified trace table setting (api 1.194, uc 1.74 app_settings).

One home: the newest app_settings row, read through genie_one_eval.app_settings, the rule the engine and Setup share.
This module is the backend's only reader and writer of it:
- ``current``: the setting; with no row yet, app.yaml's G1E_TRACE_TABLE is saved once (source app_yaml) and the row
  wins from then on.
- ``reads``: the object the app reads, for Setup's trace table row and its probe.
- ``save``: a person's new value (a new row, never an update), its kind read as the app service principal (a view is
  read as given; a table, or a kind that can't be read, through the filtered view).
- ``statements``: what makes a table's filtered view readable, from the installer's one template.
- ``run_as_me``: those statements run as the admin who asks, logged in grant_runs.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from datetime import UTC, datetime

from genie_one_eval import app_settings as app
from genie_one_eval.store.ddl import APP_SETTINGS

from backend.models import GrantStatement, GrantStatementResult, TraceTableGrantRun, TraceTableSetting, \
    TraceTableStatement
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

CACHE_S = 30.0  # a read is cached briefly (Setup probes it on every check); a save clears it
_cache: dict[tuple[str, str], tuple[float, dict | None]] = {}
_lock = threading.Lock()
APP_YAML = "app.yaml"
INVALID_DETAIL = "Name the trace table as catalog.schema.name (a table, or a view over it), or leave it empty for off."
NO_STATEMENTS_DETAIL = "This trace table setting needs nothing run: it's off, or it names a view the app reads as given."


class TraceSettingRefused(Exception):
    def __init__(self, status: int, code: str, detail: str):
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def _key(settings: EvalSettings) -> tuple[str, str]:
    return settings.catalog or "", settings.schema or ""


def _read_row(settings: EvalSettings) -> dict | None:
    # a read issues no DDL (uc: the backend bootstraps a table it writes before its first write); no table yet is no row
    rows = store._rows_or_empty(settings, app.newest_sql(settings.table(app.TABLE)), {"setting_key": app.TRACE_TABLE})
    return app.newest(rows)


def _insert(settings: EvalSettings, *, value: str | None, reads: str | None, source: str, set_by: str) -> dict:
    row = {"setting_key": app.TRACE_TABLE, "value": value, "reads": reads, "source": source, "set_by": set_by,
           "set_at": datetime.now(UTC)}
    store.ensure_table(settings, APP_SETTINGS)
    store.execute(settings, app.insert_sql(settings.table(app.TABLE)), row)
    clear_cache()
    return row


def current(settings: EvalSettings) -> dict | None:
    """The setting's newest row. With none, app.yaml's starting value is saved once (source app_yaml) and returned;
    None when there is no row and app.yaml is empty. Raises on a failed read (the route's 502)."""
    key = _key(settings)
    with _lock:
        hit = _cache.get(key)
    if hit is not None and time.monotonic() - hit[0] < CACHE_S:
        return hit[1]
    row = _read_row(settings)
    if row is None and settings.trace_table:
        # app.yaml already names what the app reads (the installer wrote the view's name, or a view as given)
        row = _insert(settings, value=settings.trace_table, reads=settings.trace_table, source="app_yaml",
                      set_by=APP_YAML)
    with _lock:
        _cache[key] = (time.monotonic(), row)
    return row


def reads(settings: EvalSettings) -> str | None:
    """The object the app reads (Setup's row and its probe). The row unreadable (no warehouse, a failed read): app.yaml's
    starting value, so Setup still names what it would read."""
    try:
        row = current(settings)
    except Exception as exc:  # noqa: BLE001 - Setup never fails on the setting's read
        logger.info("Trace table setting unread (%s); app.yaml's value stands in", type(exc).__name__)
        return settings.trace_table
    return (row or {}).get("reads") or None


def _is_view(sp, name: str) -> bool:
    """Whether ``name`` is a view, read as the app service principal; False when it can't be read (a table is read
    through the filtered view, as the installer's --update reads it)."""
    try:
        info = sp.tables.get(full_name=name)
    except Exception:  # noqa: BLE001
        return False
    kind = getattr(info, "table_type", None)
    return "VIEW" in str(getattr(kind, "value", kind) or "").upper()


def save(settings: EvalSettings, value: str | None, caller: str, sp) -> dict:
    """A person's new value as a new row. ValueError-shaped refusals are TraceSettingRefused 422."""
    try:
        name = app.valid_name(value)
    except ValueError:
        raise TraceSettingRefused(422, "invalid_trace_table", INVALID_DETAIL) from None
    target = app.reads_for(name, settings.catalog or "", settings.schema or "",
                           is_view=bool(name) and _is_view(sp, name))
    return _insert(settings, value=name, reads=target, source="app", set_by=caller)


def _plan(settings: EvalSettings, row: dict | None, app_sp: str, admin: str):
    value = (row or {}).get("value")
    if not value or (row or {}).get("reads") == value:  # off, or a view read as given: nothing to build
        return None
    return app.trace_view_plan(value, settings.catalog or "", settings.schema or "", app_sp or "<app-sp>",
                               admin or "<admin>")


def statements(settings: EvalSettings, row: dict | None, app_sp: str, admin: str) -> list[TraceTableStatement]:
    """The table's filtered view and its grants, from the installer's one template (genie_one_eval.app_settings)."""
    plan = _plan(settings, row, app_sp, admin)
    if plan is None:
        return []
    return [TraceTableStatement(id=app.statement_id(kind, sql), kind=kind, sql=sql)
            for kind, sql in app.plan_statements(plan)]


def view(row: dict | None, *, check=None, shown: list[TraceTableStatement] | None = None) -> TraceTableSetting:
    """The API's TraceTableSetting for a row (None: no setting and app.yaml empty)."""
    if row is None:
        return TraceTableSetting(trace_table=None, reads=None, source="none", set_by=None, set_at=None,
                                 statements=shown or [], check=check)
    at = row.get("set_at")
    return TraceTableSetting(trace_table=row.get("value"), reads=row.get("reads"), source=row.get("source") or "app",
                             set_by=row.get("set_by"), set_at=store.as_datetime(at) if at else None,
                             statements=shown or [], check=check)


def run_as_me(settings: EvalSettings, statement_ids: list[str], caller: str, app_sp: str, user) -> tuple:
    """for the trace table: the setting's own statements the IDs name, re-generated here, each run alone as the
    caller (``user``, the caller's own client); logged in grant_runs as the app service principal. Returns (run_id,
    run_at, logged, results). TraceSettingRefused: 409 when nothing needs running, 422 for an ID the app didn't make."""
    from backend.services import genie_one_eval_grant_runs as grant_runs

    row = current(settings)
    generated = {s.id: s for s in statements(settings, row, app_sp, caller)}
    if not generated:
        raise TraceSettingRefused(409, "nothing_to_run", NO_STATEMENTS_DETAIL)
    wanted = list(dict.fromkeys(statement_ids))
    if any(i not in generated for i in wanted):
        raise TraceSettingRefused(422, "statement_not_generated", grant_runs.STATEMENT_NOT_GENERATED_DETAIL)
    results = []
    for statement_id in wanted:
        s = generated[statement_id]
        try:
            state, message = grant_runs._execute_as_person(user, settings.warehouse_id, s.sql)
        except Exception as exc:  # noqa: BLE001 - one statement's failure never stops the others
            logger.info("Trace table run: the warehouse call failed (%s)", type(exc).__name__)
            results.append(GrantStatementResult(statement_id=s.id, status="failed", reason=grant_runs.REACH_FAILED_TEXT,
                                                ask_owner=None))
            continue
        if state == "SUCCEEDED":
            results.append(GrantStatementResult(statement_id=s.id, status="done", reason=grant_runs.DONE_TEXT,
                                                ask_owner=None))
        elif state != "TIMEOUT" and grant_runs._refused(message):
            results.append(GrantStatementResult(
                statement_id=s.id, status="refused", ask_owner=None,
                reason="You can't run this, so it didn't run. Ask the trace table's owner (or the catalog's) to run it."))
        else:
            text = grant_runs.TIMED_OUT_TEXT if state == "TIMEOUT" else grant_runs.FAILED_TEXT
            results.append(GrantStatementResult(statement_id=s.id, status="failed", reason=text, ask_owner=None))
    run_id, run_at = str(uuid.uuid4()), datetime.now(UTC)
    logged_as = [GrantStatement.model_construct(id=generated[i].id, asset_ref=app.GRANT_RUN_SCOPE,
                                                privilege=generated[i].kind, securable_type="VIEW",
                                                securable=app.view_name(settings.catalog or "", settings.schema or ""),
                                                grantee=app_sp or caller, sql=generated[i].sql) for i in wanted]
    logged = grant_runs._log(settings, run_id, run_at, caller, app.GRANT_RUN_SCOPE, app.GRANT_RUN_SCOPE_VERSION,
                             logged_as, results)
    return run_id, run_at, logged, results


__all__ = ["CACHE_S", "TraceSettingRefused", "TraceTableGrantRun", "clear_cache", "current", "reads", "run_as_me",
           "save", "statements", "view"]
