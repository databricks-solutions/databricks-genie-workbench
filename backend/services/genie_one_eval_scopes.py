"""Scopes, coverage plans and generate runs (WI-M3G-19, F-095).

api 1.18 (brief_invalid, 422; semantics_missing, 409; cell_id_invalid, 422; generate_running, 409;
user_timezone_missing, 422; the engine's brief_call_failed is 502 Upstream), package/scope.yaml, package/benchmark.yaml
1.3 and package/job_params.yaml 1.5 ``generate_job``. The engine decides every shape: its
contract models check a stored JSON column before it's written, and its resolver and planner
build the resolution, readiness and plans. This module stores, reads and starts.

Storage, as the app service principal:
- ``scopes`` is append-only (uc 1.16, "a save writes a new version, never updates a row"):
  create, save, resolve and a plan save each insert one row one version above the latest, only
  while no row holds that version, and read it back. Resolve copies the definition into the new
  version; a plan save copies the definition, resolution and readiness and adds the plan. A row
  is always whole, so the latest row is the scope.
- ``generate_runs`` gets its row, status queued, before ``jobs.run_now``; the job moves it. One
  live (queued or running) run per scope: a start reads the scope's live rows before its insert
  and again after it, and refuses on another live row that isn't stale.

Identity (SPK-30, AC-WI-M3G-02.6): Genie Agents and dashboards are read only with the caller's
own token (``require_obo_workspace_client``, which never falls back to the service principal);
tables, metric views, catalogs, schemas and tags as the service principal.

Nothing here logs or returns an upstream message, a body or a value: a failure leaves as its
class from ``ERROR_CLASSES`` (or ``other``), and the entry points that call out run inside
``genie_one_eval_diagnostics.contained()``.
"""

from __future__ import annotations

import dataclasses
import functools
import hashlib
import json
import logging
import random
import re
import time
import uuid
from collections.abc import Callable, Collection, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from databricks.sdk.errors import ResourceDoesNotExist, TemporarilyUnavailable, TooManyRequests
from genie_one_eval.contracts import benchmark as benchmark_contract
from genie_one_eval.contracts.benchmark import CORRECTION_DRAFT_KEYS
from genie_one_eval.contracts import scope as scope_contract
from genie_one_eval.contracts.run import scope_key
from genie_one_eval.domain_names import domain_name
from genie_one_eval.generate.plan import BRIEF_RULES, REPEATS, without_unread
from genie_one_eval.generate.scope import MATERIALIZATION_PREFIX, is_materialization
from genie_one_eval.generate.semantics_read import read_join_inputs, read_plan_semantics, route_refused_reads
from genie_one_eval.generate.values import VALUES_READ_BUDGET_S, VALUES_READ_PARALLEL
from genie_one_eval.store.ddl import BENCHMARK_ITEMS, GENERATE_PROGRESS, GENERATE_RUNS, SCOPES, Table

from backend.models import (
    AccessBlock,
    AskingGroupRef,
    AssetAccess,
    BenchmarkItem,
    GrantStatement,
    ImportedQuestion,
    BenchmarkVersionInfo,
    CostEstimate,
    CreateScopeRequest,
    GenerateProgress,
    GenerateRun,
    GenerateStarted,
    GenerateSummary,
    Plan,
    Readiness,
    Resolution,
    RunGrant,
    SavePlanRequest,
    Scope,
    ScopeAccess,
    ScopeAssetOption,
    ScopeDefinition,
    ScopeDefinitionInput,
    ScopeResolveResponse,
    ScopeSummary,
    ScopeSummaryActive,
    ScopeSummaryAssetCounts,
    ScopeSummaryCheck,
    ScopeSummaryContains,
    ScopeSummaryDomain,
    ScopeSummaryRun,
    ScopeSummaryScore,
    ScopeVersionRef,
)
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_store as store
from backend.services.auth import (
    bounded_read_client,
    get_service_principal_client,
    require_obo_workspace_client,
)
from backend.services.genie_one_eval_diagnostics import contained
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

# The human's 2026-11-06 batch 1, item 1: 2,000 model calls and 500 asks per generate,
# Proposed, editable per scope by an admin. asset_cap is package/scope.yaml's default.
DEFAULT_COST_CAP: dict[str, int] = {"asks": 500, "model_calls": 2000}
DEFAULT_ASSET_CAP = 500
# scope 1.33 (D1): kinds a new definition never names; a stored one that does stays readable (never refused on read)
NOT_PICKABLE_KINDS = ("genie_agent", "dashboard")

# package/job_params.yaml 1.5 generate_job, mirrored from jobs/run_generate.py REQUIRED and
# OPTIONAL (the job refuses a missing or unknown key, so run_now sends exactly these).
# X.next (ADR-118, ID-5 item 2): no eval_secret_scope; a generate ask runs as the scope's asking group. The engine's
# side of that (the job's declared keys) is lane B28p's; until it drops the key, the declared-keys check refuses.
GENERATE_JOB_KEYS: tuple[str, ...] = (
    "generate_run_id", "catalog", "schema", "scope_id", "scope_version", "plan_version",
    "warehouse_id", "llm_endpoint", "round_trip_endpoint", "experiment_folder",
    "holdout_seed", "holdout_share",
)
HOLDOUT_DEFAULTS: dict[str, str] = {"holdout_seed": "0", "holdout_share": "0.2"}

# package/benchmark.yaml 1.2 §7: the items a version's dataset holds.
RUNNABLE_STATES: tuple[str, ...] = ("qualified", "ambiguity_test")

# The class names a reply, a log line or generate_runs.error may carry, first match wins: the
# generic part of jobs/run_generate.py ERROR_CLASSES, so generate_runs.error stays on its list.
ERROR_CLASSES: tuple[tuple[type[BaseException], str], ...] = (
    (TimeoutError, "TimeoutError"),
    (PermissionError, "PermissionError"),
    (OSError, "OSError"),
    (KeyError, "KeyError"),
    (ValueError, "ValueError"),
    (TypeError, "TypeError"),
    (RuntimeError, "RuntimeError"),
)

ASSET_KINDS: tuple[str, ...] = ("domain", "genie_agent", "metric_view", "table", "view",
                                "dashboard", "catalog", "schema")
# api 1.69: a Page is listed only under domain:<tag_key> (seen in runs), never asked for as a kind; it orders last.
LISTED_KINDS: tuple[str, ...] = (*ASSET_KINDS, "page")
DOMAIN_UNDER = "domain:"  # api 1.69: under=domain:<tag_key>
# engine generate/scope.py TABLE_TYPES, by picker kind.
_TABLE_TYPES: dict[str, tuple[str, ...]] = {
    "metric_view": ("METRIC_VIEW",),
    "view": ("VIEW", "MATERIALIZED_VIEW"),
    "table": ("MANAGED", "EXTERNAL", "STREAMING_TABLE", "FOREIGN", "MANAGED_SHALLOW_CLONE",
              "EXTERNAL_SHALLOW_CLONE", "MANAGED_DEEP_CLONE", "EXTERNAL_DEEP_CLONE"),
}
_KIND_OF_TYPE = {t: kind for kind, types in _TABLE_TYPES.items() for t in types}
_RESOLVABLE_TABLE_TYPES = tuple(t for types in _TABLE_TYPES.values() for t in types)
USER_PAGE_SIZE = 100
USER_PAGE_CAP = 20


def error_class(exc: BaseException) -> str:
    for cls, name in ERROR_CLASSES:
        if isinstance(exc, cls):
            return name
    return "other"


def _contained(fn):
    @functools.wraps(fn)
    def run(*args, **kwargs):
        with contained():
            return fn(*args, **kwargs)
    return run


# ── refusals the router maps to the contract's statuses ──────────────────────────────

class ScopeNotFound(LookupError):
    """No such scope, version, plan, run or benchmark version: 404."""


class StoredRowInvalid(ValueError):
    """A stored row that doesn't read as its contract (two rows at one version, a JSON column
    that doesn't parse, a version that disagrees with its row): 502, fail closed."""


class WriteConflict(RuntimeError):
    """Another writer took the version first, or the row read back isn't the one written."""


class CapChangeForbidden(PermissionError):
    """A caller who isn't a workspace admin set asset_cap or cost_cap to a new value: 403."""


class DefinitionInvalid(ValueError):
    """The engine's contract model refused the body at ``loc`` (422, FastAPI's shape)."""

    def __init__(self, loc: tuple[str, ...], problem: str):
        super().__init__(".".join(loc))
        self.loc = loc
        self.problem = problem


class ScopeRefused(Exception):
    """A contract code: ``status``, ``code``, ``detail`` and the fields the code names. ``rule`` (api 1.213, lane BR2):
    a brief's refusal's rule, for a background proposal's BriefFailure; never in a route's error body."""

    rule: str | None = None

    def __init__(self, status: int, code: str, detail: str, **fields: Any):
        super().__init__(code)
        self.status = status
        self.code = code
        self.detail = detail
        self.fields = {k: v for k, v in fields.items() if v is not None}


class GenerateStartFailed(Exception):
    """run_now failed; the row is marked ``start: <class>``. 502."""

    def __init__(self, cls: str):
        super().__init__(cls)
        self.cls = cls


SCOPE_EMPTY_FIELD = "definition.domains, definition.assets"
NOT_CONFIGURED_DETAIL = "Benchmark generation isn't set up in this deployment"
RUNNING_DETAIL = "A generate run for this scope is already queued or running"
# uc 1.51 (lane B7): a curated save's hold, read by the same check.
CURATING_DETAIL = "A person's corrections to this scope's benchmark are being saved. Start generate again in a moment."
HOLD_KIND = "curate"
OVER_CAP_DETAIL = "This plan's estimate is over the scope's cost cap"
NOT_RESOLVED_DETAIL = "Resolve the scope before planning"
NO_TIMEZONE_DETAIL = "This scope has no time zone to pin its dates to"
PLAN_NEEDS_RECHECK_DETAIL = "The scope changed since this plan was saved: check the plan again"
# api 1.191 (lane GQ5, the human's GQ-5): the refusal's words when an older planner built the plan.
PLANNER_CHANGED_DETAIL = "The planner changed since this plan was made: check the plan and save it again"
RESOLUTION_CHANGED, PLANNER_CHANGED = "resolution_changed", "planner_changed"  # scope 1.46 plan.recheck_reason


def recheck_view(plan: dict) -> dict:
    """scope 1.46 (GQ-5 D1): the stored plan as every read and start reads it: needs_recheck with its reason. A resolve
    that changed the resolution (stored needs_recheck, 1.36) is resolution_changed; else a plan an older planner built
    (the engine's planner_changed, its one rule) is planner_changed. Neither is stored: both are derived here."""
    from genie_one_eval.generate.plan import planner_changed

    if plan.get("needs_recheck"):
        return {**plan, "recheck_reason": RESOLUTION_CHANGED}
    if planner_changed(plan):
        return {**plan, "needs_recheck": True, "recheck_reason": PLANNER_CHANGED}
    return plan


def served_plan(plan: dict | None) -> dict | None:
    """W76: the one rule for the saved plan a scope's reads serve (GET /scopes/{id} and GET /plan): the stored plan as
    recheck_view reads it, except that a stored default plan an older planner built (no person shaped it, GQ-5 D1) is
    no saved plan at all, so both reads agree and the Plan step takes today's default. None: no saved plan."""
    if plan is None:
        return None
    view = recheck_view(plan)
    if view.get("recheck_reason") == PLANNER_CHANGED and view.get("source") == "default":
        return None
    return view

# package/scope.yaml codes from the engine's PlanRefused: status and the response field the
# refusal's detail fills. brief_call_failed has no code in the reply (api 1.17).
_PLAN_CODES: dict[str, tuple[int, str | None]] = {
    "asset_outside_scope": (422, "asset"),
    "filtered_dimension_grouped": (422, "cell_id"),
    "cell_id_invalid": (422, "cell_id"),
    "brief_invalid": (422, None),
    "semantics_missing": (409, "asset"),
    "scope_not_resolved": (409, None),
}


class BriefCallFailed(RuntimeError):
    """The gateway call of POST /plan/brief failed (the engine's brief_call_failed): 502. Lane W20: ``reason`` is why
    (model_failure's code), for a background proposal's BriefFailure."""

    reason: str = "brief_call_failed"


def _plan_refusal(exc) -> Exception:
    """The engine's PlanRefused as the reply's refusal. A code no plan route answers (a stored
    resolution with an error, which resolve never stores) is StoredRowInvalid."""
    code, detail = exc.code, exc.detail
    if code == "brief_call_failed":
        return BriefCallFailed("brief_call_failed")
    if code not in _PLAN_CODES:
        return StoredRowInvalid(code)
    status, field = _PLAN_CODES[code]
    if code == "brief_invalid":
        detail = _brief_part(detail)
    elif detail and not all(_NAME.fullmatch(p) for p in detail.split(", ")):
        detail = None  # an asset the model's answer named that isn't a name
    fields: dict[str, Any] = {}
    if field and detail:
        # asset_outside_scope from a brief names every outside ref, comma-joined; the field
        # takes the first. cell_id_invalid's detail is "<cell_id> stale|repeated".
        fields[field] = detail.split(", ")[0].split(" ")[0]
    refusal = ScopeRefused(status, code, f"{code}: {detail}" if detail else code, **fields)
    rule = getattr(exc, "rule", None)
    refusal.rule = rule if rule in BRIEF_RULES else None  # api 1.213: a fixed code, never the model's text
    return refusal


# api 1.17 brief_invalid: "detail names the part, never the model's text". The engine's parts,
# allow-listed; its "measure <the model's name> on <ref>" keeps the in-scope ref only. Lane BR2 (scope 1.59): a target's
# cell_id, and the cross cell the planner alone proposes.
_BRIEF_PARTS = frozenset({"brief", "not one JSON object with cells", "no cells", "rubric_items",
                          "a cell's fields", "shape or route_type", "time_grain", "target_count",
                          "filters", "no cell left to emit", "a target's cell_id",
                          "cross_asset: the planner proposes it"})
_BRIEF_PART_ON = re.compile(r"(measure|group_by|a filter) .*?on ([A-Za-z0-9_.`-]+)")
# An asset ref or a cell ID, with " stale" or " repeated" after a cell ID.
_NAME = re.compile(r"[A-Za-z0-9_.`-]{1,255}( stale| repeated)?")


def _brief_part(detail: str | None) -> str | None:
    if detail in _BRIEF_PARTS:
        return detail
    m = _BRIEF_PART_ON.fullmatch(detail or "")
    return f"{m[1]} on {m[2]}" if m else None


def _too_large(count: int, cap: int) -> ScopeRefused:
    return ScopeRefused(422, "scope_too_large",
                        f"This scope resolves to {count} assets, over the cap of {cap}. Narrow it.",
                        count=count, cap=cap)


# ── tables ──────────────────────────────────────────────────────────────────────────

def _ensure(settings: EvalSettings, table: Table) -> None:
    """``CREATE TABLE IF NOT EXISTS`` with the engine DDL's columns, before the first write."""
    store.ensure_table(settings, table)


def _columns(table: Table) -> list[str]:
    return [c.name for c in table.columns]


def _now() -> datetime:
    return datetime.now(UTC)


def _text(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def _dump(model) -> str:
    return json.dumps(model.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def _loads(value: Any, column: str) -> Any:
    if value is None:
        return None
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        raise StoredRowInvalid(f"{column}: not JSON") from None


# ── scopes rows ─────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class ScopeRow:
    """One scopes row, its JSON columns parsed (as stored, for the engine) and checked."""

    scope_id: str
    version: int
    definition: dict
    resolution: dict | None
    readiness: dict | None
    plan: dict | None
    created_by: str
    created_at: datetime

    def model(self) -> Scope:
        try:
            return Scope(
                scope_id=self.scope_id, version=self.version,
                definition=ScopeDefinition.model_validate(self.definition),
                resolution=Resolution.from_stored(self.resolution) if self.resolution else None,
                readiness=Readiness.model_validate(self.readiness) if self.readiness else None,
                plan=Plan.model_validate(served) if (served := served_plan(self.plan)) is not None else None,
                created_by=self.created_by, created_at=self.created_at)
        except ValueError:
            raise StoredRowInvalid("scopes: not a Scope") from None


_SCOPE_SELECT = ("SELECT scope_id, version, definition_json, resolved_assets_json, readiness_json, "
                 "plan_json, created_by, created_at FROM {table}")


def _scope_row(raw: dict) -> ScopeRow:
    """A row as the engine's contract models read it; any disagreement is StoredRowInvalid."""
    try:
        version = int(raw["version"])
        definition = scope_contract.parse_scope_definition(
            _loads(raw["definition_json"], "definition_json")).model_dump(mode="json")
        resolution = _parsed(raw["resolved_assets_json"], "resolved_assets_json", scope_contract.Resolution)
        readiness = _parsed(raw["readiness_json"], "readiness_json", scope_contract.Readiness)
        plan = None
        if raw["plan_json"] is not None:
            plan = scope_contract.parse_plan(_loads(raw["plan_json"], "plan_json")).model_dump(mode="json")
        created_at = store.as_datetime(raw["created_at"])
    except StoredRowInvalid:
        raise
    except (KeyError, TypeError, ValueError):
        raise StoredRowInvalid("scopes: unreadable row") from None
    row = ScopeRow(raw["scope_id"], version, definition, resolution, readiness, plan,
                   raw["created_by"], created_at)
    for doc, key in ((definition, "version"), (resolution, "scope_version"),
                     (readiness, "scope_version"), (plan, "scope_version")):
        if doc is not None and (doc["scope_id"] != row.scope_id or doc[key] != version):
            raise StoredRowInvalid("scopes: a JSON column names another version")
    if (resolution is None) != (readiness is None) or (plan is not None and resolution is None):
        raise StoredRowInvalid("scopes: an incomplete row")
    if created_at is None or not isinstance(row.created_by, str):
        raise StoredRowInvalid("scopes: unreadable row")
    return row


def _parsed(value: Any, column: str, model) -> dict | None:
    doc = _loads(value, column)
    if doc is None:
        return None
    try:
        return model.model_validate(doc).model_dump(mode="json")
    except ValueError:
        raise StoredRowInvalid(f"{column}: not its contract") from None


def _rows(settings: EvalSettings, where: str, params: dict) -> list[dict]:
    sql = _SCOPE_SELECT.format(table=settings.table("scopes")) + f" WHERE {where}"
    return store._rows_or_empty(settings, sql, params)


def latest_row(settings: EvalSettings, scope_id: str) -> ScopeRow:
    rows = _rows(settings, "scope_id = :scope_id ORDER BY version DESC LIMIT 2", {"scope_id": scope_id})
    if not rows:
        raise ScopeNotFound(scope_id)
    if len(rows) == 2 and int(rows[0]["version"]) == int(rows[1]["version"]):
        raise StoredRowInvalid("scopes: two rows at one version")
    return _scope_row(rows[0])


def version_row(settings: EvalSettings, scope_id: str, version: int) -> ScopeRow:
    rows = _rows(settings, "scope_id = :scope_id AND version = :version",
                 {"scope_id": scope_id, "version": version})
    if not rows:
        raise ScopeNotFound(scope_id)
    if len(rows) > 1:
        raise StoredRowInvalid("scopes: two rows at one version")
    return _scope_row(rows[0])


def pinned_row(settings: EvalSettings, scope_id: str, scope_version: int | None) -> ScopeRow:
    """PX1's one rule for a run's reads of the scope: the version the run is pinned to (``scope_version``, its
    benchmark's scope version), or the newest row when the set pins none (None). A newer saved version may be unresolved."""
    return latest_row(settings, scope_id) if scope_version is None else version_row(settings, scope_id, scope_version)


def _plan_rows(settings: EvalSettings, scope_id: str) -> dict[int, ScopeRow]:
    """Every row with a plan, by plan_version; a plan_version on two rows is StoredRowInvalid."""
    out: dict[int, ScopeRow] = {}
    for raw in _rows(settings, "scope_id = :scope_id AND plan_json IS NOT NULL",
                     {"scope_id": scope_id}):
        row = _scope_row(raw)
        number = row.plan["plan_version"]
        if number in out:
            raise StoredRowInvalid("scopes: two rows hold one plan_version")
        out[number] = row
    return out


def _insert(settings: EvalSettings, row: ScopeRow, *, first: bool) -> None:
    """Insert ``row`` only while no row holds its version (``first``: while the scope has no
    row at all), then read it back: anything but exactly the row written is WriteConflict."""
    _ensure(settings, SCOPES)
    table = settings.table("scopes")
    guard = "scope_id = :scope_id" + ("" if first else " AND version = CAST(:version AS INT)")
    values = {
        "scope_id": row.scope_id, "version": row.version,
        "definition_json": json.dumps(row.definition, sort_keys=True, separators=(",", ":")),
        "resolved_assets_json": _json_or_none(row.resolution),
        "readiness_json": _json_or_none(row.readiness),
        "plan_json": _json_or_none(row.plan),
        "created_by": row.created_by, "created_at": row.created_at,
    }
    store.execute(
        settings,
        f"INSERT INTO {table} ({', '.join(_columns(SCOPES))}) "
        "SELECT :scope_id, CAST(:version AS INT), :definition_json, :resolved_assets_json, "
        ":readiness_json, :plan_json, :created_by, :created_at "
        f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE {guard})",
        values,
    )
    back = store.execute(
        settings,
        f"SELECT definition_json, resolved_assets_json, readiness_json, plan_json, created_by "
        f"FROM {table} WHERE scope_id = :scope_id AND version = CAST(:version AS INT)",
        {"scope_id": row.scope_id, "version": row.version},
    )
    written = {k: values[k] for k in ("definition_json", "resolved_assets_json", "readiness_json",
                                      "plan_json", "created_by")}
    if len(back) != 1 or dict(back[0]) != written:
        raise WriteConflict("scopes: the version was taken")


_UPDATABLE = ("resolved_assets_json", "readiness_json", "plan_json")


def _update_in_place(settings: EvalSettings, scope_id: str, version: int, columns: dict[str, dict | None]) -> None:
    """uc 1.59 (lane M24j, the human's Q25 and its follow-up): a resolve's result or a plan save, stored on the
    latest version in place; no version is written. Only the derived columns (the resolution, readiness and plan)
    are ever updated, never the definition. Read back: anything but exactly what was written is WriteConflict."""
    if not columns or set(columns) - set(_UPDATABLE):
        raise ValueError("scopes: only the derived columns are updated in place")
    table = settings.table("scopes")
    names = [c for c in _UPDATABLE if c in columns]
    values = {c: _json_or_none(columns[c]) for c in names}
    store.execute(
        settings,
        f"UPDATE {table} SET {', '.join(f'{c} = :{c}' for c in names)} "
        "WHERE scope_id = :scope_id AND version = CAST(:version AS INT)",
        {"scope_id": scope_id, "version": version, **values},
    )
    back = store.execute(
        settings,
        f"SELECT {', '.join(names)} FROM {table} WHERE scope_id = :scope_id AND version = CAST(:version AS INT)",
        {"scope_id": scope_id, "version": version},
    )
    if len(back) != 1 or dict(back[0]) != values:
        raise WriteConflict("scopes: the version changed while it was written")


def _reach_of(resolution: dict | None) -> list:
    """What a saved plan was checked against, for the recheck (lane M24j follow-up): each resolved asset's ref, kind,
    status, read_as and why it's in. Usage, comments and certification move between resolves without changing what a
    cell can ask, so they're left out; the time it was resolved is too."""
    if not resolution:
        return []
    return sorted((a["ref"], a["kind"], a["status"], a["read_as"],
                   sorted((b["via"], b["ref"]) for b in a["included_because"]))
                  for a in resolution.get("assets") or [])


def _json_or_none(doc: dict | None) -> str | None:
    return None if doc is None else json.dumps(doc, sort_keys=True, separators=(",", ":"))


# ── definitions ─────────────────────────────────────────────────────────────────────

def _definition(scope_id: str, version: int, body: ScopeDefinitionInput, cost_cap: dict,
                caller: str, now: datetime) -> dict:
    """The stored ScopeDefinition, checked by the engine's model; DefinitionInvalid or the
    contract's scope_empty when it refuses."""
    for i, entry in enumerate(body.assets):  # AC-WI-M3G-16.6 (D1, scope 1.33): a Genie Agent or dashboard is found, never picked
        if entry.kind in NOT_PICKABLE_KINDS:
            raise ScopeRefused(422, "kind_not_pickable",
                               f"assets[{i}]: kind_not_pickable: a {entry.kind} is found from the scope's tables, never picked",
                               field=f"assets[{i}]")
    doc = {**body.model_dump(mode="json", exclude={"cost_cap"}), "cost_cap": cost_cap,
           "schema_version": 1, "scope_id": scope_id, "version": version,
           "created_by": caller, "created_at": _text(now)}
    try:
        return scope_contract.parse_scope_definition(doc).model_dump(mode="json")
    except scope_contract.ScopeError as exc:
        if exc.problem.startswith("scope_empty"):
            raise ScopeRefused(422, "scope_empty", str(exc), field=SCOPE_EMPTY_FIELD) from None
        raise DefinitionInvalid(("body", "definition", exc.path), exc.problem) from None


def _caps(body: ScopeDefinitionInput, current: dict | None) -> dict:
    return body.cost_cap.model_dump() if body.cost_cap is not None else dict(
        current["cost_cap"] if current else DEFAULT_COST_CAP)


def _check_caps(body: ScopeDefinitionInput, cost_cap: dict, current: dict | None,
                is_admin: bool) -> None:
    if is_admin:
        return
    asset_cap = current["asset_cap"] if current else DEFAULT_ASSET_CAP
    if body.asset_cap != asset_cap or cost_cap != (current["cost_cap"] if current else DEFAULT_COST_CAP):
        raise CapChangeForbidden("caps")


@_contained
def create_scope(settings: EvalSettings, body: CreateScopeRequest, caller: str,
                 is_admin: bool, draft_keys: Collection[str] = ()) -> ScopeVersionRef:
    cost_cap = _caps(body.definition, None)
    _check_caps(body.definition, cost_cap, None, is_admin)
    now = _now()
    definition = _definition(body.scope_id, 1, body.definition, cost_cap, caller, now)
    exists = ScopeRefused(409, "scope_exists", f"Scope {body.scope_id} already exists")
    try:
        latest_row(settings, body.scope_id)
        raise exists
    except ScopeNotFound:
        pass
    # uc 1.45 (ADR-112): a scope's key names its benchmark's datasets, so it may not be a benchmark's key; MX-1 gap 4: nor
    # any key the one check holds (a reserved key, another scope's, a draft's experiment key: draft_keys)
    holder = keys.key_holder(settings, scope_key(body.scope_id), draft_keys)
    if holder is not None:
        raise ScopeRefused(409, "scope_exists",
                           f"Scope {body.scope_id} can't use its key {scope_key(body.scope_id)}: {holder} already holds it")
    row = ScopeRow(body.scope_id, 1, definition, None, None, None, caller, now)
    try:
        _insert(settings, row, first=True)
    except WriteConflict:
        raise exists from None
    return ScopeVersionRef(scope_id=body.scope_id, version=1)


def _caller_reader():
    """The caller's reader of agents and dashboards (the user token, identity rule), for a save's notices (D6)."""
    from genie_one_eval.generate.scope import SdkUserReader

    return SdkUserReader(_user_client())


def _reads_of(reader, entry) -> set[str]:
    """The tables a named agent or dashboard reads, as the caller can read them; none when it can't be read (it then
    reads no table this caller can show, so it leaves the scope, D6)."""
    try:
        if entry.kind == "genie_agent":
            return {ref for _kind, ref in reader.agent(entry.ref, statements=False).assets}
        return set(reader.dashboard(entry.ref).tables)
    except Exception:  # noqa: BLE001 -- unreadable: not a table the caller can show
        return set()


def _entry_names() -> tuple[dict[str, str], dict[str, str]]:
    """D6 (api 1.84a): the display names, by ref, of the Genie Agents and dashboards the caller can list with the
    caller's own token. Never the identity snapshot: a notice must not name what the person saving can't open
    (scope.yaml's identity rule, F-104). A list that can't be read names nothing, so its entries are named "you can't
    open" (see _entry_label); the error is logged by class only."""
    names: list[dict[str, str]] = []
    for kind in ("genie_agent", "dashboard"):
        found: dict[str, str] = {}
        try:
            found = {o.ref: o.name for o in _user_assets(bounded_read_client(_user_client()), kind, None, 10 ** 6)}
        except Exception as exc:  # noqa: BLE001 - an unreadable list names nothing
            logger.info("Genie One Eval scopes: %s names unread (%s)", kind, error_class(exc))
        names.append(found)
    return names[0], names[1]


def _entry_label(entry, agents: dict[str, str], dashboards: dict[str, str]) -> str:
    """The name a notice shows for an entry: its display name, or "A Genie Agent you can't open" or "A dashboard you
    can't open" when it isn't in the caller's listing. Never the entry's ref (its space_id or dashboard_id)."""
    if entry.kind == "genie_agent":
        return agents.get(entry.ref) or "A Genie Agent you can't open"
    return dashboards.get(entry.ref) or "A dashboard you can't open"


def _strip_route_entries(body: ScopeDefinitionInput, current: ScopeRow,
                         settings: EvalSettings) -> tuple[ScopeDefinitionInput, list[str]]:
    """D6 (the human, 2026-12-02): on save, a directly named Genie Agent or dashboard entry is removed from the
    definition, never refused. A notice says it is now found from the tables it reads (when it reads a table in the
    scope's resolution) or that it reads no table in this scope and leaves the scope, naming it by its display name
    (api 1.84a). The saved definition then follows D1 like any new one (kind_not_pickable applies to a new entry only,
    in _definition)."""
    scope_tables = {a["ref"] for a in (current.resolution or {}).get("assets") or []
                    if a.get("status") == "ok" and a.get("kind") in ("table", "view", "metric_view")}
    kept, notices, reader, names = [], [], None, None
    for entry in body.assets:
        if entry.kind not in NOT_PICKABLE_KINDS:
            kept.append(entry)
            continue
        reader = reader or _caller_reader()
        names = names if names is not None else _entry_names()
        label = _entry_label(entry, *names)
        if _reads_of(reader, entry) & scope_tables:
            notices.append(f"{label} is now found from the tables it reads")
        else:
            notices.append(f"{label} reads no table in this scope, so it leaves the scope")
    return body.model_copy(update={"assets": kept}), notices


@_contained
def save_scope(settings: EvalSettings, scope_id: str, body: ScopeDefinitionInput, caller: str,
               is_admin: bool) -> ScopeVersionRef:
    current = latest_row(settings, scope_id)
    body, notices = _strip_route_entries(body, current, settings)  # D6: removed with a notice, never refused
    cost_cap = _caps(body, current.definition)
    _check_caps(body, cost_cap, current.definition, is_admin)
    now = _now()
    version = current.version + 1
    definition = _definition(scope_id, version, body, cost_cap, caller, now)
    _insert(settings, ScopeRow(scope_id, version, definition, None, None, None, caller, now), first=False)
    return ScopeVersionRef(scope_id=scope_id, version=version, notices=notices)


@_contained
def get_scope(settings: EvalSettings, scope_id: str, version: int | None) -> Scope:
    row = latest_row(settings, scope_id) if version is None else version_row(settings, scope_id, version)
    return row.model()


@_contained
def list_scopes(settings: EvalSettings, *, heads_only: bool = False, key: str | None = None) -> list[ScopeSummary]:
    """Every scope's newest version, one row per scope (phase 1, walk note W3): the latest row's columns, and
    plan_version as the newest plan of any version of the scope. Two rows at one version are StoredRowInvalid.
    P1-13 (lane PERF2): ``heads_only`` reads the rows and their benchmark versions only (the Benchmarks list's first
    paint names generated benchmarks from them); the item counts, resolutions, runs and generates are left empty.
    PF3: ``key`` (with ``heads_only``) reads only the scopes whose scope key it is (benchmarks.read of one generated
    benchmark), never every scope."""
    if key is not None and not heads_only:
        raise ValueError("list_scopes: key is read with heads_only")
    where, params = ("WHERE REPLACE(scope_id, '-', '_') = :key", {"key": key}) if key is not None else ("", {})
    rows, benchmarks = store.together(  # PF2: the heads and their benchmark versions need nothing of each other
        lambda: store._rows_or_empty(
            settings,
            "SELECT scope_id, version, created_by, created_at, resolved, plan_of_scope AS plan_version, dup, "
            "definition_json FROM ("
            "SELECT scope_id, version, created_by, created_at, resolved, definition_json, "
            "MAX(plan_version) OVER (PARTITION BY scope_id) AS plan_of_scope, "
            "MAX(same_version) OVER (PARTITION BY scope_id) AS dup, "
            "ROW_NUMBER() OVER (PARTITION BY scope_id ORDER BY version DESC) AS rn FROM ("
            "SELECT scope_id, version, created_by, created_at, resolved_assets_json IS NOT NULL AS resolved, "
            "definition_json, "
            "CAST(get_json_object(plan_json, '$.plan_version') AS INT) AS plan_version, "
            "COUNT(*) OVER (PARTITION BY scope_id, version) AS same_version "
            f"FROM {settings.table('scopes')} {where}) AS v) AS w WHERE rn = 1",
            params,
        ),
        lambda: _latest_benchmarks(settings, key))
    if any(int(raw["dup"]) > 1 for raw in rows):
        raise StoredRowInvalid("scopes: two rows at one version")
    if heads_only:
        items, resolutions, runs, last_results, generating = {}, {}, {}, {}, {}
    else:
        # PF2: the four reads need only the heads, not each other, so they're read at once.
        items, resolutions, (runs, last_results), generating = store.together(
            lambda: _benchmark_item_counts(settings, benchmarks),
            lambda: _newest_resolutions(settings),
            lambda: _latest_runs(settings, [raw["scope_id"] for raw in rows]),
            lambda: _active_generates(settings))
    out = []
    for raw in rows:
        sid = raw["scope_id"]
        plan_version = raw["plan_version"]
        definition = _loose_json(raw.get("definition_json"))
        resolution, readiness = resolutions.get(sid, (None, None))
        run = runs.get(sid)
        out.append(ScopeSummary(
            scope_id=sid, version=int(raw["version"]), created_by=raw["created_by"],
            created_at=store.as_datetime(raw["created_at"]), resolved=bool(raw["resolved"]),
            plan_version=None if plan_version is None else int(plan_version),
            benchmark_version=benchmarks.get(sid),
            # Lane B24 (WK2's Scopes list): what the row says, from the rows read above, never resolved here.
            name=_nonempty(definition.get("name")),
            domains=_summary_domains(definition),
            contains=_summary_contains(definition),
            asset_counts=_summary_counts(resolution),
            benchmark_items=items.get(sid),
            scope_check=_summary_check(readiness),
            latest_run=run,
            last_result=last_results.get(sid),
            active=_summary_active(run, generating.get(sid))))
    out.sort(key=lambda s: (-s.created_at.timestamp(), s.scope_id))
    return out


# ── the Scopes list's row (lane B24, WK2's approved mock) ──────────────────────────────
# Each helper reads one stored document loosely: a field it can't read leaves its part of the row null, never a guess,
# and never fails the list.

_COUNTED_KINDS = ("table", "view", "metric_view", "genie_agent", "dashboard")
_ACTIVE = ("queued", "running")


def _loose_json(value) -> dict:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value:
        return {}
    try:
        parsed = json.loads(value)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _nonempty(value) -> str | None:
    return value if isinstance(value, str) and value else None


def _summary_domains(definition: dict) -> list[ScopeSummaryDomain] | None:
    domains = definition.get("domains")
    if not isinstance(domains, list):
        return None
    # lane Q26: a domain's name from its tag key, never the stored name (a scope saved before it holds the resource path).
    return [ScopeSummaryDomain(tag_key=d["tag_key"], name=domain_name(d["tag_key"]))
            for d in domains if isinstance(d, dict) and _nonempty(d.get("tag_key"))]


def _summary_contains(definition: dict) -> ScopeSummaryContains | None:
    assets = definition.get("assets")
    if not isinstance(assets, list):
        return None
    refs = lambda kind: [a["ref"] for a in assets if isinstance(a, dict) and a.get("kind") == kind  # noqa: E731
                         and _nonempty(a.get("ref"))]
    return ScopeSummaryContains(catalogs=refs("catalog"), schemas=refs("schema"))


def _summary_counts(resolution: dict | None) -> ScopeSummaryAssetCounts | None:
    if not resolution or not isinstance(resolution.get("assets"), list):
        return None
    version = resolution.get("scope_version")
    if not isinstance(version, int) or version < 1:
        return None
    kinds = [a.get("kind") for a in resolution["assets"] if isinstance(a, dict)]
    return ScopeSummaryAssetCounts(scope_version=version, **{k: kinds.count(k) for k in _COUNTED_KINDS})


def _summary_check(readiness: dict | None) -> ScopeSummaryCheck | None:
    check = (readiness or {}).get("scope_check")
    if not isinstance(check, dict) or check.get("verdict") not in ("adequate", "thin", "not_plannable"):
        return None
    forecast = check.get("forecast") if isinstance(check.get("forecast"), dict) else {}
    count = lambda v: v if isinstance(v, int) and v >= 0 else None  # noqa: E731
    refusal = check.get("refusal")
    return ScopeSummaryCheck(verdict=check["verdict"],
                             refusal=refusal if refusal in ("scope_empty", "scope_too_large", "semantics_missing")
                             else None,
                             questions=count(forecast.get("questions")), held_out=count(forecast.get("held_out")))


def _summary_active(run: ScopeSummaryRun | None, generate: dict | None) -> ScopeSummaryActive | None:
    """A queued or running run first (it asks Genie One now), else a queued or running generate."""
    if run is not None and run.status in _ACTIVE:
        return ScopeSummaryActive(kind="run", run_id=run.run_id, started_at=run.started_at)
    if generate is not None:
        started = store.as_datetime(generate.get("started_at"))
        if started is not None:
            return ScopeSummaryActive(kind="generate", run_id=generate["generate_run_id"], started_at=started)
    return None


def _newest_resolutions(settings: EvalSettings) -> dict[str, tuple[dict, dict]]:
    """Each scope's newest resolved version's resolution and readiness, so a scope saved since its last resolve still
    shows its counts as of that version (the human's answer: "as of version N", never silently re-resolved)."""
    rows = store._rows_or_empty(
        settings,
        "SELECT scope_id, resolved_assets_json, readiness_json FROM ("
        "SELECT scope_id, resolved_assets_json, readiness_json, "
        "ROW_NUMBER() OVER (PARTITION BY scope_id ORDER BY version DESC) AS rn "
        f"FROM {settings.table('scopes')} WHERE resolved_assets_json IS NOT NULL) AS r WHERE rn = 1",
        {},
    )
    return {r["scope_id"]: (_loose_json(r["resolved_assets_json"]), _loose_json(r["readiness_json"])) for r in rows}


def _benchmark_item_counts(settings: EvalSettings, latest: dict[str, int]) -> dict[str, int]:
    """Each scope's newest benchmark version's runnable questions (what a run of it asks)."""
    if not latest:
        return {}
    rows = store._rows_or_empty(
        settings,
        f"SELECT scope_id, benchmark_version, COUNT(*) AS n FROM {settings.table('benchmark_items')} "
        f"WHERE {_runnable_where()} GROUP BY scope_id, benchmark_version",
        {},
    )
    return {r["scope_id"]: int(r["n"]) for r in rows if latest.get(r["scope_id"]) == int(r["benchmark_version"])}


def _active_generates(settings: EvalSettings) -> dict[str, dict]:
    """Each scope's newest generate run while it is queued or running."""
    rows = store._rows_or_empty(
        settings,
        "SELECT scope_id, generate_run_id, status, started_at FROM ("
        "SELECT scope_id, generate_run_id, status, started_at, "
        "ROW_NUMBER() OVER (PARTITION BY scope_id ORDER BY started_at DESC) AS rn "
        f"FROM {settings.table('generate_runs')}) AS g WHERE rn = 1",
        {},
    )
    return {r["scope_id"]: r for r in rows if r.get("status") in _ACTIVE}


def _score(entry) -> ScopeSummaryScore | None:
    if entry is None:
        return None
    return ScopeSummaryScore(value=entry.value, evaluable=entry.evaluable, total=entry.total)


def _baseline_id(run) -> str | None:
    baseline = getattr(run, "baseline", None)
    return baseline.run_id if baseline is not None and baseline.run_id != run.run_id else None


def _latest_run(run, strengths: dict) -> ScopeSummaryRun:
    """A scope's newest run with its strength headline and that headline's change against the baseline's."""
    card = strengths.get(run.run_id)
    by_level = {getattr(entry, "level", None): entry for entry in (card.by_level if card else [])}
    headline = _score(card.headline) if card else None
    change = None
    base = strengths.get(_baseline_id(run) or "")
    if headline is not None and headline.value is not None and base is not None and base.headline.value is not None:
        change = (headline.value - base.headline.value) * 100  # the same headline's change, in points
    fixes = getattr(run, "fixes_waiting", None)
    return ScopeSummaryRun(run_id=run.run_id, status=run.status, started_at=run.started_at,
                           finished_at=run.finished_at, triggered_by=run.triggered_by, headline=headline,
                           certified=_score(by_level.get("certified")), defined=_score(by_level.get("defined")),
                           change_pts=change, fixes_waiting=sum(fixes.values()) if isinstance(fixes, dict) else None,
                           error=getattr(run, "error", None))  # api 1.185 (lane TIDY): RunSummary.error, as given


def _latest_runs(settings: EvalSettings, scope_ids: list[str]) -> tuple[dict[str, ScopeSummaryRun], dict[str, ScopeSummaryRun]]:
    """Each scope's newest run with its strength headline, read for the whole list at once (F-154: no read per row):
    the newest runs in one read, then the scorecards of those runs and their baselines in one read. Runs that can't be
    read show no run, and scorecards that can't be read show no headline; the list still answers.

    Lane Q27h (walk 3 L3-8, api 1.147 ScopeSummary.last_result): and, for a scope whose newest run isn't a finished
    run of its own (it failed, is going, or is a retest), its newest that is, from one more read for the whole list."""
    from backend.services import genie_one_eval_results as results
    from backend.services import genie_one_eval_scorecard as scorecard

    with scorecard.one_read_per_run():  # PF2: the summaries' by-level read and summary_runs' share their runs
        try:
            runs = results.newest_runs_by_scope(settings, scope_ids)
        except Exception as exc:  # noqa: BLE001 - the rows' runs, never the list; its class is logged
            logger.warning("Scopes list: the scopes' newest runs weren't read (%s)", type(exc).__name__)
            read_cache.partial()
            return {}, {}
        needing = [sid for sid, r in runs.items() if r.status not in results.READY_STATUSES or r.retest_of is not None]
        finished: dict = {}
        if needing:
            try:
                finished = results.newest_runs_by_scope(settings, needing, finished_only=True)
            except Exception as exc:  # noqa: BLE001 - the rows' last results, never the list; its class is logged
                logger.warning("Scopes list: the scopes' last results weren't read (%s)", type(exc).__name__)
                read_cache.partial()
        latest, last = summary_runs(settings, runs, finished)
    return latest, last


def summary_run_ids(*groups: dict) -> list[str]:
    """The runs whose by-level figures summary_runs shows for ``groups``: each ready run, and its baseline."""
    from backend.services import genie_one_eval_results as results

    shown = [r for group in groups for r in group.values() if r.status in results.READY_STATUSES]
    return [r.run_id for r in shown] + [b for r in shown if (b := _baseline_id(r))]


def summary_runs(settings: EvalSettings, *groups: dict, strengths: dict | None = None) -> list[dict[str, ScopeSummaryRun]]:
    """Each group's runs (key to RunSummary) as ScopeSummaryRun, with their strength headlines from one scorecard read
    for every group's runs and their baselines (F-154; summary_run_ids). Scorecards that can't be read show no
    headline. The Scopes list's rows and, lane Q27h (walk 3 L3-50), the Benchmarks list's. PF2: ``strengths``, the
    figures of summary_run_ids' runs when the caller has read them already (the Benchmarks list reads them with its
    trends' in one read)."""
    from backend.services import genie_one_eval_scorecard as scorecard

    if strengths is None:
        wanted = summary_run_ids(*groups)
        try:
            strengths = scorecard.level_strengths(settings, wanted) if wanted else {}
        except Exception as exc:  # noqa: BLE001 - the rows' headlines, never the list; its class is logged
            logger.warning("Runs' scorecards weren't read for a list (%s)", type(exc).__name__)
            read_cache.partial()
            strengths = {}
    return [{key: _latest_run(run, strengths) for key, run in group.items()} for group in groups]


def _runnable_where() -> str:
    states = ", ".join(f"'{s}'" for s in RUNNABLE_STATES)
    return (f"get_json_object(qualification_json, '$.state') IN ({states}) "
            "AND retired_reason IS NULL")


def _latest_benchmarks(settings: EvalSettings, key: str | None = None) -> dict[str, int]:
    """Each scope's newest benchmark version; with ``key`` (PF3), only the scopes whose scope key it is."""
    keyed = " AND REPLACE(scope_id, '-', '_') = :key" if key is not None else ""
    rows = store._rows_or_empty(
        settings,
        f"SELECT scope_id, MAX(benchmark_version) AS benchmark_version FROM "
        f"{settings.table('benchmark_items')} WHERE {_runnable_where()}{keyed} GROUP BY scope_id",
        {"key": key} if key is not None else {},
    )
    return {r["scope_id"]: int(r["benchmark_version"]) for r in rows}


# ── resolve ─────────────────────────────────────────────────────────────────────────

# The reverse reach's per-candidate reads (AC-WI-M3G-22.11), cached with the scope version and the caller. A ReadCache, so the
# process's isolation between cases (read_cache.clear_all) covers it; a failed read is never stored.
_REACH = read_cache.ReadCache()


class _CachedReach:
    """The user reader for one resolve (AC-WI-M3G-22.11, scope 1.33): a Genie Agent's serialized-space read (no
    statements) is served from the cache for the same caller, scope and version, so each candidate is read once per
    version. A failed read is never cached; statements and dashboards pass through."""

    def __init__(self, inner, *, caller: str, scope_id: str, version: int, at: str = ""):
        self._inner, self._key = inner, (caller, scope_id, version, at)

    def agent(self, agent_id: str, *, statements: bool = True):
        key = (*self._key, agent_id, bool(statements))  # the read's shape is part of its key
        return _REACH.read(key, lambda: (self._inner.agent(agent_id, statements=statements), True))  # raises: not stored

    def dashboard(self, dashboard_id: str):
        return self._inner.dashboard(dashboard_id)


def _cached_reach(inner, *, caller: str, scope_id: str, version: int, at: str = "") -> _CachedReach:
    return _CachedReach(inner, caller=caller, scope_id=scope_id, version=version, at=at)


def _engine_resolve(definition: dict, *, sp_client, settings: EvalSettings, user_client, now: datetime,
                    candidates: dict | None = None, user_reader=None):
    from genie_one_eval.generate.scope import resolve_with_clients
    from genie_one_eval.store.sql import StatementExecutionExecutor

    return resolve_with_clients(
        definition, sp_client=sp_client,
        sp_executor=StatementExecutionExecutor(sp_client, settings.warehouse_id),
        user_client=user_client, now=now, candidates=candidates, user_reader=user_reader)


def _resolve_candidates(settings: EvalSettings) -> dict[str, list[str]]:
    """AC-WI-M3G-22.11 (scope 1.33): the candidates for every scope, not only one with a domain: the reverse reach finds
    the agents and dashboards that read a resolved table, so a catalog-only scope needs them too."""
    return _domain_candidates(settings)


def _domain_candidates(settings: EvalSettings) -> dict[str, list[str]]:
    """AC-WI-M3G-22.3: the entities a domain's tags are read against. Genie Agents: the signed-in user's own list (the
    picker's). Dashboards: the app service principal's snapshot (the picker's; uc 1.33, 1.79), never the caller's
    token. A list that can't be read is empty, so its entities aren't candidates; nothing is guessed from it."""
    out: dict[str, list[str]] = {"genie_agent": [], "dashboard": []}
    try:
        agents = _user_assets(bounded_read_client(_user_client()), "genie_agent", None, 10 ** 6)
        out["genie_agent"] = [o.ref for o in agents]
    except Exception as exc:  # noqa: BLE001 - an unreadable list gives no candidates
        logger.info("Genie One Eval scopes: agent candidates unread (%s)", error_class(exc))
    try:
        out["dashboard"] = [o.ref for o in _snapshot_dashboards(settings, None, 10 ** 6)]
    except Exception as exc:  # noqa: BLE001 - no complete snapshot, or unreadable: no candidates
        logger.info("Genie One Eval scopes: dashboard candidates unread (%s)", error_class(exc))
    return out


class UserTokenMissing(RuntimeError):
    """The request carries no user token, so nothing is read as the caller."""


def _domain_owners(definition: dict, user) -> list[dict] | None:
    """ADR-117 Accepted Q1 (scope 1.37 resolution.domain_owners, lane Q26k): each scope domain's
    business_owner_ids and technical_owner_ids from the Domains list (GET /api/2.0/domains, the Beta Domains API) read
    with the resolving person's own token, matched by tag key, so the grade job names a fix's recipient as that person
    saw the domain. None (nothing recorded) with no domain or a list that can't be read; a domain the list doesn't
    name has no entry. Never a stale or guessed owner."""
    keys = [d.get("tag_key") for d in definition.get("domains") or [] if isinstance(d, dict)]
    if not keys:
        return None
    try:
        listed = _domain_list(user)
    except Exception as exc:  # noqa: BLE001 -- refused or failed: no owners recorded, the resolve goes on
        logger.info("Genie One Eval scopes: the resolving person's Domains list unread (%s)", error_class(exc))
        return None
    by_key = {d.get("tag_key"): d for d in listed if isinstance(d, dict) and isinstance(d.get("tag_key"), str)}
    return [{"tag_key": key, "business_owner_ids": _owner_ids(by_key[key].get("business_owner_ids")),
             "technical_owner_ids": _owner_ids(by_key[key].get("technical_owner_ids"))}
            for key in keys if key in by_key]


def _owner_ids(value: object) -> list[str]:
    return [str(v) for v in value if str(v).strip()] if isinstance(value, list) else []


WAREHOUSE_NOT_CONFIGURED_DETAIL = "No SQL warehouse is set for Genie One Eval in this deployment"
USER_TOKEN_MISSING_DETAIL = "The request carries no signed-in user token, so nothing can be read as the caller"


def _user_client():
    try:
        return require_obo_workspace_client()
    except RuntimeError:
        raise UserTokenMissing("user_token") from None


def _sp() -> Any:
    return bounded_read_client(get_service_principal_client())


@_contained
def resolve_scope(settings: EvalSettings, scope_id: str, caller: str) -> ScopeResolveResponse:
    from genie_one_eval.generate.plan import PlanRefused, default_plan
    from genie_one_eval.generate.scope import readiness
    from genie_one_eval.generate.scope_check import scope_check

    # Pre-walk review 2 A24 (lane Q26i, api 1.151): each missing piece is named in a code, never a generic 502.
    if not settings.warehouse_id:
        raise ScopeRefused(409, "warehouse_not_configured", WAREHOUSE_NOT_CONFIGURED_DETAIL)
    current = latest_row(settings, scope_id)
    try:
        user = bounded_read_client(_user_client())
    except UserTokenMissing:
        raise ScopeRefused(409, "user_token_missing", USER_TOKEN_MISSING_DETAIL) from None
    sp = _sp()
    # uc and api 1.153 (lane M24j, the human's Q25): resolve updates the latest version in place and writes no version,
    # so a version counts saves. A generate run of the scope reads that version's resolution, so none may be live.
    if _held(settings, sp, scope_id):
        raise _running_refusal(settings, sp, scope_id)
    now = _now()
    version = current.version
    definition = current.definition
    candidates = _resolve_candidates(settings)  # the reverse reach (scope 1.33) reads them for any scope
    from genie_one_eval.generate.scope import SdkUserReader

    # One read per candidate per resolve: a re-resolve of the same version reads afresh (its time is in the key).
    reach = _cached_reach(SdkUserReader(user), caller=caller, scope_id=scope_id, version=version, at=_text(now))
    resolved = _engine_resolve(definition, sp_client=sp, settings=settings, user_client=user, now=now,
                               candidates=candidates, user_reader=reach)
    error = resolved.resolution.get("error")
    if error is not None:
        raise _too_large(int(error["count"]), int(error["cap"]))
    resolution = scope_contract.Resolution.model_validate(resolved.resolution).model_dump(mode="json")
    cells, refusal = None, None
    semantics = read_plan_semantics(sp, resolution)
    # G13 (scope 1.44): one identity decides unread. The route's own read as the app SP (a LIMIT 0 read through its executor)
    # counts beside the metadata read: a permission refusal of the route's SELECT makes the asset unread, not planned.
    from genie_one_eval.store.sql import StatementExecutionExecutor

    refused = route_refused_reads(StatementExecutionExecutor(sp, settings.warehouse_id), resolution)
    resolution = without_unread(resolution, semantics, route_refused=refused)  # AC-WI-M3G-26.7: unread is listed, the rest plans
    resolved = dataclasses.replace(resolved, resolution=resolution)
    joins = read_join_inputs(sp, resolution, semantics)  # the join evidence's reads, as the plan read makes them
    inputs, _ = _plan_inputs(settings, scope_id, caller, resolution, semantics)  # an unread asset: no filtered cells
    try:
        cells = default_plan(definition, resolution, semantics,
                             created_by=caller, created_at=_text(now), joins=joins, **inputs).plan["cells"]
    except PlanRefused as exc:
        refusal = exc.code
        logger.info("Genie One Eval scopes: no default plan for readiness (%s)", exc.code)
    # Lane GR3 (scope 1.60): the request_access grants name the app's own service principal, which the app knows.
    check = scope_check(resolution, cells, refusal=refusal, semantics={s.asset_ref: s for s in semantics},
                        app_id=grants.app_sp_application_id(sp))
    ready = scope_contract.Readiness.model_validate(
        {**readiness(resolved, cells=cells), "scope_check": check}).model_dump(mode="json")
    owners = _domain_owners(definition, user)  # ADR-117 Q1 (lane Q26k): as this person sees them
    if owners is not None:
        resolution = {**resolution, "domain_owners": owners}
    columns: dict[str, dict | None] = {"resolved_assets_json": resolution, "readiness_json": ready}
    # Lane M24j follow-up: a saved plan is never silently kept against a resolution that changed under it.
    if current.plan is not None and not current.plan.get("needs_recheck") \
            and _reach_of(resolution) != _reach_of(current.resolution):
        columns["plan_json"] = {**current.plan, "needs_recheck": True}
    _update_in_place(settings, scope_id, version, columns)
    return ScopeResolveResponse(scope_id=scope_id, version=version,
                                resolution=Resolution.from_stored(resolution),
                                readiness=Readiness.model_validate(ready))


# ── access (api 1.41, AC-WI-UX2-11.6) ───────────────────────────────────────────────

ACCESS_NOT_RESOLVED_DETAIL = "Resolve the scope before checking access"
ASKING_GROUP_PLACEHOLDER = "<asking-group>"
# Four reads in flight, not eight: slice 1's smoke run had 82 grants reads time out with eight at once, so
# the burst itself was the throttle. Four halves the request rate; the number is a judgement, not measured
# against the API, and the retries below are what absorb whatever throttling remains.
ACCESS_WORKERS = 4
# One access read's whole budget, in seconds, counted from its first read: no attempt starts after it. An attempt
# already in flight can run to the 30 s HTTP timeout of bounded_read_client, so the worst case is a little past this.
ACCESS_BUDGET_S = 45.0
# The pauses before the three retries (four attempts in all), each scaled by a jitter of 0.5x to 1.5x.
ACCESS_BACKOFF_S = (0.5, 1.0, 2.0)
_DATA_KINDS = ("metric_view", "table", "view")
# What Genie One needs on a data asset's chain: (securable type, privilege, ref parts it names).
_CHAIN = (("CATALOG", "USE_CATALOG", 1), ("SCHEMA", "USE_SCHEMA", 2), ("TABLE", "SELECT", 3))
_NEEDED = [privilege for _, privilege, _ in _CHAIN]


def _recorded_group_id(config: dict, name: str) -> str | None:
    """The group ID a run's ``asking_groups`` entry for ``name`` recorded, or None when it recorded none."""
    want = name.strip().lower()
    for group in config.get("asking_groups") or []:
        if isinstance(group, dict) and str(group.get("group_name") or "").strip().lower() == want:
            group_id = group.get("group_id")
            return (group_id.strip() or None) if isinstance(group_id, str) else None
    return None


def _asking_identity(settings: EvalSettings, scope_id: str) -> tuple[str, AskingGroupRef | None, str | None]:
    """X.next (ADR-118, ID-5 item 6): (identity, asking_group, principal) for a scope. The asking group is the scope's
    last-used one (the one a start picks). identity is observed when the newest finished run that asked as it
    recorded its group (principal is that group ID), not_yet_observed when no such run has recorded one, or unknown
    when the scope has no asking group yet or none can be read. A run of another kind, or an older run, never counts."""
    # FD-9: the same chooser a start uses: the scope's last-used group, else the shared default, checked by name.
    key = scope_key(scope_id)
    picked = scope_asking_group(settings, None, key)
    if picked is None:
        return "unknown", None, None
    name, source = picked
    last_id = None
    if source == "chosen":  # a group a run or generate run recorded: its ID is the recorded one
        last = last_used_asking_group(settings, key)
        last_id = last[1] if last else None
    ref = AskingGroupRef(name=name, group_id=last_id)
    try:
        runs = store.group_run_configs(settings)
    except Exception as exc:  # noqa: BLE001 - an unreadable record is unknown, never not observed
        logger.info("Genie One Eval access: the asking group's runs weren't read (%s)", error_class(exc))
        return "unknown", ref, None
    for _run_id, _started_at, config in runs:
        if not asking.asks_as(config, name):
            continue
        group_id = _recorded_group_id(config, name)
        return ("observed", ref, group_id) if group_id else ("unknown", ref, None)
    return "not_yet_observed", ref, None


def _app_snapshot_principal() -> str | None:
    """DB1 (ADR-118, uc 1.79): the principal every identity listing is keyed by, the app service principal's application
    ID. Prepare lists as the job's identity, which is the app service principal (the runner job's run_as), and writes the
    snapshot under that ID (pipeline._record_identity_listing). The asking group never writes one: its one-time run's
    child writes no table and can't call scim/Me. The picker's dashboards, a Genie Agent's status and a share's names
    all read this key, so the writer and the reader agree. None when the ID can't be resolved."""
    return grants.app_sp_application_id(_sp()) or None


def _owners(settings: EvalSettings, refs: list[str], failures: list[str] | None = None) -> dict[str, str]:
    """Each data asset's owner (information_schema.tables.table_owner). Best-effort: a failed
    read leaves every owner null, and is named in ``failures`` when one is passed."""
    by_lower = {r.lower(): r for r in refs}
    marks, params = store._in_list("o", list(by_lower))
    sql = (f"SELECT lower({_TABLE_REF}) AS ref, table_owner FROM system.information_schema.tables "
           f"WHERE lower({_TABLE_REF}) IN ({marks})")
    try:
        rows = _system_rows(settings, sql, params)
    except Exception as exc:  # noqa: BLE001 - the check still answers, owners null
        logger.warning("Genie One Eval access: owners unread (%s)", error_class(exc))
        if failures is not None:
            failures.append("owners")
        return {}
    out: dict[str, str] = {}
    for r in rows:
        ref, owner = by_lower.get(str(r.get("ref") or "")), r.get("table_owner")
        if ref is not None and isinstance(owner, str) and owner.strip():
            out[ref] = owner.strip()
    return out


def _owner_kind(owner: str | None) -> str | None:
    if owner is None:
        return None
    if "@" in owner:
        return "user"
    return "service_principal" if grants.is_application_id(owner) else "group"


_RETRIED = (TooManyRequests, TemporarilyUnavailable, TimeoutError, ConnectionError)


def _transient(exc: BaseException) -> bool:
    """A throttle (429), an unavailable service (503), a timeout or a dropped connection is worth another try.
    A refusal (403), a missing securable (404) and anything else is not: it would fail the same way again."""
    return isinstance(exc, _RETRIED)


def _monotonic() -> float:
    return time.monotonic()


def _pause(seconds: float) -> None:
    time.sleep(seconds)


def _with_retry(call: Callable[[], Any], *, deadline: float, clock: Callable[[], float] | None = None,
                sleep: Callable[[float], None] | None = None,
                jitter: Callable[[float, float], float] = random.uniform) -> Any:
    """``call()``, retried with the ACCESS_BACKOFF_S pauses while it fails transiently and the next attempt would
    still start before ``deadline`` (a clock reading). Any other failure, or the last one, is raised."""
    clock = _monotonic if clock is None else clock
    sleep = _pause if sleep is None else sleep
    backoffs = iter(ACCESS_BACKOFF_S)
    while True:
        try:
            return call()
        except Exception as exc:  # re-raised unless it is worth another attempt
            base = next(backoffs, None)
            if base is None or not _transient(exc):
                raise
            pause = base * jitter(0.5, 1.5)
            if clock() + pause >= deadline:
                raise
            logger.debug("Genie One Eval access: a grants read is retried (%s)", error_class(exc))
            sleep(pause)


EFFECTIVE_PERMISSIONS = "/api/2.1/unity-catalog/effective-permissions"
EFFECTIVE_PAGE_CAP = 10  # pages one effective read follows before it is incomplete


class IncompleteAnswer(ValueError):
    """An effective-permissions answer that isn't complete enough to decide (a malformed field, or the page cap)."""


def effective_privileges(client, securable_type: str, full_name: str, principal: str | None = None, *,
                         deadline: float | None = None, clock: Callable[[], float] | None = None,
                         sleep: Callable[[float], None] | None = None) -> frozenset[str]:
    """PX2: the one reader of effective privileges on a securable (GET .../effective-permissions, the paginated form,
    max_results=0), used by the persona Setup probe and the access and persona-access reads. ``principal``'s privileges,
    or every principal's with None (whether the app can see the grants there, L2 Bug B).

    - Every page is read, to the end (next_page_token absent, null or ""), each page retried while it fails transiently
      (_with_retry, within ``deadline``, default ACCESS_BUDGET_S from now).
    - An answer without privilege_assignments holds no privileges: the API omits the field for a principal that holds
      none on the securable (live, 2026-12-11: ``{}``). An empty list is the same.
    - Asked for a principal, only assignments to it count (compared without case); a grant to another never does.
    - Anything else malformed (a field of the wrong type, an assignment naming no principal or listing no privileges, a
      privilege that isn't a string, a token that isn't a string, the page cap) is IncompleteAnswer, never "none"."""
    clock = _monotonic if clock is None else clock
    sleep = _pause if sleep is None else sleep
    deadline = clock() + ACCESS_BUDGET_S if deadline is None else deadline
    path = f"{EFFECTIVE_PERMISSIONS}/{securable_type.lower()}/{full_name}"
    wanted = principal.casefold() if principal is not None else None
    out: set[str] = set()
    token: str | None = None
    for _ in range(EFFECTIVE_PAGE_CAP):
        query = {"max_results": 0, **({"principal": principal} if principal is not None else {}),
                 **({"page_token": token} if token is not None else {})}
        page = _with_retry(lambda q=query: client.api_client.do("GET", path, query=q),
                           deadline=deadline, clock=clock, sleep=sleep)
        if not isinstance(page, dict):
            raise IncompleteAnswer("page")
        assignments = page.get("privilege_assignments", [])  # absent: none held, as the API answers it
        if not isinstance(assignments, list):
            raise IncompleteAnswer("privilege_assignments")
        for assignment in assignments:
            if not isinstance(assignment, dict):
                raise IncompleteAnswer("privilege_assignment")
            privileges, holder = assignment.get("privileges"), assignment.get("principal")
            if not isinstance(privileges, list):
                raise IncompleteAnswer("privileges")
            if not isinstance(holder, str):
                raise IncompleteAnswer("principal")
            if wanted is not None and holder.casefold() != wanted:
                continue  # a grant to another principal never counts
            for privilege in privileges:
                value = privilege.get("privilege") if isinstance(privilege, dict) else None
                if not isinstance(value, str):
                    raise IncompleteAnswer("privilege")
                out.add(value.upper().replace(" ", "_"))
        token = page.get("next_page_token")
        if token is None or token == "":
            return frozenset(out)
        if not isinstance(token, str):
            raise IncompleteAnswer("next_page_token")
    raise IncompleteAnswer("the page cap")


# PX2 (uc 1.81): why one securable's read is unknown, by the reads of _effective_reads (a key -> its code).
READ_TIMEOUT = "read_timeout"


def read_failed(exc: BaseException) -> str:
    """uc 1.81: a failed read's code, read_failed:<ErrorClass> (the class name only, never the message)."""
    return f"read_failed:{type(exc).__name__}"


def _effective(sp, principal: str, securable_type: str, full_name: str, *, deadline: float,
               clock: Callable[[], float], sleep: Callable[[float], None],
               failures: dict | None = None) -> frozenset[str] | None:
    """The identity's effective privileges on one securable (effective_privileges, the one reader); None when the read
    fails, after its retries, and its code is put in ``failures`` when one is passed."""
    try:
        return effective_privileges(sp, securable_type, full_name, principal, deadline=deadline, clock=clock,
                                    sleep=sleep)
    except Exception as exc:  # noqa: BLE001 - an unread securable is cant_tell, never readable
        logger.info("Genie One Eval access: a grants read failed (%s)", error_class(exc))
        if failures is not None:
            failures[(securable_type, full_name)] = read_failed(exc)
        return None


def _parts(ref: str) -> list[str] | None:
    parts = ref.split(".")
    return parts if len(parts) == 3 and all(parts) else None


def _effective_reads(sp, principal: str, refs: list[str], *, clock: Callable[[], float] | None = None,
                     sleep: Callable[[float], None] | None = None,
                     failures: dict | None = None) -> dict[tuple[str, str], frozenset[str] | None]:
    """Each distinct catalog, schema and asset of ``refs`` read once, a few at a time, within ACCESS_BUDGET_S: a
    read not started by the deadline is None (cant_tell). PX2: each None's code goes in ``failures`` when one is passed
    (read_timeout, or read_failed:<ErrorClass>)."""
    clock = _monotonic if clock is None else clock
    sleep = _pause if sleep is None else sleep
    deadline = clock() + ACCESS_BUDGET_S
    keys: list[tuple[str, str]] = []
    for ref in refs:
        parts = _parts(ref)
        for securable_type, _, n in _CHAIN if parts else ():
            key = (securable_type, ".".join(parts[:n]))
            if key not in keys:
                keys.append(key)

    def read(key: tuple[str, str]) -> frozenset[str] | None:
        if clock() >= deadline:
            if failures is not None:
                failures[key] = READ_TIMEOUT
            return None
        return _effective(sp, principal, *key, deadline=deadline, clock=clock, sleep=sleep, failures=failures)

    with ThreadPoolExecutor(max_workers=ACCESS_WORKERS) as pool:
        got = list(pool.map(read, keys))
    return dict(zip(keys, got))


def _quoted(parts: list[str]) -> str:
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def _grant_sql(parts: list[str], missing: list[str], group: str | None) -> list[str]:
    """GRANTs to the asking group, by its display name (a group is granted to by name, not by ID)."""
    to = _quoted([group]) if group else ASKING_GROUP_PLACEHOLDER
    on = {privilege: (securable_type, parts[:n]) for securable_type, privilege, n in _CHAIN}
    return [f"GRANT {p.replace('_', ' ')} ON {on[p][0]} {_quoted(on[p][1])} TO {to};" for p in missing]


def statement_id(scope_id: str, version: int, sql: str) -> str:
    """ADR-119 (lane H1d): a grant statement's ID, a hash of its scope, the scope's version and its text: 16 lower-case
    hex digits. The run route takes these IDs and nothing else."""
    return hashlib.sha256(f"{scope_id}\n{version}\n{sql}".encode()).hexdigest()[:16]


def _grant_statements(ref: str, parts: list[str], missing: list[str], group: str | None, scope_id: str,
                      version: int) -> list[GrantStatement]:
    """ADR-119: the statements _grant_sql gives for one asset, each with its ID and parts. None without an asking group:
    no statement can name its grantee, so none can run.

    The one place the asking group's GRANT statements are built for the run. Lane FX-1 adds a shared GRANT generator in
    the engine (packages/genie-one-eval/src/genie_one_eval/recommend/levers/grant.py, used by the access fixes); when it
    is merged, the lead swaps this function's SQL for that generator's, so both say the same GRANT. The app's own
    service principal grants (_uc_grant, _reference_grant_sql) are not this function and stay as they are."""
    if not group:
        return []
    chain = {privilege: (securable_type, n) for securable_type, privilege, n in _CHAIN}
    return [GrantStatement(
        id=statement_id(scope_id, version, sql), asset_ref=ref, privilege=privilege,
        securable_type=chain[privilege][0], securable=".".join(parts[:chain[privilege][1]]),
        grantee=group, sql=sql,
    ) for privilege, sql in zip(missing, _grant_sql(parts, missing, group))]


def generated_grants(settings: EvalSettings, scope_id: str) -> tuple[ScopeAccess, dict[str, GrantStatement]]:
    """ADR-119 (lane H1d): the access read as GET .../access reads it, uncached, and the statements it generated, by ID.
    Read-only: nothing is granted, written or cached."""
    row = latest_row(settings, scope_id)
    if row.resolution is None:
        raise ScopeRefused(409, "scope_not_resolved", ACCESS_NOT_RESOLVED_DETAIL)
    answer, _ = _access_uncached(settings, scope_id, row)
    return answer, {s.id: s for a in answer.assets for s in a.grant_statements}


def access_after_run(settings: EvalSettings, scope_id: str) -> ScopeAccess:
    """ADR-119 decision 5 (lane H1d): the access read again after a run: the cache is cleared first, so the read is the
    one GET .../access would make now, never an answer from before the statements ran."""
    _ACCESS_READS.clear()
    row = latest_row(settings, scope_id)
    if row.resolution is None:
        raise ScopeRefused(409, "scope_not_resolved", ACCESS_NOT_RESOLVED_DETAIL)
    return _access_uncached(settings, scope_id, row)[0]


def _data_access(ref: str, group: str | None,
                 effective: dict[tuple[str, str], frozenset[str] | None],
                 visible: dict[tuple[str, str], bool] | None = None) -> tuple[str, list[str]]:
    """(status, missing) for a table, view or metric view, read as the asking group's effective privileges. With no
    asking group there is nothing to read: not_confirmed. A refused read is cant_tell (unknown until a run).

    L2 (Bug B): a chain whose reads are all empty is missing (every privilege) when the app can see the grants on the
    chain (``visible``, _visible_grants), else cant_tell: an empty read the app can't see into is not a missing grant.
    Any non-empty read already shows the app can read grants there, so its empty reads are missing."""
    parts = _parts(ref)
    if parts is None:
        return "cant_tell", []
    if group is None:
        return "not_confirmed", list(_NEEDED)
    keys = [(t, ".".join(parts[:n])) for t, _, n in _CHAIN]
    reads = [effective.get(k) for k in keys]
    if any(r is None for r in reads):
        return "cant_tell", list(_NEEDED)
    if not any(reads) and not any((visible or {}).get(k) for k in keys):
        return "cant_tell", list(_NEEDED)
    missing = [p for (_, p, _), held in zip(_CHAIN, reads) if p not in held and "ALL_PRIVILEGES" not in held]
    return ("missing" if missing else "readable"), missing


def _sees_grants(sp, securable_type: str, full_name: str, *, deadline: float,
                 clock: Callable[[], float], sleep: Callable[[float], None]) -> bool:
    """L2 (Bug B): whether the app can see a securable's grants. The effective read with no principal lists every
    principal's privileges on it (inherited ones too), so any privilege listed means the app reads grants there; an
    empty or refused read means it can't tell, and that is not a missing grant. Read by effective_privileges (PX2)."""
    try:
        return bool(effective_privileges(sp, securable_type, full_name, None, deadline=deadline, clock=clock,
                                         sleep=sleep))
    except Exception as exc:  # noqa: BLE001 - an unread securable can't be seen into: can't tell
        logger.info("Genie One Eval access: a grants visibility read failed (%s)", error_class(exc))
        return False


def _visible_grants(sp, refs: list[str], effective: dict[tuple[str, str], frozenset[str] | None], *,
                    clock: Callable[[], float] | None = None,
                    sleep: Callable[[float], None] | None = None) -> dict[tuple[str, str], bool]:
    """L2 (Bug B): whether the app can see the grants on each securable of a data asset whose group reads are all empty
    (the only case that needs it: any non-empty read settles the chain). Read once per securable, within the budget."""
    clock = _monotonic if clock is None else clock
    sleep = _pause if sleep is None else sleep
    deadline = clock() + ACCESS_BUDGET_S
    keys: list[tuple[str, str]] = []
    for ref in refs:
        parts = _parts(ref)
        if parts is None:
            continue
        chain = [(t, ".".join(parts[:n])) for t, _, n in _CHAIN]
        if all(effective.get(k) == frozenset() for k in chain):
            keys += [k for k in chain if k not in keys]
    if not keys:
        return {}

    def read(key: tuple[str, str]) -> bool:
        if clock() >= deadline:
            return False
        return _sees_grants(sp, *key, deadline=deadline, clock=clock, sleep=sleep)

    with ThreadPoolExecutor(max_workers=ACCESS_WORKERS) as pool:
        return dict(zip(keys, pool.map(read, keys)))


def unreadable_assets(assets: list[dict], group: str | None,
                      effective: dict[tuple[str, str], frozenset[str] | None],
                      visible: dict[tuple[str, str], bool] | None = None) -> list[AccessBlock]:
    """NIGHT-1 item 2a: each data asset the group is confirmed unable to read (_data_access's ``missing``, the rule GET
    .../access shows), with the GRANTs that fix it. cant_tell and not_confirmed are never in it: a start refuses only
    what the read confirmed."""
    out: list[AccessBlock] = []
    for a in assets:
        if a.get("kind") not in _DATA_KINDS:
            continue
        status, missing = _data_access(a["ref"], group, effective, visible)
        if status == "missing":
            out.append(AccessBlock(asset=a["ref"], missing=missing, grant_sql=_grant_sql(_parts(a["ref"]) or [], missing, group)))
    return out


def group_unreadable(settings: EvalSettings, scope_id: str, group: str, scope_version: int | None) -> list[AccessBlock]:
    """NIGHT-1 item 2a: what ``group`` (the asking group a start picked) can't read of the scope version the run is
    pinned to (PV1: ``scope_version``, else the newest), read live and uncached as GET .../access reads it. [] when that
    version isn't resolved. Read-only."""
    row = pinned_row(settings, scope_id, scope_version)
    if row.resolution is None:
        return []
    assets = [a for a in row.resolution.get("assets") or [] if isinstance(a, dict)]
    data = [a["ref"] for a in assets if a.get("kind") in _DATA_KINDS]
    if not data:
        return []
    sp = _sp()
    effective = _effective_reads(sp, group, data)
    blocks = unreadable_assets(assets, group, effective, _visible_grants(sp, data, effective))
    if not blocks:  # a refusal names the whole run_grants list: the SQL that the read confirmed, and the app's shares
        return []
    return blocks + [_share_block(a["ref"]) for a in assets if a.get("kind") == "genie_agent"]


def refusal_run_grants(settings: EvalSettings, scope_id: str, group: str, scope_version: int | None) -> list[RunGrant]:
    """L2b (api 1.199): the whole run_grants list a start refused for ``group`` names: the same lines GET .../access gives
    (the asking group's and the persona groups' missing SQL GRANTs, then each Genie Agent share), each with its run ID.
    ``scope_version`` is the version the run is pinned to (PV1; None reads the newest). [] when that version isn't
    resolved. Read-only, as group_unreadable reads it."""
    row = pinned_row(settings, scope_id, scope_version)
    if row.resolution is None:
        return []
    assets = [a for a in row.resolution.get("assets") or [] if isinstance(a, dict)]
    version = int(row.resolution.get("scope_version") or row.version)
    data = [a["ref"] for a in assets if a.get("kind") in _DATA_KINDS]
    sp = _sp()
    effective = _effective_reads(sp, group, data) if data else {}
    visible = _visible_grants(sp, data, effective) if effective else {}
    out: list[AssetAccess] = []
    for a in assets:
        ref, kind = a["ref"], a["kind"]
        if kind in _DATA_KINDS:
            status, missing = _data_access(ref, group, effective, visible)
            parts = _parts(ref)
            statements = _grant_statements(ref, parts, missing, group, scope_id, version) if status == "missing" and parts else []
            out.append(AssetAccess(kind=kind, ref=ref, owner=None, owner_kind=None, status=status, missing=missing,
                                   grant_sql=[s.sql for s in statements], app_read=None, grant_statements=statements))
        elif kind == "genie_agent":
            out.append(AssetAccess(kind=kind, ref=ref, owner=None, owner_kind=None, status="readable", missing=[],
                                   grant_sql=[], app_read=None))
    persona = _persona_statements(settings, scope_id, version, group, sp, data) if data else []
    app_id, app_name, names = share_identity(out, settings)
    return run_grants_of(out, scope_id, version, persona, app_id=app_id, app_name=app_name, agent_names=names)


# The check per caller, scope and scope version (genie_one_eval_cache): a new version is a new key.
_ACCESS_READS = read_cache.ReadCache()


@_contained
def get_access(settings: EvalSettings, scope_id: str, caller: str | None = None) -> ScopeAccess:
    """api 1.41: what the scope's asking group can read of the latest resolved version, as the app service principal
    (X.next, ADR-118: by the group's name, before any run). Read-only: nothing is granted, written or stored.

    The version is read every time; with a ``caller``, a complete answer is kept for the cache's TTL
    under that caller, this scope and this version (an answer with a failed owners or grant read is
    not kept)."""
    row = latest_row(settings, scope_id)
    if row.resolution is None:
        raise ScopeRefused(409, "scope_not_resolved", ACCESS_NOT_RESOLVED_DETAIL)
    # Lane M24j (Q25): a re-resolve updates a version in place, so the key names its resolution's time too.
    key = ("access", caller, settings, scope_id, row.version, row.resolution.get("resolved_at")) if caller else None
    return _ACCESS_READS.read(key, lambda: _access_uncached(settings, scope_id, row))


@_contained
def get_access_for_group(settings: EvalSettings, scope_id: str, group: str, caller: str | None = None) -> ScopeAccess:
    """L2b (step 4): the same Access read as get_access, for a named group (a persona's role group, or the run's own
    group) rather than the scope's last-used asking group. Same rules: as the app service principal, by name, read-only.
    With a ``caller`` a complete answer is kept for the cache's TTL, keyed by the group as well."""
    row = latest_row(settings, scope_id)
    if row.resolution is None:
        raise ScopeRefused(409, "scope_not_resolved", ACCESS_NOT_RESOLVED_DETAIL)
    key = ("access-group", group, caller, settings, scope_id, row.version,
           row.resolution.get("resolved_at")) if caller else None
    return _ACCESS_READS.read(key, lambda: _access_uncached(settings, scope_id, row, named_group=group))


class NoCompleteSnapshot(LookupError):
    """The observed evaluation identity has no complete snapshot (uc 1.33): nothing from it is listed."""


@dataclass(frozen=True)
class IdentityView:
    """The newest complete snapshot of the observed evaluation identity (uc 1.33): when it was taken, and each
    asset it saw, by (kind, ref), with its title (None when the listing gave none)."""

    recorded_at: datetime
    assets: dict[tuple[str, str], str | None]


def _identity_view(settings: EvalSettings, principal: str | None) -> IdentityView | None:
    """The newest COMPLETE snapshot of ``principal`` and its assets; None with no principal or no complete
    snapshot. An incomplete snapshot is never read as the identity's view. A failed read raises."""
    if not principal:
        return None
    rows = store._rows_or_empty(
        settings,
        f"SELECT snapshot_id, recorded_at FROM {settings.table('eval_identity_snapshots')} "
        "WHERE principal = :principal AND complete = true ORDER BY recorded_at DESC LIMIT 1",
        {"principal": principal})
    if not rows:
        return None
    snapshot_id = rows[0]["snapshot_id"]
    assets = store._rows_or_empty(
        settings,
        f"SELECT kind, ref, title FROM {settings.table('eval_identity_assets')} WHERE snapshot_id = :snapshot_id",
        {"snapshot_id": snapshot_id})
    return IdentityView(recorded_at=store.as_datetime(rows[0]["recorded_at"]),
                        assets={(a["kind"], a["ref"]): a.get("title") for a in assets})


def _app_view(settings: EvalSettings) -> tuple[IdentityView | None, bool]:
    """(the app service principal's newest complete snapshot or None, whether it was read): an unreadable snapshot, or
    an unresolved principal, answers as no view, and the answer that uses it is then not kept (its read is not
    complete)."""
    try:
        principal = _app_snapshot_principal()
        if principal is None:
            logger.warning("Genie One Eval scopes: the app service principal's ID unresolved; no snapshot read")
            return None, False
        return _identity_view(settings, principal), True
    except Exception as exc:  # noqa: BLE001 - the class only; the access answer still comes
        logger.warning("Genie One Eval scopes: the app's snapshot not read (%s)", error_class(exc))
        return None, False


def _agent_status(ref: str, view: IdentityView | None) -> tuple[str, datetime | None]:
    """A Genie Agent's status and its snapshot's age (api 1.68): readable when the snapshot saw it, missing when
    it didn't, not_confirmed with no age when there is no complete snapshot."""
    if view is None:
        return "not_confirmed", None
    return ("readable" if ("genie_agent", ref) in view.assets else "missing"), view.recorded_at


def _access_uncached(settings: EvalSettings, scope_id: str, row: ScopeRow,
                     named_group: str | None = None) -> tuple[ScopeAccess, bool]:
    """The answer for a resolved version, and whether it is complete (so it may be kept). The asking group's effective
    privileges are read by its name before any run (X.next, ADR-118 ID-5 item 6); what its runs observed confirms its
    identity, and its snapshot (keyed by the group's ID) is read only once observed. ``named_group`` (L2b): read this
    group instead, as a group no run has recorded (identity unknown, no snapshot, no persona groups listed)."""
    assets = [a for a in row.resolution.get("assets") or [] if isinstance(a, dict)]
    version = int(row.resolution.get("scope_version") or row.version)
    sp = _sp()
    if named_group is None:
        identity, asking_group, _observed = _asking_identity(settings, scope_id)
    else:
        identity, asking_group = "unknown", AskingGroupRef(name=named_group)
    group = asking_group.name if asking_group is not None else None
    data = [a["ref"] for a in assets if a.get("kind") in _DATA_KINDS]
    failed: list[str] = []
    owners = _owners(settings, data, failed) if data else {}
    effective = _effective_reads(sp, group, data) if group and data else {}
    visible = _visible_grants(sp, data, effective) if effective else {}
    view, view_read = _app_view(settings)
    complete = not failed and view_read and all(held is not None for held in effective.values())
    out: list[AssetAccess] = []
    for a in assets:
        ref, kind = a["ref"], a["kind"]
        if kind == "genie_agent":
            app_read = "ok" if a.get("status") == "ok" else "share_needed"
            status, recorded_at = _agent_status(ref, view)
            out.append(AssetAccess(kind=kind, ref=ref, owner=None, owner_kind=None, status=status,
                                   missing=[], grant_sql=[], app_read=app_read, recorded_at=recorded_at))
            continue
        if kind not in _DATA_KINDS:
            app_read = "ok" if a.get("status") == "ok" else "share_needed"
            out.append(AssetAccess(kind=kind, ref=ref, owner=None, owner_kind=None, status="not_confirmed",
                                   missing=[], grant_sql=[], app_read=app_read))
            continue
        status, missing = _data_access(ref, group, effective, visible)
        parts = _parts(ref)
        owner = owners.get(ref)
        out.append(AssetAccess(kind=kind, ref=ref, owner=owner, owner_kind=_owner_kind(owner), status=status,
                               missing=missing, grant_sql=_grant_sql(parts, missing, group) if parts else [],
                               app_read=None,
                               grant_statements=_grant_statements(ref, parts, missing, group, scope_id, version)
                               if parts else []))
    # asking_group is absent (never null) when the scope has no asking group yet (the contract's ScopeAccess)
    named = {"asking_group": asking_group} if asking_group is not None else {}
    # L2b: a named group's read (get_access_for_group) reads no persona's groups; only the scope's own answer lists them.
    persona = _persona_statements(settings, scope_id, version, group, sp, data) if data and named_group is None else []
    app_id, app_name, names = share_identity(out, settings)
    answer = ScopeAccess(scope_id=scope_id, scope_version=version,
                         identity=identity, checked_at=_now(), assets=out,
                         run_grants=run_grants_of(out, scope_id, version, persona, app_id=app_id, app_name=app_name,
                                                  agent_names=names), **named)
    return answer, complete


def _persona_statements(settings: EvalSettings, scope_id: str, version: int,
                        asking_group: str | None, sp, data: list[str]) -> list[GrantStatement]:
    """L2 (step 1): the GRANT statements for each registered persona's group that the group's own read shows missing
    (status missing only: a cant_tell persona group is not guessed at). A persona whose group is the asking group adds
    nothing. Read as the app's service principal, by each group's name, like the asking group's read."""
    from backend.services import genie_one_eval_personas as personas  # local: personas imports this module

    out: list[GrantStatement] = []
    for role in dict.fromkeys(personas.role_groups(settings, scope_id)):
        if role == asking_group:
            continue
        effective = _effective_reads(sp, role, data)
        visible = _visible_grants(sp, data, effective)
        for ref in data:
            status, missing = _data_access(ref, role, effective, visible)
            parts = _parts(ref)
            if status == "missing" and parts:
                out += _grant_statements(ref, parts, missing, role, scope_id, version)
    return out


APP_GRANTEE = "app service principal"  # who a Genie Agent share is for: the app's own identity, named in words
_SECURABLE_ORDER = {"CATALOG": 0, "SCHEMA": 1, "TABLE": 2}


GRANTS_UNREADABLE = "grants_unreadable"  # uc 1.81: every read of the chain empty, the grants there unseen (rule B)
UNSAFE_NAME = "unsafe_name"  # uc 1.81: a ref that isn't catalog.schema.name
GROUP_REFUSED = "group_refused"  # uc 1.81: the allow-list refused the persona's group name


def _group_states(sp, group: str, data: list[str]) -> dict:
    """L5 (benchmark 1.68): one asking group's persona_access entry (uc 1.81): its state per data asset by the one rule
    (_data_access): readable, missing or cant_tell, with a code per cant_tell asset (cant_tell), and reason null. A read
    that fails leaves no asset read at all, reason read_failed:<ErrorClass> (the job reads each as unknown access)."""
    failures: dict[tuple[str, str], str] = {}
    try:
        effective = _effective_reads(sp, group, data, failures=failures) if data else {}
        visible = _visible_grants(sp, data, effective) if effective else {}
    except Exception as exc:  # noqa: BLE001 - a read that fails is no read: unknown access, never missing
        logger.warning("Genie One Eval persona access: the group's read failed (%s)", error_class(exc))
        return {"role_group": group, "assets": {}, "reason": read_failed(exc), "cant_tell": {}}
    assets: dict[str, str] = {}
    cant_tell: dict[str, str] = {}
    for ref in data:
        status = _data_access(ref, group, effective, visible)[0]
        assets[ref] = status if status in ("readable", "missing") else "cant_tell"
        if assets[ref] == "cant_tell":
            cant_tell[ref] = _cant_tell_code(ref, effective, failures)
    return {"role_group": group, "assets": assets, "reason": None, "cant_tell": cant_tell}


def _cant_tell_code(ref: str, effective: dict, failures: dict) -> str:
    """uc 1.81: why one asset is cant_tell: its name, a read of its chain that failed or wasn't started, or else (every
    read of the chain answered empty) the app can't see the grants there."""
    parts = _parts(ref)
    if parts is None:
        return UNSAFE_NAME
    for securable_type, _, n in _CHAIN:
        key = (securable_type, ".".join(parts[:n]))
        if effective.get(key) is None:
            return failures.get(key, READ_TIMEOUT)
    return GRANTS_UNREADABLE


def benchmark_scope_version(settings: EvalSettings, scope_id: str, benchmark_version: int) -> int | None:
    """PX1: the scope version a benchmark version was generated from, as the job pins the run to it (prepare reads
    ``benchmark_items.scope_version``). None when the version holds no items of this scope, or its items name more than
    one scope version."""
    rows = store._rows_or_empty(
        settings, f"SELECT DISTINCT scope_version FROM {settings.table('benchmark_items')} "
                  "WHERE scope_id = :scope_id AND benchmark_version = :benchmark_version",
        {"scope_id": scope_id, "benchmark_version": benchmark_version})
    versions = {int(r["scope_version"]) for r in rows if r.get("scope_version") is not None}
    return versions.pop() if len(versions) == 1 else None


SCOPE_UNRESOLVED = "scope_unresolved"  # uc 1.81: the pinned scope version has no resolution


def persona_access(settings: EvalSettings, scope_id: str, scope_version: int | None) -> tuple[dict[str, dict], str | None]:
    """L5 (benchmark 1.68, the human's persona model): each registered persona's asking group's read access to the scope's
    data assets, read by the app as its service principal at run start and recorded in the run's config. A persona's
    expectation is derived from it by the job (scorers/persona.derive). The assets are the ones the run is pinned to
    (``scope_version``, PX1: the version the benchmark was generated from; a newer saved version may be unresolved); None
    (a set that pins no scope version) reads the newest.

    PX2 (uc 1.81): (entries, reason). Each entry is _group_states' (role_group, assets, reason, cant_tell); a persona
    whose group the allow-list refuses has an entry too, with no group and reason group_refused, so it says why. reason
    is scope_unresolved, with no entries, when that version has no resolution; else None."""
    from backend.services import genie_one_eval_personas as personas  # local: personas imports this module

    row = pinned_row(settings, scope_id, scope_version)
    if row.resolution is None:
        return {}, SCOPE_UNRESOLVED
    assets = [a for a in row.resolution.get("assets") or [] if isinstance(a, dict)]
    data = [a["ref"] for a in assets if a.get("kind") in _DATA_KINDS]
    sp = _sp()
    out: dict[str, dict] = {}
    by_group: dict[str, dict] = {}
    for r in personas._rows(settings, scope_id):
        persona_id, group = r.get("persona_id"), r.get("role_group")
        try:
            personas.checked_role_group(group)
        except (ValueError, TypeError):
            # the name is never recorded or read: its persona is unknown access, and says so
            out[persona_id] = {"role_group": None, "assets": {}, "reason": GROUP_REFUSED, "cant_tell": {}}
            continue
        if group not in by_group:
            by_group[group] = _group_states(sp, group, data)
        entry = by_group[group]
        out[persona_id] = {**entry, "assets": dict(entry["assets"]), "cant_tell": dict(entry["cant_tell"])}
    return out, None


def share_id(scope_id: str, version: int, agent_id: str) -> str:
    """L2 step 2: the ID of one Genie Agent share line (a hash of the scope, its version and the share), as a GRANT's
    statement_id is. POST .../access/grants/run takes it."""
    return statement_id(scope_id, version, f"CAN_MANAGE genie {agent_id}")


def share_identity(assets: list[AssetAccess], settings: EvalSettings) -> tuple[str, str | None, dict[str, str]]:
    """SH-1 (api 1.201): what a share line names: the app's service principal application ID and display name, read as
    the app (nothing is granted by the read), and each Genie Agent's title from the asking group's newest complete
    identity snapshot (read as the app, the same source as the dashboards list; no caller-token read, ADR-119). Read only
    when the scope has a Genie Agent; an unreadable part is empty, never an error. No snapshot or no title: the agent
    is named by its ID."""
    if not any(a.kind == "genie_agent" for a in assets):
        return "", None, {}
    app_id, app_name = "", None
    try:
        sp = _sp()
        app_id = grants.app_sp_application_id(sp)
        app_name = str(getattr(sp.current_user.me(), "display_name", "") or "") or None
    except Exception as exc:  # noqa: BLE001 - the share's words fall back to the placeholders
        logger.info("Genie One Eval scopes: the app's principal unread (%s)", error_class(exc))
    names: dict[str, str] = {}
    try:
        view = _identity_view(settings, _app_snapshot_principal())
        if view is not None:
            names = {ref: title for (kind, ref), title in view.assets.items() if kind == "genie_agent" and title}
    except Exception as exc:  # noqa: BLE001 - the agents are named by ID when the snapshot can't be read
        logger.info("Genie One Eval scopes: the agents' names unread (%s)", error_class(exc))
    return app_id, app_name, names


def run_grants_of(assets: list[AssetAccess], scope_id: str, version: int,
                  persona_statements: Iterable[GrantStatement] = (), *, app_id: str = "",
                  app_name: str | None = None, agent_names: dict[str, str] | None = None) -> list[RunGrant]:
    """L2 (api 1.198): the one combined list a run needs. Every SQL GRANT the asking group lacks, and every GRANT the
    scope's persona groups lack (``persona_statements``, each to its own group), deduplicated and ordered catalog,
    schema, tables; then each Genie Agent share the app needs: CAN MANAGE on every genie_agent in the resolution.
    SH-1 (api 1.201): a share names the agent (``agent_names``) and the app (``app_id``, ``app_name``) when known."""
    names = agent_names or {}
    sql: list[tuple[int, RunGrant]] = []
    seen: set[str] = set()
    statements = [st for a in assets for st in a.grant_statements] + list(persona_statements)
    for st in statements:
        if st.sql in seen:
            continue
        seen.add(st.sql)
        sql.append((_SECURABLE_ORDER[st.securable_type],
                    RunGrant(kind="sql", id=st.id, asset=st.securable, grantee=st.grantee, sql=st.sql)))
    sql.sort(key=lambda pair: pair[0])  # stable: the assets' order within each securable type
    shares: list[RunGrant] = []
    for a in assets:
        if a.kind == "genie_agent" and a.ref not in {s.agent_id for s in shares}:
            shares.append(RunGrant(kind="genie_agent_share", id=share_id(scope_id, version, a.ref), asset=a.ref,
                                   grantee=app_id or APP_GRANTEE, agent_id=a.ref, permission="CAN_MANAGE",
                                   agent_name=names.get(a.ref), grantee_name=app_name))
    return [grant for _, grant in sql] + shares


def _share_block(agent_id: str) -> AccessBlock:
    """L2 (api 1.198): one Genie Agent share as an AccessBlock: the agent's ID and CAN MANAGE, no SQL."""
    return AccessBlock(asset=agent_id, missing=[], grant_sql=[], kind="genie_agent_share", agent_id=agent_id,
                       agent_name=None, permission="CAN_MANAGE")




# ── plans ───────────────────────────────────────────────────────────────────────────

def _resolved(row: ScopeRow) -> dict:
    if row.resolution is None:
        raise ScopeRefused(409, "scope_not_resolved", NOT_RESOLVED_DETAIL)
    return row.resolution


_NOT_PLANNED_FIELDS = ("asset_ref", "shape", "route_type", "measure", "group_by", "filters", "time_grain")


# ── the default plan's inputs (scope 1.27; the values read, scope 1.29) ────────────────

# Each asset's values, per caller, scope and scope version (scope 1.29, AC-WI-M3G-29.6): only a successful read is
# kept, so an unread asset (timed_out or read_failed) is read again by the next plan read.
_VALUE_READS = read_cache.ReadCache()
_VALUES_RUN_AS = "app_sp"
_values_clock: Callable[[], float] = time.monotonic  # the values read's budget clock (tests inject one)
_NOT_KEPT = object()


@dataclass(frozen=True)
class _ReadRows:
    """The result generate.values reads: its row count and every row, as (dimension, value)."""

    row_count: int
    rows_sample: list


def _values_execute(settings: EvalSettings):
    def execute(sql: str, *, run_as: str) -> _ReadRows:
        if run_as != _VALUES_RUN_AS:
            raise PermissionError("run_as: the values read runs as app_sp only")
        rows = store.execute(settings, sql)  # as the app SP; raises StatementError on a failed read
        return _ReadRows(row_count=len(rows), rows_sample=[[r.get("dimension"), r.get("value")] for r in rows])
    return execute


def _plan_values(settings: EvalSettings, caller: str, resolution: dict,
                 semantics) -> tuple[dict[str, dict[str, list[str]]], list[dict]]:
    """Each ok data asset's low-cardinality values (generate.values' bounded read, scope 1.29), and the assets it
    didn't read, each with its reason (api 1.72 values_unread). An asset already read for this scope version comes
    from the cache and makes no statement; an unread one is never kept."""
    from genie_one_eval.generate import values as values_read

    sem = {s.asset_ref: s for s in semantics}
    version = resolution.get("scope_version")
    # Lane M24j (Q25): a re-resolve updates a version in place, so the key names its resolution's time too.
    key = lambda ref: ("values", caller, settings, resolution.get("scope_id"), version, resolution.get("resolved_at"), ref)  # noqa: E731
    out: dict[str, dict[str, list[str]]] = {}
    todo: dict[str, list[str]] = {}
    for asset in resolution.get("assets") or []:
        ref = asset.get("ref")
        if asset.get("status") != "ok" or asset.get("kind") == "genie_agent" or ref not in sem:
            continue
        kept = _VALUE_READS.read(key(ref), lambda: (_NOT_KEPT, False))  # a lookup: a miss stores nothing
        if kept is _NOT_KEPT:
            todo[ref] = values_read.candidate_dimensions(sem[ref])
        else:
            out[ref] = kept
    read = values_read.read_assets(_values_execute(settings), todo, run_as=_VALUES_RUN_AS,
                                   budget_s=VALUES_READ_BUDGET_S, parallel=VALUES_READ_PARALLEL,
                                   clock=_values_clock)
    for ref, found in read.values.items():
        out[ref] = _VALUE_READS.read(key(ref), lambda found=found: (found, True))
    unread = [{"asset_ref": ref, "reason": reason} for ref, reason in sorted(read.unread.items())]
    if unread:
        logger.info("Genie One Eval scopes: values unread for %d assets (%s)", len(unread),
                    ", ".join(sorted({u["reason"] for u in unread})))
    return {ref: vals for ref, vals in out.items() if vals}, unread


def registered_personas_of(settings: EvalSettings, scope_id: str) -> tuple[str, ...]:
    """scope 1.49 (W81): the persona IDs the planner reads for a scope (the default plan's persona cell, the estimate's
    count, the start's): the personas table's rows for its scope_id, the one source. The definition's list isn't read.
    A table the job hasn't created reads as none stored, so the default persona only."""
    from genie_one_eval.generate.plan import registered_personas

    rows = store._rows_or_empty(
        settings, f"SELECT persona_id FROM {settings.table('personas')} WHERE scope_id = :scope_id",
        {"scope_id": scope_id})
    return registered_personas(rows)


def mark_plan_recheck(settings: EvalSettings, scope_id: str) -> None:
    """scope 1.49 (W81): a persona the planner now reads (a persona_id the personas table didn't hold) makes a saved plan
    stale, so the plan is stored needs_recheck, as a resolve that changes what the plan was checked against stores it
    (1.36). The person checks and saves it again; a save stores it without the flag. No plan saved: nothing to mark."""
    rows = _rows(settings, "scope_id = :scope_id ORDER BY version DESC LIMIT 1", {"scope_id": scope_id})
    if not rows or rows[0].get("plan_json") is None:  # read raw: a save never fails on the row's other columns
        return
    plan = _loads(rows[0]["plan_json"], "plan_json")
    if plan.get("needs_recheck"):
        return
    _update_in_place(settings, scope_id, int(rows[0]["version"]), {"plan_json": {**plan, "needs_recheck": True}})


def _plan_inputs(settings: EvalSettings, scope_id: str, caller: str, resolution: dict,
                 semantics) -> tuple[dict, list[dict]]:
    """The default plan's inputs (scope 1.27, AC-WI-M3G-29.1, 29.2; scope 1.29): the next benchmark version (the
    latest stored + 1, or 1), the pattern_id of every stored item (only that column is read), and the values of the
    bounded read; and the assets that read left unread. A table the job hasn't created reads as none stored."""
    latest = store._rows_or_empty(
        settings, f"SELECT MAX(benchmark_version) AS benchmark_version FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id", {"scope_id": scope_id})
    top = latest[0]["benchmark_version"] if latest else None
    # scope 1.50 (Wave C fix 2): the live carried items' keys only (runnable and unretired, as the store carries them);
    # a retired or excluded item's pattern is free to plan again
    used = store._rows_or_empty(
        settings, f"SELECT DISTINCT pattern_id FROM {settings.table('benchmark_items')} WHERE scope_id = :scope_id "
        f"AND {_runnable_where()}", {"scope_id": scope_id})
    values, unread = _plan_values(settings, caller, resolution, semantics)
    return {
        "benchmark_version": 1 if top is None else int(top) + 1,
        "used_pattern_ids": [r["pattern_id"] for r in used if r["pattern_id"] is not None],
        "values": values,
    }, unread


def _unsaved(result, values_unread: list[dict] | None = None) -> Plan:
    """The planner's plan, not stored, and each cell it built and wouldn't emit (api 1.28); with the assets the
    values read left unread (api 1.72)."""
    not_planned = [{**{k: cell[k] for k in _NOT_PLANNED_FIELDS}, "code": code} for cell, code in result.dropped]
    return Plan.model_validate({**result.plan, "plan_version": None, "not_planned": not_planned,
                                "values_unread": values_unread or []})


@_contained
def get_plan(settings: EvalSettings, scope_id: str, caller: str) -> Plan:
    """The latest row's saved plan, its forecasts recomputed live (W6, scope 1.24) and its recheck read (recheck_view,
    scope 1.46), else the default plan from its resolution (not stored). GQ-5 D1: a stored default plan an older planner
    built (no person shaped it) isn't served; today's default is, in its place."""
    from genie_one_eval.generate.plan import PlanRefused, default_plan, forecast_cells

    row = latest_row(settings, scope_id)
    resolution = _resolved(row)
    stored = served_plan(row.plan)  # W76: the scope's read serves the same plan (a stale default is none)
    try:
        sp = _sp()
        semantics = read_plan_semantics(sp, resolution)
        joins = read_join_inputs(sp, resolution, semantics)  # AC-WI-M3G-31.3 (restated): the cross cells' join evidence
        if stored is not None:  # scope 1.21: a cell whose asset reads nothing now is refused, as its estimate is
            try:
                return Plan.model_validate(forecast_cells(stored, resolution, semantics, joins))
            except PlanRefused:
                # api 1.153 (lane M24j follow-up): a plan a resolve changed under reads as saved, so it can be
                # checked and saved again; a plan checked against this resolution is refused as before.
                if stored.get("recheck_reason") != RESOLUTION_CHANGED:
                    raise
                return Plan.model_validate(stored)
        inputs, unread = _plan_inputs(settings, scope_id, caller, resolution, semantics)
        result = default_plan(row.definition, resolution, semantics, created_by=caller, created_at=_text(_now()),
                              joins=joins, **inputs)
    except PlanRefused as exc:
        raise _plan_refusal(exc) from None
    return _unsaved(result, unread)


# Lane BR2: a brief's model calls end by this many seconds after the brief started. The planner makes at most two (one
# repair); each is one request of at most TIMEOUT_S (no inner retry), and a call after the first starts only when it can
# end by the budget. The proposal's deadline (DEADLINE_S, 240 s) keeps TIMEOUT_S beyond it for the reads before the first.
BRIEF_BUDGET_S = 150.0


def _completer(settings: EvalSettings, sp_client, scope_id: str = "", failures: list[str] | None = None,
               started: float | None = None):
    """``complete(prompt, fields)`` on the gateway route, sending the prompt's text from the engine schema's Prompt
    Registry (mlflow_conventions 1.9); built per call, so a missing route or a prompt the registry can't give fails
    inside the planner's boundary as brief_call_failed. Lane W20: the failure's reason (``model_failure``) is appended to
    ``failures``, since the planner's boundary keeps only brief_call_failed. Lane BR2: one request a call (the planner's
    repair is its retry), and with ``started`` (a ``time.monotonic()``), a call after the first that couldn't end by
    BRIEF_BUDGET_S isn't sent: it raises TimeoutError (model_timeout), and the planner keeps a refusal it was repairing."""
    sent = [0]

    def complete(prompt, fields):
        from genie_one_eval.contracts.run import scope_key
        from genie_one_eval.scorers.ai import TIMEOUT_S, GenerateCompleter, ModelCalls
        from genie_one_eval.scorers.prompts.registry import PromptRegistry

        try:
            if started is not None and sent[0] and time.monotonic() - started + TIMEOUT_S > BRIEF_BUDGET_S:
                raise TimeoutError("brief budget")
            sent[0] += 1
            prompts = PromptRegistry(settings.catalog or "", settings.schema or "")
            return GenerateCompleter(sp_client, settings.llm_endpoint, prompts, kind="generate_plan",
                                     calls=ModelCalls(), run_id=str(uuid.uuid4()),
                                     scope=scope_key(scope_id), attempts=1)(prompt, fields)
        except Exception as exc:
            if failures is not None:
                failures.append(model_failure(exc))
            raise
    return complete


# Lane W20: why a brief's model call failed, as BriefFailure codes (api 1.212).
MODEL_TIMEOUT, MODEL_RATE_LIMITED, MODEL_UNAVAILABLE = "model_timeout", "model_rate_limited", "model_unavailable"
BRIEF_CALL_FAILED = "brief_call_failed"
_UNAVAILABLE_STATUSES = frozenset({404, 500, 502, 503, 504})


def model_failure(exc: BaseException) -> str:
    """The reason a completer raised ``exc``, from its class and status only (never its text): the gateway's timeout,
    its rate limit (429), the route unreachable or not set (no client, a connection error, 404 or 5xx), else
    brief_call_failed. ``GenerateCallError("exhausted")`` is read by its last attempt's ``cause``."""
    from genie_one_eval.scorers.ai import GenerateCallError

    if isinstance(exc, GenerateCallError):
        code = exc.args[0] if exc.args else None
        if code in ("client_unavailable", "sdk_retries_on"):
            return MODEL_UNAVAILABLE
        if code != "exhausted" or exc.cause is None:
            return BRIEF_CALL_FAILED  # a prompt the registry can't give
        exc = exc.cause
    name = type(exc).__name__
    status = getattr(exc, "status_code", None)
    if isinstance(exc, TimeoutError) or "Timeout" in name:
        return MODEL_TIMEOUT
    if status == 429 or name == "RateLimitError":
        return MODEL_RATE_LIMITED
    if status in _UNAVAILABLE_STATUSES or "Connection" in name:
        return MODEL_UNAVAILABLE
    return BRIEF_CALL_FAILED


def _brief_base(settings: EvalSettings, scope_id: str, caller: str, row: ScopeRow, resolution: dict,
                semantics) -> dict:
    """Lane BR2 (scope 1.59): the plan a brief edits, the one the person sees: the saved plan the plan read serves
    (served_plan) when every cell is on an ok asset of this resolution, else today's default from the plan read's own
    inputs. No join evidence is read (lane W20), so a default's ratio cross cell that only the join evidence relates
    isn't offered; the save re-reads the joins for the plan it stores."""
    from genie_one_eval.generate.plan import default_plan

    stored = served_plan(row.plan)
    ok = {a["ref"] for a in resolution.get("assets") or [] if a.get("status") == "ok"}
    if stored is not None and all(c.get("asset_ref") in ok for c in stored.get("cells") or []):
        return stored
    inputs, _ = _plan_inputs(settings, scope_id, caller, resolution, semantics)
    return default_plan(row.definition, resolution, semantics, created_by=caller, created_at=_text(_now()),
                        **inputs).plan


@_contained
def plan_from_brief(settings: EvalSettings, scope_id: str, brief: str, caller: str) -> Plan:
    """Lane W20: no join evidence is read. A brief never proposes a cross cell (the engine refuses one), and only a cross
    cell's forecast reads the joins; the save re-reads them for the plan it stores (save_plan).

    Lane BR2 (scope 1.59): the brief edits the plan the person sees (``_brief_base``), so the model is given its cells by
    cell_id and an ordinary steer is new targets for them; at most two model calls, ended by BRIEF_BUDGET_S."""
    from genie_one_eval import diagnostics
    from genie_one_eval.generate.plan import PlanRefused
    from genie_one_eval.generate.plan import plan_from_brief as engine_plan_from_brief

    started = time.monotonic()
    diagnostics.install()
    row = latest_row(settings, scope_id)
    resolution = _resolved(row)
    sp = _sp()
    semantics = read_plan_semantics(sp, resolution)
    failures: list[str] = []
    try:
        current = _brief_base(settings, scope_id, caller, row, resolution, semantics)
        result = engine_plan_from_brief(brief, row.definition, resolution, semantics,
                                        _completer(settings, sp, scope_id, failures, started), created_by=caller,
                                        created_at=_text(_now()), current=current)
    except PlanRefused as exc:
        refusal = _plan_refusal(exc)
        if isinstance(refusal, BriefCallFailed):
            refusal.reason = failures[-1] if failures else BRIEF_CALL_FAILED
        raise refusal from None
    return _unsaved(result)


@_contained
def save_plan(settings: EvalSettings, scope_id: str, body: SavePlanRequest, caller: str) -> Plan:
    """uc and api 1.153 (lane M24j follow-up): the plan, at plan_version one above the scope's last, stored on the
    latest version in place, replacing any plan it held; no version is written. Validated against that version's
    resolution, so it's stored without needs_recheck: saving it again is the recheck."""
    from genie_one_eval.generate.plan import PLANNER_VERSION, PlanRefused, forecast_cells, validate_plan

    current = latest_row(settings, scope_id)
    resolution = _resolved(current)
    sp = _sp()
    # A generate run of the scope reads this row's plan, which the save replaces in place, so none may be live.
    if _held(settings, sp, scope_id):
        raise _running_refusal(settings, sp, scope_id)
    semantics = read_plan_semantics(sp, resolution)  # live, as the planner and generate read them (review A P2-1)
    joins = read_join_inputs(sp, resolution, semantics)
    now = _now()
    version = current.version
    plan_version = max(_plan_rows(settings, scope_id), default=0) + 1
    # scope 1.46 (GQ-5 D1): a save is the person's recheck, so the plan is stored under today's planner
    doc = {"schema_version": 1, "scope_id": scope_id, "scope_version": version,
           "plan_version": plan_version, **body.model_dump(mode="json"),
           "planner_version": PLANNER_VERSION, "created_by": caller, "created_at": _text(now)}
    try:  # the saved forecasts are the live ones the plan read gives (scope 1.24, 1.26): the join's evidence included
        doc = forecast_cells(doc, resolution, semantics, joins)
        validate_plan(doc, resolution, semantics)
    except PlanRefused as exc:
        raise _plan_refusal(exc) from None
    try:
        plan = scope_contract.parse_plan(doc).model_dump(mode="json")
    except scope_contract.ScopeError as exc:
        raise DefinitionInvalid(("body", exc.path), exc.problem) from None
    _update_in_place(settings, scope_id, version, {"plan_json": plan})
    return Plan.model_validate(plan)


def _saved_plan(settings: EvalSettings, scope_id: str, plan_version: int | None) -> ScopeRow:
    latest_row(settings, scope_id)
    plans = _plan_rows(settings, scope_id)
    if not plans or (plan_version is not None and plan_version not in plans):
        raise ScopeNotFound(scope_id)
    return plans[plan_version if plan_version is not None else max(plans)]


@_contained
def get_estimate(settings: EvalSettings, scope_id: str, plan_version: int | None) -> CostEstimate:
    from genie_one_eval.generate.plan import (
        GENERATE_FINISHED,
        RUN_FINISHED,
        PlanRefused,
        estimate,
        generate_pace,
        run_pace,
    )

    # api 1.153 (lane M24j): a plan_version is the plan a generate run recorded for it first (a benchmark's repeats,
    # Settings' Repeats line, Run benchmark), then the scope's stored plans; neither is 404, never a guess.
    recorded = None if plan_version is None else _recorded_plan(settings, scope_id, plan_version)
    row = recorded if recorded is not None else _saved_plan(settings, scope_id, plan_version)
    pace = (generate_pace(_finished(settings, "generate_runs", "summary_json", GENERATE_FINISHED)),
            run_pace(_finished(settings, "runs", "cost_json", RUN_FINISHED)))
    resolution = _resolved(row)
    try:  # the forecast is recomputed from the live semantics; a table cell's that don't read is refused (review A P2-2)
        est = scope_contract.CostEstimate.model_validate(
            estimate(row.plan, row.definition, repeats=REPEATS, resolution=resolution,
                     semantics=read_plan_semantics(_sp(), resolution), pace=pace,
                     personas=registered_personas_of(settings, scope_id)))
    except PlanRefused as exc:
        raise _plan_refusal(exc) from None
    return CostEstimate.model_validate(est.model_dump(mode="json"))


def _finished(settings: EvalSettings, table: str, units: str, statuses: tuple[str, ...]) -> list[dict]:
    """scope.yaml 1.12: the newest finished rows of ``table`` (status in ``statuses``), any scope, as
    ``generate_pace`` and ``run_pace`` read them; none before the table exists."""
    from genie_one_eval.generate.plan import PACE_RUNS

    rows = store._rows_or_empty(
        settings,
        f"SELECT status, started_at, finished_at, {units} FROM {settings.table(table)} "
        f"WHERE status IN ({', '.join(repr(s) for s in statuses)}) AND finished_at IS NOT NULL "
        + ("AND kind IS NULL " if table == "generate_runs" else "") +  # uc 1.51: a curated save's hold has no pace
        f"ORDER BY finished_at DESC LIMIT {PACE_RUNS}",
        {},
    )
    return [{**r, "started_at": store.as_datetime(r["started_at"]),
             "finished_at": store.as_datetime(r["finished_at"])} for r in rows]


# ── generate ────────────────────────────────────────────────────────────────────────

def generate_parameters(settings: EvalSettings, generate_run_id: str, row: ScopeRow) -> dict[str, str]:
    """Exactly ``GENERATE_JOB_KEYS``, strings, as Jobs job parameters are."""
    return {
        "generate_run_id": generate_run_id,
        "catalog": settings.catalog or "",
        "schema": settings.schema or "",
        "scope_id": row.scope_id,
        "scope_version": str(row.version),
        "plan_version": str(row.plan["plan_version"]),
        "warehouse_id": settings.warehouse_id or "",
        "llm_endpoint": settings.llm_endpoint,
        "round_trip_endpoint": settings.round_trip_endpoint,
        "experiment_folder": settings.experiment_folder,
        **HOLDOUT_DEFAULTS,
    }


def _declared(ws, job_id: int) -> set[str]:
    job = ws.jobs.get(job_id)
    return {p.name for p in (getattr(job.settings, "parameters", None) or [])}


def _models_configured(parameters: dict[str, str]) -> bool:
    """The round-trip endpoint is set, and it and the phraser's (the job's llm_endpoint) are of
    two known, different benchmark 1.1 model families: jobs/run_generate.py build_completers'
    rule. Otherwise qualify fails every item with round_trip_model_missing."""
    from genie_one_eval.contracts.benchmark import model_family

    phraser = model_family(parameters["llm_endpoint"])
    round_trip = model_family(parameters["round_trip_endpoint"])
    return (bool(parameters["round_trip_endpoint"]) and phraser is not None
            and round_trip is not None and phraser != round_trip)


# The lead's stale rule (batch 5 review P1-1, P2-1, P2-2): Jobs decides whether a live (queued or
# running) generate_runs row's run is alive, whatever the row's status. A row with a job run holds
# its scope until get_run reports a terminal life cycle or no such run. A row with none holds for
# UNRECORDED_START_STALE_SECONDS (its start may be between the insert and run_now), then only while
# one of the generate job's active runs carries its generate_run_id. A Jobs read that fails holds
# the scope until STALE_CEILING_SECONDS after the row started. The router never modifies a stale row.
TERMINAL_LIFE_CYCLES = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR"})
UNRECORDED_START_STALE_SECONDS = 15 * 60
# Jobs keeps a queued run up to 48 hours, and the generate job's task then has up to 2 hours (its
# proposed timeout_seconds, 7200): no run of the job is still live 72 hours after its row started.
STALE_CEILING_SECONDS = 72 * 60 * 60


def _age(raw: dict, now: datetime) -> float | None:
    try:
        started = store.as_datetime(raw.get("started_at"))
    except (TypeError, ValueError):
        return None
    return None if started is None else (now - started).total_seconds()


def _past_ceiling(raw: dict, now: datetime) -> bool:
    age = _age(raw, now)
    return age is not None and age > STALE_CEILING_SECONDS


def _in_active_runs(ws, job_id: int | None, generate_run_id: str) -> bool:
    """Whether one of the generate job's active runs may be ``generate_run_id``'s. Raises when
    Jobs can't say, a missing job ID included. An active run whose listing carries no
    generate_run_id parameter can't be ruled out, so it counts: only a run naming another
    generate run is excluded."""
    if job_id is None:
        raise LookupError("generate_job_id")
    for run in ws.jobs.list_runs(job_id=job_id, active_only=True):
        named = [getattr(p, "value", None) for p in getattr(run, "job_parameters", None) or []
                 if getattr(p, "name", None) == "generate_run_id"]
        if not named or generate_run_id in named:
            return True
    return False


def _stale(ws, job_id: int | None, raw: dict, now: datetime) -> bool:
    """Anything unread under the ceiling (a failed Jobs read, an unparsable ID or time) isn't
    stale, so it blocks."""
    if raw.get("job_run_id") is None:
        age = _age(raw, now)
        if age is None or age <= UNRECORDED_START_STALE_SECONDS:
            return False
        try:
            return not _in_active_runs(ws, job_id, raw["generate_run_id"])
        except Exception as exc:  # noqa: BLE001 - fail closed up to the ceiling
            logger.warning("Genie One Eval scopes: the generate job's active runs unread (%s)",
                           error_class(exc))
            return age > STALE_CEILING_SECONDS
    try:
        state = getattr(ws.jobs.get_run(run_id=int(raw["job_run_id"])), "state", None)
    except ResourceDoesNotExist:
        # no such run: purged after Jobs' retention, or its job re-created. The SDK raises this for
        # runs/get's "Run N does not exist"; any other 400 or 404 falls to the ceiling.
        return True
    except Exception as exc:  # noqa: BLE001 - fail closed up to the ceiling
        logger.warning("Genie One Eval scopes: a live generate run's job state unread (%s)",
                       error_class(exc))
        return _past_ceiling(raw, now)
    life = getattr(state, "life_cycle_state", None)
    return str(getattr(life, "value", life) or "") in TERMINAL_LIFE_CYCLES


def _holder(settings: EvalSettings, ws, scope_id: str, own: str | None = None) -> str | None:
    """What holds the scope: ``generate`` (a live, non-stale generate run other than ``own``), ``curate`` (uc 1.51,
    lane B7: a curated save's live hold, the same rows and stale rule), or None. A failed read raises, so the caller
    starts nothing."""
    rows = store._rows_or_empty(
        settings,
        f"SELECT generate_run_id, status, job_run_id, started_at, kind FROM {settings.table('generate_runs')} "
        "WHERE scope_id = :scope_id AND status IN ('queued', 'running')",
        {"scope_id": scope_id},
    )
    now = _now()
    live = [r for r in rows if r["generate_run_id"] != own and not _stale(ws, settings.generate_job_id, r, now)]
    if any(r.get("kind") is None for r in live):
        return "generate"
    return HOLD_KIND if live else None


def _held(settings: EvalSettings, ws, scope_id: str, own: str | None = None) -> bool:
    """Whether a live, non-stale generate run or curated save's hold other than ``own`` holds the scope."""
    return _holder(settings, ws, scope_id, own) is not None


def _running_refusal(settings: EvalSettings, ws, scope_id: str, own: str | None = None) -> ScopeRefused:
    """The 409 for a held scope, in the words of what holds it: when only curated saves' holds are live in the table, the
    words say corrections are being saved (lane B7). The words are read from the rows alone, never Jobs again (the
    held check already decided); a failed read gives the generate run's words."""
    try:
        rows = store._rows_or_empty(
            settings, f"SELECT generate_run_id, kind FROM {settings.table('generate_runs')} "
                      "WHERE scope_id = :scope_id AND status IN ('running', 'queued')", {"scope_id": scope_id})
        others = [r for r in rows if r["generate_run_id"] != own]
        curating = bool(others) and all(r.get("kind") == HOLD_KIND for r in others)
    except Exception:  # noqa: BLE001 - the refusal stands; only its words fall back
        curating = False
    return ScopeRefused(409, "generate_running", CURATING_DETAIL if curating else RUNNING_DETAIL)


def _cancel_own(settings: EvalSettings, generate_run_id: str) -> None:
    """A refused start's own row, cancelled while still live. If that fails the row stays queued
    with no job run, and stops counting after UNRECORDED_START_STALE_SECONDS, since no job run
    carries its ID."""
    try:
        _live_update(settings, generate_run_id, "status = 'cancelled', finished_at = :finished_at",
                     {"finished_at": _now()})
    except Exception as exc:  # noqa: BLE001 - the refusal stands either way
        logger.warning("Genie One Eval scopes: a refused start's row not cancelled (%s)",
                       error_class(exc))


# uc 1.59 (lane M24j): columns the router writes only once store/ddl.py ensure_tables has added them. The uc DDL
# ownership rule gives ensure_tables alone the ALTER (the router never ALTERs), so a start never adds one: until the
# column is there (the app's startup schema step and every prepare add it), the start writes the columns the table
# has, and that run's plan reads as not recorded. uc 1.65 (ADR-118, AU-4 decision 1): config_json is the same kind of
# column; a start before it's there writes no asking groups for the run, and the job refuses its hand-off asks.
_LATE_COLUMNS = ("plan_json", "config_json")


def _column_missing(exc: Exception, names: tuple[str, ...]) -> bool:
    text = str(exc)
    return "UNRESOLVED_COLUMN" in text or any(n in text for n in names)


def _insert_generate_row(settings: EvalSettings, row: dict) -> None:
    _ensure(settings, GENERATE_RUNS)
    casts = {"scope_version": "CAST(:scope_version AS INT)", "plan_version": "CAST(:plan_version AS INT)",
             "benchmark_version": "CAST(NULL AS INT)", "job_run_id": "CAST(NULL AS BIGINT)",
             "finished_at": "CAST(NULL AS TIMESTAMP)"}

    def insert(names: list[str]) -> None:
        values = ", ".join(casts.get(n) or (f":{n}" if n in row else "CAST(NULL AS STRING)") for n in names)
        store.execute(settings, f"INSERT INTO {settings.table('generate_runs')} ({', '.join(names)}) "
                                f"VALUES ({values})", {k: v for k, v in row.items() if k in names})

    names = _columns(GENERATE_RUNS)
    dropped: list[str] = []
    while True:
        kept = [n for n in names if n not in dropped]
        try:
            insert(kept)
            return
        except store.StatementError as exc:
            # One INSERT is atomic: the refused one wrote nothing, so the start writes the row without the late column
            # the error names (only those; the others the table has are still written).
            late = [n for n in _LATE_COLUMNS if n in kept and n in str(exc)]
            if not late or not _column_missing(exc, _LATE_COLUMNS):
                raise
            logger.info("Genie One Eval scopes: generate_runs has no %s yet; the run doesn't record it",
                        ", ".join(late))
            dropped.extend(late)


def _plan_copy(settings: EvalSettings, scope_id: str, plan_version: int) -> dict | None:
    """uc 1.59 (lane M24j): the newest plan a generate run of the scope recorded for ``plan_version``; None when no
    run recorded one (a row from before uc 1.59, or a table ensure_tables hasn't added the column to yet)."""
    try:
        rows = store._rows_or_empty(
            settings,
            f"SELECT plan_json FROM {settings.table('generate_runs')} WHERE scope_id = :scope_id "
            "AND plan_version = CAST(:plan_version AS INT) AND plan_json IS NOT NULL "
            "ORDER BY started_at DESC, generate_run_id DESC LIMIT 1",
            {"scope_id": scope_id, "plan_version": plan_version})
    except store.StatementError as exc:
        if _column_missing(exc, _LATE_COLUMNS):
            return None
        raise
    if not rows:
        return None
    try:
        plan = scope_contract.parse_plan(_loads(rows[0]["plan_json"], "plan_json")).model_dump(mode="json")
    except (TypeError, ValueError):
        raise StoredRowInvalid("generate_runs.plan_json: not a Plan") from None
    if plan["scope_id"] != scope_id or plan["plan_version"] != plan_version:
        raise StoredRowInvalid("generate_runs.plan_json: another plan")
    return plan


def _recorded_plan(settings: EvalSettings, scope_id: str, plan_version: int) -> ScopeRow | None:
    """The recorded copy on its scope version's row: that version's definition and resolution, the copy's plan."""
    plan = _plan_copy(settings, scope_id, plan_version)
    if plan is None:
        return None
    return dataclasses.replace(version_row(settings, scope_id, plan["scope_version"]), plan=plan)


def _live_update(settings: EvalSettings, generate_run_id: str, sets: str, params: dict) -> None:
    store.execute(
        settings,
        f"UPDATE {settings.table('generate_runs')} SET {sets} "
        "WHERE generate_run_id = :generate_run_id AND status IN ('queued', 'running')",
        {"generate_run_id": generate_run_id, **params},
    )


def _start_plan(settings: EvalSettings, scope_id: str, plan_version: int) -> ScopeRow:
    """api 1.153 (lane M24j): the scope's draft (its latest version's plan) when ``plan_version`` is the draft's, so a
    draft a resolve marked is refused; any other plan_version, the copy a generate run recorded for it, then a scope
    row that still holds it; else 404."""
    latest = latest_row(settings, scope_id)
    if latest.plan is not None and latest.plan["plan_version"] == plan_version:
        return latest
    recorded = _recorded_plan(settings, scope_id, plan_version)
    return recorded if recorded is not None else _saved_plan(settings, scope_id, plan_version)


@_contained
def start_generate(settings: EvalSettings, scope_id: str, plan_version: int,
                   caller: str, asking_groups: list[tuple[str, str | None, str]] | None = None) -> GenerateStarted:
    """In order: the scope's time zone (422 user_timezone_missing: the job's route phase pins
    relative dates to it); the cost cap (409 over_cost_cap); the configuration (409
    generate_not_configured: no job, the model endpoints the job would be given, the job's
    declared keys); another live run of the scope (409 generate_running); each with no row and
    no run. Then the row, queued, read back under the same lock; then run_now with exactly the
    generate keys.

    ``asking_groups`` (ADR-118, AU-4 decision 1): the group the run's hand-off asks are asked as, as (name, group ID,
    source). The router chooses and checks it before this call (the same chooser as a run's start); it is written once,
    in config_json, before run_now. None writes no groups (the job then refuses its hand-off asks)."""
    from genie_one_eval.generate.plan import PlanRefused, estimate, start_generation

    row = _start_plan(settings, scope_id, plan_version)
    semantics = read_plan_semantics(_sp(), row.resolution)
    personas = registered_personas_of(settings, scope_id)  # scope 1.49 (W81): the start's estimate reads them too
    if not row.definition.get("user_timezone"):
        raise ScopeRefused(422, "user_timezone_missing", NO_TIMEZONE_DETAIL, field="definition.user_timezone")
    # api and package scope 1.36 (lane M24j follow-up): a resolve changed what the plan was checked against; scope 1.46
    # (GQ-5 D1): or an older planner built it. One view decides both (recheck_view).
    reason = recheck_view(row.plan).get("recheck_reason")
    if reason is not None:
        raise ScopeRefused(409, "plan_needs_recheck",
                           PLANNER_CHANGED_DETAIL if reason == PLANNER_CHANGED else PLAN_NEEDS_RECHECK_DETAIL)

    def start(plan, est):
        if settings.generate_job_id is None:
            raise ScopeRefused(409, "generate_not_configured", NOT_CONFIGURED_DETAIL)
        if not _models_configured(generate_parameters(settings, "", row)):
            raise ScopeRefused(409, "generate_not_configured", NOT_CONFIGURED_DETAIL)
        # PR-1 (the human, 2026-12-07): the Prompt Registry is optional. A generate start is never refused for the preview
        # being off; the generate sends the package's pinned prompts (the Setup row says so).
        ws = get_service_principal_client()
        if _declared(ws, settings.generate_job_id) != set(GENERATE_JOB_KEYS):
            raise ScopeRefused(409, "generate_not_configured", NOT_CONFIGURED_DETAIL)
        if _held(settings, ws, row.scope_id):
            raise _running_refusal(settings, ws, row.scope_id)
        return _start(settings, ws, row, caller, asking_groups)

    try:
        return start_generation(row.plan, row.definition, row.resolution, repeats=REPEATS, generate=start,
                                semantics=semantics, personas=personas)
    except PlanRefused as exc:
        if exc.code == "semantics_missing":  # read live now: the same refusal the plan routes give
            raise _plan_refusal(exc) from None
        if exc.code != "over_cost_cap":
            raise StoredRowInvalid(exc.code) from None
        est = estimate(row.plan, row.definition, repeats=REPEATS, resolution=row.resolution, semantics=semantics,
                       personas=personas)
        raise ScopeRefused(409, "over_cost_cap", OVER_CAP_DETAIL, asks=est["asks"],
                           model_calls=sum(est["model_calls"].values()),
                           cost_cap=row.definition["cost_cap"]) from None


def _asking_config(asking_groups: list[tuple[str, str | None, str]] | None) -> str | None:
    """generate_runs.config_json (uc X.next, ADR-118 AU-4 decision 1): schema_version 1 and the asking groups in runs'
    shape, written once at start. None when the start names no group."""
    if asking_groups is None:
        return None
    return json.dumps({"schema_version": 1, "asking_groups": asking.asking_groups_record(asking_groups)}, sort_keys=True)


def scope_generate_starts(settings: EvalSettings, key: str) -> list[tuple[object, dict]]:
    """FD-9: (started_at, config) of the generate runs of the scope whose key is ``key`` (the scope key, the form
    ``scope_key`` gives: generate_runs.scope_id with '-' written as '_'), newest first. A table or column that isn't
    there yet has no runs (ADR-118, AU-4 decision 1)."""
    try:
        rows = store._rows_or_empty(
            settings,
            f"SELECT started_at, config_json FROM {settings.table('generate_runs')} "
            "WHERE REPLACE(scope_id, '-', '_') = :key AND config_json IS NOT NULL "
            "ORDER BY started_at DESC, generate_run_id DESC LIMIT 50",
            {"key": key})
    except store.StatementError as exc:
        if _column_missing(exc, _LATE_COLUMNS):
            return []
        raise
    return [(store.as_datetime(row.get("started_at")), store._config_of(row.get("config_json"))) for row in rows]


def scope_asking_group(settings: EvalSettings, named: str | None, key: str) -> tuple[str, str] | None:
    """FD-9, the one chooser for a scope's asking group, called as (named group or None, the scope): the named group,
    else the newest group any run or generate run of the scope recorded, else the default asking group (the setting, SU-1).
    Returns (name, source), source chosen | default, or None when there is none. Access, GET /asking-group, the run start
    and the generate start all call it. A caller with unconfigured settings (no tables to read) passes no named group and
    gets the default only, as the start did before FD-9."""
    from backend.services import genie_one_eval_default_group as default_group

    last = last_used_asking_group(settings, key)
    return asking.choose(named, last_used=last[0] if last else None, default=default_group.group(settings))


def last_used_asking_group(settings: EvalSettings, key: str) -> tuple[str, str | None] | None:
    """FD-9: the scope's last-used asking group, the one chooser's reader for every start and the Access step: the group
    the newest run or generate run of the scope recorded (see asking.last_used_in_scope). None when none did."""
    return asking.last_used_in_scope(store.recent_run_starts(settings, limit=200),
                                     scope_generate_starts(settings, key), key)


def _start(settings: EvalSettings, ws, row: ScopeRow, caller: str,
           asking_groups: list[tuple[str, str | None, str]] | None = None) -> GenerateStarted:
    generate_run_id = str(uuid.uuid4())
    _insert_generate_row(settings, {
        "generate_run_id": generate_run_id, "scope_id": row.scope_id, "scope_version": row.version,
        "plan_version": row.plan["plan_version"], "status": "queued", "triggered_by": caller,
        "started_at": _now(),
        # uc 1.59 (lane M24j): the plan it starts from, as stored, since the scope's plan is saved in place.
        "plan_json": _json_or_none(row.plan),
        # uc 1.65 (ADR-118, AU-4 decision 1): the group the hand-off asks are asked as, before run_now.
        "config_json": _asking_config(asking_groups),
    })
    # Two starts that both insert before either reads back each see the other and both back off.
    try:
        collided = _held(settings, ws, row.scope_id, own=generate_run_id)
    except Exception:
        _cancel_own(settings, generate_run_id)
        raise
    if collided:
        _cancel_own(settings, generate_run_id)
        raise _running_refusal(settings, ws, row.scope_id, own=generate_run_id)
    parameters = generate_parameters(settings, generate_run_id, row)
    try:
        waiter = ws.jobs.run_now(job_id=settings.generate_job_id, idempotency_token=generate_run_id,
                                 job_parameters=parameters)
        job_run_id = int(waiter.run_id)
    except Exception as exc:  # noqa: BLE001 - recorded as its class, never its message
        cls = error_class(exc)
        try:
            _live_update(settings, generate_run_id,
                         "status = 'failed', error = :error, finished_at = :finished_at",
                         {"error": f"start: {cls}", "finished_at": _now()})
        except Exception as mark:  # noqa: BLE001 - the 502 still reports the start failure
            logger.warning("Genie One Eval scopes: a generate run not marked failed (%s)",
                           error_class(mark))
        raise GenerateStartFailed(cls) from None
    try:
        _live_update(settings, generate_run_id, "job_run_id = :job_run_id", {"job_run_id": job_run_id})
    except Exception as exc:  # noqa: BLE001 - the job is running; the reply still names it
        logger.warning("Genie One Eval scopes: recording a job run ID failed (%s)", error_class(exc))
    return GenerateStarted(generate_run_id=generate_run_id, job_run_id=job_run_id,
                           job_run_url=jobs.generate_run_url(settings, job_run_id))


def _summary(value: Any) -> GenerateSummary | None:
    doc = _loads(value, "summary_json")
    if doc is None:
        return None
    try:
        return GenerateSummary.model_validate(doc)
    except ValueError:
        raise StoredRowInvalid("summary_json: not a GenerateSummary") from None


@_contained
def get_generate_run(settings: EvalSettings, scope_id: str, generate_run_id: str) -> GenerateRun:
    rows = store._rows_or_empty(
        settings,
        # config_json (uc X.next) is the asking groups, read by the start and the job, never by this reply
        f"SELECT {', '.join(c for c in _columns(GENERATE_RUNS) if c != 'config_json')} "
        f"FROM {settings.table('generate_runs')} "
        "WHERE generate_run_id = :generate_run_id AND scope_id = :scope_id",
        {"generate_run_id": generate_run_id, "scope_id": scope_id},
    )
    if not rows:
        raise ScopeNotFound(generate_run_id)
    if len(rows) > 1:
        raise StoredRowInvalid("generate_runs: two rows for one run")
    raw = rows[0]
    try:
        return GenerateRun(
            **{k: raw[k] for k in ("generate_run_id", "scope_id", "scope_version", "plan_version",
                                   "benchmark_version", "status", "phase", "triggered_by",
                                   "job_run_id", "error")},
            started_at=store.as_datetime(raw["started_at"]),
            finished_at=store.as_datetime(raw["finished_at"]),
            summary=_summary(raw["summary_json"]),
            progress=_progress(settings, generate_run_id),
            job_run_url=jobs.generate_run_url(settings, raw["job_run_id"]))
    except StoredRowInvalid:
        raise
    except ValueError:
        raise StoredRowInvalid("generate_runs: not a GenerateRun") from None


def _progress(settings: EvalSettings, generate_run_id: str) -> GenerateProgress | None:
    """api 1.37: the job's generate_progress row (uc 1.25). A missing table or row, or one that isn't a
    GenerateProgress by the package's rules, is null: progress is shown, never trusted to be there."""
    rows = store._rows_or_empty(
        settings,
        f"SELECT progress_json FROM {settings.table(GENERATE_PROGRESS.name)} "
        "WHERE generate_run_id = :generate_run_id",
        {"generate_run_id": generate_run_id},
    )
    if len(rows) != 1:
        return None
    try:
        checked = benchmark_contract.GenerateProgress.model_validate_json(rows[0]["progress_json"])
        return GenerateProgress.model_validate(checked.model_dump(mode="json"))
    except (TypeError, ValueError):
        return None


@_contained
def get_latest_generate_run(settings: EvalSettings, scope_id: str) -> GenerateRun:
    """api 1.37: the scope's generate run with the newest started_at (ties: the larger id), whatever its status."""
    latest_row(settings, scope_id)
    rows = store._rows_or_empty(
        settings,
        f"SELECT generate_run_id FROM {settings.table('generate_runs')} WHERE scope_id = :scope_id "
        "AND kind IS NULL ORDER BY started_at DESC, generate_run_id DESC LIMIT 1",  # uc 1.51: never a hold
        {"scope_id": scope_id},
    )
    if not rows:
        raise ScopeNotFound(scope_id)
    return get_generate_run(settings, scope_id, rows[0]["generate_run_id"])


# ── benchmarks ──────────────────────────────────────────────────────────────────────

def dataset_ref(settings: EvalSettings, scope_id: str, version: int) -> str:
    """package/mlflow_conventions.yaml 1.7 datasets.benchmark (engine datasets/mlflow_uc.py
    benchmark_ref)."""
    return f"{settings.catalog}.{settings.schema}.benchmark_{scope_key(scope_id)}__b{version}"


@_contained
def list_imported_questions(settings: EvalSettings, scope_id: str, version: int) -> list[ImportedQuestion]:
    """api 1.38 (F-148, AC-WI-UX2-13.5, 13.6): the questions of the sets the version's GenerateSummary.imported_sets
    names (benchmark.yaml 1.17 §10), as each set's file holds them, target first, then in the file's order. Empty when
    the version has none; ScopeNotFound when the scope generated no such version. A set's file is read as the app
    service principal, and only from this schema's question-set volume (a ref elsewhere is StoredRowInvalid)."""
    import yaml

    from backend.services import genie_one_eval_question_sets as question_sets

    latest_row(settings, scope_id)
    rows = store._rows_or_empty(
        settings,
        f"SELECT summary_json FROM {settings.table('generate_runs')} WHERE scope_id = :scope_id "
        "AND benchmark_version = CAST(:version AS INT) AND kind IS NULL",
        {"scope_id": scope_id, "version": version})
    if not rows:
        raise ScopeNotFound(scope_id)
    summary = json.loads(rows[0]["summary_json"] or "{}") if isinstance(rows[0]["summary_json"], str) else {}
    sets = summary.get("imported_sets") or {}
    out: list[ImportedQuestion] = []
    for kind in ("target", "must_never_break"):
        held = sets.get(kind)
        if not held:
            continue
        ref = held.get("ref")
        if not question_sets.is_file_ref(settings, ref):
            raise StoredRowInvalid(f"generate_runs: an imported {kind} set outside the question-set volume")
        content = _sp().files.download(ref).contents.read()
        document = yaml.safe_load(content) or {}
        for q in document.get("questions") or []:
            sql = q.get("reference_sql")
            out.append(ImportedQuestion(set_kind=kind, question_id=q["id"], question=q["question"],
                                        has_reference_sql=isinstance(sql, str) and bool(sql.strip())))
    return out


@_contained
def list_benchmarks(settings: EvalSettings, scope_id: str) -> list[BenchmarkVersionInfo]:
    """Versions with a dataset (at least one runnable item), newest first. plan_version,
    generate_run_id and summary come from the one generate run that wrote the version, else
    null."""
    latest_row(settings, scope_id)
    versions = store._rows_or_empty(
        settings,
        "SELECT benchmark_version, MAX(scope_version) AS scope_version, COUNT(*) AS item_count, "
        f"MIN(created_at) AS created_at FROM {settings.table('benchmark_items')} "
        f"WHERE scope_id = :scope_id AND {_runnable_where()} "
        "GROUP BY benchmark_version ORDER BY benchmark_version DESC",
        {"scope_id": scope_id},
    )
    runs: dict[int, list[dict]] = {}
    for raw in store._rows_or_empty(
        settings,
        "SELECT generate_run_id, scope_version, plan_version, benchmark_version, summary_json "
        f"FROM {settings.table('generate_runs')} "
        "WHERE scope_id = :scope_id AND benchmark_version IS NOT NULL",
        {"scope_id": scope_id},
    ):
        runs.setdefault(int(raw["benchmark_version"]), []).append(raw)
    out = []
    for v in versions:
        number = int(v["benchmark_version"])
        found = runs.get(number, [])
        run = found[0] if len(found) == 1 else None
        out.append(BenchmarkVersionInfo(
            scope_id=scope_id, benchmark_version=number,
            scope_version=int(run["scope_version"]) if run else int(v["scope_version"]),
            plan_version=int(run["plan_version"]) if run else None,
            generate_run_id=run["generate_run_id"] if run else None,
            dataset_ref=dataset_ref(settings, scope_id, number),
            item_count=int(v["item_count"]),
            created_at=store.as_datetime(v["created_at"]),
            summary=_summary(run["summary_json"]) if run else None))
    return out


_ITEM_JSON = ("golden_route_json", "provenance", "qualification_json", "turns_json")


def item_personas(item_kind: str, run_as: Any, expect: str) -> dict:
    """benchmark_items has no personas column: the engine's rule (generate/store.py ``personas``),
    restated so reads don't import the engine (ADR-018); a test holds the two equal."""
    if item_kind != "persona" or not isinstance(run_as, str) or not run_as.startswith("persona:"):
        return {}
    return {run_as.split(":", 1)[1]: {"expect": expect}}


def _shown_correction(fixed):
    """A row's correction as the API shows it (a pre-column row: none). lane Q26c: never the draft that saved it."""
    return {k: v for k, v in fixed.items() if k not in CORRECTION_DRAFT_KEYS} if isinstance(fixed, dict) else fixed


def _item(raw: dict) -> BenchmarkItem:
    """A benchmark_items row as the BenchmarkItem it was written from (engine generate/store.py
    item_from_row, with created_at)."""
    golden_route, provenance, qualification, turns = (_loads(raw[c], c) for c in _ITEM_JSON)
    run_as = golden_route.get("run_as") if isinstance(golden_route, dict) else None
    personas = item_personas(raw["item_kind"], run_as, raw["expect"])
    try:
        return BenchmarkItem(
            **{k: raw[k] for k in ("item_id", "scope_id", "scope_version", "benchmark_version",
                                   "question", "restatement", "item_kind", "expect", "key_strength",
                                   "pattern_id", "review", "retired_reason")},
            holdout=raw["holdout"], golden_route=golden_route, turns=turns or [],
            provenance=provenance, qualification=qualification, personas=personas,
            correction=_shown_correction(_loads(raw.get("correction_json"), "correction_json")),  # 1.102 (GT1)
            created_at=store.as_datetime(raw["created_at"]))
    except ValueError:
        raise StoredRowInvalid("benchmark_items: not a BenchmarkItem") from None


@_contained
def list_items(settings: EvalSettings, scope_id: str, benchmark_version: int,
               holdout: bool | None) -> list[BenchmarkItem]:
    """Every item of the version, retired and excluded ones included, by item_id; ``holdout``
    keeps only the held-out items (true) or only the rest (false). Each item's review is the
    scope's current decisions' (genie_one_eval_review.with_review), not the stored column."""
    # The review module imports this one at load time.
    from backend.services import genie_one_eval_review as review

    latest_row(settings, scope_id)
    table = settings.table("benchmark_items")
    params: dict[str, Any] = {"scope_id": scope_id, "benchmark_version": benchmark_version}
    where = "scope_id = :scope_id AND benchmark_version = CAST(:benchmark_version AS INT)"
    count = store._rows_or_empty(settings, f"SELECT COUNT(*) AS n FROM {table} WHERE {where}", params)
    if not count or not int(count[0]["n"]):
        raise ScopeNotFound(scope_id)
    if holdout is not None:
        where += " AND holdout = :holdout"
        params["holdout"] = holdout
    rows = store._rows_or_empty(
        settings, f"SELECT {', '.join(_columns(BENCHMARK_ITEMS))} FROM {table} WHERE {where} "
                  "ORDER BY item_id", params)
    return review.with_review(settings, scope_id, [_item(r) for r in rows])


def keys_withheld(item: BenchmarkItem) -> BenchmarkItem:
    """api 1.70 (AC-WI-M3-22.10): the item as a caller who isn't an owner of its scope sees it: its question, with its
    restatement "", every golden route's SQL null and the key at generate null, so Means, Key and SQL read Hidden."""
    route = item.golden_route.model_copy(update={"sql": None}) if item.golden_route is not None else None
    turns = [t.model_copy(update={"golden_route": t.golden_route.model_copy(update={"sql": None})})
             if t.golden_route is not None else t for t in item.turns]
    return item.model_copy(update={"restatement": "", "golden_route": route, "turns": turns,
                                   "qualification": item.qualification.model_copy(update={"key_at_generate": None})})


# ── the asset picker ────────────────────────────────────────────────────────────────

def _system_rows(settings: EvalSettings, sql: str, params: dict) -> list[dict]:
    return store.execute(settings, sql, params)


def _match(needle: str | None, *texts: str) -> bool:
    return needle is None or any(needle in t.lower() for t in texts)


def _like(column: str, needle: str | None) -> str:
    return "" if needle is None else f" AND instr(lower({column}), :q) > 0"


_TABLE_REF = "concat(table_catalog, '.', table_schema, '.', table_name)"
_SCHEMA_REF = "concat(catalog_name, '.', schema_name)"


DOMAIN_PAGE_CAP = 20  # api 1.51: every page of GET /api/2.0/domains, at most this many


def _domain_list(sp) -> list[dict]:
    """Every domain the app service principal's Domains list returns (GET only, SPK-33 P-01/P-02 shape).
    Raises when a page is off the listed shape, a page token repeats or isn't text, or there are more
    pages than the cap: a list that can't be read in full is never a partial listing."""
    out: list[dict] = []
    seen: set[str] = set()
    token = None
    for _ in range(DOMAIN_PAGE_CAP):
        page = sp.api_client.do("GET", "/api/2.0/domains", query={"page_token": token} if token else None)
        domains = page.get("domains") if isinstance(page, dict) else None
        if not isinstance(domains, list) or not all(isinstance(d, dict) for d in domains):
            raise TypeError("a Domains page off the listed shape")
        out += domains
        token = page.get("next_page_token")
        if token is None or token == "":
            return out
        if not isinstance(token, str) or token in seen:
            raise TypeError("a Domains page token off the shape or seen twice")
        seen.add(token)
    raise TypeError("more Domains pages than the cap")


# AC-WI-M3G-22.1 and 22.2: a tag key is assigned to an asset the SP can see when a table, schema or catalog carries it.
_TAG_NAMES_SQL = ("SELECT DISTINCT tag_name FROM system.information_schema.table_tags "
                  "UNION SELECT DISTINCT tag_name FROM system.information_schema.schema_tags "
                  "UNION SELECT DISTINCT tag_name FROM system.information_schema.catalog_tags")


UNNAMED_DOMAIN = "Unnamed domain"  # lane Q26: a tag key with no segment and no subtitle; never the resource path


def _domain_option(d: dict, parent_ref: str | None) -> ScopeAssetOption:
    """lane Q26: a listed domain as an option. Its name is its tag key's last segment (else its subtitle), never the
    Domains API's ``name``, which is a resource path; its subtitle and description ride along for the row."""
    subtitle, description, domain_id = _nonempty(d.get("subtitle")), _nonempty(d.get("description")), d.get("domain_id")
    return ScopeAssetOption(kind="domain", ref=d["tag_key"], name=domain_name(d["tag_key"], subtitle) or UNNAMED_DOMAIN,
                            parent_ref=parent_ref, source="domains_api", subtitle=subtitle, description=description,
                            domain_id=domain_id if isinstance(domain_id, str) and domain_id else None)


def _visible_domains(settings: EvalSettings) -> list[ScopeAssetOption]:
    """AC-WI-M3G-22.1: a domain is listed when the Domains list (as the SP) returns it and its tag key is assigned
    to at least one asset the SP can see (table, schema or catalog tags). Nothing is listed from a tag name alone.
    api 1.69: each carries source domains_api, and parent_ref, its parent_domain_id read as that domain's tag key
    (null when it has none, or the list doesn't name it). Raises on any read or entry off the shape."""
    listed = _domain_list(_sp())  # an unreadable list raises: the group is unlisted, never guessed from tags
    tag_names = {r["tag_name"] for r in _system_rows(settings, _TAG_NAMES_SQL, {})
                 if isinstance(r.get("tag_name"), str) and r["tag_name"]}
    key_of: dict[str, str] = {}
    for d in listed:
        key, domain_id = d.get("tag_key"), d.get("domain_id")
        if not isinstance(key, str) or not key:
            raise TypeError("a Domains entry off the listed shape")
        if isinstance(domain_id, str) and domain_id:
            key_of[domain_id] = key
    out: list[ScopeAssetOption] = []
    for d in listed:
        parent = d.get("parent_domain_id")
        if parent is not None and not isinstance(parent, str):
            raise TypeError("a Domains entry off the listed shape")
        if d["tag_key"] in tag_names:
            out.append(_domain_option(d, key_of.get(parent) if parent else None))
    return out


def _domain_matches(needle: str | None, option: ScopeAssetOption) -> bool:
    """lane Q26: a domain search matches its name, its path (its tag key) or its subtitle."""
    return _match(needle, option.name, option.ref, option.subtitle or "")


def _by_name(option: ScopeAssetOption) -> tuple[str, str]:
    return option.name.casefold(), option.ref


def _read_domains(settings: EvalSettings, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """The top level of the By domain lens: every visible domain, its sub-domains with their parent_ref, by name."""
    out = [o for o in _visible_domains(settings) if _domain_matches(needle, o)]
    out.sort(key=_by_name)
    return out[:limit]


def _sub_domains(settings: EvalSettings, key: str, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """api 1.69: the visible domains whose parent is ``key``'s domain, by name."""
    out = [o for o in _visible_domains(settings) if o.parent_ref == key and _domain_matches(needle, o)]
    out.sort(key=_by_name)
    return out[:limit]


def _domain_tables(settings: EvalSettings, key: str, kinds: list[str], needle: str | None,
                   limit: int) -> list[ScopeAssetOption]:
    """AC-WI-M3G-22.2: the data assets tagged with ``key`` themselves, or inside a schema or catalog tagged with it,
    each once (one row of information_schema.tables). The key is bound, never in the text."""
    types = [t for k in kinds for t in _TABLE_TYPES[k]]
    marks, params = store._in_list("t", types)
    params["tag"] = key
    if needle:
        params["q"] = needle
    rows = _system_rows(
        settings,
        "SELECT table_catalog, table_schema, table_name, table_type FROM system.information_schema.tables t "
        f"WHERE table_schema <> 'information_schema' AND table_type IN ({marks})"
        f" AND {not_internal_catalog('table_catalog')} AND {not_materialization('table_name')}"
        " AND (EXISTS (SELECT 1 FROM system.information_schema.table_tags g WHERE g.tag_name = :tag"
        " AND g.catalog_name = t.table_catalog AND g.schema_name = t.table_schema AND g.table_name = t.table_name)"
        " OR EXISTS (SELECT 1 FROM system.information_schema.schema_tags g WHERE g.tag_name = :tag"
        " AND g.catalog_name = t.table_catalog AND g.schema_name = t.table_schema)"
        " OR EXISTS (SELECT 1 FROM system.information_schema.catalog_tags g WHERE g.tag_name = :tag"
        " AND g.catalog_name = t.table_catalog))"
        f"{_like(_TABLE_REF, needle)}"
        f" ORDER BY table_name, table_catalog, table_schema LIMIT {int(limit)}",
        params)
    out = []
    for r in rows:
        kind = _KIND_OF_TYPE.get(str(r.get("table_type") or "").upper())
        ref = f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}"
        if kind in kinds and not is_materialization(ref):  # scope 1.30 (D3): the Python twin of the SQL predicate
            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r["table_name"]))
    return out


def _entity_tagged(sp, entity_type: str, entity_id: str, key: str) -> bool:
    """AC-WI-M3G-22.3: whether one entity's tag assignments, read as the app service principal through the SDK and
    every page, carry ``key``. Raises when the read fails or an item is off the shape: never read as untagged."""
    from genie_one_eval.generate.scope import _entity_tag_rows

    return any(r["tag_key"] == key for r in _entity_tag_rows(sp.workspace_entity_tag_assignments,
                                                              entity_type, entity_id))


def _domain_agents(key: str, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """api 1.69: the Genie Agents the caller's token lists whose tags carry ``key``, each a route only
    (AC-WI-M3G-22.3, 22.10). One failed tag read fails the group, so it's named unlisted, never partial."""
    sp = _sp()
    agents = _user_assets(bounded_read_client(_user_client()), "genie_agent", needle, 10 ** 6)
    out = [o.model_copy(update={"route_only": True}) for o in agents if _entity_tagged(sp, "geniespaces", o.ref, key)]
    out.sort(key=lambda o: (o.name, o.ref))
    return out[:limit]


def _domain_dashboards(settings: EvalSettings, key: str, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """api 1.69: the evaluation identity's snapshot dashboards (uc 1.33) whose tags carry ``key``, only those the
    caller's token opens (AC-WI-M3G-22.3). A failed tag read fails the group; one the caller can't open is left out."""
    sp = _sp()
    user = bounded_read_client(_user_client())
    out = []
    for o in _snapshot_dashboards(settings, needle, 10 ** 6):
        if not _entity_tagged(sp, "dashboards", o.ref, key):
            continue
        try:
            user.lakeview.get(o.ref)
        except Exception as exc:  # noqa: BLE001 - the caller can't open it: not shown to them
            logger.info("Genie One Eval scopes: a tagged dashboard not opened (%s)", error_class(exc))
            continue
        out.append(o)
    return out[:limit]


def _domain_scope_ids(settings: EvalSettings, key: str) -> list[str]:
    """The scopes any of whose versions holds the domain ``key``. A definition that doesn't parse raises."""
    rows = store._rows_or_empty(settings, f"SELECT scope_id, definition_json FROM {settings.table('scopes')}", {})
    out = set()
    for r in rows:
        definition = json.loads(r["definition_json"])
        domains = definition.get("domains") if isinstance(definition, dict) else None
        if not isinstance(domains, list):
            raise TypeError("a scope definition off the shape")
        if any(isinstance(d, dict) and d.get("tag_key") == key for d in domains):
            out.add(r["scope_id"])
    return sorted(out)


def _domain_pages(settings: EvalSettings, key: str, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """AC-WI-M3G-22.4: the Pages cited in an observation of a run of a scope that holds the domain, each once, seen in
    runs. No Pages list is readable, so observations are the only source. A citation list off the shape raises."""
    scope_ids = _domain_scope_ids(settings, key)
    if not scope_ids:
        return []
    marks, params = store._in_list("s", scope_ids)
    rows = store._rows_or_empty(
        settings,
        "SELECT get_json_object(o.observation, '$.citations') AS citations "
        f"FROM {settings.table('observations')} o JOIN {store.figure_runs(settings)} r ON o.run_id = r.run_id "
        f"WHERE r.scope_id IN ({marks}) AND {store.plain_ask('o')}",
        params)
    names: dict[str, str] = {}
    for r in rows:
        citations = json.loads(r["citations"]) if r.get("citations") is not None else []
        if not isinstance(citations, list) or not all(isinstance(c, dict) for c in citations):
            raise TypeError("citations off the shape")
        for c in citations:
            ref, label = c.get("ref"), c.get("label")
            if c.get("kind") == "page" and isinstance(ref, str) and ref:
                names.setdefault(ref, label if isinstance(label, str) and label else ref)
    out = [ScopeAssetOption(kind="page", ref=ref, name=name, seen_in_runs=True)
           for ref, name in names.items() if _match(needle, name, ref)]
    out.sort(key=lambda o: (o.name, o.ref))
    return out[:limit]


def _tables(settings: EvalSettings, kinds: list[str], needle: str | None,
            limit: int, under: str | None = None) -> list[ScopeAssetOption]:
    types = [t for k in kinds for t in _TABLE_TYPES[k]]
    marks, params = store._in_list("t", types)
    if needle:
        params["q"] = needle
    # api 1.36: under is a schema (catalog.schema); only that schema's data assets.
    schema_clause = ""
    if under is not None:
        catalog, _, schema = under.partition(".")
        params["ucat"], params["usch"] = catalog, schema
        schema_clause = " AND table_catalog = :ucat AND table_schema = :usch"
    rows = _system_rows(
        settings,
        "SELECT table_catalog, table_schema, table_name, table_type FROM system.information_schema.tables "
        f"WHERE table_schema <> 'information_schema' AND table_type IN ({marks})"
        f" AND {not_internal_catalog('table_catalog')} AND {not_materialization('table_name')}"
        f"{schema_clause}"
        f"{_like(_TABLE_REF, needle)}"
        f" ORDER BY table_name, table_catalog, table_schema LIMIT {int(limit)}",
        params)
    out = []
    for r in rows:
        kind = _KIND_OF_TYPE.get(str(r.get("table_type") or "").upper())
        ref = f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}"
        if kind in kinds and not is_materialization(ref):  # scope 1.30 (D3): the Python twin of the SQL predicate
            out.append(ScopeAssetOption(kind=kind, ref=ref, name=r["table_name"]))
    return out


_INTERNAL_CATALOG_PREFIX = "__databricks_internal"


def not_internal_catalog(column: str) -> str:
    """The one predicate that keeps the workspace's internal catalogs out of the picker (smoke C1).
    In SQL, so LIMIT counts only catalogs a person can choose."""
    return f"NOT startswith({column}, '{_INTERNAL_CATALOG_PREFIX}')"


def not_materialization(column: str) -> str:
    """scope.yaml 1.30 (D3): the one SQL predicate that keeps a materialized view's backing tables out of every data
    listing (the asset list, the search, a domain's tables, the child counts). ``is_materialization`` is its Python twin."""
    return f"NOT startswith({column}, '{MATERIALIZATION_PREFIX}')"


def _catalogs(settings: EvalSettings, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    rows = _system_rows(
        settings,
        f"SELECT catalog_name FROM system.information_schema.catalogs WHERE {not_internal_catalog('catalog_name')}"
        f"{_like('catalog_name', needle)} ORDER BY catalog_name LIMIT {int(limit)}",
        {"q": needle} if needle else {})
    return [ScopeAssetOption(kind="catalog", ref=r["catalog_name"], name=r["catalog_name"]) for r in rows]


def _schemas(settings: EvalSettings, needle: str | None, limit: int,
             under: str | None = None) -> list[ScopeAssetOption]:
    params: dict[str, str] = {}
    if needle:
        params["q"] = needle
    # api 1.36: under is a catalog; only that catalog's schemas.
    catalog_clause = ""
    if under is not None:
        params["ucat"] = under
        catalog_clause = " AND catalog_name = :ucat"
    rows = _system_rows(
        settings,
        "SELECT catalog_name, schema_name FROM system.information_schema.schemata "
        f"WHERE schema_name <> 'information_schema' AND {not_internal_catalog('catalog_name')}"
        f"{catalog_clause}"
        f"{_like(_SCHEMA_REF, needle)}"
        f" ORDER BY schema_name, catalog_name LIMIT {int(limit)}",
        params)
    return [ScopeAssetOption(kind="schema", ref=f"{r['catalog_name']}.{r['schema_name']}",
                             name=r["schema_name"]) for r in rows]


def _user_pages(client, path: str, key: str):
    """Every entry of a paged list read with the caller's token, up to USER_PAGE_CAP pages."""
    token = None
    for _ in range(USER_PAGE_CAP):
        query: dict[str, Any] = {"page_size": USER_PAGE_SIZE}
        if token:
            query["page_token"] = token
        body = client.api_client.do("GET", path, query=query)
        entries = body.get(key, []) if isinstance(body, dict) else None
        if not isinstance(entries, list):
            raise TypeError("not a page")
        yield from (e for e in entries if isinstance(e, dict))
        token = body.get("next_page_token")
        if not isinstance(token, str) or not token:
            return


def _user_assets(client, kind: str, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    path, key, id_key, name_key = {
        "genie_agent": ("/api/2.0/genie/spaces", "spaces", "space_id", "title"),
        "dashboard": ("/api/2.0/lakeview/dashboards", "dashboards", "dashboard_id", "display_name"),
    }[kind]
    out = []
    for entry in _user_pages(client, path, key):
        ref, name = entry.get(id_key), entry.get(name_key)
        if isinstance(ref, str) and ref and isinstance(name, str) and _match(needle, name, ref):
            out.append(ScopeAssetOption(kind=kind, ref=ref, name=name))
            if len(out) >= limit:
                break
    return out


def _snapshot_dashboards(settings: EvalSettings, needle: str | None, limit: int) -> list[ScopeAssetOption]:
    """The dashboards the app service principal can open, at its newest complete snapshot (uc 1.33, keyed by the app's
    application ID, uc 1.79), each with that snapshot's age (api 1.68). Read as the app service principal, never the
    caller's token. Raises ``NoCompleteSnapshot`` when there is none."""
    view = _identity_view(settings, _app_snapshot_principal())
    if view is None:
        raise NoCompleteSnapshot()
    out = [ScopeAssetOption(kind="dashboard", ref=ref, name=title or ref, recorded_at=view.recorded_at)
           for (kind, ref), title in view.assets.items() if kind == "dashboard" and _match(needle, title or "", ref)]
    out.sort(key=lambda o: (o.name, o.ref))
    return out[:limit]


def _count_of(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value >= 0:
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _use_30d(settings: EvalSettings, refs: list[str], failures: list[str] | None = None,
             caller: str | None = None) -> dict[str, int]:
    """api 1.35 use_30d: each ref's distinct queries over the last 30 days (ADR-048, the engine's
    SqlUsageReader source). Best-effort: a failed or unreadable read leaves every ref null, and
    is named in ``failures`` when one is passed. A ref with no lineage in the window has no row,
    so it reads as null too, the same as an unread ref."""
    by_lower = {r.lower(): r for r in refs}
    keys = sorted(by_lower)
    marks, params = store._in_list("u", keys)
    sql = ("SELECT lower(source_table_full_name) AS ref, count(DISTINCT statement_id) AS queries "
           "FROM system.access.table_lineage "
           "WHERE event_time >= current_timestamp() - INTERVAL 30 DAYS "
           f"AND lower(source_table_full_name) IN ({marks}) GROUP BY lower(source_table_full_name)")
    try:
        rows = _kept(_key(caller, settings, "use_30d", tuple(keys)), lambda: _system_rows(settings, sql, params))
    except Exception as exc:  # noqa: BLE001 - enrichment: the listing still returns, use_30d null
        logger.warning("Genie One Eval scopes: use_30d unread (%s)", error_class(exc))
        if failures is not None:
            failures.append("use_30d")
        return {}
    out: dict[str, int] = {}
    for r in rows:
        ref, n = by_lower.get(str(r.get("ref") or "")), _count_of(r.get("queries"))
        if ref is not None and n is not None:
            out[ref] = n
    return out


def _child_counts(settings: EvalSettings, catalogs: list[str], schemas: list[str],
                  failures: list[str] | None = None, caller: str | None = None) -> dict[str, int]:
    """api 1.35 child_count: a catalog's or schema's resolvable data assets (table, view, metric view),
    so the picker states the cap before resolving. Best-effort per group: a failed read leaves that
    group's refs null (and is named in ``failures``); a group that reads gets 0 for a ref with no match.
    The two groups read at once, and each is kept on its own when it reads."""

    def agg(keys: list[str], expr: str, prefix: str) -> dict[str, int]:
        if not keys:
            return {}
        keys = sorted(keys)
        tmarks, tparams = store._in_list(f"{prefix}t", list(_RESOLVABLE_TABLE_TYPES))
        kmarks, kparams = store._in_list(prefix, keys)
        sql = (f"SELECT {expr} AS k, count(*) AS n FROM system.information_schema.tables "
               f"WHERE table_schema <> 'information_schema' AND table_type IN ({tmarks}) "
               f"AND {not_materialization('table_name')} "
               f"AND {expr} IN ({kmarks}) GROUP BY {expr}")
        try:
            rows = _kept(_key(caller, settings, "child_count", prefix, tuple(keys)),
                         lambda: _system_rows(settings, sql, {**tparams, **kparams}))
        except Exception as exc:  # noqa: BLE001 - enrichment: those refs stay null
            logger.warning("Genie One Eval scopes: child counts unread (%s)", error_class(exc))
            if failures is not None:
                failures.append("child_count")
            return {}
        got = {k: 0 for k in keys}
        for r in rows:
            k, n = r.get("k"), _count_of(r.get("n"))
            if isinstance(k, str) and k in got and n is not None:
                got[k] = n
        return got

    by_catalog, by_schema = store.together(
        lambda: agg(catalogs, "table_catalog", "c"),
        lambda: agg(schemas, "concat(table_catalog, '.', table_schema)", "s"))
    return {**by_catalog, **by_schema}


def _enrich(settings: EvalSettings, options: list[ScopeAssetOption], caller: str | None = None) -> bool:
    """Fill the api 1.35 fields on the shown options, in place: use_30d on data assets, child_count on
    catalogs and schemas. Each read is best-effort, so the listing never fails for enrichment; the two
    reads run at once, and each one's read is kept per option set when it succeeds. Returns False when
    one of them failed (its fields are null)."""
    data = [o.ref for o in options if o.kind in ("table", "view", "metric_view")]
    catalogs = [o.ref for o in options if o.kind == "catalog"]
    schemas = [o.ref for o in options if o.kind == "schema"]
    failed: list[str] = []
    use, counts = store.together(
        lambda: _use_30d(settings, data, failed, caller) if data else {},
        lambda: _child_counts(settings, catalogs, schemas, failed, caller) if catalogs or schemas else {})
    for o in options:
        if o.kind in ("table", "view", "metric_view"):
            o.use_30d = use.get(o.ref)
        elif o.kind in ("catalog", "schema"):
            o.child_count = counts.get(o.ref)
    return not failed


@dataclass(frozen=True)
class AssetListing:
    """``GET /scopes/assets``: the options, and the kinds an unfiltered listing couldn't list (api 1.34)."""

    options: list[ScopeAssetOption]
    unlisted: list[str]


# Each listing group's successful read, and each enrichment read, kept per caller and the parameters it
# depends on (genie_one_eval_cache). A read that raises stores nothing, so a failing group is read again
# on the next call while the other groups are served from the cache.
_ASSET_READS = read_cache.ReadCache()


def _key(caller: str | None, settings: EvalSettings, *parts: Any):
    """The cache key of one read: the caller, the settings and the parameters the read depends on. No
    caller means no key, so the read is never kept (one caller's result is never another's)."""
    return None if caller is None else ("assets", caller, settings, *parts)


def _kept(key, read: Callable[[], Any]):
    """``read()``'s value: from the cache while fresh, else read now and kept if it returns (not if it raises)."""
    return _ASSET_READS.read(key, lambda: (read(), True))


def _group_options(key, read: Callable[[], list[ScopeAssetOption]]) -> list[ScopeAssetOption]:
    """A group's options as a fresh copy, so enrichment on the listing never writes into a cached option."""
    return [o.model_copy() for o in _kept(key, read)]


@_contained
def is_engine_ref(settings: EvalSettings, ref: str) -> bool:
    """W79: the one rule for the engine's own assets: its schema (GSO_CATALOG.G1E_SCHEMA) and everything in it hold
    the app's tables (runs, scores, benchmark datasets), never a scope's, so the picker never offers them."""
    if not (settings.catalog and settings.schema):
        return False
    engine = f"{settings.catalog}.{settings.schema}".lower()
    name = (ref or "").lower()
    return name == engine or name.startswith(engine + ".")


def list_assets_by_kind(settings: EvalSettings, kind: str | None, q: str | None,
                        limit: int, under: str | None = None, caller: str | None = None) -> AssetListing:
    """Ordered by kind (the enum's order), then name; at most ``limit``. Genie Agents and
    dashboards are listed with the caller's token, so only what the caller can see.

    Asked for one kind, that kind lists or the call fails. Unfiltered, each group lists or
    fails on its own: a failed one adds its kinds to ``unlisted``, logged by error class only,
    and the rest still list (the human, 2026-11-13, 13:05). Unreadable tags name domains there;
    asked for domains alone, they still give none (api 1.16).

    api 1.36: ``under`` (a catalog or ``catalog.schema`` ref) lists that node's children for the
    catalog tree: a catalog gives its schemas, a schema gives its resolvable data assets, a table
    (or deeper) gives nothing. ``kind`` still narrows within; the top-level kinds (catalogs,
    domains, Genie Agents, dashboards) have no catalog parent and aren't listed under a node.

    The independent reads run at once. With a ``caller``, each group's successful read (domains,
    data assets, catalogs, schemas, each user kind) is kept for the cache's TTL under that caller
    and the parameters that group reads with, and so is each enrichment read's success; a failed
    group is read again on the next call, and the others are not."""
    kinds = [kind] if kind else list(ASSET_KINDS)
    needle = q.strip().lower() if q and q.strip() else None
    under = under.strip() if under and under.strip() else None
    user_kinds = [k for k in ("genie_agent",) if k in kinds]  # Genie Agents: the caller's token
    data = [k for k in ("metric_view", "table", "view") if k in kinds]

    def users(k: str) -> list[ScopeAssetOption]:
        # Its own client per group: the groups run at once, and a missing token fails only its own.
        return _user_assets(bounded_read_client(_user_client()), k, needle, limit)

    # (kinds the group lists, its cache key, its read)
    groups: list[tuple[list[str], Any, Callable[[], list[ScopeAssetOption]]]] = []
    if under is not None and under.startswith(DOMAIN_UNDER):
        # api 1.69: one domain's sub-domains and members, each group listing or failing on its own.
        # Bound as a default: the loop below rebinds ``key`` (each group's cache key) before the reads run.
        tag_key = under[len(DOMAIN_UNDER):]
        if tag_key:
            if "domain" in kinds:
                groups.append((["domain"], _key(caller, settings, "sub_domain", tag_key, needle, limit),
                               lambda t=tag_key: _sub_domains(settings, t, needle, limit)))
            if data:
                groups.append((data, _key(caller, settings, "domain_data", tag_key, tuple(data), needle, limit),
                               lambda t=tag_key: _domain_tables(settings, t, data, needle, limit)))
            if "genie_agent" in kinds:
                groups.append((["genie_agent"], _key(caller, settings, "domain_agent", tag_key, needle, limit),
                               lambda t=tag_key: _domain_agents(t, needle, limit)))
            if "dashboard" in kinds:
                groups.append((["dashboard"], _key(caller, settings, "domain_dashboard", tag_key, needle, limit),
                               lambda t=tag_key: _domain_dashboards(settings, t, needle, limit)))
            if kind is None:  # a Page is never asked for as a kind (api 1.69)
                groups.append((["page"], _key(caller, settings, "domain_page", tag_key, needle, limit),
                               lambda t=tag_key: _domain_pages(settings, t, needle, limit)))
    elif under is not None:
        # The children of one node, by its level: a catalog's schemas, or a schema's data assets.
        depth = under.count(".")
        if depth == 0 and "schema" in kinds:
            groups.append((["schema"], _key(caller, settings, "schema", needle, limit, under),
                           lambda: _schemas(settings, needle, limit, under)))
        elif depth == 1 and data:
            groups.append((data, _key(caller, settings, "data", tuple(data), needle, limit, under),
                           lambda: _tables(settings, data, needle, limit, under)))
    else:
        if "domain" in kinds:
            groups.append((["domain"], _key(caller, settings, "domain", needle, limit),
                           lambda: _read_domains(settings, needle, limit)))
        if data:
            groups.append((data, _key(caller, settings, "data", tuple(data), needle, limit),
                           lambda: _tables(settings, data, needle, limit)))
        if "catalog" in kinds:
            groups.append((["catalog"], _key(caller, settings, "catalog", needle, limit),
                           lambda: _catalogs(settings, needle, limit)))
        if "schema" in kinds:
            groups.append((["schema"], _key(caller, settings, "schema", needle, limit),
                           lambda: _schemas(settings, needle, limit)))
        for k in user_kinds:
            groups.append(([k], _key(caller, settings, "user", k, needle, limit),
                           lambda k=k: users(k)))
        if "dashboard" in kinds:  # uc 1.33, api 1.68: from the evaluation identity's snapshot, never the caller's token
            groups.append((["dashboard"], _key(caller, settings, "snapshot", "dashboard", needle, limit),
                           lambda: _snapshot_dashboards(settings, needle, limit)))

    out: list[ScopeAssetOption] = []
    unlisted: list[str] = []
    if kind is not None:
        for group_kinds, key, read in groups:  # one group at most: its failure is the answer
            try:
                out += _group_options(key, read)
            except NoCompleteSnapshot:  # nothing to list is not a failure: the kind is named as unlisted
                unlisted += group_kinds
            except Exception as exc:  # noqa: BLE001 - asked for domains alone, unreadable tags give none
                if group_kinds != ["domain"]:
                    raise
                logger.warning("Genie One Eval scopes: table tags unreadable (%s)", error_class(exc))
    else:
        results = store.together(*(functools.partial(_listed, group_kinds, key, read)
                                   for group_kinds, key, read in groups))
        for got, failed in results:
            out += got
            unlisted += failed
    out = [o for o in out if not is_engine_ref(settings, o.ref)]  # W79: never the engine's own schema or tables
    out.sort(key=lambda o: (LISTED_KINDS.index(o.kind), o.name, o.ref))
    shown = out[:limit]
    _enrich(settings, shown, caller)  # api 1.35: use_30d and child_count on what's shown, best-effort
    return AssetListing(shown, [k for k in LISTED_KINDS if k in unlisted])


def _listed(group_kinds: list[str], key, read: Callable[[], list[ScopeAssetOption]]):
    """One group's options, or none and its kinds as failed: one kind's failure never fails the list."""
    try:
        return _group_options(key, read), []
    except Exception as exc:  # noqa: BLE001 - one kind's failure never fails the list
        logger.warning("Genie One Eval scopes: %s not listed (%s)", ", ".join(group_kinds),
                       error_class(exc))
        return [], list(group_kinds)


@_contained
def list_assets(settings: EvalSettings, kind: str | None, q: str | None, limit: int) -> list[ScopeAssetOption]:
    """``list_assets_by_kind``'s options only."""
    return list_assets_by_kind.__wrapped__(settings, kind, q, limit).options
