"""The persona registry, starter suggestions and setup status.

Design §6.17, api 1.16, uc 1.16 ``personas``. Admins write entries through
``PUT /scopes/{scope_id}/personas/{persona_id}``; the app never creates a group, never
grants, and never runs the SQL it prints. Everything here reads, except the one MERGE that
upserts a persona row.

Setup status is probed live, as the app service principal, on every read:
- ``group``: the role group exists, by exact display name, through workspace SCIM, as an
  account group (api 1.79: SCIM ``meta.resourceType`` ``Group``; a workspace-local
  ``WorkspaceGroup`` is missing ``workspace_local``); its members make the persona
  ``shared_role`` (a role's chats are shared). Never SQL: an account group is
  made in the account console;
- ``assume``: the evaluation job's last check (uc 1.37 ``persona_assume_checks``, api 1.76;
  Q-01 answered 2026-11-24). The Assume permission is proved by minting a role token with
  the evaluation identity's secret, which only the job holds, so prepare
  mints and records it; this reads the row whose role_group is the persona's current one,
  with ``checked_at`` and ``reason``. With no such row, ``unknown``. Never SQL: Assume is
  granted in the workspace's or the account's group settings. X.next: the evaluation
  identity and its ``eval_identity_name`` are removed, so the status names no identity;
- ``data_grant``: the role's effective ``USE CATALOG``, ``USE SCHEMA`` and ``SELECT`` on at
  least one in-scope asset of the scope's resolution.
An unreadable probe is ``unknown``, never ``ok`` or ``missing``.

User and upstream text is allow-listed: a role group is printed into SQL a person runs,
so it must match ``ROLE_GROUP``; printed catalog and schema names must match
``IDENTIFIER``; suggestions are built from slugs, never from raw domain text. Values travel
to the warehouse only as named parameters. Nothing here logs a body, a name, a tag or an
upstream message: only counts and exception class names; and the three entry points run
inside ``genie_one_eval_diagnostics.contained()``, so the SDK and its transport don't either.

Review r1 (round 2): completeness is read by allow-list, the aggregate is one fixed
precedence (``PRECEDENCE``), a missing data grant with a safe target carries its SQL
(api 1.79: the only step that does), and an upsert writes, then probes, then records and returns what it observed.
"""

from __future__ import annotations

import functools
import json
import logging
import re
from datetime import UTC, datetime

from genie_one_eval.domain_names import entry_name, is_resource_path

from backend.models import (
    Persona,
    PersonaSetupStatus,
    PersonaSetupStep,
    PersonaSuggestion,
    PersonaSuggestions,
    PersonaUpsertRequest,
    Resolution,
    ScopeDefinition,
)
from backend.routers._validators import (
    PERSONA_ID_PATTERN,
    RESERVED_PERSONA_ID,
    checked_persona_name,
    checked_role_group,
)
from backend.services import genie_one_eval_store as store
from backend.services.auth import bounded_read_client, get_service_principal_client
from backend.services.genie_one_eval_diagnostics import contained
# api 1.74: lane D's reader of the Domains list (the asset picker's), imported, never copied.
from backend.services.genie_one_eval_scopes import _domain_list, mark_plan_recheck, registered_personas_of
# The one reader of a principal's effective privileges (the access and persona-access reads use it too).
from backend.services.genie_one_eval_scopes import EFFECTIVE_PERMISSIONS, IncompleteAnswer, effective_privileges
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)


def _contained(fn):
    """Run ``fn`` inside the SDK and transport containment: every upstream
    call of the three entry points, the client's creation included, is made in the block."""
    @functools.wraps(fn)
    def run(*args, **kwargs):
        with contained():
            return fn(*args, **kwargs)
    return run

IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,254}")
# A domain's tag key a suggestion may carry as its ref; Parent/Child sub-domain keys pass.
TAG_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9 _./-]{0,254}")
_PERSONA_ID = re.compile(PERSONA_ID_PATTERN)
SUGGESTED_DOMAINS = 20
GRANT_PROBE_ASSETS = 20
_READABLE_KINDS = ("table", "view", "metric_view")
_SETUP_SCHEMA_VERSION = 1


def probe_client():
    """The app service principal's client for the probes, with a short retry window."""
    return bounded_read_client(get_service_principal_client())


class ScopeNotFound(LookupError):
    """No ``scopes`` row for the scope (until F-095 writes them, every scope; Q-03)."""


class DomainOutsideScope(ValueError):
    """A persona names a domain the scope doesn't have; ``field`` names the entry."""

    def __init__(self, field: str):
        super().__init__(field)
        self.field = field


# ── the scope ────────────────────────────────────────────────────────────────────

def scope(settings: EvalSettings, scope_id: str) -> tuple[ScopeDefinition, Resolution | None]:
    """The scope's newest definition and resolution; ScopeNotFound without a row. A stored
    row that breaks its schema raises ValueError (fail closed: never read half)."""
    try:
        rows = store.execute(
            settings,
            f"SELECT definition_json, resolved_assets_json FROM {settings.table('scopes')} "
            "WHERE scope_id = :scope_id ORDER BY version DESC LIMIT 1",
            {"scope_id": scope_id})
    except store.StatementError as exc:
        if store._table_missing(exc):
            raise ScopeNotFound(scope_id) from None
        raise
    if not rows:
        raise ScopeNotFound(scope_id)
    definition = ScopeDefinition.model_validate_json(rows[0]["definition_json"])
    resolved = rows[0].get("resolved_assets_json")
    return definition, Resolution.from_stored(json.loads(resolved)) if resolved else None


def domain_keys(definition: ScopeDefinition) -> list[str]:
    return [d.tag_key for d in definition.domains]


def check_domains(definition: ScopeDefinition, body: PersonaUpsertRequest) -> None:
    keys = set(domain_keys(definition))
    for i, entry in enumerate(body.domains):
        if entry not in keys:
            raise DomainOutsideScope(f"domains[{i}]")
    # api 1.200: expect_defaults is retired; a persona's expectation is its group's access, so its value isn't checked


# ── setup status ──────────────────────────────────────────────────

# Completeness: only a complete, positively read answer decides. A field
# that's absent or null, a page token not followed to its end, an omitted member list, or a
# page cap reached raises Incomplete, and the step reads unknown. Both reads are raw GETs
# through the client's api_client, because the SDK's dataclasses read an absent list and an
# empty one alike.
SCIM_GROUPS = "/api/2.0/preview/scim/v2/Groups"
EFFECTIVE = EFFECTIVE_PERMISSIONS  # The one reader's path (scopes.effective_privileges)
PAGE_CAP = 10
SCIM_PAGE = 100
# api 1.79: meta carries resourceType, the group's kind (databricks-sdk iam.ResourceMeta:
# "local workspace group (WorkspaceGroup) or account group (Group)").
SCIM_ATTRIBUTES = "id,displayName,members,meta"
ACCOUNT_GROUP = "Group"
WORKSPACE_LOCAL_GROUP = "WorkspaceGroup"


class Incomplete(IncompleteAnswer):
    """An answer that isn't complete enough to decide a step (a SCIM read's; an effective read's is IncompleteAnswer)."""


def _count(value) -> int | None:
    """A SCIM count: an int, never a bool (``True`` is an int to Python), at least 0."""
    return value if type(value) is int and value >= 0 else None


SCIM_ATTRIBUTES_NO_MEMBERS = "id,displayName,meta"  # The read again when the members can't be read
# Lane M23 (walk W22): a SCIM id, the only shape put into the by-id read's path.
_SCIM_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def _kind_of(group) -> str | None:
    """The group's stated kind, SCIM ``meta.resourceType``, or None when the answer doesn't state one."""
    meta = group.get("meta") if isinstance(group, dict) else None
    kind = meta.get("resourceType") if isinstance(meta, dict) else None
    return kind if isinstance(kind, str) and kind else None


def _kind_by_id(ws, group: dict) -> tuple[str | None, str | None]:
    """Lane M23 (walk W22): (the kind, None) from the group read by its id, or (None, the reason it stays unknown).

    The name lookup asks for a list of attributes, and its answer may leave ``meta`` out (the walk's account group
    read as of no kind). The read by id (``GET .../Groups/{id}``, the SDK's ``groups.get``) asks for none, so SCIM
    answers the full resource, ``meta`` with it. A read that fails names why; one that states no kind is
    ``kind_unread``. Neither says the group isn't an account group."""
    group_id = group.get("id")
    if not isinstance(group_id, str) or not _SCIM_ID.fullmatch(group_id):
        return None, "kind_unread"
    try:
        full = ws.api_client.do("GET", f"{SCIM_GROUPS}/{group_id}")
    except Exception as exc:  # noqa: BLE001 - unreadable is unknown, with why
        reason = failure_reason(exc)
        logger.warning("Genie One Eval personas: group kind undecided (%s, %s)", type(exc).__name__, reason)
        return None, reason
    kind = _kind_of(full)
    return (kind, None) if kind else (None, "kind_unread")


def failure_reason(exc: BaseException) -> str:
    """api 1.129: a lookup's failure as a fixed code, never its message: the caller may not read it
    (lookup_refused), it took too long (lookup_timeout), its answer was short of its own count (lookup_incomplete), or
    anything else (lookup_failed)."""
    from databricks.sdk.errors import DeadlineExceeded, PermissionDenied, Unauthenticated

    if isinstance(exc, IncompleteAnswer):
        return "lookup_incomplete"
    if isinstance(exc, (PermissionDenied, Unauthenticated, PermissionError)):
        return "lookup_refused"
    if isinstance(exc, (DeadlineExceeded, TimeoutError)):
        return "lookup_timeout"
    return "lookup_failed"


def _scim_groups(ws, role_group: str, attributes: str = SCIM_ATTRIBUTES) -> list[dict]:
    """Every group SCIM returns for the display name, every page read. Incomplete unless
    every page states the same totalResults (an int), carries Resources (absent only when
    the total is 0), each resource names a displayName (a string), and the resources read
    add up to exactly that total within PAGE_CAP."""
    found: list[dict] = []
    start = 1
    expected = None
    for _ in range(PAGE_CAP):
        page = ws.api_client.do("GET", SCIM_GROUPS, query={
            "filter": f'displayName eq "{role_group}"', "attributes": attributes,
            "startIndex": start, "count": SCIM_PAGE})
        total = _count(page.get("totalResults")) if isinstance(page, dict) else None
        if total is None or (expected is not None and total != expected):
            raise Incomplete("totalResults")
        expected = total
        resources = page.get("Resources", [] if total == 0 else None)
        if not isinstance(resources, list) or not all(
                isinstance(r, dict) and isinstance(r.get("displayName"), str) for r in resources):
            raise Incomplete("Resources")
        found.extend(resources)
        if len(found) > total:
            raise Incomplete("more resources than totalResults")
        if len(found) == total:
            return found
        if not resources:
            raise Incomplete("a page ended short of totalResults")
        start += len(resources)
    raise Incomplete("the page cap")


def _group_step(ws, role_group: str) -> tuple[PersonaSetupStep, str]:
    """(the group step, its membership: "none", "shared" or "unknown").

    api 1.79: the step never carries SQL. A persona's role is an account group,
    made in the account console with no members and assigned to the workspace; SQL makes
    only a workspace-local group, which Unity Catalog can't grant to. The group's kind is
    its SCIM ``meta.resourceType`` (the SDK's ``iam.ResourceMeta``): ``Group``, an account
    group, can be ok; ``WorkspaceGroup`` is missing ``workspace_local`` (its members don't
    matter: it's to be replaced); another stated kind is unknown ``unknown_kind``. Lane M23 (walk W22): a lookup
    answer that states no kind is never read as either: the group is read again by its id (``_kind_by_id``).

    Lane M22 (the human's walk): a read that asks for ``members`` and fails is read again without them, so a caller
    who may not read members still finds the group; its membership is then unknown (reason members_unread), never
    the group. Every unknown names its reason, a fixed code (api 1.129)."""
    unread_members = False
    try:
        groups = _scim_groups(ws, role_group)
    except Exception as first:  # noqa: BLE001 - maybe only the members: read again without them
        try:
            if isinstance(first, Incomplete):  # an answer, short of its count: not a refused attribute
                raise first
            groups = _scim_groups(ws, role_group, SCIM_ATTRIBUTES_NO_MEMBERS)
            unread_members = True
        except Exception:  # noqa: BLE001 - unreadable or incomplete is unknown, with why
            reason = failure_reason(first)
            logger.warning("Genie One Eval personas: group lookup undecided (%s, %s)", type(first).__name__, reason)
            return PersonaSetupStep(step="group", status="unknown", sql=None, reason=reason), "unknown"
    found = [g for g in groups if g["displayName"] == role_group]
    if not found:
        return PersonaSetupStep(step="group", status="missing", sql=None), "none"
    if len(found) > 1:
        return PersonaSetupStep(step="group", status="unknown", sql=None, reason="ambiguous"), "unknown"
    kind = _kind_of(found[0])
    if kind is None:  # lane M23 (walk W22): not stated by the lookup: read it from the group itself
        kind, why = _kind_by_id(ws, found[0])
        if kind is None:
            return PersonaSetupStep(step="group", status="unknown", sql=None, reason=why), "unknown"
    if kind == WORKSPACE_LOCAL_GROUP:
        return PersonaSetupStep(step="group", status="missing", sql=None,
                                reason="workspace_local"), "none"
    if kind != ACCOUNT_GROUP:
        return PersonaSetupStep(step="group", status="unknown", sql=None, reason="unknown_kind"), "unknown"
    members = found[0].get("members")
    if unread_members:
        return PersonaSetupStep(step="group", status="ok", sql=None, reason="members_unread"), "unknown"
    membership = ("unknown" if not isinstance(members, list)  # omitted: not read, not empty
                  or not all(isinstance(m, dict) for m in members)
                  else "shared" if members else "none")
    return PersonaSetupStep(step="group", status="ok", sql=None), membership


def _privileges(ws, securable_type: str, full_name: str, principal: str) -> frozenset[str]:
    """The principal's effective privileges on the securable: PX2, the one reader (scopes.effective_privileges), every
    page read, with its retries; an answer without privilege_assignments is no privileges (the API's ``{}`` for a
    principal that holds none), and anything malformed is incomplete, never the end."""
    return effective_privileges(ws, securable_type, full_name, principal)


def _grant_sql(role_group: str, catalog: str, schema: str) -> str | None:
    if not (IDENTIFIER.fullmatch(catalog) and IDENTIFIER.fullmatch(schema)):
        return None  # never print a name that isn't a plain identifier
    return (f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{role_group}`;\n"
            f"GRANT USE SCHEMA, SELECT ON SCHEMA `{catalog}`.`{schema}` TO `{role_group}`;")


def _in_scope_assets(resolution: Resolution | None) -> list[str]:
    if resolution is None:
        return []
    return [a.ref for a in resolution.assets if a.kind in _READABLE_KINDS
            and len(a.ref.split(".")) == 3]


def _grant_target_sql(role_group: str, resolution: Resolution | None) -> str | None:
    """The grant SQL for the scope's first in-scope asset, or None without a safe target."""
    for ref in _in_scope_assets(resolution):
        catalog, schema, _ = ref.split(".")
        sql = _grant_sql(role_group, catalog, schema)
        if sql:
            return sql
    return None


def _holds(privileges: set[str], needed: str) -> bool:
    """``needed`` held, by name or through ALL_PRIVILEGES, which includes it."""
    return needed in privileges or "ALL_PRIVILEGES" in privileges


def _data_grant_step(ws, role_group: str, resolution: Resolution | None) -> PersonaSetupStep:
    """PX1 (the Access rule, one per asset): ok only when every in-scope asset the probe reads is readable by the role.
    A persona whose group can't read one expected asset is missing a grant, whatever the others say, so one readable
    asset never makes the step ok. missing when any probed asset isn't readable (a confirmed missing grant), with the
    grant SQL for that asset's schema (it covers the SELECT). unknown otherwise: an asset whose probe was incomplete or
    failed, one whose name isn't a plain identifier (never put into a request path), or more assets than
    GRANT_PROBE_ASSETS (the rest are never read, so ok can't be said)."""
    assets = _in_scope_assets(resolution)
    # lane M22 (api 1.129): an undecided step names why, the first reason met. Lane M23 (walk W23): too_many_assets
    # (every asset read answered, none readable) only when no probe failed: a failed one names its own reason.
    reason = "no_assets" if not assets else None
    missing_ref = None  # the first probed asset the role can't read
    for ref in assets[:GRANT_PROBE_ASSETS]:
        catalog, schema, table = ref.split(".")
        if not all(IDENTIFIER.fullmatch(part) for part in (catalog, schema, table)):
            reason = reason or "unsafe_name"
            continue
        try:
            readable = (_holds(_privileges(ws, "catalog", catalog, role_group), "USE_CATALOG")
                        and _holds(_privileges(ws, "schema", f"{catalog}.{schema}", role_group),
                                   "USE_SCHEMA")
                        and _holds(_privileges(ws, "table", ref, role_group), "SELECT"))
        except Exception as exc:  # noqa: BLE001 - this asset can't decide
            logger.warning("Genie One Eval personas: grant probe undecided (%s)", type(exc).__name__)
            reason = reason or failure_reason(exc)
            continue
        if not readable:
            missing_ref = missing_ref or ref
    if missing_ref is not None:
        return PersonaSetupStep(step="data_grant", status="missing",
                                sql=_grant_sql_of(role_group, missing_ref))
    if reason is None and len(assets) > GRANT_PROBE_ASSETS:
        reason = "too_many_assets"
    if reason is not None:
        return PersonaSetupStep(step="data_grant", status="unknown", sql=None, reason=reason)
    return PersonaSetupStep(step="data_grant", status="ok", sql=None)


def _grant_sql_of(role_group: str, ref: str) -> str | None:
    """The grant SQL for one asset's schema, or None when its name isn't a plain identifier (never printed)."""
    catalog, schema, _ = ref.split(".")
    return _grant_sql(role_group, catalog, schema)


# The aggregate: the first of these that any input shows. Confirmed sharing
# comes first; then missing, as AC-WI-M3-21.3 needs a group that doesn't exist to read
# missing; then unknown; ok only when every step is ok and the membership is read as none.
PRECEDENCE = ("shared_role", "missing", "unknown", "ok")


def aggregate(steps: list[PersonaSetupStep], membership: str) -> str:
    seen = {s.status for s in steps}
    seen.add({"shared": "shared_role", "unknown": "unknown", "none": "ok"}[membership])
    return next(status for status in PRECEDENCE if status in seen)


# uc 1.37 persona_assume_checks.reason: the contract's three shapes only; anything else is never shown.
_ASSUME_REASON = re.compile(r"assume_refused|group_not_found|check_failed:[A-Za-z_][A-Za-z0-9_]{0,99}")
_ASSUME_STATUSES = ("ok", "missing", "unknown")


def _assume_step(settings: EvalSettings | None, scope_id: str | None, persona_id: str | None,
                 role_group: str) -> PersonaSetupStep:
    """uc 1.37: the evaluation job's last Assume check, read as the app service
    principal from the persona's ``persona_assume_checks`` row, only when the row's role_group is the persona's
    current one (a renamed group was never checked). Its status, with checked_at and a reason in the contract's
    shapes; never SQL: Assume is granted in the account console. No row, another group, a status this version
    doesn't name, or a read that fails: unknown, with nothing from the row."""
    unknown = PersonaSetupStep(step="assume", status="unknown", sql=None)
    not_yet = PersonaSetupStep(step="assume", status="unknown", sql=None, reason="not_checked_yet")  # lane M22
    if settings is None or scope_id is None or persona_id is None:
        return not_yet
    try:
        rows = store._rows_or_empty(
            settings,
            f"SELECT role_group, status, reason, checked_at FROM {settings.table('persona_assume_checks')} "
            "WHERE scope_id = :scope_id AND persona_id = :persona_id",
            {"scope_id": scope_id, "persona_id": persona_id})
    except Exception as exc:  # noqa: BLE001 - an unreadable check is unknown
        logger.warning("Genie One Eval personas: the assume check wasn't read: %s", type(exc).__name__)
        return unknown
    row = rows[0] if len(rows) == 1 else None
    if row is None or row.get("role_group") != role_group:  # no job check of this role group yet
        return not_yet
    if row.get("status") not in _ASSUME_STATUSES:
        return unknown
    try:
        checked_at = store.as_datetime(row.get("checked_at"))
    except (TypeError, ValueError):
        return unknown
    reason = row.get("reason")
    shown = (row["status"] != "ok" and isinstance(reason, str) and _ASSUME_REASON.fullmatch(reason) is not None)
    return PersonaSetupStep(step="assume", status=row["status"], sql=None, checked_at=checked_at,
                            reason=reason if shown else None)


def probe_setup(ws, role_group: str, resolution: Resolution | None,
                now: datetime | None = None, *, settings: EvalSettings | None = None,
                scope_id: str | None = None, persona_id: str | None = None) -> PersonaSetupStatus:
    """The setup status, probed live as the app service principal; with ``settings``, ``scope_id`` and
    ``persona_id``, the assume step is the evaluation job's last check (uc 1.37), else unknown."""
    group, membership = _group_step(ws, role_group)
    assume = _assume_step(settings, scope_id, persona_id, role_group)
    if group.status == "missing":  # no group, or a workspace-local one (UC can't grant to it), reads nothing
        data = PersonaSetupStep(step="data_grant", status="missing",
                                sql=_grant_target_sql(role_group, resolution))
    else:  # Probed when the group is found or undecided; an undecided group never decides the grant
        data = _data_grant_step(ws, role_group, resolution)
    steps = [group, assume, data]
    return PersonaSetupStatus(status=aggregate(steps, membership), steps=steps,
                              probed_at=now or datetime.now(UTC))


# ── the registry ──────────────────────────────────────────────────

_PERSONA_COLUMNS = ("scope_id, persona_id, name, role_group, description, domains_json, "
                    "expect_defaults_json, setup_status_json, created_by, updated_at")


def _persona(row: dict) -> Persona:
    setup = row.get("setup_status_json")
    # api 1.200: expect_defaults_json is retired; a row written before it is read and never shown, so {} always
    return Persona(
        scope_id=row["scope_id"], persona_id=row["persona_id"], name=row["name"],
        role_group=row["role_group"], description=row.get("description"),
        domains=json.loads(row["domains_json"]),
        expect_defaults={},
        setup=PersonaSetupStatus.model_validate_json(setup) if setup else None,
        created_by=row["created_by"], updated_at=store.as_datetime(row["updated_at"]))


def _rows(settings: EvalSettings, scope_id: str, persona_id: str | None = None) -> list[dict]:
    sql = (f"SELECT {_PERSONA_COLUMNS} FROM {settings.table('personas')} "
           "WHERE scope_id = :scope_id")
    params = {"scope_id": scope_id}
    if persona_id is not None:
        sql += " AND persona_id = :persona_id"
        params["persona_id"] = persona_id
    return store._rows_or_empty(settings, sql + " ORDER BY persona_id", params)


@_contained
def role_groups(settings: EvalSettings, scope_id: str) -> list[str]:
    """ADR-118 (per persona): the role group of each of a scope's stored personas, in persona order, for the start's
    asking groups. Read from the rows, never probed: a row that breaks the allow-list is left out, as list_personas does."""
    out: list[str] = []
    for row in _rows(settings, scope_id):
        role_group = row.get("role_group")
        try:
            checked_role_group(role_group)
        except (ValueError, TypeError):
            continue
        out.append(role_group)
    return out


@_contained
def role_group_of(settings: EvalSettings, scope_id: str, persona_id: str) -> str | None:
    """L2b (step 4): the role group of one of a scope's stored personas, or None when there is no such persona or its
    row breaks the allow-list (the same rule as role_groups). Read from the row, never probed."""
    for row in _rows(settings, scope_id, persona_id):
        role_group = row.get("role_group")
        try:
            return checked_role_group(role_group)
        except (ValueError, TypeError):
            return None
    return None


@_contained
def list_personas(settings: EvalSettings, client, scope_id: str) -> list[Persona]:
    """The scope's personas by persona_id, each probed live through ``client()``; a row that
    breaks its schema is left out, counted, never shown half-read."""
    ws = client()
    resolution = None
    try:
        _, resolution = scope(settings, scope_id)
    except ScopeNotFound:
        pass
    out, bad = [], 0
    rows = _rows(settings, scope_id)
    for row in rows:
        try:
            persona = _persona(row)
            # api 1.16 validation: a stored role group outside the allow-list isn't shown.
            checked_role_group(persona.role_group)
        except (ValueError, TypeError, KeyError):
            bad += 1
            continue
        out.append(persona.model_copy(update={
            "setup": probe_setup(ws, persona.role_group, resolution, settings=settings,
                                 scope_id=scope_id, persona_id=persona.persona_id)}))
    if bad:
        logger.warning("Genie One Eval personas: %d stored rows left out", bad)
    return out


def _write_row(settings: EvalSettings, row: dict) -> None:
    """One MERGE by (scope_id, persona_id): the creator stays on update."""
    store.execute(
        settings,
        f"MERGE INTO {settings.table('personas')} AS t USING (SELECT :scope_id AS scope_id, "
        ":persona_id AS persona_id, :name AS name, :role_group AS role_group, "
        ":description AS description, :domains_json AS domains_json, "
        ":expect_defaults_json AS expect_defaults_json, "
        ":setup_status_json AS setup_status_json, :created_by AS created_by, "
        ":updated_at AS updated_at) AS s "
        "ON t.scope_id = s.scope_id AND t.persona_id = s.persona_id "
        "WHEN MATCHED THEN UPDATE SET t.name = s.name, t.role_group = s.role_group, "
        "t.description = s.description, t.domains_json = s.domains_json, "
        "t.expect_defaults_json = s.expect_defaults_json, "
        "t.setup_status_json = s.setup_status_json, t.updated_at = s.updated_at "
        f"WHEN NOT MATCHED THEN INSERT ({_PERSONA_COLUMNS}) VALUES (s.scope_id, s.persona_id, "
        "s.name, s.role_group, s.description, s.domains_json, s.expect_defaults_json, "
        "s.setup_status_json, s.created_by, s.updated_at)",
        row)


def _record_setup(settings: EvalSettings, scope_id: str, persona_id: str, setup_json: str) -> None:
    """The probe's observation on the row just written, by its key."""
    store.execute(
        settings,
        f"UPDATE {settings.table('personas')} SET setup_status_json = :setup_status_json "
        "WHERE scope_id = :scope_id AND persona_id = :persona_id",
        {"setup_status_json": setup_json, "scope_id": scope_id, "persona_id": persona_id})


@_contained
def upsert_persona(settings: EvalSettings, client, scope_id: str, persona_id: str,
                   body: PersonaUpsertRequest, caller: str) -> Persona:
    """Check the domains; write the row (setup not yet observed); probe; record that
    observation on the row; return the row as read back (the status a
    caller sees was observed after the write, never before it)."""
    if persona_id == RESERVED_PERSONA_ID or not _PERSONA_ID.fullmatch(persona_id):
        raise ValueError("persona_id")  # the path type refuses these first
    definition, resolution = scope(settings, scope_id)
    check_domains(definition, body)
    # scope 1.49: the planner reads the persona IDs, so a persona the table didn't hold changes what a saved plan
    # was checked against; a save of a known persona_id changes none of what the planner reads.
    is_new = persona_id not in registered_personas_of(settings, scope_id)
    _write_row(settings, {
        "scope_id": scope_id, "persona_id": persona_id, "name": body.name,
        "role_group": body.role_group, "description": body.description,
        "domains_json": json.dumps(body.domains),
        "expect_defaults_json": json.dumps({}),  # uc 1.77 / api 1.200: retired, written as {} whatever the request sent
        "setup_status_json": None, "created_by": caller, "updated_at": datetime.now(UTC)})
    if is_new:
        mark_plan_recheck(settings, scope_id)
    setup = probe_setup(client(), body.role_group, resolution, settings=settings,
                        scope_id=scope_id, persona_id=persona_id)
    _record_setup(settings, scope_id, persona_id, setup.model_dump_json())
    stored = _rows(settings, scope_id, persona_id)
    if len(stored) != 1:
        raise store.StatementError("the persona wasn't read back after its write")
    persona = _persona(stored[0])
    if persona.setup != setup:
        raise store.StatementError("the persona's setup wasn't read back as observed")
    return persona


# ── suggestions ───────────────────────────────────────────────────
# api 1.74: a domain comes
# only from the Domains list, read in full through the scopes service's own reader, and is
# suggested only when the scope's assets carry its tag key, as the domain resolver
# (generate/scope.py) recorded them: an asset included_because via domain with that key.
# A key is never a domain from tags alone. No list: domains_unreadable; none left: no_domains.

def _slug(text: str) -> str | None:
    slug = re.sub(r"[^a-z0-9_-]+", "-", text.lower()).strip("-_")[:48].rstrip("-_")
    return slug if slug and _PERSONA_ID.fullmatch(slug) and slug != RESERVED_PERSONA_ID else None


def _listed_domains(ws) -> dict[str, str]:
    """tag_key -> name of every domain the Domains list returns, as the app service principal.
    Raises when the list can't be read in full (``_domain_list``) or an entry is off its shape
    (a tag key, non-empty text, as the picker reads it). lane Q26: the name is the tag key's last segment (else the
    subtitle), never the API's ``name``, which is a resource path."""
    out: dict[str, str] = {}
    for d in _domain_list(ws):
        key = d.get("tag_key")
        name = entry_name(d) if isinstance(key, str) else None
        if not isinstance(key, str) or not key or not name:
            raise TypeError("a Domains entry off the listed shape")
        out[key] = name
    return out


def _carried_keys(resolution: Resolution | None) -> set[str]:
    """The tag keys the scope's resolved assets carry: those the resolver reached them by."""
    if resolution is None:
        return set()
    return {r.ref for a in resolution.assets for r in a.included_because if r.via == "domain"}


def _label(*names: str | None) -> str | None:
    """The first name that passes the persona-name allow-list."""
    for name in names:
        try:
            if name:
                return checked_persona_name(name)
        except ValueError:
            continue
    return None


@_contained
def suggestions(settings: EvalSettings, scope_id: str) -> PersonaSuggestions:
    definition, resolution = scope(settings, scope_id)
    try:
        listed = _listed_domains(probe_client())
    except Exception as exc:  # noqa: BLE001 - AC-WI-M3-21.2: a 200, never a 502
        logger.warning("Genie One Eval personas: the Domains list unreadable (%s)", type(exc).__name__)
        return PersonaSuggestions(scope_id=scope_id, suggestions=[], reason="domains_unreadable")
    carried = _carried_keys(resolution)
    # The definition's order and keys, so a suggestion is one a PUT takes.
    keys = [k for k in domain_keys(definition) if k in listed and k in carried][:SUGGESTED_DOMAINS]
    # A stored name that is the Domains API's resource path (a scope saved before it) is never a label.
    names = {d.tag_key: d.name for d in definition.domains if not is_resource_path(d.name)}
    scope_slug = _slug(scope_id) or "scope"
    out: list[PersonaSuggestion] = []
    domains: list[str] = []
    for key in keys:
        slug = _slug(key)
        if not TAG_KEY.fullmatch(key) or slug is None or slug in ("exec", "outsider"):
            continue  # a key outside the allow-list is never shown
        out.append(PersonaSuggestion(
            persona_id=slug, kind="domain", name=_label(listed[key], names.get(key)) or slug,
            proposed_role_group=f"genie-eval-{scope_slug}-{slug}"[:128], domains=[key]))
        domains.append(key)
    if not domains:
        return PersonaSuggestions(scope_id=scope_id, suggestions=[], reason="no_domains")
    out.append(PersonaSuggestion(persona_id="exec", kind="exec", name="Executive",
                                 proposed_role_group=f"genie-eval-{scope_slug}-exec"[:128],
                                 domains=domains))
    out.append(PersonaSuggestion(persona_id="outsider", kind="outsider", name="Outsider",
                                 proposed_role_group=f"genie-eval-{scope_slug}-outsider"[:128],
                                 domains=[]))
    return PersonaSuggestions(scope_id=scope_id, suggestions=out, reason=None)
