"""Resolve a scope definition to a closed asset list, and its readiness summary.

Shapes are scope.yaml 1.0's ``resolution``, ``resolved_asset`` and ``readiness``, as plain dicts; the
contract models (``contracts/scope.py``) validate them where they're stored.

Identity (scope.yaml ``identity``, scope 1.54): Genie Agents are read only through
``UserReader`` (the defining user's token). Dashboards, tags, metadata, listings and use are read only through
``AppSpReader`` (the app service principal): the caller's token refuses every AI/BI dashboard (the app's user API
scopes carry none), and the app SP reads a dashboard's definition as generate does.

Every upstream read is an allow-list (lane resolve's failure-mode tables R-01 to R-06): a read
counts only when it returned, complete, in the listed shape. A reader that raises anything, or
answers outside the shape, is unreadable, and the outcome is named, never a default:
- a domain whose tags can't be read is excluded ``tags_unreadable``; one that no complete read shows
  a row for is excluded ``no_visible_tagged_assets`` (scope.yaml 1.20), since the read shows only
  the tags on assets the reader can see;
- an agent, dashboard, catalog or schema that can't be read is excluded ``no_metadata_access``;
- an asset whose metadata can't be read is listed with status ``no_metadata_access`` (never
  dropped, never planned), certification ``unknown``;
- tags that can't be read make every certification ``unknown``; use that can't be read is null.

Over ``asset_cap`` the resolution stops with ``scope_too_large`` and the count, after the expansion
reads and before any metadata or use read.

scope.yaml 1.9: each asset the definition's ``excludes`` names that the expansion reached is
dropped before the cap and listed ``excluded_by_user``; an excluded Genie Agent's curated SQL isn't counted.
Nothing else about the assets that stay changes.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from itertools import pairwise
from typing import Mapping, Protocol, Sequence

from genie_one_eval import diagnostics
from genie_one_eval.generate import levels
from genie_one_eval.generate.curated_sql import (
    CuratedRead,
    CuratedSqlError,
    agent_benchmark_sources,
    dashboard_dataset_sources,
)
from genie_one_eval.generate.ported import certification
from genie_one_eval.generate.read_errors import error_class
from genie_one_eval.generate.ported.usage import canonical_ref
from genie_one_eval.recommend.levers.readers import SqlDomainReader
from genie_one_eval.sqlcheck import SqlParseError, single_statement, tokenize
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor

logger = logging.getLogger("genie_one_eval.generate.scope")  # a literal name, as pipeline.py's (the MLflow scan)
SCOPE_TOO_LARGE = "scope_too_large"
NO_METADATA_ACCESS = "no_metadata_access"
TAGS_UNREADABLE = "tags_unreadable"
NO_VISIBLE_TAGGED_ASSETS = "no_visible_tagged_assets"
SYSTEM_TABLE = "system_table"  # scope 1.30: an explicit ref to a materialization table, listed excluded
EXCLUDED_BY_USER = "excluded_by_user"
DATA_KINDS = ("metric_view", "table", "view")  # what AppSpReader metadata can type an asset as
# scope.yaml 1.30: a data asset named with this prefix is a materialized view's backing table, system-managed,
# never an asset. The backend's SQL predicate (not_materialization) is built from the same prefix.
MATERIALIZATION_PREFIX = "__materialization_"


def is_materialization(ref: str) -> bool:
    """True for a canonical ``catalog.schema.name`` whose name starts with ``MATERIALIZATION_PREFIX`` (scope.yaml 1.30).
    An agent or dashboard ID has no dot, so it's never matched."""
    parts = ref.split(".", 2)
    return len(parts) == 3 and parts[2].startswith(MATERIALIZATION_PREFIX)
HEADLINE_LEVELS = ("certified", "defined")  # the Benchmark headline's, scope_check's strong ones
# The cells whose items a run asks, the headline's base: route.ROUTE_TYPES and route.AGENT_ROUTE_TYPE, held equal
# by a test; route.py imports this module.
ASKED_ROUTE_TYPES = ("metric_view", "table_sql", "agent_handoff")
# table_type -> kind, an allow-list (R-03 wrong owner): anything else, or none, is unreadable.
TABLE_TYPES = {
    "METRIC_VIEW": "metric_view",
    "VIEW": "view", "MATERIALIZED_VIEW": "view",
    "MANAGED": "table", "EXTERNAL": "table", "STREAMING_TABLE": "table", "FOREIGN": "table",
    "MANAGED_SHALLOW_CLONE": "table", "EXTERNAL_SHALLOW_CLONE": "table",
}
# Lane resolve A-06: the kind listed for an asset no source types, or two type differently (an agent and a table
# included, G-SCP-06); display only, as status no_metadata_access.
UNTYPED_KIND = "table"
ROUTE_KINDS = ("genie_agent", "dashboard")  # scope 1.33: a route and a definition source, never a data asset


@dataclass(frozen=True)
class AssetMeta:
    ref: str  # catalog.schema.name, canonical
    kind: str  # one of DATA_KINDS
    comment: str | None


@dataclass(frozen=True)
class AgentRead:
    assets: tuple[tuple[str, str], ...]  # (kind, ref): its tables (table) and metric views
    # scope 1.23: its benchmark statements, as curated_sql.py reads them; None when not asked for, or when unread
    curated: CuratedRead | None = None
    unread: str | None = None  # the error class, or CuratedSqlError's code: never the message


@dataclass(frozen=True)
class DashboardRead:
    tables: tuple[str, ...]  # what its datasets read
    curated: CuratedRead | None = None  # scope 1.23: its datasets' queries, as curated_sql.py reads them
    unread: str | None = None  # the error class, or CuratedSqlError's code: never the message


class AppSpReader(Protocol):
    """Read as the app service principal. Any exception is unreadable."""

    def table_tags(self) -> list[dict]: ...
    def container_tags(self) -> list[dict]: ...  # Catalog and schema tag rows
    def entity_tags(self, entity_type: str, entity_id: str) -> list[dict]: ...  # Every page
    def asset(self, ref: str) -> AssetMeta: ...
    def list_assets(self, catalog: str, schema: str | None) -> list[AssetMeta]: ...
    def use_30d(self, refs: Sequence[str]) -> dict[str, int]: ...
    def dashboard(self, dashboard_id: str) -> DashboardRead: ...  # scope 1.54: a dashboard's definition (as generate)


class UserReader(Protocol):
    """Read with the defining user's token. Any exception is unreadable. Genie Agents only (scope 1.54: a dashboard is
    read as the app SP). ``statements``: whether the agent's curated statements are read too (scope 1.23: an excluded
    agent's never are, its tables still are)."""

    def agent(self, agent_id: str, *, statements: bool = True) -> AgentRead: ...


@dataclass
class _Found:
    kind: str | None  # the kind a source stated, or None
    reasons: set = field(default_factory=set)  # (via, ref)
    meta: AssetMeta | None = None
    conflict: bool = False  # two sources stated different kinds
    levels: dict = field(default_factory=dict)  # scope 1.28: domain tag_key -> the level its tag was found at


def _is_count(n) -> bool:
    return isinstance(n, int) and not isinstance(n, bool) and n >= 0


def _tag_rows(reader: AppSpReader) -> list[tuple[str, str, object]] | None:
    """(asset ref, tag_name, tag_value) for every row, or None when the read isn't complete and in
    shape (R-01, R-02): one malformed row makes the whole read unreadable."""
    try:
        rows = reader.table_tags()
    except Exception:  # noqa: BLE001 -- refused, failed or incomplete: unreadable (R-01 error)
        return None
    if not isinstance(rows, list):
        return None
    out = []
    for row in rows:
        if not isinstance(row, dict):
            return None
        parts = [row.get(k) for k in ("catalog_name", "schema_name", "table_name")]
        ref = canonical_ref(".".join(p for p in parts if isinstance(p, str))) if all(
            isinstance(p, str) for p in parts) else None
        name = row.get("tag_name")
        if ref is None or not isinstance(name, str) or not name:
            return None
        value = row.get("tag_value")
        if value is not None and not isinstance(value, str):
            return None
        out.append((ref, name, value))
    return out


# scope 1.28: where a domain's tag was found, broadest first. An asset reached at two levels keeps the broadest, so a
# table under a tagged catalog reads catalog whether or not table_tags repeats the tag on it.
LEVELS = ("catalog", "schema", "table", "entity")


def _part_ok(part) -> bool:
    return isinstance(part, str) and bool(part) and "." not in part


def _container_rows(reader: AppSpReader) -> list[tuple[str, str, str]] | None:
    """(container ref, level, tag_name) for every catalog and schema tag row, or None when the read
    isn't complete and in shape: one malformed row makes the whole read unreadable, never skipped."""
    try:
        rows = reader.container_tags()
    except Exception:  # noqa: BLE001 -- refused, failed or incomplete: unreadable, never untagged
        return None
    if not isinstance(rows, list):
        return None
    out = []
    for row in rows:
        if not isinstance(row, dict):
            return None
        catalog, schema, name, value = (row.get(k) for k in ("catalog_name", "schema_name", "tag_name", "tag_value"))
        if (not _part_ok(catalog) or not (schema is None or _part_ok(schema)) or not isinstance(name, str) or not name
                or not (value is None or isinstance(value, str))):
            return None
        out.append((catalog.lower() if schema is None else f"{catalog}.{schema}".lower(),
                    "catalog" if schema is None else "schema", name))
    return out


def _domain_members(sp: AppSpReader, key: str, tags, containers, excluded: list[dict]) -> tuple[dict, bool]:
    """A domain's data assets from complete tag reads, ref -> (level, metadata or None), each once at
    its broadest level: tables tagged themselves, and every asset of a tagged catalog or schema, listed as the app
    service principal. A tagged schema inside a tagged catalog is listed with it. A tagged container that can't be
    listed is excluded no_metadata_access, never read as empty; the flag says whether one was."""
    members: dict[str, tuple[str, AssetMeta | None]] = {}

    def add(ref: str, level: str, meta: AssetMeta | None) -> None:
        prev = members.get(ref)
        if prev is None or LEVELS.index(level) < LEVELS.index(prev[0]):
            members[ref] = (level, meta if meta is not None or prev is None else prev[1])

    tagged = sorted({(ref, level) for ref, level, name in containers if name == key})
    catalogs = {ref for ref, level in tagged if level == "catalog"}
    unlisted = False
    for ref, level in tagged:
        catalog, _, schema = ref.partition(".")
        if level == "schema" and catalog in catalogs:
            continue
        try:
            listed = sp.list_assets(catalog, schema or None)
        except Exception:  # noqa: BLE001 -- a tagged container's listing failed or stopped: none of it is kept
            listed = None
        if not isinstance(listed, list) or not all(_meta_ok(m) for m in listed):
            excluded.append({"kind": level, "ref": ref, "reason": NO_METADATA_ACCESS})
            unlisted = True
            continue
        for m in listed:
            add(m.ref, level, m)
    for ref, name, _ in tags:
        if name == key:
            add(ref, "table", None)
    return members, unlisted


def _meta_ok(meta, ref: str | None = None) -> bool:
    return (isinstance(meta, AssetMeta) and meta.kind in DATA_KINDS and canonical_ref(meta.ref) == meta.ref
            and (ref is None or meta.ref == ref) and (meta.comment is None or isinstance(meta.comment, str)))


def _curated_ok(read) -> bool:
    return ((read.curated is None or isinstance(read.curated, CuratedRead))
            and (read.unread is None or isinstance(read.unread, str)))


def _agent_ok(read) -> bool:
    return (isinstance(read, AgentRead) and _curated_ok(read) and isinstance(read.assets, tuple)
            and len(read.assets) > 0
            and all(isinstance(a, tuple) and len(a) == 2 and a[0] in ("table", "metric_view")
                    and canonical_ref(a[1]) == a[1] for a in read.assets))


def _dashboard_ok(read) -> bool:
    return (isinstance(read, DashboardRead) and _curated_ok(read) and isinstance(read.tables, tuple)
            and len(read.tables) > 0 and all(canonical_ref(t) == t for t in read.tables))


def _curated_of(read) -> CuratedRead | str | None:
    """What one resolved asset's statement read gave: its statements, the code it went unread by, or None (not asked)."""
    return read.curated if read.curated is not None else read.unread


def _curated_block(reads: Mapping[tuple[str, str], CuratedRead | str | None]) -> dict:
    """scope 1.23 ``resolution.curated``: the accepted statements sorted by (source, ref), the refused items with their
    codes, and the resolved assets that couldn't be read by their error class (never the message)."""
    statements, refusals, unread = [], [], []
    for (kind, ref), got in sorted(reads.items()):
        if got is None:
            continue
        if isinstance(got, str):
            unread.append({"kind": kind, "ref": ref, "reason": got})
            continue
        statements += [{"source": s.source, "ref": s.ref, "sql": s.sql} for s in got.sources]
        refusals += [{"source": r.source, "ref": r.ref, "code": r.code} for r in got.refusals]
    statements.sort(key=lambda s: (s["source"], s["ref"]))
    refusals.sort(key=lambda r: (r["source"], r["ref"] or "", r["code"]))
    return {"statements": statements, "refused": refusals, "unread": unread}


@dataclass
class Resolved:
    """A resolution (scope.yaml ``resolution``) and what readiness needs that it doesn't store."""

    resolution: dict
    curated_sql: int  # scope 1.23: the stored statements' count, the one count readiness reports


def _opened(kind: str, sp: AppSpReader, user: UserReader, ref: str):
    """The entity read as its identity reads it (scope 1.54): a Genie Agent with the user's token, a dashboard as the
    app SP. None when that identity can't open it. A failed dashboard read logs its error class."""
    try:
        read = user.agent(ref, statements=False) if kind == "genie_agent" else _dashboard(sp, ref)
    except Exception:  # noqa: BLE001 -- refused or failed: not something that identity can open
        return None
    ok = isinstance(read, AgentRead) if kind == "genie_agent" else _dashboard_ok(read)
    return read if ok else None


def _dashboard(sp: AppSpReader, dashboard_id: str) -> DashboardRead:
    """A dashboard's definition as the app SP reads it (scope 1.54). A failed read is logged by class, not message."""
    try:
        return sp.dashboard(dashboard_id)
    except Exception as exc:  # noqa: BLE001 -- the caller re-raises as unreadable; the class is all that's kept
        logger.info("Genie One Eval scope: a dashboard the app service principal can't read (%s)", error_class(exc))
        raise


def _tagged_entities(sp: AppSpReader, user: UserReader, keys: set[str], candidates: Mapping[str, Sequence[str]],
                     excluded: list[dict]) -> dict[str, list[tuple[str, str, object]]]:
    """Each candidate Genie Agent or dashboard whose tag assignments, read as the app service principal
    per entity and paged to the end, carry a domain's tag_key, by key: (kind, ref, the read of its identity: scope 1.54,
    a Genie Agent's as the user, a dashboard's as the app SP). A candidate that identity can't open is left out
    silently. One whose tag read failed is excluded with tags_unreadable, when that identity can open it: never untagged."""
    out: dict[str, list[tuple[str, str, object]]] = {}
    for kind, entity_type in (("genie_agent", "geniespaces"), ("dashboard", "dashboards")):
        for ref in candidates.get(kind, ()):
            try:
                rows = sp.entity_tags(entity_type, ref)
                if not isinstance(rows, list) or not all(
                        isinstance(r, dict) and isinstance(r.get("tag_key"), str) for r in rows):
                    raise OSError("tag rows outside the shape")
                matched = sorted({r["tag_key"] for r in rows} & keys)
            except Exception:  # noqa: BLE001 -- refused, failed or incomplete: unreadable, never untagged
                if _opened(kind, sp, user, ref) is not None:
                    excluded.append({"kind": kind, "ref": ref, "reason": TAGS_UNREADABLE})
                continue
            if not matched:
                continue
            read = _opened(kind, sp, user, ref)
            if read is None:
                continue
            for key in matched:
                out.setdefault(key, []).append((kind, ref, read))
    return out


def resolve(definition: Mapping, sp: AppSpReader, user: UserReader, *, now: datetime,
            candidates: Mapping[str, Sequence[str]] | None = None) -> Resolved:
    """Resolve ``definition`` (scope.yaml ``scope_definition``). ``candidates``: the Genie Agent IDs (``genie_agent``)
    and dashboard IDs (``dashboard``) whose tags a domain is read against; none when absent."""
    found: dict[str, _Found] = {}
    excluded: list[dict] = []
    curated_of: dict[tuple[str, str], CuratedRead | str | None] = {}  # scope 1.23: by (kind, ref), each read once
    drop = _excludes(definition.get("excludes") or [])

    def reach(ref: str, kind: str | None, via: str, entry: str, meta: AssetMeta | None = None,
              level: str | None = None) -> None:
        if is_materialization(ref):  # scope 1.30: every path reaches a data asset here, so the rule is one check
            return
        f = found.setdefault(ref, _Found(kind))
        if kind is not None:
            if f.kind is None:
                f.kind = kind
            elif f.kind != kind:
                f.conflict = True
        f.reasons.add((via, entry))
        if meta is not None:
            f.meta = meta
        if level is not None and (entry not in f.levels or LEVELS.index(level) < LEVELS.index(f.levels[entry])):
            f.levels[entry] = level  # scope 1.28: the broadest level the domain's tag was found at

    tags = _tag_rows(sp)
    keys = {dom["tag_key"] for dom in definition["domains"]}
    containers = _container_rows(sp) if keys else []
    unread = tags is None or containers is None  # Either tag read failing leaves the members unknown
    tagged = _tagged_entities(sp, user, keys, candidates or {}, excluded) if keys else {}
    for dom in definition["domains"]:
        key = dom["tag_key"]
        members, unlisted = ({}, False) if unread else _domain_members(sp, key, tags, containers, excluded)
        entities = tagged.get(key, [])
        if unread and entities:  # its tagged entities still reach it, but its data members can't be known: it says so
            excluded.append({"kind": "domain", "ref": key, "reason": TAGS_UNREADABLE})
        if not members and not entities:  # unreadable, or no row a complete read shows (A-04): never an empty success
            reason = TAGS_UNREADABLE if unread else NO_METADATA_ACCESS if unlisted else NO_VISIBLE_TAGGED_ASSETS
            excluded.append({"kind": "domain", "ref": key, "reason": reason})
            continue
        for ref, (level, meta) in sorted(members.items()):
            reach(ref, meta.kind if meta is not None else None, "domain", key, meta, level)
        for kind, ref, read in entities:  # a Genie Agent is a route only; a dashboard contributes its datasets' tables
            if kind == "genie_agent":
                reach(ref, "genie_agent", "domain", key, level="entity")
            else:
                for tref in read.tables:
                    reach(tref, None, "domain", key, level="entity")

    for entry in definition["assets"]:
        kind, ref = entry["kind"], entry["ref"]
        if kind in DATA_KINDS:
            canon = canonical_ref(ref)
            if canon is None:  # the definition is invalid, not the asset unreadable
                raise ValueError(f"assets: {kind} ref {ref!r} isn't catalog.schema.name")
            if is_materialization(canon):  # scope 1.30: named, so reported, never dropped
                excluded.append({"kind": kind, "ref": canon, "reason": SYSTEM_TABLE})
                continue
            reach(canon, kind, "explicit", canon)
        elif kind == "genie_agent":
            keep = ref not in drop  # scope 1.23: an excluded agent's statements are never read (its tables still are)
            try:
                read = user.agent(ref, statements=keep)
            except Exception:  # noqa: BLE001 -- R-05 error
                read = None
            if not _agent_ok(read):
                excluded.append({"kind": "genie_agent", "ref": ref, "reason": NO_METADATA_ACCESS})
                continue
            if keep:
                curated_of[("genie_agent", ref)] = _curated_of(read)
            reach(ref, "genie_agent", "explicit", ref)
            for akind, aref in read.assets:
                reach(aref, akind if akind == "metric_view" else None, "genie_agent", ref)
        elif kind == "dashboard":
            try:
                read = _dashboard(sp, ref)  # scope 1.54: the app SP's read, never the caller's token
            except Exception:  # noqa: BLE001 -- R-06 error, logged by class in _dashboard
                read = None
            if not _dashboard_ok(read):
                excluded.append({"kind": "dashboard", "ref": ref, "reason": NO_METADATA_ACCESS})
                continue
            curated_of[("dashboard", ref)] = _curated_of(read)
            for tref in read.tables:
                reach(tref, None, "dashboard", ref)
        elif kind in ("catalog", "schema"):
            parts = ref.split(".")
            if len(parts) != (1 if kind == "catalog" else 2) or not all(parts):
                excluded.append({"kind": kind, "ref": ref, "reason": NO_METADATA_ACCESS})
                continue
            try:
                listed = sp.list_assets(parts[0], parts[1] if kind == "schema" else None)
            except Exception:  # noqa: BLE001 -- R-03 error or partial: no listed part is kept
                listed = None
            if not isinstance(listed, list) or not all(_meta_ok(m) for m in listed):
                excluded.append({"kind": kind, "ref": ref, "reason": NO_METADATA_ACCESS})
                continue
            for m in listed:
                reach(m.ref, m.kind, kind, ref, m)
        else:  # the contract's kinds are closed; anything else is refused, naming it
            raise ValueError(f"assets: unknown kind {kind!r}")

    # AC-WI-M3G-22.11 (D1 shaped, scope 1.33): the reverse reach. Each candidate Genie Agent the caller can read, whose
    # serialized space reads a resolved data asset, is found from that asset: a route and a definition source, never a
    # boundary. Read once per resolve, with the caller's token (identity: user_token); an unreadable one is not found.
    # The found Genie Agent's and dashboard's own definitions (their curated statements, scope 1.23) are read too, as an
    # explicit one's are; an excluded agent's statements never are (its tables still are, as before).
    # The dashboard's row (kind dashboard) is a route and a definition source, never a boundary, never counted toward
    # asset_cap, never planned as an asset of its own (scope 1.33; the lead's gap 1).
    data_found = {r for r, f in found.items() if f.kind not in ROUTE_KINDS and not f.conflict}
    for agent_id in (candidates or {}).get("genie_agent", ()):
        keep = agent_id not in drop
        try:
            read = user.agent(agent_id, statements=keep)
        except Exception:  # noqa: BLE001 -- refused or failed: listed with its reason, never refusing the resolve
            excluded.append({"kind": "genie_agent", "ref": agent_id, "reason": NO_METADATA_ACCESS})
            continue
        if not _agent_ok(read):
            excluded.append({"kind": "genie_agent", "ref": agent_id, "reason": NO_METADATA_ACCESS})
            continue
        found_here = [aref for _akind, aref in read.assets if aref in data_found]
        for aref in found_here:
            reach(agent_id, "genie_agent", "found_from_table", aref)
        if found_here and keep:
            curated_of.setdefault(("genie_agent", agent_id), _curated_of(read))
    for dash_id in (candidates or {}).get("dashboard", ()):
        try:
            read = _dashboard(sp, dash_id)  # scope 1.54: the snapshot's dashboards, read as the app SP
        except Exception:  # noqa: BLE001 -- refused or failed: listed with its reason, never refusing the resolve
            excluded.append({"kind": "dashboard", "ref": dash_id, "reason": NO_METADATA_ACCESS})
            continue
        if not _dashboard_ok(read):
            excluded.append({"kind": "dashboard", "ref": dash_id, "reason": NO_METADATA_ACCESS})
            continue
        found_here = [tref for tref in read.tables if tref in data_found]
        for tref in found_here:
            reach(dash_id, "dashboard", "found_from_table", tref)
        if found_here:
            curated_of.setdefault(("dashboard", dash_id), _curated_of(read))

    for ref in sorted(drop.keys() & found.keys()):
        del found[ref]
        excluded.append({"kind": drop[ref], "ref": ref, "reason": EXCLUDED_BY_USER})

    cap = definition["asset_cap"]
    base = {"schema_version": 1, "scope_id": definition["scope_id"], "scope_version": definition["version"],
            "resolved_at": now.isoformat().replace("+00:00", "Z")}
    # 1.33: a Genie Agent found only from a table is a route, never counted toward the cap
    counted = sum(1 for f in found.values() if any(via != "found_from_table" for via, _ in f.reasons))
    if counted > cap:
        return Resolved({**base, "assets": [], "excluded": [],
                         "error": {"code": SCOPE_TOO_LARGE, "count": counted, "cap": cap}}, 0)

    for ref, f in found.items():
        if f.kind in ROUTE_KINDS or f.meta is not None or f.conflict:
            continue
        try:
            meta = sp.asset(ref)
        except Exception:  # noqa: BLE001 -- R-03 error
            meta = None
        if _meta_ok(meta, ref) and (f.kind is None or meta.kind == f.kind):
            f.meta = meta

    data_ok = sorted(r for r, f in found.items() if f.kind not in ROUTE_KINDS and f.meta is not None and not f.conflict)
    use = _use(sp, data_ok)
    by_ref: dict[str, list] = {}
    for ref, name, value in tags or []:
        by_ref.setdefault(ref, []).append((name, value))

    assets = []
    for ref in sorted(found):
        f = found[ref]
        reasons = [{"via": v, "ref": r, **({"level": f.levels[r]} if v == "domain" and r in f.levels else {})}
                   for v, r in sorted(f.reasons)]
        if f.kind in ROUTE_KINDS and not f.conflict:
            assets.append({"ref": ref, "kind": f.kind, "included_because": reasons,
                           "certification": {"status": "none", "source": None}, "has_comment": None,
                           "use_30d": None, "status": "ok",
                           "read_as": "app_sp" if f.kind == "dashboard" else "user"})  # scope 1.54
            continue
        ok = ref in data_ok
        if ok and tags is not None:
            status, source = certification.status(by_ref.get(ref, []))
        else:
            status, source = "unknown", None
        assets.append({
            "ref": ref,
            "kind": f.meta.kind if ok else (UNTYPED_KIND if f.conflict else f.kind or UNTYPED_KIND),
            "included_because": reasons,
            "certification": {"status": status, "source": source},
            "has_comment": bool(f.meta.comment and f.meta.comment.strip()) if ok else None,
            "use_30d": use.get(ref) if ok and use is not None else None,
            "status": "ok" if ok else NO_METADATA_ACCESS,
            "read_as": "app_sp",
        })
    block = _curated_block(curated_of)
    return Resolved({**base, "assets": assets, "excluded": excluded, "error": None, "curated": block},
                    len(block["statements"]))


def _excludes(entries) -> dict[str, str]:
    """1.9: the excluded refs as resolution keys them (a data asset's canonical ref), each to its kind."""
    drop: dict[str, str] = {}
    for entry in entries:
        kind, ref = entry["kind"], entry["ref"]
        if kind in DATA_KINDS:
            canon = canonical_ref(ref)
            if canon is None:  # the definition is invalid, not the asset unreadable
                raise ValueError(f"excludes: {kind} ref {ref!r} isn't catalog.schema.name")
            ref = canon
        elif kind != "genie_agent":
            raise ValueError(f"excludes: unknown kind {kind!r}")
        drop[ref] = kind
    return drop


def _use(sp: AppSpReader, refs: list[str]) -> dict[str, int] | None:
    """Use per ref (R-04): None, every use unread, unless the answer is a count for refs asked only."""
    if not refs:
        return {}
    try:
        got = sp.use_30d(refs)
    except Exception:  # noqa: BLE001 -- refused, failed or incomplete
        return None
    if not isinstance(got, dict) or not set(got) <= set(refs) or not all(_is_count(n) for n in got.values()):
        return None
    return {r: got.get(r, 0) for r in refs}  # a complete read with no row for a ref is a stated 0


def forecast_share(cells: Sequence[Mapping] | None) -> dict:
    """scope 1.16, the one forecast share (item 33): the target_count in cells whose items a
    run can ask that read as Certified or Defined, over the target_count of all those cells. The scope check reads
    this figure; null when no such cell has a target."""
    asked = [c for c in cells or [] if c["route_type"] in ASKED_ROUTE_TYPES and c["target_count"] >= 1]
    total = sum(c["target_count"] for c in asked)
    strong = sum(c["target_count"] for c in asked if levels.stored_level(c["forecast_strength"]) in HEADLINE_LEVELS)
    return {"value": strong / total if total > 0 else None, "label": "Proposed"}


def readiness(resolved: Resolved, *, cells: Sequence[Mapping] | None = None) -> dict:
    """scope.yaml ``readiness``: counts over ok assets; the shares from the default plan's ``cells``."""
    res = resolved.resolution
    assets = res["assets"]
    ok = [a for a in assets if a["status"] == "ok"]
    total = sum(c["target_count"] for c in cells or [])

    def share(wanted: tuple[str, ...]) -> dict:  # a saved plan's word or a new one's, read as its level (section 1b)
        n = sum(c["target_count"] for c in cells or [] if levels.stored_level(c["forecast_strength"]) in wanted)
        return {"value": n / total if cells and total > 0 else None, "label": "Proposed"}

    return {
        "schema_version": 1, "scope_id": res["scope_id"], "scope_version": res["scope_version"],
        "assets": len(assets),
        "no_metadata_access": sum(1 for a in assets if a["status"] == NO_METADATA_ACCESS),
        "certified_metric_views": sum(1 for a in ok if a["kind"] == "metric_view"
                                      and a["certification"]["status"] == "certified"),
        "tables_with_comments": sum(1 for a in ok if a["kind"] in ("table", "view") and a["has_comment"] is True),
        "pages": None,  # no Page source is read in slice 007
        "agents": sum(1 for a in ok if a["kind"] == "genie_agent"),
        "curated_sql": resolved.curated_sql,
        "forecast_governed_or_trusted_share": share(("certified",)),  # governed or trusted, kept for stored rows
        "forecast_certified_or_defined_share": forecast_share(cells),
    }


# --- Readers over the SDK and the warehouse ---------------------------------------------------------

USAGE_TABLE = "system.access.table_lineage"
CATALOG_TAGS = "system.information_schema.catalog_tags"
SCHEMA_TAGS = "system.information_schema.schema_tags"


@dataclass
class SqlContainerTagReader:
    """Every catalog and schema tag row the app service principal sees, as
    ``{catalog_name, schema_name (None on a catalog), tag_name, tag_value}``. Refused is PermissionError; failed, or a
    result not shown complete, is OSError: never part of the tags."""

    executor: SqlExecutor

    def _rows(self, table: str, columns: str) -> list[dict]:
        try:
            result = self.executor.execute(f"SELECT {columns} FROM {table}", [])
        except SqlError as exc:
            raise (PermissionError(table) if exc.access_denied else OSError(f"{table}: read failed")) from None
        except OSError:
            raise OSError(f"{table}: read failed") from None
        if result.incomplete is not None:
            raise OSError(f"{table}: read incomplete")
        return result.dicts()

    def container_tags(self) -> list[dict]:
        catalogs = self._rows(CATALOG_TAGS, "catalog_name, tag_name, tag_value")
        schemas = self._rows(SCHEMA_TAGS, "catalog_name, schema_name, tag_name, tag_value")
        return [{**row, "schema_name": None} for row in catalogs] + schemas


def _usage_sql(n: int) -> str:
    ids = ", ".join(f":r{i}" for i in range(n))
    return ("SELECT lower(source_table_full_name) AS ref, count(DISTINCT statement_id) AS queries "
            f"FROM {USAGE_TABLE} WHERE event_time >= current_timestamp() - INTERVAL 30 DAYS "
            f"AND lower(source_table_full_name) IN ({ids}) GROUP BY lower(source_table_full_name)")


def _count_text(value) -> int | None:
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return value if _is_count(value) else None


@dataclass
class SqlUsageReader:
    """30-day use per table (lane resolve A-05). Refused is PermissionError; failed, incomplete, or a
    row outside the shape (a ref not asked, a ref twice, a count that isn't one) is OSError."""

    executor: SqlExecutor

    def use_30d(self, refs: Sequence[str]) -> dict[str, int]:
        diagnostics.install()  # before the statement: the SDK's and transport's records are withheld
        params = [Param(f"r{i}", r) for i, r in enumerate(refs)]
        try:
            result = self.executor.execute(_usage_sql(len(refs)), params)
        except SqlError as exc:
            raise (PermissionError(USAGE_TABLE) if exc.access_denied else OSError(f"{USAGE_TABLE}: read failed")) from None
        except OSError:
            raise OSError(f"{USAGE_TABLE}: read failed") from None
        if result.incomplete is not None:
            raise OSError(f"{USAGE_TABLE}: read incomplete")
        out: dict[str, int] = {}
        for row in result.dicts():
            ref, n = row.get("ref"), _count_text(row.get("queries"))
            if ref not in refs or ref in out or n is None:
                raise OSError(f"{USAGE_TABLE}: a row outside the shape")
            out[ref] = n
        return out


def _table_type(info) -> str | None:
    t = info.table_type
    t = t.value if isinstance(t, Enum) else t
    return TABLE_TYPES.get(t) if isinstance(t, str) else None


def _meta(info) -> AssetMeta:
    """An SDK ``TableInfo`` as ``AssetMeta``; OSError outside the shape (an attribute the object
    lacks raises AttributeError, which the resolver treats as unreadable too)."""
    ref = canonical_ref(info.full_name)
    kind = _table_type(info)
    comment = info.comment
    if ref is None or kind is None or not (comment is None or isinstance(comment, str)):
        raise OSError("table metadata outside the shape")
    return AssetMeta(ref, kind, comment)


ENTITY_TAG_CAP = 1000  # One entity's tag assignments, at most this many, else unreadable


def _entity_tag_rows(tags_api, entity_type: str, entity_id: str) -> list[dict]:
    """Every tag assignment of one Genie Agent (geniespaces) or dashboard, through the SDK's
    workspace_entity_tag_assignments.list_tag_assignments, which reads every page (.harness/reports/
    spk-domains-tag-shapes.md). Raises OSError on an item outside the shape or past the cap: a partial read is never
    returned, so a failed read is never read as untagged."""
    out: list[dict] = []
    for item in tags_api.list_tag_assignments(entity_type, entity_id):
        try:
            key, value = item.tag_key, item.tag_value
        except AttributeError as off_shape:
            raise OSError("tag assignment outside the shape") from off_shape
        if not isinstance(key, str) or not key or not (value is None or isinstance(value, str)):
            raise OSError("tag assignment outside the shape")
        out.append({"tag_key": key, "tag_value": value})
        if len(out) > ENTITY_TAG_CAP:
            raise OSError("more tag assignments than the cap")
    return out


@dataclass
class SdkAppSpReader:
    """``AppSpReader`` over the app service principal's WorkspaceClient and warehouse executor."""

    client: object
    executor: SqlExecutor

    def table_tags(self) -> list[dict]:
        diagnostics.install()
        return SqlDomainReader(self.executor).table_tags()

    def container_tags(self) -> list[dict]:
        diagnostics.install()
        return SqlContainerTagReader(self.executor).container_tags()

    def entity_tags(self, entity_type: str, entity_id: str) -> list[dict]:
        diagnostics.install()
        return _entity_tag_rows(self.client.workspace_entity_tag_assignments, entity_type, entity_id)

    def asset(self, ref: str) -> AssetMeta:
        diagnostics.install()
        return _meta(self.client.tables.get(full_name=ref))

    def list_assets(self, catalog: str, schema: str | None) -> list[AssetMeta]:
        # Each SDK iterator reads every page; an error on any page raises, and nothing listed is kept.
        # The iterators page lazily, so the boundary goes in again before each one is consumed.
        diagnostics.install()
        if schema is not None:
            schemas = [schema]
        else:
            listing = self.client.schemas.list(catalog_name=catalog)
            diagnostics.install()
            schemas = [s.name for s in listing]
        if not all(isinstance(name, str) and name for name in schemas):
            raise OSError("schema listing outside the shape")
        out = []
        for name in schemas:
            if name != "information_schema":  # the catalog's own views, not assets
                listing = self.client.tables.list(catalog_name=catalog, schema_name=name)
                diagnostics.install()
                out += [_meta(t) for t in listing]
        return out

    def use_30d(self, refs: Sequence[str]) -> dict[str, int]:
        diagnostics.install()
        return SqlUsageReader(self.executor).use_30d(refs)

    def dashboard(self, dashboard_id: str) -> DashboardRead:
        # scope 1.54: the same lakeview get generate's semantics read makes (generate/semantics_read.py), as the app SP
        diagnostics.install()
        return dashboard_read(self.client.lakeview.get(dashboard_id).serialized_dashboard, dashboard_id)


def _json_object(text) -> dict:
    if not isinstance(text, str):
        raise OSError("serialized form absent")
    try:
        doc = json.loads(text)
    except ValueError:
        raise OSError("serialized form isn't JSON") from None
    if not isinstance(doc, dict):
        raise OSError("serialized form isn't an object")
    return doc


def _identifiers(items, label: str) -> list[str]:
    if items is None:
        return []
    if not isinstance(items, list):
        raise OSError(f"{label} isn't a list")
    out = []
    for item in items:
        ref = canonical_ref(item.get("identifier")) if isinstance(item, dict) else None
        if ref is None:
            raise OSError(f"{label}: an identifier that isn't catalog.schema.name")
        out.append(ref)
    return out


def _curated_read(parse, *args) -> tuple[CuratedRead | None, str | None]:
    """One source's statements: the parse's read, or the code it refused the whole input by, or the error class of
    a read that failed (the class only, never its message: scope 1.23)."""
    try:
        return parse(*args), None
    except CuratedSqlError as exc:
        return None, exc.args[0]
    except Exception as exc:  # noqa: BLE001 -- unread by class; the message may name the upstream
        return None, f"read_error:{error_class(exc)}"  # scope 1.23: the class only, never the message


def agent_read(serialized_space, agent_id: str | None = None) -> AgentRead:
    """An agent's tables and metric views from its ``serialized_space`` (R-05); OSError outside the shape. With
    ``agent_id`` (scope 1.23), its benchmark statements from the same document: one read, no second call."""
    doc = _json_object(serialized_space)
    sources = doc.get("data_sources")
    if not isinstance(sources, dict):
        raise OSError("data_sources isn't an object")
    assets = [("table", r) for r in _identifiers(sources.get("tables"), "tables")]
    assets += [("metric_view", r) for r in _identifiers(sources.get("metric_views"), "metric_views")]
    bench = doc.get("benchmarks", {})
    questions = bench.get("questions", []) if isinstance(bench, dict) else None
    if not isinstance(questions, list):
        raise OSError("benchmarks outside the shape")
    if agent_id is None:
        return AgentRead(tuple(dict.fromkeys(assets)))
    curated, unread = _curated_read(agent_benchmark_sources, agent_id, doc)
    return AgentRead(tuple(dict.fromkeys(assets)), curated, unread)


_FROM_FUNCTIONS = frozenset({"EXTRACT", "TRIM", "SUBSTRING", "SUBSTR", "OVERLAY", "POSITION"})


# The closed, recursive relation grammar (the lead's review-cap decision and its amendment, 2026-11-05:
# reviewer-resolve r2 finding 3). A dataset query is accepted only in this shape, every relation accounted for;
# anything else refuses the whole dashboard (OSError, excluded no_metadata_access, scope.yaml's reason):
#   query         := [WITH cte ("," cte)*] set_expr                        one statement, nothing after it
#   cte           := name ["(" name ("," name)* ")"] AS "(" query ")"
#   set_expr      := term ((UNION | INTERSECT | EXCEPT | MINUS) [ALL | DISTINCT] term)*   every operand read
#   term          := select | "(" query ")" [clause expr] | TABLE name [clause expr]
#   select        := SELECT expr [FROM relation_list [lateral_view*]] [clause expr]
#   relation_list := relation ( ("," | join) relation [ON expr | USING "(" name ("," name)* ")"] )*
#   join          := [NATURAL] [INNER | CROSS | LEFT [OUTER | SEMI | ANTI] | RIGHT [OUTER] | FULL [OUTER]
#                    | SEMI | ANTI] JOIN
#   relation      := (name | "(" query ")") [[AS] alias ["(" alias ("," alias)* ")"]]
#   lateral_view  := LATERAL VIEW [OUTER] generator "(" expr ")" alias [AS alias ("," alias)*]
#   clause        := WHERE | GROUP | HAVING | ORDER | LIMIT | QUALIFY | WINDOW | CLUSTER | DISTRIBUTE | SORT
#                    | OFFSET | FETCH
# An `expr` may hold a parenthesised query (IN, EXISTS, a scalar subquery), parsed as a query and its relations
# read; otherwise no SELECT, WITH, TABLE, set operation, JOIN, LATERAL or VALUES, and no FROM but a function's
# (EXTRACT(YEAR FROM ts), TRIM, SUBSTRING, OVERLAY, POSITION) or IS [NOT] DISTINCT FROM's. A SELECT with no FROM
# (amendment 2) is an expr with no subquery and no FROM anywhere, whose every call is an unquoted, single-part
# built-in on _SCALAR_FUNCTIONS (the ruling past the cap); `:name` parameters and casts are placed, and it reads
# no table. Anywhere else every "(" after a name is a call unless the words around it force a keyword or a type
# (_not_a_call), and a call is an unquoted, single-part built-in on BUILT_IN_CALLS, a generator one on _GENERATORS
# A back-quoted, qualified or digit-led call, or any other, refuses, whatever its arguments: a UDF's body
# can read tables we can't count, and IDENTIFIER() names one at run time. A name is catalog.schema.table,
# completed from the dataset's own stated catalog and schema (P-05), or a CTE name in lexical scope: a WITH binds
# its names for its own query and the queries nested in it, an inner WITH shadows an outer name only inside itself,
# and a CTE body sees only the names bound before it (a use of its own or a later sibling's name refuses). Every CTE body's relations are read, used or not, so
# shadowing can't drop a table. Table functions, any token the grammar doesn't place and any FROM or JOIN
# position left unplaced refuse.
_CLAUSE_END = frozenset({"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW", "UNION", "INTERSECT",
                         "EXCEPT", "MINUS", "CLUSTER", "DISTRIBUTE", "SORT", "OFFSET", "FETCH"})
_JOIN_WORDS = frozenset({"NATURAL", "INNER", "CROSS", "LEFT", "RIGHT", "FULL", "OUTER", "SEMI", "ANTI"})
_JOINS = frozenset({(), ("INNER",), ("CROSS",), ("LEFT",), ("LEFT", "OUTER"), ("LEFT", "SEMI"), ("LEFT", "ANTI"),
                    ("RIGHT",), ("RIGHT", "OUTER"), ("FULL",), ("FULL", "OUTER"), ("SEMI",), ("ANTI",)})
_NOT_ALIAS = _CLAUSE_END | _JOIN_WORDS | frozenset({
    "JOIN", "ON", "USING", "AS", "LATERAL", "TABLESAMPLE", "PIVOT", "UNPIVOT", "VALUES", "FOR", "VERSION",
    "TIMESTAMP", "WITH", "SELECT", "FROM"})


class _Unaccounted(OSError):
    """A relation the grammar doesn't list: the dashboard's relations can't all be accounted for."""


def _close(tokens, i: int) -> int:
    """The index of the ")" matching the "(" at ``i``."""
    depth = 0
    for k in range(i, len(tokens)):
        if tokens[k].text == "(":
            depth += 1
        elif tokens[k].text == ")":
            depth -= 1
            if depth == 0:
                return k
    raise _Unaccounted("unbalanced parentheses")


def _is_alias(tokens, words, i: int) -> bool:
    return i < len(tokens) and (tokens[i].kind == "ident" or (tokens[i].kind == "word" and words[i] not in _NOT_ALIAS))


def _join_at(words, i: int) -> int | None:
    """The index of JOIN when a listed join starts at ``i``, else None."""
    j = i
    while j < len(words) and words[j] in _JOIN_WORDS:
        j += 1
    if j >= len(words) or words[j] != "JOIN":
        return None
    prefix = tuple(words[i:j])
    if prefix[:1] == ("NATURAL",):
        prefix = prefix[1:]
    return j if prefix in _JOINS else None


_SET_OPS = frozenset({"UNION", "INTERSECT", "EXCEPT", "MINUS"})
# Outside a parenthesised query an expr may hold none of these.
_RELATIONAL = _SET_OPS | frozenset({"SELECT", "WITH", "TABLE", "JOIN", "LATERAL", "VALUES"})
_CLAUSES = frozenset({"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW", "CLUSTER", "DISTRIBUTE",
                      "SORT", "OFFSET", "FETCH"})
# Built-in scalar functions a SELECT with no FROM may call (the lead's ruling past the cap, 2026-11-05: an
# allow-list, fail closed). Any other call there, a backquoted name, or a qualified one refuses the dashboard.
_SCALAR_FUNCTIONS = frozenset({
    # casts and conditionals
    "CAST", "TRY_CAST", "COALESCE", "NULLIF", "NVL", "NVL2", "IFNULL", "IF", "IFF", "GREATEST", "LEAST",
    # dates and times
    "CURRENT_DATE", "CURRENT_TIMESTAMP", "NOW", "CURDATE", "LOCALTIMESTAMP", "CURRENT_TIMEZONE", "DATE", "TIMESTAMP",
    "TO_DATE", "TO_TIMESTAMP", "DATE_ADD", "DATE_SUB", "DATEADD", "DATEDIFF", "DATE_DIFF", "TIMESTAMPADD",
    "TIMESTAMPDIFF", "ADD_MONTHS", "MONTHS_BETWEEN", "DATE_TRUNC", "TRUNC", "DATE_FORMAT", "DATE_PART", "YEAR",
    "QUARTER", "MONTH", "WEEK", "WEEKOFYEAR", "DAY", "DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "WEEKDAY", "HOUR",
    "MINUTE", "SECOND", "LAST_DAY", "NEXT_DAY", "MAKE_DATE", "MAKE_TIMESTAMP", "FROM_UNIXTIME", "UNIX_TIMESTAMP",
    "FROM_UTC_TIMESTAMP", "TO_UTC_TIMESTAMP", "CONVERT_TIMEZONE", "EXTRACT",
    # strings
    "CONCAT", "CONCAT_WS", "UPPER", "LOWER", "UCASE", "LCASE", "INITCAP", "TRIM", "LTRIM", "RTRIM", "BTRIM",
    "SUBSTRING", "SUBSTR", "LEFT",
    "RIGHT", "LENGTH", "CHAR_LENGTH", "REPLACE", "LPAD", "RPAD", "FORMAT_NUMBER", "FORMAT_STRING", "PRINTF",
    "REPEAT", "REVERSE", "SPLIT_PART", "STARTSWITH", "ENDSWITH", "CONTAINS",
    # numbers
    "ABS", "ROUND", "BROUND", "FLOOR", "CEIL", "CEILING", "POWER", "POW", "SQRT", "MOD", "PMOD", "SIGN", "EXP", "LN",
    "LOG", "LOG10", "LOG2",
})
# The aggregates a route's writer statement may call too (route._CALLS).
_AGGREGATES = frozenset({"SUM", "COUNT", "AVG", "MIN", "MAX", "COUNT_IF", "MEDIAN", "PERCENTILE", "PERCENTILE_APPROX",
                         "APPROX_COUNT_DISTINCT", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP",
                         "VAR_SAMP", "ANY_VALUE", "MEASURE"})
# The generators a LATERAL VIEW may call: built-in, so they read no table.
_GENERATORS = frozenset({"EXPLODE", "EXPLODE_OUTER", "POSEXPLODE", "POSEXPLODE_OUTER", "INLINE", "INLINE_OUTER",
                         "STACK", "JSON_TUPLE"})
# Every function an expr may call: Databricks resolves a built-in before a schema's function, so a single-
# part unquoted name on this list can't be a UDF whose body reads tables we don't count. Off the list (IDENTIFIER,
# ai_query, http_request, read_files, a UDF), back-quoted or qualified, a call refuses the dashboard. A few names
# (LISTAGG, NULLIFZERO, TRY_PARSE_JSON, MEASURE...) are built-ins only from a recent runtime; on an older one a
# schema function of that name would win, so the list assumes a current SQL warehouse.
BUILT_IN_CALLS = _SCALAR_FUNCTIONS | _AGGREGATES | _GENERATORS | frozenset({
    # aggregates and window functions
    "FIRST", "LAST", "ANY", "SOME", "EVERY", "BOOL_AND", "BOOL_OR", "MAX_BY", "MIN_BY", "COLLECT_LIST", "COLLECT_SET",
    "ARRAY_AGG", "APPROX_PERCENTILE", "PERCENTILE_CONT", "PERCENTILE_DISC", "MODE", "STD", "CORR", "COVAR_POP",
    "COVAR_SAMP", "KURTOSIS", "SKEWNESS", "TRY_SUM", "TRY_AVG", "LISTAGG", "STRING_AGG", "GROUPING", "GROUPING_ID",
    "BIT_AND", "BIT_OR", "BIT_XOR", "ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST", "NTILE", "LAG",
    "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE",
    # arrays, maps and structs
    "ARRAY", "ARRAY_APPEND", "ARRAY_COMPACT", "ARRAY_CONTAINS", "ARRAY_DISTINCT", "ARRAY_EXCEPT", "ARRAY_INTERSECT",
    "ARRAY_JOIN", "ARRAY_MAX", "ARRAY_MIN", "ARRAY_POSITION", "ARRAY_REMOVE", "ARRAY_REPEAT", "ARRAY_SIZE",
    "ARRAY_SORT", "ARRAY_UNION", "ARRAYS_OVERLAP", "ARRAYS_ZIP", "CARDINALITY", "ELEMENT_AT", "TRY_ELEMENT_AT",
    "FLATTEN", "SEQUENCE", "SIZE", "SLICE", "SORT_ARRAY", "TRANSFORM", "FILTER", "AGGREGATE", "REDUCE", "EXISTS",
    "FORALL", "ZIP_WITH", "MAP", "MAP_KEYS", "MAP_VALUES", "MAP_ENTRIES", "MAP_FROM_ARRAYS", "MAP_FROM_ENTRIES",
    "MAP_CONCAT", "MAP_FILTER", "MAP_CONTAINS_KEY", "TRANSFORM_KEYS", "TRANSFORM_VALUES", "STR_TO_MAP", "STRUCT",
    "NAMED_STRUCT", "GET",
    # JSON and variants
    "GET_JSON_OBJECT", "FROM_JSON", "TO_JSON", "SCHEMA_OF_JSON", "JSON_ARRAY_LENGTH", "JSON_OBJECT_KEYS", "PARSE_JSON",
    "TRY_PARSE_JSON", "VARIANT_GET", "TRY_VARIANT_GET", "IS_VARIANT_NULL",
    # more strings
    "REGEXP_EXTRACT", "REGEXP_EXTRACT_ALL", "REGEXP_REPLACE", "REGEXP_LIKE", "REGEXP_COUNT", "REGEXP_INSTR",
    "REGEXP_SUBSTR", "SPLIT", "INSTR", "LOCATE", "POSITION", "OVERLAY", "TRANSLATE", "SUBSTRING_INDEX", "SPACE",
    "ASCII", "CHR", "CHAR", "HEX", "UNHEX", "BASE64", "UNBASE64", "MD5", "SHA", "SHA1", "SHA2", "CRC32", "HASH",
    "XXHASH64", "LEVENSHTEIN", "SOUNDEX", "ELT", "FIND_IN_SET", "LEN", "CHARACTER_LENGTH", "BIT_LENGTH",
    "OCTET_LENGTH", "MASK", "URL_ENCODE", "URL_DECODE", "PARSE_URL", "ENCODE", "DECODE", "TO_CHAR", "TO_VARCHAR",
    "TO_NUMBER", "TRY_TO_NUMBER",
    # more numbers, and the casts by name
    "CBRT", "DEGREES", "RADIANS", "PI", "E", "SIN", "COS", "TAN", "COT", "ASIN", "ACOS", "ATAN", "ATAN2", "SINH",
    "COSH", "TANH", "HYPOT", "FACTORIAL", "LOG1P", "EXPM1", "RINT", "SIGNUM", "POSITIVE", "NEGATIVE", "NANVL",
    "ISNAN", "ISNULL", "ISNOTNULL", "NULLIFZERO", "ZEROIFNULL", "DIV", "TRY_DIVIDE", "TRY_ADD", "TRY_SUBTRACT",
    "TRY_MULTIPLY", "WIDTH_BUCKET", "BIN", "CONV", "BIT_COUNT", "SHIFTLEFT", "SHIFTRIGHT", "RAND", "RANDN", "RANDOM",
    "UUID", "STRING", "INT", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "BOOLEAN", "BINARY",
    # more dates and times, and who is asking
    "TIMESTAMP_MILLIS", "TIMESTAMP_SECONDS", "TIMESTAMP_MICROS", "UNIX_MILLIS", "UNIX_SECONDS", "UNIX_MICROS",
    "UNIX_DATE", "DATE_FROM_UNIX_DATE", "TO_UNIX_TIMESTAMP", "TRY_TO_TIMESTAMP", "MAKE_INTERVAL", "MAKE_DT_INTERVAL",
    "MAKE_YM_INTERVAL", "WINDOW", "SESSION_WINDOW", "WINDOW_TIME", "CURRENT_USER", "IS_MEMBER",
    "IS_ACCOUNT_GROUP_MEMBER", "CURRENT_CATALOG", "CURRENT_SCHEMA", "CURRENT_DATABASE", "MONTHNAME", "DAYNAME",
    "TO_TIMESTAMP_NTZ", "TYPEOF", "TRY_MOD", "ARRAY_PREPEND", "ARRAY_INSERT", "REGR_SLOPE", "APPROX_TOP_K",
})
# Words after which a parenthesis groups or lists rather than calls (CASE WHEN, x IN, AND).
_PAREN_KEYWORDS = frozenset({"SELECT", "AND", "OR", "NOT", "IN", "CASE", "WHEN", "THEN", "ELSE", "BETWEEN", "IS",
                             "LIKE", "ILIKE", "RLIKE", "WHERE", "HAVING", "BY", "ON", "AS"})
# Databricks reserves almost none of SQL's keywords (batch 2 review P1-3), not even ON by default: `having`, `by`,
# `on` or `distinct` before "(" is a function name, a UDF's as easily as a built-in's, unless the words around it
# force the keyword. AND, OR, NOT, IN, LIKE, ILIKE and RLIKE are built-ins, so either reading calls nothing unlisted.
_SAFE_BEFORE_PAREN = frozenset({"AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "RLIKE"})
# What may follow LIKE ALL: the quantified form ends its operand, so an ESCAPE, an operator or a cast after
# the ")" makes ALL the pattern, a call to a function named `all`.
_AFTER_PREDICATE = frozenset({"AND", "OR", "THEN", "ELSE", "END", "WHEN", "AS", "FROM"})
# Words after which an expression starts: a token after one of them begins an operand, never ends one.
_EXPR_KEYWORDS = _PAREN_KEYWORDS | frozenset({"DISTINCT", "ALL", "FROM", "FOR", "ESCAPE", "INTERVAL", "EXISTS",
                                             "ANY", "SOME", "QUALIFY", "LIMIT", "OFFSET", "DIV", "REGEXP", "COLLATE",
                                             "OVER", "FILTER", "WITHIN", "IGNORE", "RESPECT", "UNKNOWN", "PLACING",
                                             "BOTH", "LEADING", "TRAILING", "ROWS", "RANGE"})
# The calls whose own "(" may open with DISTINCT or ALL: ordinary aggregate calls. CAST, POSITION, FIRST, LAST,
# ANY_VALUE and the like are special forms with no quantifier, so a DISTINCT before "(" in them is a function name.
_QUANTIFIED = frozenset({"COUNT", "SUM", "AVG", "MIN", "MAX", "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG", "LISTAGG",
                         "STRING_AGG", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP",
                         "TRY_SUM", "TRY_AVG", "MEDIAN", "PERCENTILE"})
_BY_AFTER = frozenset({"GROUP", "ORDER", "PARTITION", "SORT", "CLUSTER", "DISTRIBUTE"})
_TYPE_PARAMS = frozenset({"DECIMAL", "DEC", "NUMERIC", "VARCHAR", "CHAR"})  # CAST(x AS DECIMAL)
_TYPE_HEADS = frozenset({"ARRAY", "MAP", "STRUCT"})


def _ends_operand(t, word) -> bool:
    """The token ends an operand (a name, a literal, a parameter or a ")"), so a keyword may follow it."""
    if t.kind == "word":
        return word not in _EXPR_KEYWORDS
    return t.kind in ("ident", "number", "string", "param") or t.text == ")"


def _open_angle(tokens, i: int) -> int | None:
    """The index of the "<" left open at or before ``i``, counting "<" and ">" alone, else None."""
    depth = 0
    for j in range(i, -1, -1):
        if tokens[j].text == ">":
            depth += 1
        elif tokens[j].text == "<":
            if not depth:
                return j
            depth -= 1
    return None


def _type_bracket(tokens, words, j: int | None) -> bool:
    """The "<" at ``j`` opens a type's parameters: ARRAY<, MAP< or STRUCT< after AS, after ``::``, or nested in
    another type's brackets (a comparison's "<" never does)."""
    if j is None or j < 2:
        return False
    head = tokens[j - 1]
    if head.kind == "param":  # x::ARRAY<...> lexes as ":" then the parameter-shaped ":ARRAY"
        return head.text[1:].upper() in _TYPE_HEADS and tokens[j - 2].text == ":"
    if words[j - 1] not in _TYPE_HEADS:
        return False
    p = tokens[j - 2]
    if words[j - 2] == "AS":
        return True
    if p.text == "<":
        return _type_bracket(tokens, words, j - 2)
    return p.text in (",", ":") and _type_bracket(tokens, words, _open_angle(tokens, j - 3))


def _cast_type(tokens, k: int) -> bool:
    """The "(" at ``k`` follows ``::DECIMAL``-style casts, which lex as ":" then a parameter-shaped ":DECIMAL"."""
    p = tokens[k - 1]
    return p.kind == "param" and p.text[1:].upper() in _TYPE_PARAMS and k >= 2 and tokens[k - 2].text == ":"


def _whole_grouping_item(tokens, words, k: int) -> bool:
    """ROLLUP, CUBE or GROUPING SETS at ``k`` ends its GROUP BY item, as grouping analytics do;
    followed by an operator it is an expression, and its word a function name."""
    c = _close(tokens, k)
    return c + 1 >= len(tokens) or tokens[c + 1].text in (",", ")") or words[c + 1] in _CLAUSE_END


def _an_expression_inside(tokens, k: int) -> bool:
    """The "(" at ``k`` holds what a keyword's reading takes: an expression, so not empty, not a lone "*", not opening
    with a set quantifier, and no named argument (=>) or lambda (->) at its own depth, which only a call's argument
    list takes."""
    inner = tokens[k + 1:_close(tokens, k)]
    if not inner or (len(inner) == 1 and inner[0].text == "*"):
        return False
    if inner[0].kind == "word" and inner[0].value in ("ALL", "DISTINCT"):  # distinct(all a): a call to `distinct`
        return False
    depth = 0
    for p, q in pairwise(inner):
        if p.text == "(":
            depth += 1
        elif p.text == ")":
            depth -= 1
        elif not depth and p.text in ("=", "-") and q.text == ">":
            return False
    return True


def _call_suffix(tokens, words, k: int) -> bool:
    """The ")" matching the "(" at ``k`` is followed by what only a call takes: OVER, FILTER, a nulls option or
    WITHIN GROUP."""
    c = _close(tokens, k)
    return c + 1 < len(tokens) and words[c + 1] in ("OVER", "FILTER", "IGNORE", "RESPECT", "WITHIN")


def _ends_predicate(tokens, words, k: int) -> bool:
    """The ")" matching the "(" at ``k`` ends its operand: nothing, ")", "," or a word that ends a predicate."""
    c = _close(tokens, k)
    return (c + 1 >= len(tokens) or tokens[c + 1].text in (")", ",")
            or words[c + 1] in _AFTER_PREDICATE or words[c + 1] in _CLAUSE_END)


def _searched_case(tokens, words, k: int) -> bool:
    """CASE WHEN at ``k`` is a searched CASE's condition: THEN comes before any other WHEN of the same CASE.
    CASE when(a) WHEN 1 THEN ... is a simple CASE whose value calls a function named ``when``."""
    depth = 0
    for j in range(_close(tokens, k) + 1, len(tokens)):
        if tokens[j].text == "(":
            depth += 1
        elif tokens[j].text == ")":
            if not depth:
                return False
            depth -= 1
        elif not depth and words[j] in ("THEN", "WHEN", "END", "CASE"):
            # a THEN that follows an operator is a column named `then`: CASE when(a) + then WHEN ...; a CASE or an
            # END before it may be a nested CASE's or a field named `end`, so the reading isn't forced
            return words[j] == "THEN" and _ends_operand(tokens[j - 1], words[j - 1])
    return False


def _not_a_call(tokens, words, k: int, opened) -> bool:
    """The word before the "(" at ``k`` opens no unlisted function: ON or a built-in operator word; a keyword where
    the words around it force the keyword (WHEN after CASE, BY after GROUP, FROM and FOR after an operand inside
    EXTRACT or SUBSTRING, DISTINCT opening an aggregate's own "(", a clause word or THEN after an operand...); OVER
    or FILTER after a call (or its IGNORE / RESPECT NULLS); WITHIN GROUP after one; a parameterised type after AS
    or inside a type's brackets; or a whole ROLLUP, CUBE or GROUPING SETS item straight after GROUP BY."""
    w = words[k - 1]
    before, w2 = (tokens[k - 2], words[k - 2]) if k >= 2 else (None, None)
    w3 = words[k - 3] if k >= 3 else None
    after_operand = before is not None and _ends_operand(before, w2)
    inside = opened[-1] if opened else None
    after_call = before is not None and (before.text == ")" or (
        w2 == "NULLS" and k >= 4 and tokens[k - 4].text == ")" and w3 in ("IGNORE", "RESPECT")))
    if w in _SAFE_BEFORE_PAREN:
        return True
    if w != "OVER" and not _an_expression_inside(tokens, k):  # distinct(), distinct(k => a): a call's arguments
        return False
    if w not in ("OVER", "FILTER", "GROUP") and _call_suffix(tokens, words, k):  # distinct(a) OVER: a call
        return False
    if w in ("WHEN", "THEN", "ELSE", "AS", "WHERE", "HAVING", "QUALIFY"):  # no call directly follows an operand
        return after_operand or (w == "WHEN" and w2 == "CASE" and _searched_case(tokens, words, k)) or (
            w == "WHERE" and before is not None and before.text == "(" and w3 == "FILTER"
            and k >= 4 and tokens[k - 4].text == ")") or (
            w in ("HAVING", "QUALIFY") and w2 == "ALL" and w3 == "BY")
    if w == "BETWEEN":
        return after_operand or (w2 == "NOT" and k >= 3 and _ends_operand(tokens[k - 3], w3))
    if w == "BY":
        return w2 in _BY_AFTER
    if w in ("DISTINCT", "ALL"):
        return w2 == "SELECT" or (before is not None and before.text == "(" and w3 in _QUANTIFIED) or (
            w == "ALL" and w2 in ("LIKE", "ILIKE") and _ends_predicate(tokens, words, k))
    if w == "FROM":  # EXTRACT(YEAR FROM (t)): FROM follows its function's first operand
        return (inside in _FROM_FUNCTIONS and after_operand) or _distinct_from(tokens, words, k - 1)
    if w == "FOR":
        return inside in ("SUBSTRING", "SUBSTR", "OVERLAY") and after_operand
    if w in _TYPE_PARAMS and before is not None:
        if w2 == "AS" or (before.text == "<" and _type_bracket(tokens, words, k - 2)):
            return True
        if before.text in (",", ":") and _type_bracket(tokens, words, _open_angle(tokens, k - 3)):
            return True
    return ((w in ("OVER", "FILTER") and after_call)
            or (w == "GROUP" and w2 == "WITHIN" and k >= 3 and tokens[k - 3].text == ")")
            or (w in ("ROLLUP", "CUBE") and w2 == "BY" and w3 == "GROUP" and _whole_grouping_item(tokens, words, k))
            or (w == "SETS" and w2 == "GROUPING" and w3 == "BY" and k >= 4 and words[k - 4] == "GROUP"
                and _whole_grouping_item(tokens, words, k)))


_BY_CLAUSES = frozenset({"GROUP", "ORDER", "SORT", "CLUSTER", "DISTRIBUTE"})
_NO_LIST_CLAUSES = frozenset({"WHERE", "HAVING", "QUALIFY", "LIMIT", "OFFSET", "FETCH"})


def _window_item(tokens, words, j: int, b: int) -> bool:
    return j + 2 < b and tokens[j].kind in ("word", "ident") and words[j + 1] == "AS" and tokens[j + 2].text == "("


def _clause_shapes(tokens, words, i: int, b: int) -> None:
    """Each clause after the relations has its own shape at its depth, so a relation's alias or a field named like a
    clause word (``FROM x where, s``; ``ON c.where, s``), which Databricks reads as a name, never ends the relation
    list with relations still to come: BY after GROUP / ORDER / SORT / CLUSTER / DISTRIBUTE, ``name AS (`` after
    WINDOW and each of its commas (``FROM x window, s AS (a, b)`` is `s` aliased `as`), and no list in a condition
    or a LIMIT. A JOIN or LATERAL is expr's to refuse. Past the first, a clause word starts its clause only after an
    operand: after an operator, a keyword or "." it is a name (WHERE window.end < x, ORDER BY window)."""
    depth, clause = 0, None
    for k in range(i, b):
        if tokens[k].text == "(":
            depth += 1
        elif tokens[k].text == ")":
            depth -= 1
        elif depth:
            continue
        elif words[k] in _CLAUSES and (k == i or _ends_operand(tokens[k - 1], words[k - 1])):
            clause = words[k]
            if clause in _BY_CLAUSES and not (k + 1 < b and words[k + 1] == "BY"):
                raise _Unaccounted("a clause word without its BY")
            if clause == "WINDOW" and not _window_item(tokens, words, k + 1, b):
                raise _Unaccounted("a WINDOW without its definitions")
        elif tokens[k].text == ",":
            if clause in _NO_LIST_CLAUSES:
                raise _Unaccounted("a list in a clause that takes none")
            if clause == "WINDOW" and not _window_item(tokens, words, k + 1, b):
                raise _Unaccounted("a WINDOW without its definitions")


def _distinct_from(tokens, words, k: int) -> bool:
    """The FROM at ``k`` is IS [NOT] DISTINCT FROM's: DISTINCT after IS or IS NOT, the IS after an operand. Otherwise
    `distinct` is a name (NOT distinct FROM t, is distinct FROM t) and the FROM is the clause's."""
    if k < 3 or words[k - 1] != "DISTINCT":
        return False
    i = k - 3 if words[k - 2] == "NOT" else k - 2
    return i >= 1 and words[i] == "IS" and _ends_operand(tokens[i - 1], words[i - 1])


def _name_list(tokens, i: int) -> int:
    """``"(" name ("," name)* ")"`` at ``i``: the index after its ")"."""
    k = _close(tokens, i)
    inner = tokens[i + 1:k]
    if not inner or len(inner) % 2 == 0 or not all(
            t.kind in ("word", "ident") if p % 2 == 0 else t.text == "," for p, t in enumerate(inner)):
        raise _Unaccounted("a name list outside the grammar")
    return k + 1


@dataclass
class _Grammar:
    """One statement's tokens, parsed by the grammar above. ``visible`` and ``forbidden`` are stacks of CTE name
    sets, one entry per enclosing WITH scope: the names bound there, and the names its WITH declares but hasn't
    bound yet (a body's own and its later siblings')."""

    tokens: list
    words: list
    catalog: str | None
    schema: str | None
    visible: list = field(default_factory=list)
    forbidden: list = field(default_factory=list)
    placed: dict = field(default_factory=dict)  # token offset of a completed name -> the prefix the completion adds

    def starts_query(self, i: int, b: int) -> bool:
        while i < b and self.tokens[i].text == "(":
            i += 1
        return i < b and self.words[i] in ("SELECT", "WITH", "TABLE")

    def inner(self, i: int, b: int) -> int:
        """The ")" closing the "(" at ``i``, inside ``tokens[:b]``."""
        c = _close(self.tokens, i)
        if c >= b:
            raise _Unaccounted("unbalanced parentheses")
        return c

    def query(self, a: int, b: int) -> list[str]:
        t, w = self.tokens, self.words
        if a >= b:
            raise _Unaccounted("an empty query")
        if w[a] != "WITH":
            return self.set_expr(a, b)
        i = a + 1
        if i < b and w[i] == "RECURSIVE":
            raise _Unaccounted("WITH RECURSIVE")
        defs: list[tuple[str, int, int]] = []  # (name, body start, body end), in order
        while True:
            if not (i < b and _is_alias(t, w, i)):
                raise _Unaccounted("a WITH without a CTE name")
            name = t[i].text.strip("`").lower()
            i += 1
            if i < b and t[i].text == "(":
                i = _name_list(t, i)
            if not (i + 1 < b and w[i] == "AS" and t[i + 1].text == "("):
                raise _Unaccounted("a CTE without AS (query)")
            k = self.inner(i + 1, b)
            if name in {d[0] for d in defs}:
                raise _Unaccounted("a CTE named twice")
            defs.append((name, i + 2, k))
            i = k + 1
            if i < b and t[i].text == ",":
                i += 1
                continue
            break
        names = [d[0] for d in defs]
        out: list[str] = []
        for index, (_, start, end) in enumerate(defs):  # every body is read, used or not: no table dropped
            self.visible.append(frozenset(names[:index]))
            self.forbidden.append(frozenset(names[index:]))
            out += self.query(start, end)
            self.visible.pop()
            self.forbidden.pop()
        self.visible.append(frozenset(names))  # bound for this WITH's own query and the queries nested in it
        self.forbidden.append(frozenset())
        out += self.set_expr(i, b)
        self.visible.pop()
        self.forbidden.pop()
        return out

    def set_expr(self, a: int, b: int) -> list[str]:
        out, i = [], a
        while True:
            k = self.next_set_op(i, b)
            out += self.term(i, k)
            if k >= b:
                return out
            k += 1
            if k < b and self.words[k] in ("ALL", "DISTINCT"):
                k += 1
            if k >= b:
                raise _Unaccounted("a set operation with no right operand")
            i = k

    def next_set_op(self, i: int, b: int) -> int:
        depth = 0
        for k in range(i, b):
            if self.tokens[k].text == "(":
                depth += 1
            elif self.tokens[k].text == ")":
                depth -= 1
            elif depth == 0 and self.words[k] in _SET_OPS:
                return k
        return b

    def term(self, a: int, b: int) -> list[str]:
        t, w = self.tokens, self.words
        if a >= b:
            raise _Unaccounted("a set operation with no left operand")
        if t[a].text == "(":
            c = self.inner(a, b)
            if not self.starts_query(a + 1, c):
                raise _Unaccounted("a parenthesised term that isn't a query")
            return self.query(a + 1, c) + self.tail(c + 1, b)
        if w[a] == "TABLE":
            parts, i = self.name(a + 1, b)
            ref = self.resolve(parts, a + 1)
            return ([ref] if ref is not None else []) + self.tail(i, b)
        if w[a] == "SELECT":
            return self.select(a, b)
        raise _Unaccounted("a query the grammar doesn't place")

    def tail(self, i: int, b: int) -> list[str]:
        """What may follow a query's relations: nothing, or a clause and its expr."""
        if i < b and self.words[i] not in _CLAUSES:
            raise _Unaccounted("a token after the relations the grammar doesn't place")
        _clause_shapes(self.tokens, self.words, i, b)
        return self.expr(i, b)

    def name(self, i: int, b: int) -> tuple[list[str], int]:
        t, w = self.tokens, self.words
        if not (i < b and _is_alias(t, w, i)):
            raise _Unaccounted("a relation the grammar doesn't list")
        parts = [t[i].text]  # one part or more, joined by dots
        i += 1
        while i + 1 < b and t[i].text == "." and t[i + 1].kind in ("word", "ident"):
            parts.append(t[i + 1].text)
            i += 2
        if i < b and t[i].text in ("(", "."):
            raise _Unaccounted("a table function or a broken name")
        return parts, i

    def resolve(self, parts: list[str], at: int) -> str | None:
        """A placed name's table, or None for a CTE in lexical scope (its body was read where it's defined). ``at`` is
        the name's first token: a name the dataset's catalog and schema complete is recorded in ``placed`` at that
        token, with the prefix the completion adds, which qualify_statement writes into the statement."""
        prefix = ""
        if len(parts) == 1:
            name = parts[0].strip("`").lower()
            if any(name in s for s in self.forbidden):  # a body's own or a later sibling's name
                raise _Unaccounted("a CTE name used outside its binding")
            if any(name in s for s in self.visible):
                return None
            if self.catalog is not None and self.schema is not None:
                parts = [self.catalog, self.schema, *parts]
                prefix = f"`{self.catalog}`.`{self.schema}`."
        elif len(parts) == 2 and self.catalog is not None:
            parts = [self.catalog, *parts]
            prefix = f"`{self.catalog}`."
        ref = canonical_ref(".".join(parts))
        if ref is None:
            raise OSError("a dataset reads something that isn't catalog.schema.name")
        if prefix:
            self.placed[self.tokens[at].pos] = prefix
        return ref

    def expr(self, a: int, b: int) -> list[str]:
        """An expr's tables: those of each parenthesised query in it (IN, EXISTS, a scalar subquery). Anything else
        relational, or a FROM that isn't a function's or IS [NOT] DISTINCT FROM's, refuses."""
        t, w = self.tokens, self.words
        out: list[str] = []
        opened: list[str | None] = []  # the word before each open parenthesis that isn't a query's
        k = a
        while k < b:
            if t[k].text == "(" and k >= 2 and t[k - 1].kind in ("word", "ident") and t[k - 2].text == ".":
                raise _Unaccounted("a qualified function call")  # a UDF's body can read tables we can't count
            if t[k].text == "(":
                # checked before a subquery's: f((SELECT 1)) is a call to f with a scalar subquery
                if k > a and t[k - 1].kind == "ident":
                    raise _Unaccounted("a back-quoted function call")
                if k > a and t[k - 1].kind == "word" and not t[k - 1].text.isascii():
                    # ſum folds to SUM in our lexer, but Databricks looks the built-in up by its own text
                    raise _Unaccounted("a call to a name Databricks reads past our lexer")
                if k > a and t[k - 1].kind == "word" and not (
                        _not_a_call(t, w, k, opened) or w[k - 1] in BUILT_IN_CALLS):
                    raise _Unaccounted("a call to a function that isn't a listed built-in")
                if k > a and t[k - 1].kind in ("number", "string", "param") and not _cast_type(t, k):
                    raise _Unaccounted("a call to a name Databricks reads past our lexer")  # 0exfil(x)
                if self.starts_query(k + 1, b):
                    c = self.inner(k, b)
                    out += self.query(k + 1, c)
                    k = c + 1
                    continue
                opened.append(w[k - 1] if k else None)
            elif t[k].text == ")":
                if not opened:
                    raise _Unaccounted("unbalanced parentheses")
                opened.pop()
            elif w[k] == "FROM" and not ((opened and opened[-1] in _FROM_FUNCTIONS) or _distinct_from(t, w, k)):
                raise _Unaccounted("a FROM position the grammar doesn't place")
            elif w[k] in _RELATIONAL:
                raise _Unaccounted("a relation the grammar doesn't place")
            elif w[k] == "USING":  # TRANSFORM USING 'script': a JOIN's USING is the relation list's
                raise _Unaccounted("USING in an expr")
            k += 1
        if opened:
            raise _Unaccounted("unbalanced parentheses")
        return out

    def no_from(self, a: int, b: int) -> None:
        """A SELECT with no FROM (amendment 2): accepted when every token is placed as an expr and it holds no
        subquery, no table function and no FROM anywhere. Scalar functions, `:name` parameters and casts are
        placed; it reads no table."""
        t, w = self.tokens, self.words
        if a >= b:
            raise _Unaccounted("a SELECT with nothing to select")
        for k in range(a, b):
            if t[k].text == "(" and self.starts_query(k + 1, b):
                raise _Unaccounted("a subquery in a SELECT with no FROM")
            if t[k].text == "(" and t[k - 1].kind in ("word", "ident") and w[k - 1] not in _PAREN_KEYWORDS:
                # a call: an unquoted, single-part built-in on the allow-list, or the dashboard is refused
                if t[k - 1].kind != "word" or t[k - 2].text == "." or w[k - 1] not in _SCALAR_FUNCTIONS:
                    raise _Unaccounted("a function a SELECT with no FROM may not call")
            if w[k] == "FROM":  # not even a function's: the decision's "no FROM anywhere"
                raise _Unaccounted("a FROM in a SELECT with no FROM")
        self.expr(a, b)  # places every remaining token (the checks above leave it no relation to find)

    def select(self, a: int, b: int) -> list[str]:
        t, w = self.tokens, self.words
        depth, f = 0, None
        for k in range(a + 1, b):
            if t[k].text == "(":
                depth += 1
            elif t[k].text == ")":
                depth -= 1
            elif depth == 0 and w[k] == "FROM" and not _distinct_from(t, w, k):
                f = k
                break
        if f is None:
            self.no_from(a + 1, b)
            return []
        out = self.expr(a + 1, f)
        found, j = self.relation_list(f + 1, b)
        return out + found + self.tail(j, b)

    def lateral_views(self, i: int, b: int) -> tuple[list[str], int]:
        """``lateral_view*`` from ``i``. In Spark's grammar lateral views follow every relation, so their commas
        list column aliases and never start a relation."""
        t, w = self.tokens, self.words
        out: list[str] = []
        while i + 1 < b and w[i] == "LATERAL" and w[i + 1] == "VIEW":
            i += 2
            if i < b and w[i] == "OUTER":
                i += 1
            if not (i + 1 < b and t[i].kind == "word" and t[i + 1].text == "("):
                raise _Unaccounted("LATERAL VIEW without its generator")
            if w[i] not in _GENERATORS:
                raise _Unaccounted("a LATERAL VIEW generator that isn't a listed built-in")
            k = self.inner(i + 1, b)
            out += self.expr(i + 2, k)
            i = k + 1
            if not (i < b and _is_alias(t, w, i)):
                raise _Unaccounted("LATERAL VIEW without its alias")
            i += 1
            if i < b and w[i] == "AS":
                if not (i + 1 < b and _is_alias(t, w, i + 1)):
                    raise _Unaccounted("AS without its column aliases")
                i += 2
                while i + 1 < b and t[i].text == "," and _is_alias(t, w, i + 1):
                    i += 2
        return out, i

    def relation_list(self, i: int, b: int) -> tuple[list[str], int]:
        """``relation_list [lateral_view*]``: every table it reads, and where it ends (``b`` or a clause word)."""
        t, w = self.tokens, self.words
        out: list[str] = []
        after_join = False
        while True:
            if i >= b:
                raise _Unaccounted("a FROM or JOIN with no relation")
            if t[i].text == "(":
                c = self.inner(i, b)
                if not self.starts_query(i + 1, c):
                    raise _Unaccounted("a parenthesised relation that isn't a query")
                out += self.query(i + 1, c)
                i = c + 1
            else:
                at = i
                parts, i = self.name(i, b)
                ref = self.resolve(parts, at)
                if ref is not None:
                    out.append(ref)
            aliased = False
            if i < b and w[i] == "AS":
                if not (i + 1 < b and _is_alias(t, w, i + 1)):
                    raise _Unaccounted("AS without an alias")
                i, aliased = i + 2, True
            elif i < b and _is_alias(t, w, i):
                i, aliased = i + 1, True
            if aliased and i < b and t[i].text == "(":  # column aliases
                i = _name_list(t, i)
            if after_join and i < b and w[i] == "USING":
                if not (i + 1 < b and t[i + 1].text == "("):
                    raise _Unaccounted("USING without its columns")
                i = _name_list(t, i + 1)
            elif after_join and i < b and w[i] == "ON":
                start = i = i + 1
                # the condition ends only after an operand: after "=", a keyword or "." a clause word is a name
                while i < b and not (t[i].text == "," or (_ends_operand(t[i - 1], w[i - 1]) and (
                        w[i] in _CLAUSE_END or _join_at(w, i) is not None or w[i] == "LATERAL"))):
                    i = self.inner(i, b) + 1 if t[i].text == "(" else i + 1
                out += self.expr(start, i)
            if i + 1 < b and w[i] == "LATERAL" and w[i + 1] == "VIEW":
                found, i = self.lateral_views(i, b)
                return out + found, i
            if i >= b or w[i] in _CLAUSE_END:
                return out, i
            if t[i].text == ",":
                i, after_join = i + 1, False
                continue
            j = _join_at(w, i)
            if j is None or j >= b:
                raise _Unaccounted("a separator the grammar doesn't list")
            i, after_join = j + 1, True


def _parse(sql: str, catalog: str | None, schema: str | None) -> tuple[list[str], _Grammar]:
    try:
        tokenize(sql)
    except SqlParseError:
        raise OSError("a dataset query that doesn't tokenize") from None
    tokens = single_statement(sql)
    if not tokens:
        raise _Unaccounted("not one statement")
    words = [t.text.upper() if t.kind == "word" else None for t in tokens]
    grammar = _Grammar(tokens, words, catalog, schema)
    return grammar.query(0, len(tokens)), grammar


def query_tables(sql: str, *, catalog: str | None = None, schema: str | None = None) -> list[str]:
    """Every table a dataset query reads, by the closed grammar above: every relation placed, or OSError and
    the whole dashboard refused (R-06 truncated). A dataset that states its ``catalog`` and ``schema`` (P-05)
    completes a one-part name with both, and a two-part name with the catalog."""
    return _parse(sql, catalog, schema)[0]


def qualify_statement(sql: str, *, catalog: str | None, schema: str | None) -> str:
    """``sql`` with each bare relation name completed as query_tables completes it (a one-part name by the catalog and
    schema, a two-part one by the catalog), so the statement names the tables it reads. The text is otherwise as
    written. OSError when a name can't be completed or placed; the statement is then left as it is by the caller."""
    read, grammar = _parse(sql, catalog, schema)
    out, last = [], 0
    for pos in sorted(grammar.placed):
        out += [sql[last:pos], grammar.placed[pos]]
        last = pos
    out.append(sql[last:])
    text = "".join(out)
    if query_tables(text) != read:  # the rewrite must read exactly what the statement read
        raise OSError("a qualified statement that reads other tables")
    return text


def qualify_dataset_statement(sql: str, dataset: Mapping) -> str:
    """A dashboard dataset's statement with its tables completed by the dataset's own ``catalog`` and ``schema`` (scope
    1.55; benchmark 1.69): the rule dashboard_read applies to the same dataset. Kept as written when a name can't be
    completed (no catalog or schema stated, or one that isn't a name), so the route refuses it, curated_unparsed."""
    try:
        return qualify_statement(sql, catalog=_stated(dataset, "catalog"), schema=_stated(dataset, "schema"))
    except OSError:
        return sql


def qualified_dashboard(doc: Mapping) -> dict:
    """The serialized dashboard with each dataset's statement qualified (scope 1.55), the document curated_sql reads.
    Only a dataset whose statement changes is rebuilt; a ``query`` that is the same text is rewritten with it, and one
    that differs (an ambiguous dataset, refused by curated_sql) is left as it is."""
    datasets = []
    for ds in doc.get("datasets") or []:
        lines = ds.get("queryLines") if isinstance(ds, dict) else None
        if isinstance(lines, list) and lines and all(isinstance(x, str) for x in lines):
            joined = "".join(lines)
            qualified = qualify_dataset_statement(joined, ds)
            if qualified != joined:
                same_query = ds.get("query") == joined
                ds = {**ds, "queryLines": [qualified], **({"query": qualified} if same_query else {})}
        datasets.append(ds)
    return {**doc, "datasets": datasets}


def _stated(ds: dict, key: str) -> str | None:
    """The dataset's ``catalog`` or ``schema``: None when absent; OSError when present and not a name."""
    if key not in ds:
        return None
    value = ds[key]
    if not isinstance(value, str) or not value.strip() or "." in value:
        raise OSError(f"a dataset's {key} isn't a name")
    return value.strip()


def _asset_dataset(name, catalog: str | None, schema: str | None) -> str:
    """An ``asset_name`` dataset's asset: the full name (P-05: dev writes catalog.schema.name), which
    must agree with a stated catalog and schema, or a one-part name both qualify."""
    full = canonical_ref(name)
    if full is not None:
        stated = [p.lower() for p in (catalog, schema) if p is not None]
        if stated and full.split(".")[: len(stated)] != stated:
            raise OSError("an asset dataset's name disagrees with its catalog or schema")
        return full
    ref = canonical_ref(f"{catalog}.{schema}.{name}") if catalog and schema and isinstance(name, str) else None
    if ref is None:
        raise OSError("an asset dataset without its catalog, schema and name")
    return ref


def dashboard_read(serialized_dashboard, dashboard_id: str | None = None) -> DashboardRead:
    """A dashboard's tables from its datasets (R-06): a query's FROM and JOIN targets, or an
    ``asset_name`` dataset's own asset (with its catalog and schema stated); OSError outside the shape. With
    ``dashboard_id`` (scope 1.23), its dataset statements from the same document."""
    doc = _json_object(serialized_dashboard)
    datasets = doc.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        raise OSError("no datasets")
    tables: list[str] = []
    queries = 0
    for ds in datasets:
        if not isinstance(ds, dict):
            raise OSError("a dataset isn't an object")
        catalog, schema = _stated(ds, "catalog"), _stated(ds, "schema")
        lines = ds.get("queryLines")
        if lines is None and "asset_name" in ds:
            tables.append(_asset_dataset(ds["asset_name"], catalog, schema))
            continue
        if not isinstance(lines, list) or not lines or not all(isinstance(x, str) for x in lines):
            raise OSError("a dataset with no query")
        tables += query_tables("".join(lines), catalog=catalog, schema=schema)
        queries += 1
    curated, unread = (None, None) if dashboard_id is None else _curated_read(dashboard_dataset_sources,
                                                                              dashboard_id, qualified_dashboard(doc))
    return DashboardRead(tuple(dict.fromkeys(tables)), curated, unread)


@dataclass
class SdkUserReader:
    """``UserReader`` over the defining user's WorkspaceClient (x-forwarded-access-token). Each agent is read once:
    the serialized space serves both its tables and its curated statements (scope 1.23). ``dashboard`` is the caller's
    own read, which resolve never makes (scope 1.54); the save path's notices still use it, as a separate question."""

    client: object

    def agent(self, agent_id: str, *, statements: bool = True) -> AgentRead:
        diagnostics.install()
        space = self.client.genie.get_space(agent_id, include_serialized_space=True).serialized_space
        return agent_read(space, agent_id if statements else None)

    def dashboard(self, dashboard_id: str) -> DashboardRead:
        diagnostics.install()
        return dashboard_read(self.client.lakeview.get(dashboard_id).serialized_dashboard, dashboard_id)


def resolve_with_clients(definition: Mapping, *, sp_client, sp_executor: SqlExecutor, user_client,
                         now: datetime, candidates: Mapping[str, Sequence[str]] | None = None,
                         user_reader: UserReader | None = None) -> Resolved:
    """``resolve`` wired to the two identities' clients, the diagnostics boundary first.
    ``user_reader``: the caller's reader when one is given (the backend's per-version cache)."""
    diagnostics.install()
    return resolve(definition, SdkAppSpReader(sp_client, sp_executor),
                   user_reader if user_reader is not None else SdkUserReader(user_client), now=now,
                   candidates=candidates)
