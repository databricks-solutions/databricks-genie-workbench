"""The scope's semantics, read as the service principal.

One reading module for the backend's planner and the generate job's routes. ``semantics`` and ``table_semantics``
read only what they're handed (R-01, R-02), so the client calls live here, one ``tables.get`` per asset.

- **Metric views** (``read_semantics``): the catalog is the truth. ``tables.get`` gives each column its role
  (``type_json`` metadata ``metric_view.type``, measure or dimension) and its resolved expression
  (``metric_view.expr``), and those, with the YAML as a cross-check, are the semantics.
- **Tables and views** (``read_table_semantics``): their columns, types and key constraints.
- **Genie Agents** (``read_agent_semantics``): each agent's snippet definitions, from its serialized space read
  as the service principal, so the backend's planner and the generate job see the same definitions.
- **The planner** (``read_plan_semantics``): both, a table's as ``AssetSemantics`` of kind ``table`` with the
  agents' definitions merged in (``semantics_merge``), so a tables-only scope plans. The generate job reads
  ``read_plan_semantics`` too, so it generates from the same definitions the plan was made from.

An asset that can't be read gives no semantics, and the planner refuses it with ``semantics_missing``; only the
error's class is logged, never its message.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence

from genie_one_eval.contracts.scope import AgentSemantics, DashboardSemantics, TableSemantics
from genie_one_eval.generate.agent_semantics import agent_semantics
from genie_one_eval.generate.dashboard_semantics import dashboard_semantics
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.semantics import AssetSemantics, is_asset_ref, metric_view_semantics, metric_view_source
from genie_one_eval.generate.semantics_merge import merge_table
from genie_one_eval.generate.read_errors import ERROR_CLASSES, error_class, read_reason  # noqa: F401 (re-exported)
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

_log = logging.getLogger("genie_one_eval.generate.semantics_read")
ROLE, EXPR = "metric_view.type", "metric_view.expr"  # a metric view column's type_json metadata keys
TABLE_KINDS = ("table", "view")


def _error_class(exc: BaseException) -> str:
    return error_class(exc)  # the one read list (generate/read_errors.py)


ROUTE_READ_KINDS = ("table", "view", "metric_view")  # the data assets a route reads with SQL (scope 1.44)


def route_refused_reads(sp_executor, resolution: Mapping) -> dict[str, dict]:
    """scope 1.44: each ok data asset the route can't read as the app service principal, with the refusal's closed
    detail (store.sql.sql_error_detail). One identity, one check: the route's own read, ``SELECT 1 FROM <asset> LIMIT 0``
    through the same statement executor the route runs on, decides beside the metadata read the planner uses (which needs
    only BROWSE, so it can pass while the route's SELECT is refused). Only a permission refusal makes an asset unread; any
    other statement failure (a metric view that needs MEASURE(), say) is not a read refusal and leaves the asset readable."""
    from genie_one_eval.store.sql import PERMISSION_CONDITIONS, SqlError, ident

    denied: dict[str, dict] = {}
    for a in resolution.get("assets") or []:
        if a.get("status") != "ok" or a.get("kind") not in ROUTE_READ_KINDS:
            continue
        try:
            asset = ".".join(ident(part) for part in a["ref"].split("."))
        except (ValueError, KeyError, AttributeError):
            continue  # a name the quoting refuses is never probed, and the route refuses it on its own terms
        try:
            sp_executor.execute(f"SELECT 1 FROM {asset} LIMIT 0")
        except SqlError as exc:
            if exc.access_denied or exc.detail.get("condition") in PERMISSION_CONDITIONS:
                denied[a["ref"]] = dict(exc.detail)
    return denied


def catalog_columns(columns) -> list[dict]:
    """Each column's name, type text, role and expression, as ``metric_view_semantics(catalog=...)`` reads them. A
    column with no ``type_json`` metadata object has role None; a ``type_json`` that isn't JSON is a ValueError."""
    out = []
    for c in columns or []:
        raw = c.type_json
        parsed = json.loads(raw) if isinstance(raw, str) else None
        meta = parsed.get("metadata") if isinstance(parsed, Mapping) else None
        meta = meta if isinstance(meta, Mapping) else {}
        out.append({"name": c.name, "type": c.type_text, "role": meta.get(ROLE), "expr": meta.get(EXPR)})
    return out


def read_semantics(sp_client, resolution: Mapping) -> list[AssetSemantics]:
    """The ok metric views' semantics, read as the service principal (the catalog's column roles, the YAML and the
    column types). An unreadable view gives none, and the planner refuses it with semantics_missing."""
    out = []
    for asset in resolution["assets"]:
        if asset["status"] != "ok" or asset["kind"] != "metric_view":
            continue
        try:
            info = sp_client.tables.get(full_name=asset["ref"])
            types = {c.name: c.type_text for c in (info.columns or [])
                     if isinstance(c.name, str) and isinstance(c.type_text, str)}
            out.append(metric_view_semantics(asset["ref"], info.view_definition, column_types=types,
                                             catalog=catalog_columns(info.columns)))
        except Exception as exc:  # noqa: BLE001 - the planner refuses the view by name
            _log.warning("Genie One Eval semantics: a metric view's semantics unread (%s)", _error_class(exc))
    return out


def table_columns(columns) -> list[dict]:
    """Each column's name and type text, as ``table_semantics`` reads them. A comment describes and never defines
   , so none is read here."""
    return [{"name": c.name, "type": c.type_text} for c in columns or []]


def table_constraints(constraints) -> list[dict]:
    """Each primary or foreign key, as ``table_semantics`` reads them; any other constraint is passed on with kind
    None, so it's skipped with ``bad_constraint`` rather than dropped."""
    out = []
    for t in constraints or []:
        pk, fk, named = t.primary_key_constraint, t.foreign_key_constraint, t.named_table_constraint
        if pk is not None:
            out.append({"kind": "primary", "name": pk.name, "columns": pk.child_columns, "parent_table": None,
                        "parent_columns": []})
        elif fk is not None:
            out.append({"kind": "foreign", "name": fk.name, "columns": fk.child_columns,
                        "parent_table": fk.parent_table, "parent_columns": fk.parent_columns})
        else:
            out.append({"kind": None, "name": named.name if named is not None else None, "columns": None,
                        "parent_table": None, "parent_columns": None})
    return out


def read_table_semantics(sp_client, resolution: Mapping) -> list[TableSemantics]:
    """The ok tables' and views' semantics, read as the service principal. One that can't be read (the call
    fails, or no column comes back) gives none."""
    out = []
    for asset in resolution["assets"]:
        if asset["status"] != "ok" or asset["kind"] not in TABLE_KINDS:
            continue
        try:
            info = sp_client.tables.get(full_name=asset["ref"])
            out.append(table_semantics(asset["ref"], table_columns(info.columns),
                                       table_constraints(info.table_constraints)))
        except Exception as exc:  # noqa: BLE001 - the planner refuses the table by name
            _log.warning("Genie One Eval semantics: a table's semantics unread (%s)", _error_class(exc))
    return out


def read_agent_semantics(sp_client, resolution: Mapping, tables: Sequence[TableSemantics]) -> list[AgentSemantics]:
    """Each ok Genie Agent's definitions over the tables read, from its serialized space read as the service
    principal (it needs CAN_EDIT on the space). An agent it can't read gives none; only the error's class is
    logged."""
    columns = {t.asset_ref: t.columns for t in tables}
    out = []
    for asset in resolution["assets"]:
        if asset["status"] != "ok" or asset["kind"] != "genie_agent":
            continue
        try:
            space = sp_client.genie.get_space(asset["ref"], include_serialized_space=True)
            out.append(agent_semantics(asset["ref"], space.serialized_space, columns))
        except Exception as exc:  # noqa: BLE001 - the agent's definitions are left out, never read as empty
            _log.warning("Genie One Eval semantics: an agent's definitions unread (%s)", _error_class(exc))
    return out


def dashboard_refs(resolution: Mapping) -> list[str]:
    """The dashboards the resolution reached: each ``via: dashboard`` in an asset's ``included_because``, sorted."""
    # scope 1.33: a found dashboard is its own row (kind dashboard, status ok) and is read too; an explicit or
    # domain-brought one keeps its via dashboard reason, as before. One list, sorted, whichever way it was reached.
    return sorted({r["ref"] for a in resolution["assets"] for r in a.get("included_because") or []
                   if r.get("via") == "dashboard"}
                  | {a["ref"] for a in resolution["assets"] if a.get("kind") == "dashboard" and a.get("status") == "ok"})


def read_dashboard_semantics(sp_client, resolution: Mapping, tables: Sequence[TableSemantics]
                             ) -> list[DashboardSemantics]:
    """Each reached dashboard's definitions over the tables read, from its serialized body read as
    the service principal (Can view, the 2026-11-13 access design), as ``read_agent_semantics`` reads an agent. A body
    that can't be read is one ``dashboard_unreadable`` entry: its definitions are never read as empty."""
    columns = {t.asset_ref: t.columns for t in tables}
    out = []
    for ref in dashboard_refs(resolution):
        try:
            body = sp_client.lakeview.get(ref).serialized_dashboard
        except Exception as exc:  # noqa: BLE001 - the dashboard is one unreadable entry, by name
            _log.warning("Genie One Eval semantics: a dashboard's definitions unread (%s)", _error_class(exc))
            body = None
        out.append(dashboard_semantics(ref, body, columns))
    return out


def source_table_name(source: str) -> str | None:
    """A metric view's YAML ``source`` as a Unity Catalog full name: a three-part name, each part plain or quoted in
    backticks (``main``.``raw``.``orders`` is main.raw.orders). None for anything else (a SQL query, a one- or two-part
    name), which ``tables.get`` can't read."""
    if any(ch.isspace() or ch in "()'\";" for ch in source.strip()):
        return None
    name = ".".join(part[1:-1] if len(part) > 1 and part[0] == part[-1] == "`" else part
                    for part in source.strip().split("."))
    return name if is_asset_ref(name) else None


def read_join_inputs(sp_client, resolution: Mapping, semantics: Sequence[AssetSemantics]) -> JoinInputs:
    """The join evidence's inputs (decision (b)), through the same reads the resolver makes: each ok metric
    view's source table (its YAML's ``source``), each source table's primary and foreign keys (``table_constraints``,
    as ``table_semantics`` keeps them). A read that fails gives nothing for that asset, so its join is name-matched only,
    never backed by an unread key. Each owner's agent join edge between those source tables is read too (the agent
    reader's ``join_edges``, AC-WI-M3G-31.3 restated), so a cross cell's join can be Defined by it, never routed by it."""
    ok_views = {a["ref"] for a in resolution["assets"] if a["status"] == "ok" and a["kind"] == "metric_view"}
    ok_tables = {a["ref"] for a in resolution["assets"] if a["status"] == "ok" and a["kind"] == "table"}
    sources: dict[str, str] = {}
    not_tables = 0
    for view in sorted({s.asset_ref for s in semantics if s.kind == "metric_view"} & ok_views):
        try:
            source = metric_view_source(sp_client.tables.get(full_name=view).view_definition or "")
        except Exception as exc:  # noqa: BLE001 - the view's join is name-matched, never read as keyed
            _log.warning("Genie One Eval join evidence: a metric view's source unread (%s)", read_reason(exc))
            continue
        if not source:
            continue
        # A source may be a SQL query or a name relative to the view's schema. Neither is a Unity Catalog
        # full name, so neither is asked for (the call only fails); a quoted three-part name is that table.
        table = source_table_name(source)
        if table is None:
            not_tables += 1
            continue
        sources[view] = table
    if not_tables:
        _log.warning("Genie One Eval join evidence: %d metric views' source isn't a table name, so no key is read "
                     "for it", not_tables)
    for table in sorted({s.asset_ref for s in semantics if s.kind == "table"} & ok_tables):
        sources[table] = table  # A table is its own source table, so its keys and edges back a cross cell's join
    constraints: dict[str, list] = {}
    read: list[TableSemantics] = []
    unread: Counter[str] = Counter()
    wanted = sorted(set(sources.values()))
    for table in wanted:
        try:
            info = sp_client.tables.get(full_name=table)
            table_read = table_semantics(table, table_columns(info.columns), table_constraints(info.table_constraints))
        except Exception as exc:  # noqa: BLE001 - no key is read for that table
            unread[read_reason(exc)] += 1
            continue
        constraints[table] = table_read.join_keys
        read.append(table_read)
    if unread:  # Once per read, by the SDK's error class (PermissionDenied, NotFound, ...), never its text
        _log.warning("Genie One Eval join evidence: %d of %d source tables' keys unread (%s)", sum(unread.values()),
                     len(wanted), ", ".join(f"{name} {count}" for name, count in sorted(unread.items())))
    # AC-WI-M3G-31.3 (restated): each owner's agent join edge, read by the agent reader over the source tables read above
    edges = [edge for agent in read_agent_semantics(sp_client, resolution, read) for edge in agent.join_edges]
    return JoinInputs(sources=sources, constraints=constraints, edges=edges)


def read_plan_semantics(sp_client, resolution: Mapping) -> list[AssetSemantics]:
    """The ok metric views' semantics as ``read_semantics`` reads them, then the ok tables' and views' (kind
    ``table``) with each Genie Agent's and each reached dashboard's definitions merged in, for
    the planner. An unreadable asset gives none, and the planner refuses it by name."""
    tables = read_table_semantics(sp_client, resolution)
    agents = read_agent_semantics(sp_client, resolution, tables)
    dashboards = read_dashboard_semantics(sp_client, resolution, tables)
    return [*read_semantics(sp_client, resolution),
            *(as_asset_semantics(merge_table(t, agents, dashboards)) for t in tables)]
