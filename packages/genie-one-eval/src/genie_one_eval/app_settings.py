"""The app's own settings (uc 1.74 app_settings), one home for each.

The engine (grade, when it runs), the backend (GET and PUT /settings/trace-table) and Setup (its trace table row) read
a setting through this module's one rule: the newest app_settings row per key (append-only, never updated). The first
key is ``trace_table``: ``value`` is what a person set, ``reads`` the object the app reads (the filtered view over a
table, the named view itself, or None when off).

The filtered view's template and its plan live here too, shared by the installer (scripts/deploy_lib/g1e_access.py,
which imports them) and the app (Setup's statements and its run-as-me): one template, never copied.

Standard library only: the notebook installer imports it with no package installed.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime

# The Genie One MCP service's name as a trace table's service_name carries it: the gateway path's last component
# (targets/genie_one_mcp.py GATEWAY_PATH; a test pins the equality). The one definition: the view's filter and the join
# (tracing/unified_trace.py) both read it. Stdlib-only module, so it can't import the target.
GATEWAY_SERVICE_NAME = "system.ai.genie_one_mcp"
TABLE = "app_settings"
TRACE_TABLE = "trace_table"
# SU-1 (b), uc 1.80: the default asking group's setting_key; its value is the account group's display name ("" or null: none).
DEFAULT_ASKING_GROUP = "default_asking_group"
MAX_GROUP_NAME = 255
# Whether this installation's one app and one runner publish without a protected wheel's rollout file. On by default:
# no row, or a newest row whose value is exactly SINGLE_INSTALL, is on. An admin turns it off with a newer row holding
# any other value (or none). An unreadable setting is off. A rollout file, when present, is still checked.
PUBLICATION_WRITER = "publication_writer"
SINGLE_INSTALL = "single_install"
# uc 1.93: the admin's binding of this installation's
# dedicated Eval Advisor, written by the provisioner. value: a JSON object with exactly ADVISOR_BINDING_FIELDS.
ADVISOR_BINDING = "advisor_binding"
_ADVISOR_BINDING_FORMATS = {
    "agent_id": re.compile(r"^[a-f0-9]{32}$"),
    "warehouse_id": re.compile(r"^[a-f0-9]{16}$"),
    "serving_schema": re.compile(r"^(?!genie_one_eval$)[A-Za-z_][A-Za-z0-9_]{0,127}$"),
    "volume_path": re.compile(r"^/Volumes/[A-Za-z_][A-Za-z0-9_]{0,127}/[A-Za-z_][A-Za-z0-9_]{0,127}"
                              r"/[A-Za-z_][A-Za-z0-9_]{0,127}$"),
    "definition_hash": re.compile(r"^[a-f0-9]{64}$"),
    "manifest_hash": re.compile(r"^[a-f0-9]{64}$"),
}
ADVISOR_BINDING_FIELDS = tuple(_ADVISOR_BINDING_FORMATS)
SOURCES = ("app", "app_yaml", "installer")
COLUMNS = ("setting_key", "value", "reads", "source", "set_by", "set_at")
# The filtered view over a trace table, in the engine schema.
TRACE_VIEW = "g1e_genie_one_trace"
# grant_runs' scope_id and scope_version for the trace table's run-as-me runs (uc 1.74).
GRANT_RUN_SCOPE = "app_settings.trace_table"
GRANT_RUN_SCOPE_VERSION = 0

_PART = re.compile(r"^[A-Za-z_][A-Za-z0-9_\-]*$")
_PLACEHOLDER = re.compile(r"^__[A-Z0-9_]+__$")  # an unpatched installer placeholder, as settings.py reads it

# The engine's conversations are the observations' conversation IDs. The view keeps the Genie One turns of those
# conversations (data-rooms for MCP asks, Genie One for the web app), by their conversation attribute, and the
# engine's own gateway MCP call spans that name one of them (uc 1.76): kept for delivery evidence only, for Setup's
# arrival read (the asks reached the table). They are the engine's own calls and never establish a tool call.
# A poll or get names its conversation in its arguments, a genie_ask in the structuredContent of its result.
TRACE_VIEW_TEMPLATE = """CREATE OR REPLACE VIEW {view} AS
SELECT
  t.service_name, t.trace_id, t.span_id, t.parent_span_id, t._is_root, t.name, t.kind, t.status,
  t.start_time_unix_nano, t.end_time_unix_nano, t.time, t.attributes
FROM {trace} AS t
WHERE (
    t.service_name IN ('data-rooms', 'Genie One')
    AND t.attributes:["gen_ai.conversation.id"]::STRING IN (
      SELECT get_json_object(o.observation, '$.conversation_id')
      FROM {observations} AS o
      WHERE get_json_object(o.observation, '$.conversation_id') IS NOT NULL
    )
  ) OR (
    t.service_name = '""" + GATEWAY_SERVICE_NAME + """'
    AND (
      get_json_object(t.attributes:["gen_ai.tool.call.arguments"]::STRING, '$.conversation_id') IN (
        SELECT get_json_object(o.observation, '$.conversation_id')
        FROM {observations} AS o
        WHERE get_json_object(o.observation, '$.conversation_id') IS NOT NULL
      )
      OR get_json_object(t.attributes:["gen_ai.tool.call.result"]::STRING, '$.structuredContent.conversation_id') IN (
        SELECT get_json_object(o.observation, '$.conversation_id')
        FROM {observations} AS o
        WHERE get_json_object(o.observation, '$.conversation_id') IS NOT NULL
      )
    )
  )"""


def valid_group_name(value: object) -> str | None:
    """The default asking group's display name, trimmed; None for empty (no default). ValueError for a name the app
    refuses: over MAX_GROUP_NAME characters, a control character, a quote or a backslash (the rule-set and SCIM filters
    are built from it), or placeholder-shaped text (__NAME__). The same rule as the deploy library's
    canonical_default_ask_group, which the installer applies to app.yaml's starting value."""
    text = "" if value is None else str(value)
    name = text.strip()
    if not name:
        return None
    if len(name) > MAX_GROUP_NAME:
        raise ValueError(f"default asking group: at most {MAX_GROUP_NAME} characters")
    if any(unicodedata.category(c) == "Cc" for c in name):
        raise ValueError("default asking group: no control characters")
    if '"' in name or "\\" in name:
        raise ValueError("default asking group: no quote or backslash")
    if _PLACEHOLDER.match(name):
        raise ValueError("default asking group: not placeholder text")
    return name


def qi(name: str) -> str:
    """One identifier, backtick-quoted (a backtick inside it is doubled)."""
    return "`" + name.replace("`", "``") + "`"


def qfqn(*parts: str) -> str:
    return ".".join(qi(part) for part in parts)


def valid_name(value: object) -> str | None:
    """A trace table's three-part name, trimmed; None for empty (off). ValueError for any other shape."""
    text = "" if value is None else str(value).strip()
    if not text:
        return None
    parts = text.split(".")
    if len(parts) != 3 or not all(_PART.match(p) for p in parts):
        raise ValueError("trace_table: not catalog.schema.name of plain identifiers")
    return text


def view_name(catalog: str, schema: str) -> str:
    """The filtered view's three-part name, unquoted."""
    return f"{catalog}.{schema}.{TRACE_VIEW}"


def reads_for(value: str | None, catalog: str, schema: str, *, is_view: bool) -> str | None:
    """The object the app reads for a setting: None when off; a view as named; anything else (a table, or a kind that
    can't be read) through the filtered view in the engine schema, as the installer's --update reads it."""
    if not value:
        return None
    return value if is_view else view_name(catalog, schema)


def grants_for_view(catalog: str, schema: str, view: str, principal: str) -> list[str]:
    """What the app's service principal needs on one view: USE CATALOG, USE SCHEMA and SELECT, and nothing else."""
    return [
        f"GRANT USE CATALOG ON CATALOG {qi(catalog)} TO {qi(principal)}",
        f"GRANT USE SCHEMA ON SCHEMA {qfqn(catalog, schema)} TO {qi(principal)}",
        f"GRANT SELECT ON VIEW {qfqn(catalog, schema, view)} TO {qi(principal)}",
    ]


@dataclass(frozen=True)
class TraceViewPlan:
    owner_grant: str
    create_view: str
    app_grants: tuple[str, ...]
    view: str


def trace_view_plan(trace_table: str, catalog: str, schema: str, app_sp: str, admin: str) -> TraceViewPlan:
    """The statements that build the filtered view, in the order they run. ``trace_table`` is a valid three-part name."""
    trace_catalog, trace_schema, trace_name = trace_table.split(".")
    observations = qfqn(catalog, schema, "observations")
    view = qfqn(catalog, schema, TRACE_VIEW)
    return TraceViewPlan(
        owner_grant=f"GRANT SELECT ON TABLE {observations} TO {qi(admin)}",
        create_view=TRACE_VIEW_TEMPLATE.format(
            view=view, trace=qfqn(trace_catalog, trace_schema, trace_name), observations=observations,
        ),
        app_grants=tuple(grants_for_view(catalog, schema, TRACE_VIEW, app_sp)),
        view=view,
    )


def plan_statements(plan: TraceViewPlan) -> list[tuple[str, str]]:
    """(kind, sql) of each statement, in the order they run (api 1.194 TraceTableStatement.kind)."""
    use_catalog, use_schema, select_view = plan.app_grants
    return [("observations_select", plan.owner_grant), ("create_view", plan.create_view),
            ("use_catalog", use_catalog), ("use_schema", use_schema), ("select_view", select_view)]


def statement_id(kind: str, sql: str) -> str:
    """A statement's ID (16 hex): run-as-me takes IDs only and re-generates the statements it names."""
    return hashlib.sha256(f"{kind}\n{sql}".encode()).hexdigest()[:16]


def ddl_sql(catalog: str, schema: str) -> str:
    """The table's bootstrap, as uc 1.74 declares it (the engine's ddl holds the same columns)."""
    return (f"CREATE TABLE IF NOT EXISTS {qfqn(catalog, schema, TABLE)} (setting_key STRING NOT NULL, value STRING, "
            "reads STRING, source STRING NOT NULL, set_by STRING NOT NULL, set_at TIMESTAMP NOT NULL) USING DELTA "
            "COMMENT 'uc 1.74 (TS-1): the app\\'s own settings; append-only, the newest row per key wins.'")


def newest_sql(full_table: str) -> str:
    """The newest row of one key (named parameter :setting_key), the one rule's read."""
    return (f"SELECT {', '.join(COLUMNS)} FROM {full_table} WHERE setting_key = :setting_key "
            "ORDER BY set_at DESC LIMIT 1")


def insert_sql(full_table: str) -> str:
    """One new row (named parameters), never an update."""
    return (f"INSERT INTO {full_table} ({', '.join(COLUMNS)}) VALUES (:setting_key, :value, :reads, :source, :set_by, "
            ":set_at)")


def _literal(value: str | None) -> str:
    return "NULL" if value is None else "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def insert_literal_sql(catalog: str, schema: str, *, value: str | None, reads: str | None, source: str,
                       set_by: str) -> str:
    """One new row with literal values, for the installer (its SQL runs without parameters)."""
    if source not in SOURCES:
        raise ValueError(f"source: one of {', '.join(SOURCES)}")
    return (f"INSERT INTO {qfqn(catalog, schema, TABLE)} ({', '.join(COLUMNS)}) VALUES ({_literal(TRACE_TABLE)}, "
            f"{_literal(value)}, {_literal(reads)}, {_literal(source)}, {_literal(set_by)}, current_timestamp())")


def _when(row: Mapping) -> str:
    at = row.get("set_at")
    return at.isoformat() if isinstance(at, datetime) else str(at or "")


def newest(rows: Iterable[Mapping]) -> dict | None:
    """The one rule: the newest row (by set_at) is the setting; None when there is none."""
    ordered = sorted((dict(r) for r in rows), key=_when)
    return ordered[-1] if ordered else None


def read_trace_table(executor, catalog: str, schema: str) -> str | None:
    """The engine's read (the job's SQL executor): the object the app reads, or None when off, unset or unreadable
    (no table yet). Never raises: the trace path is optional, and the system-table fallback carries on."""
    from genie_one_eval.store.sql import Param

    try:
        result = executor.execute(newest_sql(qfqn(catalog, schema, TABLE)), [Param("setting_key", TRACE_TABLE)])
    except Exception:  # noqa: BLE001 - no table yet, or a refused read: the trace path is off this run
        return None
    row = newest(result.dicts())
    return (row or {}).get("reads") or None


def read_publication_writer(executor, catalog: str, schema: str) -> bool:
    """The read at prepare (the job) and at startup (the app): True when no publication_writer row exists, or the newest
    row says single_install. A newer row with any other value turns it off; no table or a refused read is False."""
    from genie_one_eval.store.sql import Param

    try:
        result = executor.execute(newest_sql(qfqn(catalog, schema, TABLE)), [Param("setting_key", PUBLICATION_WRITER)])
        row = newest(result.dicts())
    except Exception:  # noqa: BLE001 - an unreadable setting is an off setting
        return False
    return row is None or row.get("value") == SINGLE_INSTALL


def parse_advisor_binding(value: object) -> dict | None:
    """The binding, or None: exactly ADVISOR_BINDING_FIELDS, each a string in its closed format."""
    import json

    if not isinstance(value, str) or not value:
        return None
    try:
        binding = json.loads(value)
    except ValueError:
        return None
    if not isinstance(binding, dict) or set(binding) != set(ADVISOR_BINDING_FIELDS):
        return None
    if not all(isinstance(binding[k], str) and fmt.fullmatch(binding[k]) for k, fmt in _ADVISOR_BINDING_FORMATS.items()):
        return None
    return {k: binding[k] for k in ADVISOR_BINDING_FIELDS}


def read_advisor_binding(executor, catalog: str, schema: str) -> dict | None:
    """The app's read at startup: the newest advisor_binding row, parsed. Unreadable or malformed is no binding."""
    from genie_one_eval.store.sql import Param

    try:
        result = executor.execute(newest_sql(qfqn(catalog, schema, TABLE)), [Param("setting_key", ADVISOR_BINDING)])
        row = newest(result.dicts())
    except Exception:  # noqa: BLE001 - an unreadable setting leaves the Advisor off
        return None
    return parse_advisor_binding((row or {}).get("value"))
