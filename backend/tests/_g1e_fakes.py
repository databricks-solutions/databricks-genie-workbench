"""Fakes for the Genie One Eval router tests.

``FakeWarehouse`` stands in for ``genie_one_eval_store.execute``: an in-memory SQLite
database with the uc/genie_one_eval.yaml@1 tables, so ORDER BY, LIMIT and the
aggregates really run. ``FakeWorkspace`` stands in for the app SP client: the Unity
Catalog, Files, Statement Execution and Jobs calls the probes and routes make, each
recorded, each configurable to deny (decisive) or error (undecided).
"""

from __future__ import annotations

import calendar
import io
import json
import re
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import AlreadyExists, NotFound, PermissionDenied
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.services import genie_one_eval_identity as identity
from backend.services import genie_one_eval_store as store
from tests.contract.g1e.contract_yaml import load_yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = REPO_ROOT / "contracts"

APP_ID = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
HOST = "https://workspace.example.com"
CATALOG, SCHEMA, JOB_ID, WAREHOUSE = "main", "genie_one_eval", 123456789, "abcdef1234567890"
QS_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets"

ADMIN = {"X-Forwarded-Groups": "admins,users", "X-Forwarded-Email": "admin@example.com"}
MEMBER = {"X-Forwarded-Groups": "users, genie-evaluators", "X-Forwarded-Email": "member@example.com"}
OTHER = {"X-Forwarded-Groups": "users", "X-Forwarded-Email": "other@example.com"}

EFFECTIVE_PERMISSIONS = "/api/2.1/unity-catalog/effective-permissions"


def _effective_json(response, principal: str | None) -> dict:
    """A grants handler's answer (the SDK's EffectivePermissionsList shape) as the REST API's JSON. Asked for one
    principal, the API answers only that principal's assignments, so each names it; an answer with no assignment is
    ``{}``, the API's own shape for a principal that holds no privilege (it omits privilege_assignments)."""
    assignments = []
    for assignment in getattr(response, "privilege_assignments", None) or []:
        privileges = []
        for entry in getattr(assignment, "privileges", None) or []:
            privilege = getattr(entry, "privilege", None)
            privileges.append({"privilege": getattr(privilege, "value", None) or privilege})
        holder = principal if principal is not None else getattr(assignment, "principal", None)
        assignments.append({"principal": holder, "privileges": privileges})
    return {"privilege_assignments": assignments} if assignments else {}


RUN_A = "11111111-1111-4111-8111-111111111111"
RUN_B = "22222222-2222-4222-8222-222222222222"
RUN_C = "33333333-3333-4333-8333-333333333333"


def contract(relative: str) -> dict:
    """A contract file under contracts/; a missing one fails. Parsed once per process
    (tests/contract/g1e/contract_yaml.py); each call gets its own copy."""
    path = CONTRACTS / relative
    assert path.is_file(), f"{relative} is missing from {CONTRACTS}"
    return load_yaml(path)


# ASCII digits only: \d would also accept other scripts' digits.
_DATE_TIME = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})(\.[0-9]+)?"
    r"([Zz]|([+-])([0-9]{2}):([0-9]{2}))")


def is_rfc3339_date_time(value: object) -> bool:
    """Strict RFC 3339 ``date-time``: real calendar date, offset required, no spaces,
    and second 60 only at 23:59 UTC (a leap second)."""
    if not isinstance(value, str):
        return True  # format applies to strings only; type is checked separately
    m = _DATE_TIME.fullmatch(value)
    if not m:
        return False
    year, month, day, hour, minute, second = (int(g) for g in m.groups()[:6])
    if not 1 <= month <= 12 or not 1 <= day <= calendar.monthrange(year, month)[1]:
        return False
    if hour > 23 or minute > 59 or second > 60:
        return False
    offset = 0
    if m[9] is not None:
        if int(m[10]) > 23 or int(m[11]) > 59:
            return False
        offset = (1 if m[9] == "+" else -1) * (int(m[10]) * 60 + int(m[11]))
    if second == 60 and (hour * 60 + minute - offset) % 1440 != 23 * 60 + 59:
        return False
    return True


def validate_against(document: dict, schema_name: str, instance) -> None:
    """Validate ``instance`` against ``components.schemas.<schema_name>`` of the OpenAPI doc,
    with ``format: date-time`` enforced as strict RFC 3339."""
    from jsonschema import Draft202012Validator, FormatChecker
    from referencing import Registry, Resource
    from referencing.jsonschema import DRAFT202012

    registry = Registry().with_resource(
        "urn:openapi", Resource.from_contents(document, default_specification=DRAFT202012))
    formats = FormatChecker(formats=())
    formats.checks("date-time")(is_rfc3339_date_time)
    validator = Draft202012Validator(
        {"$ref": f"urn:openapi#/components/schemas/{schema_name}"}, registry=registry,
        format_checker=formats)
    errors = sorted(validator.iter_errors(instance), key=lambda e: list(e.path))
    assert not errors, [f"{list(e.path)}: {e.message}" for e in errors]


# ── fake warehouse ───────────────────────────────────────────────────────────

_OTHER_TABLES = {
    "questions": "run_id STRING NOT NULL, question_id STRING NOT NULL, kind STRING NOT NULL, "
                 "question STRING NOT NULL, expectations_json STRING, persona STRING",
    "observations": "run_id STRING NOT NULL, question_id STRING NOT NULL, repeat INT NOT NULL, "
                    "status STRING NOT NULL, latency_ms BIGINT, observation STRING NOT NULL, "
                    "created_at TIMESTAMP NOT NULL, run_as STRING, persona STRING, turn INT",  # uc 1.16, 1.41, 1.50
    "scores": "run_id STRING NOT NULL, question_id STRING NOT NULL, repeat INT NOT NULL, "
              "check_id STRING NOT NULL, outcome STRING NOT NULL, reason STRING, "
              "grader_kind STRING NOT NULL, probability DOUBLE, grader_ref STRING, "
              "evidence_json STRING, persona STRING, turn INT",  # uc 1.41; uc 1.56: turn
    # uc 1.34: one row per run and judge; the combined score reads join the correctness judge's row.
    "calibrations": "run_id STRING NOT NULL, judge STRING NOT NULL, status STRING NOT NULL, reason STRING, "
                    "pairs INT, kappa DOUBLE",
}


_JSON_PATH_STEP = re.compile(r"\.([A-Za-z_][A-Za-z0-9_]*)|\[([0-9]+)\]")


def get_json_object(text, path):
    """Databricks SQL's ``get_json_object`` for the paths the backend uses (``$``, ``.key``,
    ``[n]``): null for invalid JSON, a missing path or a JSON null; a string as itself;
    anything else as compact JSON text."""
    if not isinstance(text, str) or not isinstance(path, str) or not path.startswith("$"):
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    rest, pos = path[1:], 0
    while pos < len(rest):
        step = _JSON_PATH_STEP.match(rest, pos)
        if step is None:
            return None
        if step[1] is not None:
            if not isinstance(value, dict) or step[1] not in value:
                return None
            value = value[step[1]]
        else:
            index = int(step[2])
            if not isinstance(value, list) or index >= len(value):
                return None
            value = value[index]
        pos = step.end()
    if value is None:
        return None
    return value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))


def try_to_timestamp(text):
    """Databricks SQL's ``try_to_timestamp`` with no format, for ISO 8601 text: null when it
    doesn't read as a time; the instant in UTC, written as the fixtures write created_at, so the
    two compare as times."""
    if not isinstance(text, str):
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC).isoformat()


# --- MERGE: the two shapes the app sends, each an upsert by its ON keys, as Delta runs it --------------
# The engine Store's (store/writer.py _merge_sql, through AppExecutor), with its run-scoped replace:
_STORE_MERGE = re.compile(
    r"^MERGE INTO `?(\w+)`? AS t USING \(SELECT \* FROM VALUES (.*) AS v\(([^()]*)\)( WHERE 1 = 0)?\) AS s "
    r"ON (.*?)( WHEN MATCHED THEN UPDATE SET \*)? WHEN NOT MATCHED THEN INSERT \*"
    r"( WHEN NOT MATCHED BY SOURCE AND t\.`run_id` = :run_id( AND t\.`check_id` = 'recommendation')? THEN DELETE)?$",
    re.S)
# The app's one-row MERGE (review decisions, personas): SELECT :col AS col, ..., an UPDATE SET list and an INSERT list.
_ROW_MERGE = re.compile(
    r"^MERGE INTO `?(\w+)`? AS t USING \(SELECT (.*?)\) AS s ON (.*?) WHEN MATCHED"
    r"( AND t.decision <> 'reject')? THEN UPDATE SET (.*?) "
    r"WHEN NOT MATCHED THEN INSERT \(([^()]*)\) VALUES \(([^()]*)\)$", re.S)
_KEY_SIDE = re.compile(r"^(?:coalesce\(t\.`?(\w+)`?, '((?:[^'\\]|\\.)*)'\)|t\.`?(\w+)`?)$")


def _keys(on: str) -> list[tuple[str, str | None]]:
    """The ON clause's keys, each (column, the value a null key reads as, or None)."""
    out = []
    for condition in on.split(" AND "):
        left = condition.split(" = ")[0].strip()
        found = _KEY_SIDE.match(left)
        if found is None:
            raise sqlite3.OperationalError(f"fake MERGE: an ON condition it can't read: {condition}")
        out.append((found.group(1), found.group(2)) if found.group(1) else (found.group(3), None))
    return out


def _where(keys: list[tuple[str, str | None]], prefix: str) -> str:
    return " AND ".join(f"coalesce({k}, '{d}') = coalesce(:{prefix}{k}, '{d}')" if d is not None else f"{k} IS :{prefix}{k}"
                        for k, d in keys)


def _upsert(db, table: str, keys, row: dict, update: list[str] | None, insert: list[str]) -> None:
    probe = {f"k_{k}": row.get(k) for k, _ in keys}
    held = db.execute(f"SELECT COUNT(*) FROM {table} WHERE {_where(keys, 'k_')}", probe).fetchone()[0]
    if held:
        if update:
            sets = ", ".join(f"{c} = :{c}" for c in update)
            db.execute(f"UPDATE {table} SET {sets} WHERE {_where(keys, 'k_')}", {**row, **probe})
        return
    db.execute(f"INSERT INTO {table} ({', '.join(insert)}) VALUES ({', '.join(':' + c for c in insert)})", row)


def _merge(db, sql: str, values: dict) -> None:
    if found := _STORE_MERGE.match(sql):
        table, tuples, names, empty, on, matched, replace, recommendation = found.groups()
        columns = [n.strip().strip("`") for n in names.split(",")]
        keys = _keys(on)
        rows = [] if empty else [dict(zip(columns, (values.get(m.strip().lstrip(":")) for m in t.split(","))))
                                 for t in re.findall(r"\(([^()]*)\)", tuples)]
        for row in rows:
            _upsert(db, table, keys, row, columns if matched else None, columns)
        if replace:  # the run's rows the source no longer holds are deleted
            scope = " AND check_id = 'recommendation'" if recommendation else ""
            held = [dict(r) for r in db.execute(f"SELECT * FROM {table} WHERE run_id = :run_id{scope}", values)]
            def key(r):  # text, as the parameters are: the column's affinity may have stored a number
                return tuple(str(r.get(k)) if r.get(k) is not None else d for k, d in keys)

            wanted = {key(r) for r in rows}
            for r in held:
                if key(r) not in wanted:
                    db.execute(f"DELETE FROM {table} WHERE {_where(keys, 'k_')}", {f"k_{k}": r.get(k) for k, _ in keys})
        return
    if found := _ROW_MERGE.match(sql):
        table, select, on, protect, update, insert, _ = found.groups()
        # Execute the same version guard as the app. A stale version yields no source row.
        source = db.execute(f"SELECT {select}", values).fetchone()
        if source is None:
            return
        row = dict(source)
        if protect and db.execute(f"SELECT 1 FROM {table} WHERE {_where(_keys(on), '')} AND decision = 'reject'",
                                  row).fetchone():
            return
        updated = [s.split(" = ")[0].strip().removeprefix("t.") for s in update.split(",")]
        _upsert(db, table, _keys(on), row, updated, [c.strip() for c in insert.split(",")])
        return
    raise sqlite3.OperationalError(f"fake MERGE: a shape it doesn't run: {sql[:120]}")


_STRING_TYPE = re.compile(r"\bSTRING\b", re.IGNORECASE)


def _sqlite_ddl(ddl: str) -> str:
    """A Databricks column list as SQLite should declare it. A STRING column is TEXT here: SQLite gives a
    type it doesn't know (STRING is neither TEXT, CHAR nor CLOB) NUMERIC affinity, which stores an all-digit text as
    an integer, so a random hex digest such as '75761569' read back as 75761569 and failed the models (the journey's
    intermittent 502). Databricks returns a STRING column's value as the text written."""
    return _STRING_TYPE.sub("TEXT", ddl)


class FakeWarehouse:
    def __init__(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("get_json_object", 2, get_json_object, deterministic=True)
        self.db.create_function("try_to_timestamp", 1, try_to_timestamp, deterministic=True)
        self.lock = threading.Lock()
        self.statements: list[str] = []
        self.events: list[str] | None = None

    def __call__(self, settings, sql, params=None):
        if sql == (f"SELECT column_name FROM `{settings.catalog}`.information_schema.columns "
                   "WHERE table_schema = lower(:schema) AND table_name = 'runs'"):
            assert params == {"schema": settings.schema}
            with self.lock:
                self.statements.append(sql)
                return [{"column_name": row[1]} for row in self.db.execute("PRAGMA table_info(runs)")]
        prefix = f"`{settings.catalog}`.`{settings.schema}`."
        assert prefix in sql, sql
        plain = sql.replace(prefix, "")
        values = {
            k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in (params or {}).items()
        }
        with self.lock:
            self.statements.append(plain)
            if "to_json(struct(" in plain:
                # Expand Spark's qualified stars against the fixture's real
                # columns. Missing fields and SQL NULL both read as JSON null.
                for alias, table in (("r", "runs"), ("b", "runs"), ("v", "verifications")):
                    columns = [row[1] for row in self.db.execute(f"PRAGMA table_info({table})")]
                    fields = ", ".join(f"'{col}', {alias}.`{col}`" for col in columns)
                    plain = plain.replace(f"to_json(struct({alias}.*))", f"json_object({fields})")
            if self.events is not None:
                self.events.append("sql:" + plain.split()[0].upper())
            if plain.lstrip().startswith("MERGE INTO "):  # Databricks SQL's MERGE, as Delta runs it
                try:
                    _merge(self.db, plain.strip(), values)
                except sqlite3.OperationalError as exc:
                    raise store.StatementError(f"FAILED: {exc}") from exc
                self.db.commit()
                return []
            if plain.lstrip()[:12].upper() == "CREATE TABLE":  # the app's own DDL (store.ensure_table, the v1 runs)
                plain = _sqlite_ddl(plain)
            try:
                cursor = self.db.execute(plain, values)
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc):
                    raise store.StatementError(f"FAILED: [TABLE_OR_VIEW_NOT_FOUND] {exc}") from exc
                if "no such column" in str(exc):  # Databricks' error class for it
                    raise store.StatementError(f"FAILED: [UNRESOLVED_COLUMN] {exc}") from exc
                raise store.StatementError(f"FAILED: {exc}") from exc
            rows = [dict(r) for r in cursor.fetchall()]
            self.db.commit()
            return rows

    def create_job_tables(self):
        with self.lock:
            for name, columns in _OTHER_TABLES.items():
                self.db.execute(f"CREATE TABLE {name} ({_sqlite_ddl(columns)})")

    def create_contract_tables(self, *names: str):
        """Tables exactly as uc/genie_one_eval.yaml declares them (all, or ``names``), so
        fixtures are rows in the contract's own shapes."""
        tables = {t["name"]: t for t in contract("uc/genie_one_eval.yaml")["tables"]}
        with self.lock:
            for name in names or tuple(tables):
                columns = ", ".join(
                    f"{c['name']} {c['type']}{'' if c['nullable'] else ' NOT NULL'}"
                    for c in tables[name]["columns"])
                self.db.execute(f"CREATE TABLE {name} ({_sqlite_ddl(columns)})")

    def create_runs_table(self):
        columns = ", ".join(
            f"{n} {t}{'' if nullable else ' NOT NULL'}" for n, t, nullable in store.RUNS_COLUMNS)
        with self.lock:
            self.db.execute(f"CREATE TABLE runs ({_sqlite_ddl(columns)})")

    def insert(self, table: str, **row):
        names = ", ".join(row)
        markers = ", ".join(f":{k}" for k in row)
        with self.lock:
            self.db.execute(f"INSERT INTO {table} ({names}) VALUES ({markers})", row)
            self.db.commit()

    def rows(self, table: str) -> list[dict]:
        with self.lock:
            return [dict(r) for r in self.db.execute(f"SELECT * FROM {table}").fetchall()]


# ── fake workspace (the app SP client) ──────────────────────────────────────

ALL_SCHEMA_PRIVILEGES = {"USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY", "CREATE_VOLUME"}
ALL_VOLUME_PRIVILEGES = {"READ_VOLUME", "WRITE_VOLUME"}


# The runner job's declared parameters: the required keys alone, and the deployed job's (package/job_params.yaml
# 1.6, eval_identity and eval_secret_scope retired).
M1_JOB_PARAMETERS: tuple[str, ...] = (
    "run_id", "catalog", "schema", "question_set_ref", "repeats", "concurrency", "warehouse_id")
DEPLOYED_JOB_PARAMETERS: tuple[str, ...] = (
    *M1_JOB_PARAMETERS, "llm_endpoint", "experiment_folder", "clear_history")


class FakeWorkspace:
    """Every call is recorded in ``calls`` as ``<api>.<method>``.

    ``deny`` holds probe keys that answer PermissionDenied; ``fail`` holds keys that
    raise an unexpected error. Keys: catalog, system, schema_effective, schema_get,
    volume_list, volume_effective, warehouse, job_get, job_permissions, run_now, get_run,
    cancel_run, files_download.
    """

    def __init__(self):
        self.calls: list[str] = []
        self.deny: set[str] = set()
        self.fail: set[str] = set()
        self.uploads: list[str] = []  # Each file the app SP uploaded, in order (Files.upload)
        self.config = SimpleNamespace(client_id=APP_ID, host=HOST)
        self.schema_privileges = set(ALL_SCHEMA_PRIVILEGES)
        self.volume_privileges = set(ALL_VOLUME_PRIVILEGES)
        self.job_permission = "CAN_MANAGE"
        self.warehouse_state = "SUCCEEDED"
        self.files_content: dict[str, bytes] = {}
        self.volume_exists = True
        self.run_now_calls: list[dict] = []
        self.cancel_run_calls: list[int] = []
        self.on_cancel = None  # called with the job run ID, as the job reacts to a cancel
        # The parameters the job declares: the deployed set, the keys with the keys and clear_history
        # (job_params.yaml 1.1, 1.3). A test of an older job sets M1_JOB_PARAMETERS itself.
        self.job_parameters: list[str] = list(DEPLOYED_JOB_PARAMETERS)
        self.job_run_tasks: list = []
        self.job_run_state: tuple[str, str | None, int] | None = None  # (life, result, end ms)
        self.events: list[str] | None = None
        # api 1.12 probes. Keys for deny/fail: secret_list, folder_status,
        # folder_permissions, domains. A secret-value read always raises: no test may need one.
        self.scope_keys: list = ["client-id", "client-secret"]
        self.scope_exists = True
        self.statement_results: dict[str, tuple[str, str | None]] = {}
        self.statement_rows: dict[str, list] = {}  # A statement's inline data_array, when it succeeds with rows
        self.folder_exists = True
        self.folder_type = "DIRECTORY"
        self.folder_acl: list = [SimpleNamespace(
            service_principal_name=APP_ID, group_name=None,
            all_permissions=[SimpleNamespace(permission_level=SimpleNamespace(value="CAN_MANAGE"))])]
        self.app_groups: list[str] = []
        # MLflow's trace tables in the engine schema. Keys for deny/fail: table_exists, table_get,
        # table_effective. trace_tables: the table names (no catalog or schema) that exist; table_privileges: each
        # table's grants by principal, as (privilege, inherited_from_type or None) pairs; table_owner: each owner.
        self.trace_tables: set[str] = {"g1e_trace_otel_spans", "g1e_trace_otel_logs", "g1e_trace_otel_metrics",
                                       "g1e_trace_otel_annotations"}
        self.table_privileges: dict[str, dict[str, list[tuple[str, str | None]]]] = {}
        self.table_owner: dict[str, str] = {}
        ws = self

        def _api_do(method, path, query=None, **kwargs):
            if path.startswith(EFFECTIVE_PERMISSIONS + "/"):  # The one effective-privileges reader's raw GET
                securable_type, full_name = path[len(EFFECTIVE_PERMISSIONS) + 1:].split("/", 1)
                ws.calls.append("grants.get_effective")
                principal = (query or {}).get("principal")
                return _effective_json(ws._grants_get_effective(securable_type.upper(), full_name, principal),
                                       principal)
            ws.calls.append(f"api_client.do:{method} {path}")
            ws._gate("domains")
            return {"domains": []}

        self.api_client = SimpleNamespace(do=_api_do)

        class _Api:
            def __init__(self, name):
                self._name = name

            def __getattr__(self, method):
                handler = getattr(ws, f"_{self._name}_{method}", None)
                if handler is None:
                    raise AttributeError(f"{self._name}.{method}")

                def call(*args, **kwargs):
                    ws.calls.append(f"{self._name}.{method}")
                    return handler(*args, **kwargs)
                return call

        for api in ("catalogs", "schemas", "grants", "files", "statement_execution", "jobs",
                    "current_user", "secrets", "workspace", "tables"):
            setattr(self, api, _Api(api))

    def declare_m2(self) -> None:
        """The job declares the parameters (api 1.12's M2-installed rule; job_params 1.6 retired eval_secret_scope)."""
        self.job_parameters += ["llm_endpoint", "experiment_folder"]

    def _secrets_list_secrets(self, scope):
        self._gate("secret_list")
        if not self.scope_exists:
            raise NotFound(f"Scope {scope} does not exist!")
        for key in self.scope_keys:
            yield SimpleNamespace(key=key, last_updated_timestamp=1)

    def _secrets_get_secret(self, *args, **kwargs):
        raise AssertionError("the backend read a secret value")

    def _workspace_get_status(self, path):
        self._gate("folder_status")
        if not self.folder_exists:
            raise NotFound(f"Path ({path}) doesn't exist.")
        return SimpleNamespace(path=path, object_id=4242,
                               object_type=SimpleNamespace(value=self.folder_type))

    def _workspace_get_permissions(self, workspace_object_type, workspace_object_id):
        self._gate("folder_permissions")
        return SimpleNamespace(object_id=workspace_object_id, access_control_list=self.folder_acl)

    def _gate(self, key: str) -> None:
        if key in self.deny:
            raise PermissionDenied(f"{key}: permission denied")
        if key in self.fail:
            raise RuntimeError(f"{key}: probe transport error")

    def _catalogs_get(self, name):
        self._gate("system" if name == "system" else "catalog")
        return SimpleNamespace(name=name)

    def _schemas_get(self, full_name):
        self._gate("schema_get")
        return SimpleNamespace(full_name=full_name, owner="someone@example.com")

    def _tables_exists(self, full_name):
        self._gate("table_exists")
        return SimpleNamespace(table_exists=full_name.rsplit(".", 1)[-1] in self.trace_tables)

    def _tables_get(self, full_name):
        self._gate("table_get")
        name = full_name.rsplit(".", 1)[-1]
        if name not in self.trace_tables:
            raise NotFound(f"Table '{full_name}' does not exist.")
        return SimpleNamespace(full_name=full_name, owner=self.table_owner.get(name, "someone@example.com"))

    def _table_effective(self, full_name, principal):
        """A table's effective grants for ``principal``; by default MODIFY and SELECT held on the table."""
        self._gate("table_effective")
        name = full_name.rsplit(".", 1)[-1]
        if name not in self.trace_tables:
            raise NotFound(f"Table '{full_name}' does not exist.")
        held = self.table_privileges.get(name, {}).get(principal, [("MODIFY", None), ("SELECT", None)])
        return SimpleNamespace(privilege_assignments=[SimpleNamespace(principal=principal, privileges=[
            SimpleNamespace(privilege=SimpleNamespace(value=p), inherited_from_type=(
                None if inherited is None else SimpleNamespace(value=inherited)), inherited_from_name=(
                None if inherited is None else "somewhere")) for p, inherited in held])])

    def _grants_get_effective(self, securable_type, full_name, principal=None):
        if securable_type == "TABLE":
            return self._table_effective(full_name, principal)
        key = "schema_effective" if securable_type == "SCHEMA" else "volume_effective"
        self._gate(key)
        privileges = self.schema_privileges if securable_type == "SCHEMA" else self.volume_privileges
        return SimpleNamespace(privilege_assignments=[SimpleNamespace(
            principal=principal,
            privileges=[SimpleNamespace(privilege=SimpleNamespace(value=p)) for p in sorted(privileges)],
        )])

    def _files_list_directory_contents(self, directory_path, page_size=None):
        self._gate("volume_list")
        if not self.volume_exists:
            raise NotFound(f"{directory_path} does not exist")
        return iter([
            SimpleNamespace(name=path.rsplit("/", 1)[-1], path=path, is_directory=False,
                            file_size=len(content))
            for path, content in self.files_content.items()
        ])

    def _files_download(self, file_path):
        self._gate("files_download")
        if file_path not in self.files_content:
            raise NotFound(f"{file_path} does not exist")
        return SimpleNamespace(contents=io.BytesIO(self.files_content[file_path]))

    def _files_upload(self, file_path, contents, overwrite=False, **kwargs):
        """The SDK's Files.upload, refusing a name already written unless ``overwrite`` (immutable versions)."""
        self._gate("files_upload")
        if file_path in self.files_content and not overwrite:
            raise AlreadyExists(f"{file_path} already exists")
        self.files_content[file_path] = contents.read()
        self.uploads.append(file_path)

    def _statement_execution_execute_statement(self, statement, warehouse_id, **kwargs):
        self._gate("warehouse")
        self.calls.append(f"statement:{statement}")
        if statement in self.statement_results:
            state, message = self.statement_results[statement]
            return SimpleNamespace(status=SimpleNamespace(
                state=SimpleNamespace(value=state), error=SimpleNamespace(message=message)))
        if statement in self.statement_rows:
            return SimpleNamespace(status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                                   result=SimpleNamespace(data_array=self.statement_rows[statement]))
        return SimpleNamespace(status=SimpleNamespace(state=SimpleNamespace(value=self.warehouse_state)))

    def _jobs_get(self, job_id):
        self._gate("job_get")
        return SimpleNamespace(job_id=job_id, settings=SimpleNamespace(parameters=[
            SimpleNamespace(name=name, default="") for name in self.job_parameters]))

    def _jobs_get_permissions(self, job_id):
        self._gate("job_permissions")
        return SimpleNamespace(access_control_list=[
            SimpleNamespace(user_name="admin@example.com", service_principal_name=None,
                            all_permissions=[SimpleNamespace(permission_level="IS_OWNER")]),
            SimpleNamespace(service_principal_name=APP_ID, all_permissions=[
                SimpleNamespace(permission_level=SimpleNamespace(value=self.job_permission))]),
        ])

    def _jobs_run_now(self, job_id, **kwargs):
        self._gate("run_now")
        if self.events is not None:
            self.events.append("run_now")
        self.run_now_calls.append({"job_id": job_id, **kwargs})
        return SimpleNamespace(run_id=987654321)

    def _jobs_get_run(self, run_id, **kwargs):
        self._gate("get_run")
        # Job_run_state, when a test sets it, is the job run's own state (life, result, end ms).
        if self.job_run_state is None:
            return SimpleNamespace(run_id=run_id, tasks=self.job_run_tasks)
        life, result, end = self.job_run_state
        return SimpleNamespace(run_id=run_id, tasks=self.job_run_tasks, end_time=end, state=SimpleNamespace(
            life_cycle_state=SimpleNamespace(value=life),
            result_state=SimpleNamespace(value=result) if result else None))

    def _jobs_cancel_run(self, run_id, **kwargs):
        self._gate("cancel_run")
        self.cancel_run_calls.append(run_id)
        if self.on_cancel is not None:
            self.on_cancel(run_id)
        return SimpleNamespace(run_id=run_id)

    def _current_user_me(self):
        return SimpleNamespace(application_id=APP_ID,
                               groups=[SimpleNamespace(display=g) for g in self.app_groups])


def task(key: str, life: str, result: str | None, start: int = 0, end: int = 0, attempt: int = 0):
    return SimpleNamespace(
        task_key=key, attempt_number=attempt, start_time=start, end_time=end,
        state=SimpleNamespace(life_cycle_state=SimpleNamespace(value=life),
                              result_state=SimpleNamespace(value=result) if result else None),
    )


# ── the rig ──────────────────────────────────────────────────────────────────

_SP_MODULES = (
    "backend.services.genie_one_eval_grants",
    "backend.services.genie_one_eval_jobs",
    "backend.services.genie_one_eval_question_sets",
    "backend.services.genie_one_eval_store",
    "backend.services.genie_one_eval_drafts",  # The draft save writes the volume as the app SP
    # (the MVP journeys): the scopes and personas services look the app SP up by name too; unnamed, a test
    # reaching start_generate built a real SDK client from the developer's own profile.
    "backend.services.genie_one_eval_scopes",
    "backend.services.genie_one_eval_personas",
    # GET /config and the scope's access name the app SP (current_user.me) as the evaluation identity.
    "backend.services.genie_one_eval_answers_as",
)


class Rig(SimpleNamespace):
    def get(self, path, headers=ADMIN, **kwargs):
        return self.client.get(f"/api/genie-one-eval{path}", headers=headers, **kwargs)

    def post(self, path, headers=ADMIN, **kwargs):
        return self.client.post(f"/api/genie-one-eval{path}", headers=headers, **kwargs)


@pytest.fixture
def g1e(monkeypatch) -> Rig:
    """Flag on, fully configured, every grant ok, an empty fake warehouse."""
    import importlib

    from backend.routers.genie_one_eval import router
    from backend.services import genie_one_eval_answers_as as answers_as
    from backend.services import genie_one_eval_grants as grants
    from backend.services import genie_one_eval_schema as schema

    from backend.models import GroupCheck
    from backend.services import genie_one_eval_asking as asking

    for name, value in {
        "GENIE_ONE_EVAL_ENABLED": "true", "GENIE_ONE_EVAL_GROUP": "",
        "GSO_CATALOG": CATALOG, "G1E_SCHEMA": SCHEMA, "G1E_JOB_ID": str(JOB_ID),
        "SQL_WAREHOUSE_ID": WAREHOUSE,
        # Every run asks as a group. The rig's shared default role is "ask-group", and its check is a ready
        # fake below; the check's own rules are tested unpatched in backend/tests/test_h1c_a_asking_group.py.
        "G1E_DEFAULT_ASK_GROUP": "ask-group",
    }.items():
        monkeypatch.setenv(name, value)
    for name in ("DEV_ADMIN", "DEV_USER_EMAIL", "GSO_WAREHOUSE_ID", "DATABRICKS_CLIENT_ID",
                 "DATABRICKS_APP_NAME"):
        monkeypatch.delenv(name, raising=False)

    # MX-1 gap 4: every key creator (scope, benchmark, draft) reads the drafts' held keys. The rig's default draft store is
    # empty; a test that needs drafts replaces it (backend/tests/test_g1e_benchmarks.py's rig does).
    from backend.services import genie_one_eval_drafts as drafts_module

    async def _no_draft_keys(except_draft=None):
        return set()

    monkeypatch.setattr(drafts_module, "held_keys", _no_draft_keys)

    # Group lookups past the header never reach a workspace; a test that needs one
    # replaces these. Failing lookups mean no groups, so the caller is refused.
    def _no_lookup():
        raise RuntimeError("no identity lookup in the rig")

    monkeypatch.setattr(identity, "get_workspace_client", _no_lookup)
    monkeypatch.setattr(identity, "get_service_principal_client", _no_lookup)
    identity.clear_cache()
    # The volume's described files are cached per version of a file; each test lists its own volume.
    from backend.services import genie_one_eval_question_sets as question_sets_mod
    question_sets_mod.clear_described_cache()

    def _ready_group(name, *, person, ctx, app_can_act):
        return GroupCheck(name=name, group_id="1001", status="ready", member=True,
                          you_can_act="ok", app_can_act="unknown")

    monkeypatch.setattr(asking, "check_group", _ready_group)
    monkeypatch.setattr(asking, "production_context", lambda: asking.Context(
        find=lambda name: None, account_id=None, app_id=None, app_name=None, host=None))

    # Each test reads its own job runs' ends.
    from backend.services import genie_one_eval_run_end as run_end_module
    run_end_module.clear_memo()

    ws = FakeWorkspace()
    warehouse = FakeWarehouse()
    for module_name in _SP_MODULES:
        module = importlib.import_module(module_name)
        if hasattr(module, "get_service_principal_client"):
            monkeypatch.setattr(module, "get_service_principal_client", lambda: ws)
    monkeypatch.setattr("backend.services.genie_one_eval_jobs.get_databricks_host", lambda: HOST)
    monkeypatch.setattr(store, "execute", warehouse)
    monkeypatch.setattr(store, "_ensured_runs_tables", set())
    monkeypatch.setattr(store, "_ensured_tables", set())
    # This router-only app has no lifespan. Model a ready writer; startup and reader-only
    # cases exercise the real gate in test_g1e_writer_readiness.
    monkeypatch.setattr(schema, "_writers_ready", True)
    # The trace store row's probe writes a real trace through MLflow; the rig's is ok and reaches nothing.
    ws.trace_store = ("ok", None)
    monkeypatch.setattr(grants, "trace_store_check", lambda settings: ws.trace_store)
    grants.clear_cache()
    answers_as.clear_cache()
    _clear_read_caches()
    from backend.routers import genie_one_eval as router_module
    router_module.clear_act_as_memo()

    app = FastAPI()
    app.include_router(router)
    yield Rig(client=TestClient(app), ws=ws, warehouse=warehouse, monkeypatch=monkeypatch)
    grants.clear_cache()
    answers_as.clear_cache()
    identity.clear_cache()
    _clear_read_caches()


def _clear_read_caches() -> None:
    """The saved grades' and the run verdicts' caches start empty in every rig."""
    from backend.services import genie_one_eval_benchmarks as benchmarks
    from backend.services import genie_one_eval_cache as read_cache
    from backend.services import genie_one_eval_default_group as default_group
    from backend.services import genie_one_eval_live_ask as live
    from backend.services import genie_one_eval_trace_setting as trace_setting

    read_cache.clear_all()  # The list reads' per-caller caches start empty in every rig
    benchmarks.clear_saved_grades_cache()
    live.clear_verdict_cache()
    trace_setting.clear_cache()  # The trace table setting's read starts empty in every rig
    default_group.clear_cache()  # SU-1 (b): the default asking group's read starts empty in every rig


def seed_completed_run(warehouse: FakeWarehouse) -> None:
    """RUN_A: two questions, two repeats each; q13 passes, q05 isn't evaluable."""
    warehouse.create_runs_table()
    warehouse.create_job_tables()
    ref = f"{QS_DIR}/finance.yaml"
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=ref, question_set_version="e3b0" * 16,
        status="partial", phase="publish", triggered_by="admin@example.com", eval_identity="app",
        repeats=2, job_run_id=987654321, started_at="2026-10-29T10:00:00+00:00",
        finished_at="2026-10-29T10:09:30+00:00")
    warehouse.insert("questions", run_id=RUN_A, question_id="q13", kind="target",
                     question="Which route has the highest load factor?")
    warehouse.insert("questions", run_id=RUN_A, question_id="q05", kind="target",
                     question="How many departures did SEA have in 2025?")
    citation = {
        "kind": "query_result", "ref": "918374", "label": "Query Result",
        "url": f"{HOST}/one/chat/threads/00000000000000000000000000000025?o=1#embed-query_918374",
    }
    deep_link = f"{HOST}/one/chat/threads/00000000000000000000000000000025?o=1&utm_source=genie_chat_mcp"
    for repeat in (1, 2):
        warehouse.insert(
            "observations", run_id=RUN_A, question_id="q13", repeat=repeat, status="completed",
            created_at="2026-10-29T10:01:00+00:00", observation=json.dumps({
                "schema_version": 1, "run_id": RUN_A, "question_id": "q13", "repeat": repeat,
                "status": "completed", "error": None, "citations": [citation],
                "deep_link": deep_link, "future_key": "ignored"}))
    warehouse.insert(
        "observations", run_id=RUN_A, question_id="q05", repeat=1, status="error",
        created_at="2026-10-29T10:01:00+00:00", observation=json.dumps({
            "schema_version": 1, "run_id": RUN_A, "question_id": "q05", "repeat": 1,
            "status": "error", "citations": [], "deep_link": None,
            "error": {"code": "timeout", "message": "No final status", "retryable": True}}))
    warehouse.insert(
        "observations", run_id=RUN_A, question_id="q05", repeat=2, status="completed",
        created_at="2026-10-29T10:02:00+00:00", observation=json.dumps({
            "schema_version": 1, "status": "completed", "citations": [], "deep_link": deep_link}))
    for qid, outcome, reason, evidence in (
        ("q13", "pass", None, {"schema_version": 1, "inconsistent": False}),
        ("q05", "not_evaluable", "repeat_error", {"schema_version": 1, "inconsistent": True}),
    ):
        for check_id in ("rows_match", "citation_match"):
            warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id=check_id,
                             outcome=outcome, reason=reason, grader_kind="exact",
                             evidence_json=json.dumps(evidence))
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=1, check_id="rows_match",
                         outcome="fail", reason="per-repeat rows don't count", grader_kind="exact")


def strip_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()
