"""WI-M3-20 AC-WI-M3-20.2 and WI-M3G-01 AC-WI-M3G-01.3: ensure_tables evolves an M2
schema to uc/genie_one_eval.yaml 1.16, additive only, and fails closed on any schema it can't read for
certain (lanes/contracts/requirements.md, R-01)."""

import re
from dataclasses import replace
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.score import Score
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS, RUNS, TABLES, VOLUMES, Col, DdlError
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlError, SqlResult

UC_CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "uc" / "genie_one_eval.yaml"
needs_contract = pytest.mark.skipif(not UC_CONTRACT.is_file(), reason="contract files are not in this checkout")
CAT, SCH = "main", "genie_one_eval"
SCHEMA = f"`{CAT}`.`{SCH}`"
M3_COLUMNS = {
    "runs": (
        "scope_id",
        "scope_version",
        "benchmark_version",
        "publication_required_version",
        "publication_id",
        "publication_meta_json",
    ),  # uc 1.84: publication reference columns appended last
    "observations": ("persona", "run_as", "turn"),  # uc 1.50: turn is appended last
}
M3_TABLES = ("personas", "memory_results", "scopes", "benchmark_items", "benchmark_decisions", "generate_runs")
# Every statement ensure_tables may issue, whole (an allow-list, not a deny-list).
ALLOWED = (
    re.compile(r"^CREATE SCHEMA IF NOT EXISTS `[^`]+`\.`[^`]+`$"),
    re.compile(r"^CREATE VOLUME IF NOT EXISTS `[^`]+`\.`[^`]+`\.`[^`]+` COMMENT '(?:[^'\\]|\\.)*'$"),
    re.compile(r"^CREATE TABLE IF NOT EXISTS `[^`]+`\.`[^`]+`\.`[^`]+` \(.*\) USING DELTA COMMENT '(?:[^'\\]|\\.)*'$",
               re.S),
    re.compile(r"^DESCRIBE TABLE `[^`]+`\.`[^`]+`\.`[^`]+`$"),
    re.compile(r"^ALTER TABLE `[^`]+`\.`[^`]+`\.`[^`]+` ADD COLUMNS \(.*\)$", re.S),
)
DESTRUCTIVE = re.compile(r"\b(DROP|RENAME|TRUNCATE|DELETE|REPLACE|OVERWRITE|ALTER\s+COLUMN|CHANGE\s+COLUMN|"
                         r"SET\s+TBLPROPERTIES|NOT\s+NULL)\b", re.I)


def _strip_literals(sql):
    return re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)


def _bad_statements(statements):
    """Statements outside the allow-list, or an ALTER that holds a destructive word or a NOT NULL."""
    out = []
    for sql in statements:
        if not any(p.match(sql) for p in ALLOWED):
            out.append(sql)
        elif sql.startswith("ALTER TABLE") and DESTRUCTIVE.search(_strip_literals(sql)):
            out.append(sql)
        elif sql.startswith("CREATE") and re.search(r"\b(DROP|RENAME|TRUNCATE|DELETE|REPLACE)\b", _strip_literals(sql),
                                                    re.I):
            out.append(sql)
    return out


def _m2_tables():
    """The tables an deploy left (uc 1.2 to 1.15): the six and tables, without the 1.16 columns."""
    out = []
    for t in TABLES[:6]:
        drop = M3_COLUMNS.get(t.name, ())
        out.append(replace(t, columns=tuple(c for c in t.columns if c.name not in drop)))
    return tuple(out)


def _m2_schema(engine=None):
    engine = engine or FakeSqlEngine()
    ensure_tables(engine, CAT, SCH, _m2_tables())
    m2 = Store(engine, CAT, SCH)
    m2.merge(next(t for t in _m2_tables() if t.name == "scores"),
             [{**Score(run_id="r1", question_id="q1", repeat=0, check_id="rows_match", outcome="pass").model_dump(),
               "evidence_json": "{}", "trace_id": None}])
    engine.statements.clear()
    return engine


def _sql(engine):
    return [s for s, _ in engine.statements]


def _contract_tables():
    return load_yaml(UC_CONTRACT)["tables"]


# --- the allow-list: ddl.py is uc 1.16, name for name -------------------------------------------
@needs_contract
def test_wi_m3g_01_ddl_tables_and_columns_are_the_uc_contract():
    contract = load_yaml(UC_CONTRACT)
    want = [(t["name"], tuple(t["primary_key"]), [(c["name"], c["type"], c["nullable"]) for c in t["columns"]])
            for t in contract["tables"]]
    have = [(t.name, t.primary_key, [(c.name, c.type, c.nullable) for c in t.columns]) for t in TABLES]
    assert have == want
    assert [name for name, _ in VOLUMES] == [v["name"] for v in contract["volumes"]]
    assert all(c.comment for t in TABLES for c in t.columns) and all(t.comment for t in TABLES)


# --- AC-02 and AC-07: from the schema ----------------------------------------------------------
@needs_contract
def test_wi_m3g_01_ensure_tables_m2_schema_gets_personas_memory_results_and_observation_columns():
    contract = {t["name"]: t for t in _contract_tables()}
    engine = _m2_schema()
    assert f"{SCHEMA}.`personas`" not in engine.tables

    added = ensure_tables(engine, CAT, SCH)

    assert added == ["runs.scope_id", "runs.scope_version", "runs.benchmark_version",
                     "runs.publication_required_version", "runs.publication_id", "runs.publication_meta_json",
                     "observations.persona", "observations.run_as", "observations.turn"]
    for name in ("personas", "memory_results"):
        assert [(c.name, c.type, c.nullable) for c in engine.table(name).columns] == [
            (c["name"], c["type"], c["nullable"]) for c in contract[name]["columns"]]
    obs = engine.table("observations").columns
    assert [(c.name, c.nullable) for c in obs[-3:]] == [("persona", True), ("run_as", True), ("turn", True)]  # appended, nullable
    assert [c.name for c in obs] == [c["name"] for c in contract["observations"]["columns"]]
    # the row is kept as it was
    assert [(r["check_id"], r["outcome"]) for r in engine.table("scores").rows] == [("rows_match", "pass")]
    assert _bad_statements(_sql(engine)) == []


@needs_contract
def test_wi_m3g_01_ensure_tables_creates_m3g_tables_and_appends_runs_columns():
    contract = {t["name"]: t for t in _contract_tables()}
    engine = _m2_schema()
    ensure_tables(engine, CAT, SCH)
    for name in ("scopes", "benchmark_items", "benchmark_decisions", "generate_runs"):
        assert [(c.name, c.type, c.nullable) for c in engine.table(name).columns] == [
            (c["name"], c["type"], c["nullable"]) for c in contract[name]["columns"]]
    runs = engine.table("runs").columns
    assert [(c.name, c.type, c.nullable) for c in runs[-6:]] == [
        ("scope_id", "STRING", True), ("scope_version", "INT", True), ("benchmark_version", "INT", True),
        ("publication_required_version", "INT", True), ("publication_id", "STRING", True),
        ("publication_meta_json", "STRING", True)]
    alters = [s for s in _sql(engine) if s.startswith("ALTER")]
    assert len(alters) == 2 and all("NOT NULL" not in s for s in alters)
    assert _bad_statements(_sql(engine)) == []


class _Recorder(FakeSqlEngine):
    """Records every statement; one outside the allow-list is kept and never run, so the test sees it
    instead of the fake's own refusal."""

    checking = False

    def execute(self, sql, params=()):
        if _bad_statements([sql.strip()]):
            self.statements.append((sql.strip(), list(params)))
            if self.checking:
                raise AssertionError(f"statement outside the DDL allow-list: {sql}")
            return SqlResult()
        return super().execute(sql, params)


@pytest.mark.parametrize("start", ["empty", "m2"])
def test_wi_m3g_01_ensure_tables_issues_no_destructive_statement(start):
    engine = _Recorder() if start == "empty" else _m2_schema(_Recorder())
    engine.checking = True  # exclude fixture setup; judge SQL before the readback can fail
    ensure_tables(engine, CAT, SCH)
    ensure_tables(engine, CAT, SCH)
    assert _bad_statements(_sql(engine)) == []
    assert {t for t in M3_TABLES} <= {full.split(".")[-1].strip("`") for full in engine.tables}


def test_wi_m3g_01_ensure_tables_second_run_issues_no_alter():
    engine = _m2_schema()
    ensure_tables(engine, CAT, SCH)
    after_first, count = engine.snapshot(), len(engine.statements)

    assert ensure_tables(engine, CAT, SCH) == []
    second = _sql(engine)[count:]
    assert engine.snapshot() == after_first
    assert not [s for s in second if not s.startswith(("CREATE SCHEMA IF NOT EXISTS", "CREATE VOLUME IF NOT EXISTS",
                                                       "CREATE TABLE IF NOT EXISTS", "DESCRIBE TABLE"))]


# --- R-01: what the schema says back --------------------------------------------------------------
class _Describe(FakeSqlEngine):
    """A fake whose DESCRIBE of one table answers ``answer`` (a SqlResult, an exception, or a callable)."""

    def __init__(self, table, answer):
        super().__init__()
        self.target, self.answer = f"DESCRIBE TABLE {SCHEMA}.`{table}`", answer

    def execute(self, sql, params=()):
        if self.answer is not None and sql.strip() == self.target:
            self.statements.append((sql.strip(), list(params)))
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer
        return super().execute(sql, params)


def _describe(*rows, incomplete=None):
    return SqlResult([{"name": "col_name"}, {"name": "data_type"}, {"name": "comment"}], [list(r) for r in rows],
                     incomplete)


def _run_after(engine, table):
    """Statements issued after the failing table's DESCRIBE, and every ALTER of the run: a refused run
    alters no table, not even one checked before it."""
    sql = _sql(engine)
    return sql[sql.index(f"DESCRIBE TABLE {SCHEMA}.`{table}`") + 1:] + [s for s in sql if s.startswith("ALTER")]


def _refused(engine) -> DdlError:
    """ensure_tables refuses with DdlError: any other exception is a failed check, not a pass."""
    with pytest.raises(Exception) as err:
        ensure_tables(engine, CAT, SCH)
    assert isinstance(err.value, DdlError), f"{type(err.value).__name__}, not DdlError"
    return err.value


def test_wi_m3g_01_describe_error_fails_closed():
    engine = _m2_schema(_Describe("observations", None))
    engine.answer = SqlError("PERMISSION_DENIED")
    with pytest.raises(SqlError):
        ensure_tables(engine, CAT, SCH)
    assert _run_after(engine, "observations") == []
    assert "persona" not in engine.table("observations").names()


@pytest.mark.parametrize("rows, message", [
    ((("run_id", "string", ""), ("question_id", None, "")), "observations`.question_id: type unknown"),
    ((("run_id", "string", ""), ("question_id", "  ", "")), "observations`.question_id: type unknown"),
    ((("run_id", "string", ""), ("RUN_ID", "string", "")), "observations`.RUN_ID: listed twice"),
])
def test_wi_m3g_01_describe_untyped_or_duplicate_column_is_refused(rows, message):
    engine = _m2_schema(_Describe("observations", None))
    engine.answer = _describe(*rows)
    assert str(_refused(engine)).endswith(message)
    assert _run_after(engine, "observations") == []


def test_wi_m3g_01_describe_incomplete_is_refused():
    engine = _m2_schema(_Describe("runs", None))
    engine.answer = _describe(*((c.name, c.type, "") for c in RUNS.columns), incomplete="truncated")
    assert str(_refused(engine)).endswith("runs`: describe incomplete")
    assert _run_after(engine, "runs") == []


@pytest.mark.parametrize("rows", [(), (("", "", ""),), (("# Partition Information", "", ""),)])
def test_wi_m3g_01_describe_empty_is_refused(rows):
    engine = _m2_schema(_Describe("runs", None))
    engine.answer = _describe(*rows)
    assert str(_refused(engine)).endswith("runs`: describe empty")
    assert _run_after(engine, "runs") == []  # never "every column is missing"


@pytest.mark.parametrize("table, column, have", [("runs", "repeats", "BIGINT"), ("observations", "repeat", "STRING"),
                                                 ("runs", "started_at", "DATE")])
def test_wi_m3g_01_existing_column_of_another_type_is_refused_naming_it(table, column, have):
    engine = FakeSqlEngine()
    tables = tuple(replace(t, columns=tuple(replace(c, type=have) if c.name == column else c for c in t.columns))
                   if t.name == table else t for t in _m2_tables())
    ensure_tables(engine, CAT, SCH, tables)
    before = engine.snapshot()
    engine.statements.clear()
    want = next(c.type for c in next(t for t in TABLES if t.name == table).columns if c.name == column)
    assert str(_refused(engine)) == f"{table}.{column}: type {have} is not the contract's {want}"
    assert _run_after(engine, table) == []  # never altered or "fixed"
    assert engine.snapshot() == before


def test_wi_m3g_01_existing_column_type_is_compared_case_insensitively():
    # Delta's DESCRIBE writes data_type in lower case (string, int, bigint, timestamp, boolean, double).
    engine = _m2_schema()
    for t in engine.tables.values():
        for c in t.columns:
            c.type = c.type.lower()
    try:
        added = ensure_tables(engine, CAT, SCH)
    except DdlError as exc:
        raise AssertionError(f"a lower-case type was refused: {exc}") from None
    assert added[:1] == ["runs.scope_id"]


def test_wi_m3g_01_column_added_concurrently_fails_then_rerun_is_clean():
    class Racing(FakeSqlEngine):
        raced = False

        def execute(self, sql, params=()):
            # Another job appends observations.persona between this DESCRIBE and this ALTER.
            if sql.startswith(f"ALTER TABLE {SCHEMA}.`observations`") and not self.raced:
                self.raced = True
                super().execute(f"ALTER TABLE {SCHEMA}.`observations` ADD COLUMNS (`persona` STRING)")
            return super().execute(sql, params)

    engine = _m2_schema(Racing())
    with pytest.raises(SqlError, match="already exists"):
        ensure_tables(engine, CAT, SCH)
    assert "run_as" not in engine.table("observations").names()
    # The next run sees the other job's column and adds only what is still missing.
    assert ensure_tables(engine, CAT, SCH) == ["observations.run_as", "observations.turn"]  # uc 1.50: turn too
    third = len(engine.statements)
    assert ensure_tables(engine, CAT, SCH) == []
    assert not [s for s in _sql(engine)[third:] if s.startswith("ALTER")]


def test_wi_m3g_01_existing_extra_column_is_kept():
    engine = FakeSqlEngine()
    tables = tuple(replace(t, columns=t.columns + (Col("someone_elses", "STRING"),)) if t.name == "runs" else t
                   for t in _m2_tables())
    ensure_tables(engine, CAT, SCH, tables)
    ensure_tables(engine, CAT, SCH)
    names = engine.table("runs").names()
    assert "someone_elses" in names and names[-6:] == [
        "scope_id", "scope_version", "benchmark_version",
        "publication_required_version", "publication_id", "publication_meta_json"]
    assert _bad_statements(_sql(engine)) == []


def test_wi_m3g_01_m3_columns_are_appended_last_and_nullable():
    for table, names in M3_COLUMNS.items():
        cols = (RUNS if table == "runs" else OBSERVATIONS).columns
        assert tuple(c.name for c in cols[-len(names):]) == names
        assert all(c.nullable for c in cols[-len(names):])
