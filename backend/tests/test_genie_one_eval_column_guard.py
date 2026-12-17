"""Guard: every column the app's Genie One Eval SQL names on an eval table is one that
``genie_one_eval.store.ddl.TABLES`` defines for that table.

Method: the store's and the scorecard's readers and writers are called, with the warehouse stubbed
at ``store.execute`` (the one seam every app statement goes through), so the SQL they really build is
recorded. Each recorded statement is parsed with sqlglot (databricks dialect) and every column
reference is resolved against the DDL: qualified references against the table their alias names,
unqualified ones against the eval tables the statement reads or writes. A column the DDL doesn't
define turns the guard red. The plant tests below show it does.
"""

from __future__ import annotations

import inspect
import re

import pytest
import sqlglot
from genie_one_eval.store import ddl
from sqlglot import exp

from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

SETTINGS = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                        warehouse_id="wh")
EVAL_COLUMNS: dict[str, set[str]] = {t.name: {c.name.lower() for c in t.columns} for t in ddl.TABLES}


def violations(sql: str) -> list[str]:
    """Every eval-table column the statement names that the DDL doesn't define, as ``table.column``."""
    stmt = sqlglot.parse_one(sql, read="databricks")
    found: list[str] = []
    referenced: set[str] = set()
    sources: dict[str, set[str | None]] = {}  # alias or table name -> the eval tables it can mean

    for table in stmt.find_all(exp.Table):
        name = table.name.lower()
        eval_name = name if name in EVAL_COLUMNS else None
        if eval_name:
            referenced.add(eval_name)
        sources.setdefault(table.alias_or_name.lower(), set()).add(eval_name)

    if isinstance(stmt, exp.Insert) and isinstance(stmt.this, exp.Schema):
        target = stmt.this.this.name.lower()
        for ident in stmt.this.expressions:
            if target in EVAL_COLUMNS and ident.name.lower() not in EVAL_COLUMNS[target]:
                found.append(f"{target}.{ident.name}")

    names_defined_here = {a.alias.lower() for a in stmt.find_all(exp.Alias)}
    names_defined_here |= {c.alias.lower() for c in stmt.find_all(exp.CTE)}
    union = set().union(*(EVAL_COLUMNS[n] for n in referenced)) if referenced else set()

    for column in stmt.find_all(exp.Column):
        name = column.name.lower()
        if name == "*" or isinstance(column.this, exp.Star):  # v.* names every column of v, which the DDL defines
            continue
        if column.table:
            candidates = sources.get(column.table.lower(), set())
            tables = {t for t in candidates if t}
            if tables and not any(name in EVAL_COLUMNS[t] for t in tables):
                found.append(f"{'|'.join(sorted(tables))}.{column.name}")
        elif referenced and name not in names_defined_here and name not in union:
            found.append(f"?{'|'.join(sorted(referenced))}.{column.name}")
    return sorted(set(found))


# ── the app's statements ─────────────────────────────────────────────────────

def _argument(annotation: str):
    ann = str(annotation)
    if "EvalSettings" in ann:
        return SETTINGS
    if ann.startswith("list") or "list[" in ann:
        return ["r1"]
    if ann.startswith("dict") or "dict[" in ann:
        return {"run_id": "r1"}  # a row: its keys are the columns the writer names, so keep it to one
    if ann == "int":
        return 1
    if ann == "bool":
        return False
    return "r1"


def _call_readers(module, monkeypatch) -> list[str]:
    """Call each function of ``module`` that takes ``settings`` first, record every statement it sends."""
    from backend.services import auth

    recorded: list[str] = []

    def record(settings, sql, params=None):
        recorded.append(sql)
        return []

    def no_sdk(*args, **kwargs):
        raise RuntimeError("no Databricks client in this test")

    monkeypatch.setattr(store, "execute", record)
    monkeypatch.setattr(store.time, "sleep", lambda seconds: None)  # no polling waits while the readers run
    monkeypatch.setattr(auth, "get_service_principal_client", no_sdk)
    monkeypatch.setattr(auth, "get_workspace_client", no_sdk)
    for name, fn in inspect.getmembers(module, inspect.isfunction):
        if fn.__module__ != module.__name__ or inspect.iscoroutinefunction(fn):
            continue
        params = list(inspect.signature(fn).parameters.values())
        if not params or params[0].name != "settings":
            continue
        kwargs = {p.name: _argument(p.annotation) for p in params[1:] if p.default is inspect.Parameter.empty}
        try:
            fn(SETTINGS, **kwargs)
        except Exception:  # a reader that needs more than the stub gives is skipped; the others still count
            continue
    return recorded


@pytest.fixture(scope="module")
def app_statements():
    mp = pytest.MonkeyPatch()
    try:
        statements = _call_readers(store, mp) + _call_readers(scorecard, mp)
    finally:
        mp.undo()
    return statements


def test_the_app_names_only_columns_the_ddl_defines(app_statements):
    unparsed = []
    found: dict[str, list[str]] = {}
    for sql in app_statements:
        try:
            v = violations(sql)
        except sqlglot.errors.ParseError:
            unparsed.append(sql[:120])
            continue
        if v:
            found[sql[:160]] = v
    assert not unparsed, f"statements the guard could not parse: {unparsed[:5]}"
    assert not found, f"columns the DDL doesn't define: {found}"


def test_the_capture_covers_the_tables_the_persona_outage_was_about(app_statements):
    # The guard is only as good as its capture: the reads that failed on 689aee521 must be in it.
    tables: set[str] = set()
    for sql in app_statements:
        tables |= {t.name.lower() for t in sqlglot.parse_one(sql, read="databricks").find_all(exp.Table)}
    assert len(app_statements) >= 30
    assert {"runs", "scores", "diagnoses", "observations", "questions"} <= tables
    # The outage's columns: the reads that name persona on scores and diagnoses are in the capture.
    assert any("persona" in s and re.search(r"\.scores\b", s) for s in app_statements)
    assert any("persona" in s and re.search(r"\.diagnoses\b", s) for s in app_statements)


# ── the plants: the guard is red on a column the DDL doesn't define ─────────

def test_plant_a_reader_naming_persona_on_a_table_whose_ddl_lacks_it_is_red():
    assert violations("SELECT run_id, persona FROM `main`.`genie_one_eval`.`runs` WHERE run_id = :r") == [
        "?runs.persona"]


def test_plant_a_qualified_column_the_ddl_lacks_is_red():
    assert violations("SELECT d.nope FROM `main`.`genie_one_eval`.`diagnoses` d") == ["diagnoses.nope"]


def test_plant_an_order_by_column_the_ddl_lacks_is_red():
    sql = "SELECT r.run_id FROM `main`.`genie_one_eval`.`runs` r ORDER BY r.persona"
    assert violations(sql) == ["runs.persona"]


def test_a_defined_column_on_the_table_it_lives_on_is_green():
    assert violations("SELECT s.persona, s.trace_id FROM `main`.`genie_one_eval`.`scores` s") == []
    assert violations("SELECT persona FROM `main`.`genie_one_eval`.`diagnoses`") == []
