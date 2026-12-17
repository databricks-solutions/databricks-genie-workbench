"""TS-1 (uc 1.74 app_settings): the trace table is a setting with one home. The engine, the backend
and Setup read it through genie_one_eval.app_settings (the newest row per key); the job's grade reads it when it runs
and records what it read (runs.config_json.preflight.trace_table); a cleared setting turns the trace path off. The view
template has one home here, shared by the installer and the app. Synthetic names only."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from genie_one_eval import app_settings as app
from genie_one_eval import pipeline
from genie_one_eval.store.sql import SqlError, SqlResult

T0 = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)


def _row(value, reads, at, source="app"):
    return {"setting_key": app.TRACE_TABLE, "value": value, "reads": reads, "source": source, "set_by": "admin@example.com",
            "set_at": at}


class Executor:
    """The job's SQL executor over a list of app_settings rows (the newest-row query only)."""

    def __init__(self, rows=None, missing=False):
        self.rows, self.missing, self.statements = rows or [], missing, []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if self.missing:
            raise SqlError("FAILED: [TABLE_OR_VIEW_NOT_FOUND] app_settings")
        key = next(p.value for p in params if p.name == "setting_key")
        mine = [r for r in self.rows if r["setting_key"] == key]
        newest = sorted(mine, key=lambda r: r["set_at"])[-1:] if mine else []
        return SqlResult(columns=[{"name": c} for c in app.COLUMNS], rows=[[r[c] for c in app.COLUMNS] for r in newest])


def test_ts1_the_newest_row_is_the_setting_and_a_cleared_row_is_off():
    rows = [_row("main.demo.old_spans", "main.genie_one_eval.g1e_genie_one_trace", T0),
            _row("main.demo.trace_spans", "main.genie_one_eval.g1e_genie_one_trace", T0 + timedelta(minutes=5))]
    assert app.newest(rows)["value"] == "main.demo.trace_spans"
    cleared = [*rows, _row(None, None, T0 + timedelta(minutes=9))]
    assert app.newest(cleared)["reads"] is None
    assert app.newest([]) is None


def test_ts1_the_engine_reads_the_setting_through_the_one_rule():
    ex = Executor([_row("main.demo.trace_spans", "main.genie_one_eval.g1e_genie_one_trace", T0)])
    assert app.read_trace_table(ex, "main", "genie_one_eval") == "main.genie_one_eval.g1e_genie_one_trace"
    assert "app_settings" in ex.statements[0]
    assert app.read_trace_table(Executor(), "main", "genie_one_eval") is None  # no row: off
    assert app.read_trace_table(Executor(missing=True), "main", "genie_one_eval") is None  # no table yet: off


def test_ts1_save_then_the_next_runs_services_read_the_new_table_and_clear_turns_it_off():
    saved = Executor([_row("main.demo.trace_spans", "main.genie_one_eval.g1e_genie_one_trace", T0)])
    s = SimpleNamespace(store=SimpleNamespace(executor=saved), trace_reader=None, trace_table=None)
    pipeline.with_trace_setting(s, "main", "genie_one_eval")
    assert s.trace_table == "main.genie_one_eval.g1e_genie_one_trace"
    assert s.trace_reader is not None and s.trace_reader.table_name == "main.genie_one_eval.g1e_genie_one_trace"

    cleared = Executor([_row("main.demo.trace_spans", "main.genie_one_eval.g1e_genie_one_trace", T0),
                        _row(None, None, T0 + timedelta(minutes=1))])
    s = SimpleNamespace(store=SimpleNamespace(executor=cleared), trace_reader=None, trace_table=None)
    pipeline.with_trace_setting(s, "main", "genie_one_eval")
    assert (s.trace_table, s.trace_reader) == (None, None)  # off: the system-table fallback carries on


def test_ts1_grade_records_the_trace_table_it_read():
    stored = {"config_json": json.dumps({"schema_version": 1, "preflight": {"handoff_access": []}})}

    class Store:
        def get_run(self, run_id):
            return stored

        def update_run(self, run_id, **fields):
            stored.update(fields)

    s = SimpleNamespace(store=Store(), trace_table="main.genie_one_eval.g1e_genie_one_trace")
    pipeline._record_trace_table("run-1", s)
    preflight = json.loads(stored["config_json"])["preflight"]
    assert preflight == {"handoff_access": [], "trace_table": "main.genie_one_eval.g1e_genie_one_trace"}
    s.trace_table = None
    pipeline._record_trace_table("run-1", s)
    assert json.loads(stored["config_json"])["preflight"]["trace_table"] is None


def test_ts1_the_view_plan_has_one_home_and_reads_the_filtered_view_for_a_table():
    plan = app.trace_view_plan("main.demo.trace_spans", "main", "genie_one_eval", "app-sp-id", "admin@example.com")
    kinds = [kind for kind, _ in app.plan_statements(plan)]
    assert kinds == ["observations_select", "create_view", "use_catalog", "use_schema", "select_view"]
    assert plan.view == "`main`.`genie_one_eval`.`g1e_genie_one_trace`"
    assert app.reads_for("main.demo.trace_spans", "main", "genie_one_eval", is_view=False) == (
        "main.genie_one_eval.g1e_genie_one_trace")
    assert app.reads_for("main.demo.my_view", "main", "genie_one_eval", is_view=True) == "main.demo.my_view"
    assert app.reads_for(None, "main", "genie_one_eval", is_view=False) is None


def test_ts1_a_name_is_checked_for_its_shape():
    assert app.valid_name(" main.demo.trace_spans ") == "main.demo.trace_spans"
    assert app.valid_name("") is None and app.valid_name(None) is None
    for bad in ("main.demo", "main.demo.t; DROP", "a.b.c.d", "main.`demo`.t"):
        try:
            app.valid_name(bad)
        except ValueError:
            continue
        raise AssertionError(bad)


def test_ts1_the_table_is_in_the_engines_ddl_as_the_contract_says():
    from genie_one_eval.store.ddl import TABLES

    [table] = [t for t in TABLES if t.name == app.TABLE]
    assert [c.name for c in table.columns] == list(app.COLUMNS)
