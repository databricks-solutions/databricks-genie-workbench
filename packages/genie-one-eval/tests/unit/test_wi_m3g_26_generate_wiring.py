"""The generate job reads the plan's semantics (``read_plan_semantics``), shipped with the plan
wiring so no deploy leaves a planned table cell that Generate can't build.

- A metric-view-only scope is untouched: the default plan, the plan from a brief and the job's semantics are the same
  under the old reader (``read_semantics``) and the new one.
- End to end on the generate phase rig (test_wi_m3g_10_phases: the real store, phases, phrase gate and qualify; fake
  warehouse, ``tables.get`` and completers): a tables-only scope plans, its cells route through the two writers and
  ``table_lint``, and its qualified items' routes carry their definition source. A mixed scope generates both kinds.
"""

from __future__ import annotations

import copy
import json
import re
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.scope import SemanticSource
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.plan import default_plan, plan_from_brief
from genie_one_eval.generate.semantics_read import read_plan_semantics, read_semantics
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.store.sql import SqlResult

from . import test_wi_m3g_10_phases as p10
from .test_wi_m3g_08_gate_qualify import Model, answer, helper

MV, ORDERS = p10.MV, p10.ORDERS
ORDERS_COLUMNS = {"region": "STRING", "channel": "STRING", "order_date": "DATE", "amount": "DECIMAL(18,2)"}
TABLE_COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "n", "type_text": "BIGINT"}]
TABLE_ROWS = [["EMEA", "12"], ["APAC", "7"]]
TABLE_READ = re.compile(r"\bmain`?\.`?demo`?\.`?orders\b", re.IGNORECASE)


def orders_info():
    return SimpleNamespace(view_definition=None, comment="Orders, one row per order.", table_constraints=None,
                           columns=[p10.column(n, t) for n, t in ORDERS_COLUMNS.items()])


def client(*, mv=True):
    return p10.client(infos={**({MV: p10.mv_info()} if mv else {}), ORDERS: orders_info()})


GROUP_SELECTED = re.compile(r"^\s*SELECT\s+`(\w+)`", re.IGNORECASE)
MEASURE_ALIAS = re.compile(r"COUNT\(\*\) AS `([^`]+)`")


class Warehouse(p10.Warehouse):
    """The rig's warehouse, which also answers any read of the orders table with one fixed result. GQ-5 D4 (scope
    1.47): the plan has no lookup now, so the read is a grouped aggregation; its columns are the ones the SELECT names
    (a count by channel answers as channel, and its measure as the alias route_sql v4 gives it), so degenerate_key can
    decide it."""

    def execute(self, sql, params=()):
        if TABLE_READ.search(sql) and not p10.VALUES_READ.fullmatch(sql) and not p10.ASSET_VALUES_READ.match(sql):
            self.reads.append(sql)
            group = GROUP_SELECTED.match(sql)
            columns = copy.deepcopy(TABLE_COLUMNS)
            if group:
                columns[0]["name"] = group.group(1)
            if (alias := MEASURE_ALIAS.search(sql)) is not None:  # the key names its measure as the plan does
                columns[1]["name"] = alias.group(1)
            return SqlResult(columns, copy.deepcopy(TABLE_ROWS))
        return super().execute(sql, params)


class Writer:
    """A route writer (``route_sql``) that writes the cell's own SELECT from the payload, as a model would."""

    def __init__(self, model):
        self.model, self.calls = model, []

    def __call__(self, prompt, payload):
        self.calls.append(copy.deepcopy(payload))
        assert prompt.id == "route_sql" and payload["kind"] == "table"
        select, group = [f"`{g}`" for g in payload["group_by"]], [f"`{g}`" for g in payload["group_by"]]
        if payload["time_grain"]:
            t = next((g for g in payload["group_by"] if g in payload["time_dimensions"]), None)
            t = t or payload["time_dimensions"][0]
            trunc = f"DATE_TRUNC('{payload['time_grain'].upper()}', `{t}`)"
            select = [s for s in select if s != f"`{t}`"] + [f"{trunc} AS `{t}`"]
            group = [g for g in group if g != f"`{t}`"] + [trunc]
        if payload["measure"] is not None:  # route_sql v4: the measure's column is aliased as the measure itself
            select.append(f"COUNT(*) AS `{payload['measure']}`")
        where = " AND ".join(_condition(f) for f in payload["filters"])
        sql = f"SELECT {', '.join(select)} FROM main.demo.orders"
        return sql + (f" WHERE {where}" if where else "") + (f" GROUP BY {', '.join(group)}" if group else "")


def _condition(f):
    quoted = [f"'{v}'" for v in f["values"]]
    if f["op"] == "between":
        return f"`{f['dimension']}` BETWEEN {quoted[0]} AND {quoted[1]}"
    return f"`{f['dimension']}` IN ({', '.join(quoted)})"


class RoundTrip:
    """The round trip's completer: one SELECT over the question's own asset."""

    def __init__(self, model):
        self.model, self.calls = model, []

    def __call__(self, prompt, payload):
        self.calls.append(copy.deepcopy(payload))
        if payload["asset"]["name"] == MV:
            return answer(sql=p10.RT_SQL)
        return answer(sql="SELECT region, COUNT(*) AS n FROM main.demo.orders GROUP BY region")


# Questions holding no digit, so none reads as a key's value to the phrase gate's leak check.
WORDS = ("alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet", "kilo", "lima",
         "mike", "november", "oscar", "papa", "quebec", "romeo", "sierra", "tango")
QUESTIONS = [answer(question=f"What was the business total for the {w} case by area?") for w in WORDS]


def completers():
    repair = helper()
    return rg.Completers(phrase=Model(p10.PHRASER, phrase_question=QUESTIONS),
                         writers=[Writer(p10.PHRASER), Writer(p10.OTHER)], round_trip=RoundTrip(p10.OTHER),
                         repair=repair, quality=repair)


def _asset(ref, kind):
    a = copy.deepcopy(p10.SCOPE["examples"]["resolved_asset"])
    a.update({"ref": ref, "kind": kind, "included_because": [{"via": "explicit", "ref": ref}]})
    if kind != "metric_view":
        a["certification"] = {"status": "none", "source": None}
    return a


def scope(w, *refs):
    """A scope row whose plan is the default plan made from ``read_plan_semantics``, as the backend makes it."""
    kinds = {MV: "metric_view", ORDERS: "table"}
    definition = p10.definition_doc(assets=[{"kind": kinds[r], "ref": r} for r in refs])
    resolution = p10.resolution_doc(assets=[_asset(r, kinds[r]) for r in refs])
    plan = default_plan(definition, resolution, read_plan_semantics(w, resolution), created_by="demo-user",
                        created_at="2026-11-04T10:00:00Z", plan_version=2).plan
    return p10.scope_row(definition=definition, resolution=resolution, plan=plan), plan


def generate(w, *refs):
    row, plan = scope(w, *refs)
    _, store = p10._store(row, warehouse=Warehouse(values={**p10.VALUES, "channel": ["Online", "Retail"]}))
    c = completers()
    return p10.through(p10.phases(w), p10._run(store, c), "qualify"), plan, c


def _source(run, q):
    return {o.cell_id: o for o in run.routes}[q.candidate.cell_id].definition_source


# --- 1. a metric-view-only scope: the same under the old reader and the new ----------------------------------
def test_wi_m3g_26_a_metric_view_scope_reads_the_same_semantics_from_both_readers():
    w, resolution = p10.client(), p10.resolution_doc()
    assert read_plan_semantics(w, resolution) == read_semantics(p10.client(), resolution)


def test_wi_m3g_26_a_metric_view_scope_gets_the_same_default_plan_and_brief_plan_from_both_readers():
    definition, resolution = p10.definition_doc(), p10.resolution_doc()
    kw = {"created_by": "demo-user", "created_at": "2026-11-04T10:00:00Z", "plan_version": 2}
    old, new = read_semantics(p10.client(), resolution), read_plan_semantics(p10.client(), resolution)
    assert default_plan(definition, resolution, new, **kw) == default_plan(definition, resolution, old, **kw)
    reply = json.dumps({"cells": [{"asset_ref": MV, "shape": "aggregation", "route_type": "metric_view",
                                   "measure": "net_revenue", "group_by": ["region"], "filters": [],
                                   "time_grain": None, "target_count": 5}], "rubric_items": []})
    sent_old, sent_new = Model("m", plan_brief=reply), Model("m", plan_brief=reply)
    brief_old = plan_from_brief("Revenue by region", definition, resolution, old, sent_old, **kw)
    brief_new = plan_from_brief("Revenue by region", definition, resolution, new, sent_new, **kw)
    assert brief_new == brief_old and sent_new.calls == sent_old.calls


def test_wi_m3g_26_a_metric_view_scope_generates_the_same_under_both_readers(monkeypatch):
    def run_with(reader):
        monkeypatch.setattr(rg, "read_plan_semantics", reader)
        _, store = p10._store()
        return p10.through(p10.phases(), p10._run(store, p10.completers()), "qualify")

    new, old = run_with(read_plan_semantics), run_with(read_semantics)
    assert new.semantics == old.semantics and set(new.semantics) == {MV}
    strip = lambda outcomes: [(o.cell_id, o.route, o.key, o.key_strength, o.excluded) for o in outcomes]
    assert strip(new.routes) == strip(old.routes)
    assert [(q.candidate, q.qualification) for q in new.qualified] == [(q.candidate, q.qualification)
                                                                      for q in old.qualified]


def test_wi_m3g_26_the_generate_job_reads_the_plans_semantics():
    assert rg.read_plan_semantics is read_plan_semantics


# --- 2. end to end with fakes ---------------------------------------------------------------------------------
def test_wi_m3g_26_a_tables_only_scope_generates_through_the_writers_and_table_lint(monkeypatch):
    linted = []
    real = rt.table_lint.lint
    monkeypatch.setattr(rt.table_lint, "lint", lambda sql, **kw: linted.append(sql) or real(sql, **kw))
    w = client(mv=False)
    run, plan, c = generate(w, ORDERS)
    table_cells = {x["cell_id"] for x in plan["cells"] if x["route_type"] == "table_sql" and x["target_count"]}
    assert table_cells and set(run.semantics) == {ORDERS} and run.semantics[ORDERS].kind == "table"
    routed = [o for o in run.routes if o.cell_id in table_cells]
    assert routed and all(o.excluded is None for o in routed), [o.excluded for o in routed]
    assert {o.key_strength for o in routed} == {"inferred"} and {o.route.kind for o in routed} == {
        "corroborated_sql"}
    # both writers, once per table cell, and once per turn of a follow_up cell routed on the table (benchmark 1.44)
    turns = sum(len(r.turns) for r in run.follow_ups.values())
    assert all(len(wr.calls) == len(routed) + turns for wr in c.writers)
    # Each writer's statement before it ran, then each round trip's before it ran (benchmark 1.12).
    round_trips = [p for p in c.round_trip.calls if p["asset"]["kind"] == "table"]
    assert linted and len(linted) == 2 * (len(routed) + turns) + len(round_trips) and round_trips
    # AC-WI-M3G-26.5, scope 1.29: the dimensions the semantics name, of type STRING (order_date is a DATE: never read)
    named = {f.name for f in run.semantics[ORDERS].dimensions if f.type.upper() == "STRING"}
    assert named == {"region", "channel"}
    assert {d for p in round_trips for d in p["asset"]["values"]} == named and all(
        p["asset"]["measures"] == [] for p in round_trips)
    qualified = [q for q in run.qualified if q.qualification.state == "qualified"]
    assert qualified, [(q.candidate.cell_id, q.qualification.state) for q in run.qualified]
    assert {_source(run, q) for q in qualified} == {SemanticSource(kind="table_columns", id=ORDERS)}
    assert {q.candidate.key_strength for q in qualified} == {"inferred"}


def test_wi_m3g_26_a_mixed_scope_generates_both_kinds():
    run, plan, _ = generate(client(), MV, ORDERS)
    assert {s.kind for s in run.semantics.values()} == {"metric_view", "table"}
    built = {x["cell_id"]: x["route_type"] for x in plan["cells"]
             if x["route_type"] in ("metric_view", "table_sql") and x["target_count"]}
    assert set(built.values()) == {"metric_view", "table_sql"}
    assert all(o.excluded is None for o in run.routes if o.cell_id in built), [o.excluded for o in run.routes]
    qualified = [q for q in run.qualified if q.qualification.state == "qualified"]
    by_asset = {q.candidate.asset_ref: _source(run, q) for q in qualified}
    assert by_asset == {MV: SemanticSource(kind="metric_view", id=MV),
                        ORDERS: SemanticSource(kind="table_columns", id=ORDERS)}
    for ref, strength in ((MV, "certified"), (ORDERS, "inferred")):  # the metric view keeps its level
        assert {q.candidate.key_strength for q in qualified if q.candidate.asset_ref == ref} == {strength}


@pytest.mark.parametrize("reader", [read_semantics])
def test_wi_m3g_26_under_the_old_reader_a_table_cell_is_refused_at_the_plan_phase(monkeypatch, reader):
    """What the switch fixes: the metric-view reader leaves a planned table cell no semantics. The plan phase reads them
    live and refuses the run before any route, naming the table (review A P2-1: one read, one failure rule)."""
    from genie_one_eval.generate.plan import PlanRefused

    monkeypatch.setattr(rg, "read_plan_semantics", reader)
    with pytest.raises(PlanRefused) as e:
        generate(client(mv=False), ORDERS)
    assert (e.value.code, e.value.detail) == ("semantics_missing", ORDERS)
