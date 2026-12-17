"""A Genie Agent's owner definitions from its serialized space. Hand-written fixtures only."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from genie_one_eval.contracts.scope import AgentSemantics
from genie_one_eval.generate import agent_semantics as module
from genie_one_eval.generate.agent_semantics import agent_semantics
from genie_one_eval.generate.scope import agent_read

AGENT = "agent-one"
ORDERS, CUSTOMERS = "cat.sales.orders", "cat.sales.customers"
COLUMNS = {ORDERS: ["order_id", "customer_id", "amount", "refund", "order_date", "status"],
           CUSTOMERS: ["customer_id", "region", "credit"]}
TEXT = ("SENTINEL display", "SENTINEL synonym", "SENTINEL instruction", "SENTINEL comment", "SENTINEL description")


def _space(**instructions) -> dict:
    return {
        "version": 2,
        "data_sources": {"tables": [
            {"identifier": CUSTOMERS},
            {"identifier": ORDERS, "description": ["SENTINEL description"], "column_configs": [
                {"column_name": "amount", "description": ["SENTINEL description"]},
                {"column_name": "status", "enable_entity_matching": True},
            ]},
        ]},
        "instructions": {
            "sql_snippets": {
                "measures": [{"id": "m1", "alias": "net_revenue", "sql": ["SUM(orders.amount) - SUM(orders.refund)"],
                              "display_name": "SENTINEL display", "synonyms": ["SENTINEL synonym"],
                              "instruction": ["SENTINEL instruction"], "comment": ["SENTINEL comment"]}],
                "expressions": [{"id": "e1", "alias": "order_year", "sql": ["YEAR(orders.order_date)"],
                                 "display_name": "SENTINEL display"}],
                "filters": [{"id": "f1", "sql": ["orders.amount >= 1000"], "display_name": "SENTINEL display",
                             "synonyms": ["SENTINEL synonym"]}],
            },
            "join_specs": [{"id": "j1", "left": {"identifier": ORDERS}, "right": {"identifier": CUSTOMERS},
                            "sql": ["`orders`.`customer_id` = `customers`.`customer_id`",
                                    "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"],
                            "instruction": ["SENTINEL instruction"]}],
            **instructions,
        },
        "benchmarks": {"questions": [{"id": "q1", "question": ["x"],
                                      "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}]},
    }


def _read(space, columns=COLUMNS) -> AgentSemantics:
    return agent_semantics(AGENT, json.dumps(space), columns)


def _with_measure(sql, **extra) -> dict:
    space = _space()
    space["instructions"]["sql_snippets"]["measures"] = [{"id": "m9", "sql": [sql], **extra}]
    return space


# --- 31.1 ------------------------------------------------------------------------------------------
def test_wi_m3g_31_1_each_snippet_becomes_its_definition_or_candidate_with_its_source():
    record = _read(_space())
    assert [m.model_dump() for m in record.measures] == [{
        "asset_ref": ORDERS, "name": "net_revenue", "expr": "SUM(orders.amount) - SUM(orders.refund)",
        "source": {"kind": "genie_snippet", "id": "agent-one/m1"}}]
    assert [d.model_dump() for d in record.dimensions] == [{
        "asset_ref": ORDERS, "name": "order_year", "expr": "YEAR(orders.order_date)",
        "source": {"kind": "genie_snippet", "id": "agent-one/e1"}}]
    assert [f.model_dump() for f in record.filters] == [{
        "asset_ref": ORDERS, "expr": "orders.amount >= 1000", "source": {"kind": "genie_snippet", "id": "agent-one/f1"}}]
    assert record.skipped == []


def test_wi_m3g_31_1_a_snippet_with_no_alias_is_named_by_its_id_never_its_display_name():
    record = _read(_with_measure("SUM(orders.amount)", display_name="SENTINEL display"))
    assert [(m.name, m.source.id) for m in record.measures] == [("m9", "agent-one/m9")]


def test_wi_m3g_31_1_an_unqualified_snippet_reads_the_one_table_of_a_one_table_space():
    space = _with_measure("SUM(amount)")
    space["data_sources"]["tables"] = [t for t in space["data_sources"]["tables"] if t["identifier"] == ORDERS]
    space["instructions"]["join_specs"] = []
    assert [(m.asset_ref, m.expr) for m in _read(space).measures] == [(ORDERS, "SUM(amount)")]


def test_wi_m3g_31_1_sql_lines_are_joined_as_written():
    record = _read(_space_lines())
    assert [m.expr for m in record.measures] == ["SUM(orders.amount)\n- SUM(orders.refund)"]


def _space_lines() -> dict:
    space = _space()
    space["instructions"]["sql_snippets"]["measures"] = [{"id": "m9", "sql": ["SUM(orders.amount)\n",
                                                                               "- SUM(orders.refund)"]}]
    return space


@pytest.mark.parametrize(("entry", "name_of_result"), [
    ({"id": "m`x\nY", "sql": ["SUM(orders.amount)"]}, "bad_entry"),  # an id no field name can carry (review C P2-1)
    ({"id": "m9", "alias": "COUNT(*)", "sql": ["SUM(orders.amount)"]}, "bad_entry"),  # the table's own COUNT(*)
    ({"id": "count(*)", "sql": ["SUM(orders.amount)"]}, "bad_entry"),  # an id that casefolds to COUNT(*)
])
def test_wi_m3g_31_1_a_snippet_whose_name_isnt_a_field_name_or_is_count_star_is_skipped(entry, name_of_result):
    space = _space()
    space["instructions"]["sql_snippets"]["measures"] = [entry]
    record = _read(space)
    assert record.measures == []
    assert [s.reason for s in record.skipped] == [name_of_result]


def test_wi_m3g_31_1_a_valid_alias_names_a_snippet_whose_id_is_not_a_field_name():
    space = _space()
    space["instructions"]["sql_snippets"]["measures"] = [{"id": "m`x", "alias": "Net Revenue (USD)",
                                                          "sql": ["SUM(orders.amount)"]}]
    assert [(m.name, m.source.id) for m in _read(space).measures] == [("Net Revenue (USD)", "agent-one/m`x")]


# --- 31.2 ------------------------------------------------------------------------------------------
@pytest.mark.parametrize(("sql", "reason"), [
    ("SUM(orders.amount) + SUM(customers.credit)", "not_one_table"),
    ("SUM(amount)", "not_one_table"),  # no qualifier, and the space has two tables
    ("SUM(other.amount)", "not_one_table"),
    ("SUM(o.amount)", "alias_qualified"),
    ("SUM(orders.discount)", "unknown_name"),
    ("SUM(my_udf(orders.amount))", "function_not_allowed"),
    ("MEASURE(orders.amount)", "function_not_allowed"),
    ("orders.amount", "wrong_kind"),
    ("SUM((SELECT orders.amount))", "not_an_expression"),
    ("SUM(orders.)", "not_an_expression"),
])
def test_wi_m3g_31_2_a_snippet_outside_the_rules_is_skipped_with_its_reason_never_defined(sql, reason):
    space = _with_measure(sql)
    space["instructions"]["join_specs"][0]["left"]["alias"] = "o"
    record = _read(space)
    assert record.measures == []
    assert [s.model_dump() for s in record.skipped] == [{"kind": "measure", "id": "m9", "reason": reason}]


def test_wi_m3g_31_2_a_table_whose_columns_werent_read_is_table_unread():
    record = _read(_space(), columns={CUSTOMERS: COLUMNS[CUSTOMERS]})
    assert record.measures == record.dimensions == record.filters == []
    assert {(s.kind, s.reason) for s in record.skipped} == {
        ("measure", "table_unread"), ("expression", "table_unread"), ("filter", "table_unread")}


@pytest.mark.parametrize(("kind", "sql"), [("expressions", "SUM(orders.amount)"), ("filters", "SUM(orders.amount) > 1")])
def test_wi_m3g_31_2_a_dimension_or_filter_with_an_aggregate_is_wrong_kind(kind, sql):
    space = _space()
    space["instructions"]["sql_snippets"][kind] = [{"id": "x1", "alias": "x", "sql": [sql]}]
    record = _read(space)
    assert (record.dimensions if kind == "expressions" else record.filters) == []
    assert [(s.id, s.reason) for s in record.skipped] == [("x1", "wrong_kind")]


@pytest.mark.parametrize(("entry", "reason"), [
    ({"alias": "x", "sql": ["SUM(orders.amount)"]}, "bad_entry"),
    ({"id": "m2", "sql": []}, "bad_entry"),
    ({"id": "m2", "sql": [7]}, "bad_entry"),
    ("not an object", "bad_entry"),
    ({"id": "m1", "sql": ["SUM(orders.refund)"]}, "duplicate_id"),
])
def test_wi_m3g_31_2_a_malformed_or_repeated_snippet_is_skipped(entry, reason):
    space = _space()
    space["instructions"]["sql_snippets"]["measures"].append(entry)
    record = _read(space)
    assert [m.source.id for m in record.measures] == ["agent-one/m1"]
    assert [s.reason for s in record.skipped] == [reason]


# --- 31.3 ------------------------------------------------------------------------------------------
def test_wi_m3g_31_3_a_join_spec_becomes_a_join_edge_with_its_source():
    assert [e.model_dump() for e in _read(_space()).join_edges] == [{
        "left_table": ORDERS, "right_table": CUSTOMERS, "left_columns": ["customer_id"],
        "right_columns": ["customer_id"], "source": {"kind": "genie_snippet", "id": "agent-one/j1"}}]


def test_wi_m3g_31_3_an_aliased_reversed_multi_column_condition_pairs_by_side():
    space = _space()
    space["instructions"]["join_specs"] = [{
        "id": "j2", "left": {"identifier": ORDERS, "alias": "o"}, "right": {"identifier": CUSTOMERS, "alias": "c"},
        "sql": ["`c`.`customer_id` = `o`.`customer_id` AND o.status = c.region", "--rt=x--"]}]
    (edge,) = _read(space).join_edges
    assert (edge.left_columns, edge.right_columns) == (["customer_id", "status"], ["customer_id", "region"])


@pytest.mark.parametrize("change", [
    {"sql": ["orders.customer_id > customers.customer_id"]},
    {"sql": ["orders.customer_id = customers.customer_id OR orders.status = customers.region"]},
    {"sql": ["orders.customer_id = orders.order_id"]},
    {"sql": []},
    {"right": {"identifier": "cat.sales.elsewhere"}},
    {"right": {"identifier": ORDERS}},
    {"left": "orders"},
])
def test_wi_m3g_31_3_a_join_spec_of_any_other_shape_is_bad_join(change):
    space = _space()
    space["instructions"]["join_specs"][0].update(change)
    record = _read(space)
    assert record.join_edges == []
    assert [s.model_dump() for s in record.skipped] == [{"kind": "join", "id": "j1", "reason": "bad_join"}]


def test_wi_m3g_31_3_only_the_join_evidence_read_reads_join_edges_and_no_planner_or_builder_does():
    """AC-WI-M3G-31.3, restated: an owner's join edge is join evidence for a cross cell, read by the one
    join-evidence read (semantics_read.read_join_inputs) and never by a planner or a route builder, so never a route."""
    src = Path(module.__file__).parent
    readers = sorted(p.name for p in src.rglob("*.py") if p.name != "agent_semantics.py" and "join_edges" in p.read_text())
    assert readers == ["semantics_read.py"]


# --- 31.4 ------------------------------------------------------------------------------------------
def test_wi_m3g_31_4_described_columns_count_as_comments_by_name_only():
    assert [c.model_dump() for c in _read(_space()).commented_columns] == [{"asset_ref": ORDERS, "columns": ["amount"]}]


def test_wi_m3g_31_4_no_display_name_synonym_instruction_comment_or_description_text_reaches_the_record():
    dumped = _read(_space()).model_dump_json()
    assert [t for t in TEXT if t in dumped] == []
    assert "SENTINEL" not in dumped


# --- 31.5 ------------------------------------------------------------------------------------------
def _broken(path, value):
    space = copy.deepcopy(_space())
    node = space
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    return json.dumps(space)


@pytest.mark.parametrize("serialized", [
    "not json", json.dumps([1]), None, json.dumps({"version": 2}),
    _broken(("data_sources",), []),
    _broken(("data_sources", "tables"), {}),
    _broken(("data_sources", "tables", 0, "identifier"), "orders"),
    _broken(("data_sources", "tables", 1, "column_configs"), "amount"),
    _broken(("instructions",), []),
    _broken(("instructions", "sql_snippets"), []),
    _broken(("instructions", "sql_snippets", "measures"), {}),
    _broken(("instructions", "join_specs"), {}),
])
def test_wi_m3g_31_5_a_space_outside_the_shape_is_space_unreadable_and_nothing_is_read_as_empty(serialized):
    record = agent_semantics(AGENT, serialized, COLUMNS)
    assert record.model_dump() == {
        "agent_id": AGENT, "measures": [], "filters": [], "dimensions": [], "join_edges": [],
        "commented_columns": [], "skipped": [{"kind": "space", "id": "", "reason": "space_unreadable"}]}


def test_wi_m3g_31_5_routes_and_benchmark_sql_are_read_as_today_when_the_snippets_dont_parse():
    serialized = _broken(("instructions", "sql_snippets"), [])
    assert agent_semantics(AGENT, serialized, COLUMNS).skipped[0].reason == "space_unreadable"
    read = agent_read(serialized, AGENT)  # scope 1.23: with its ID, its benchmark statements from the same document
    assert read == agent_read(json.dumps(_space()), AGENT)
    assert set(read.assets) == {("table", CUSTOMERS), ("table", ORDERS)}
    assert read.unread is None and len(read.curated.sources) + len(read.curated.refusals) == 1


def test_wi_m3g_31_5_the_engine_imports_nothing_from_auto_optimize():
    assert "genie_space_optimizer" not in Path(module.__file__).read_text()
