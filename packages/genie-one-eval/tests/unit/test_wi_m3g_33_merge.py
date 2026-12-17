"""One semantics record per table from every source, and conflicting definitions reported.
Hand-written fixtures only."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace

from genie_one_eval.contracts.scope import AgentSemantics, TableSemantics
from genie_one_eval.generate.semantics_merge import merge_table, normalised
from genie_one_eval.generate.semantics_read import read_plan_semantics
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

ORDERS = "cat.sales.orders"
COLUMNS = [{"name": "order_id", "type": "bigint"}, {"name": "amount", "type": "double"},
           {"name": "refund", "type": "double"}, {"name": "region", "type": "string"}]


def _table_columns():
    # These tests are about the owners' definitions, so the table's numeric columns (candidate measures, Inferred)
    # are left out: the record holds COUNT(*) and the definitions the merge takes.
    return [c for c in COLUMNS if c["type"] == "string" or c["name"] == "order_id"]


def _table() -> TableSemantics:
    return table_semantics(ORDERS, _table_columns())


def _src(kind, sid):
    return {"kind": kind, "id": sid}


def _agent(agent_id, *measures) -> AgentSemantics:
    return AgentSemantics.model_validate({
        "agent_id": agent_id, "filters": [], "dimensions": [], "join_edges": [], "commented_columns": [],
        "skipped": [], "measures": [{"asset_ref": ref, "name": name, "expr": expr,
                                     "source": _src("genie_snippet", f"{agent_id}/{sid}")}
                                    for ref, name, expr, sid in measures]})


def _with(table: TableSemantics, *measures) -> TableSemantics:
    extra = [{"name": n, "type": None, "expr": e, "source": _src(k, s)} for n, e, k, s in measures]
    return TableSemantics.model_validate({**table.model_dump(), "measures": [*table.model_dump()["measures"], *extra]})


def _names(record):
    return [(m.name, m.source.kind, m.source.id) for m in record.measures]


# --- 33.1 ------------------------------------------------------------------------------------------
def test_wi_m3g_33_1_an_agents_definition_joins_the_table_after_count_star_with_its_source():
    merged = merge_table(_table(), [_agent("a1", (ORDERS, "revenue", "SUM(orders.amount)", "m1"))])
    assert _names(merged) == [("COUNT(*)", "table_columns", ORDERS), ("revenue", "genie_snippet", "a1/m1")]
    assert merged.conflicts == []


def test_wi_m3g_33_1_a_definition_on_another_table_stays_off_this_one():
    merged = merge_table(_table(), [_agent("a1", ("cat.sales.other", "revenue", "SUM(other.amount)", "m1"))])
    assert _names(merged) == [("COUNT(*)", "table_columns", ORDERS)]


def test_wi_m3g_33_1_the_metric_views_catalog_outranks_a_snippet_and_a_snippet_outranks_columns():
    table = _with(_table(), ("revenue", "SUM(amount)", "metric_view", "cat.sales.mv"),
                  ("refunds", "SUM(refund)", "table_columns", ORDERS))
    merged = merge_table(table, [_agent("a1", (ORDERS, "Revenue", "SUM(orders.amount) * 2", "m1"),
                                        (ORDERS, "refunds", "SUM(orders.refund) * -1", "m2"))])
    assert _names(merged) == [("COUNT(*)", "table_columns", ORDERS), ("revenue", "metric_view", "cat.sales.mv"),
                              ("refunds", "genie_snippet", "a1/m2")]
    assert merged.conflicts == []


def test_wi_m3g_33_1_a_comment_never_defines_at_any_tier():
    table = _with(_table(), ("noted", "SUM(amount)", "comment", ORDERS))
    assert _names(merge_table(table)) == [("COUNT(*)", "table_columns", ORDERS)]


# --- 33.2 ------------------------------------------------------------------------------------------
def test_wi_m3g_33_2_two_owners_defining_a_measure_differently_give_no_definition_and_a_finding():
    merged = merge_table(_table(), [_agent("a1", (ORDERS, "revenue", "SUM(orders.amount)", "m1")),
                                    _agent("a2", (ORDERS, "revenue", "SUM(orders.amount) - SUM(orders.refund)", "m7"))])
    assert _names(merged) == [("COUNT(*)", "table_columns", ORDERS)]
    assert [c.model_dump() for c in merged.conflicts] == [{
        "code": "conflicting_definitions", "name": "revenue",
        "sources": [_src("genie_snippet", "a1/m1"), _src("genie_snippet", "a2/m7")],
        "owner_roles": ["agent_author", "agent_author"]}]
    dumped = merged.model_dump_json()
    assert "SUM(orders.amount) - SUM" not in dumped and dumped.count("SUM(") == 0


def test_wi_m3g_33_2_a_conflicted_measures_cells_fall_back_to_the_two_writers():
    merged = merge_table(_table(), [_agent("a1", (ORDERS, "revenue", "SUM(orders.amount)", "m1")),
                                    _agent("a2", (ORDERS, "revenue", "AVG(orders.amount)", "m2"))])
    sem = as_asset_semantics(merged)
    assert [f.name for f in sem.measures] == ["COUNT(*)"]
    assert not any(s.name == "amount" for s in merged.skipped)  # Amount is a candidate measure, never skipped


def test_wi_m3g_33_2_one_agent_defining_a_name_twice_differently_is_a_conflict_too():
    merged = merge_table(_table(), [_agent("a1", (ORDERS, "revenue", "SUM(orders.amount)", "m1"),
                                           (ORDERS, "REVENUE", "MAX(orders.amount)", "m2"))])
    assert [c.name for c in merged.conflicts] == ["revenue"] and len(merged.measures) == 1


# --- 33.3 ------------------------------------------------------------------------------------------
def test_wi_m3g_33_3_the_same_definition_from_two_sources_is_one_definition_with_both_sources():
    merged = merge_table(_table(), [_agent("a1", (ORDERS, "revenue", "SUM(orders.amount)", "m1")),
                                    _agent("a2", (ORDERS, "Revenue", "sum( `amount` )", "m4"))])
    (count, revenue) = merged.measures
    assert (revenue.name, revenue.source.id, [s.id for s in revenue.more_sources]) == ("revenue", "a1/m1", ["a2/m4"])
    assert merged.conflicts == [] and "more_sources" not in count.model_dump()


def test_wi_m3g_33_3_normalising_reads_names_and_keywords_without_case_and_drops_the_tables_own_qualifier():
    assert normalised("SUM(orders.amount)", ORDERS) == normalised("sum(`AMOUNT`)", ORDERS)
    assert normalised("SUM(sales.orders.amount)", ORDERS) == normalised("SUM(amount)", ORDERS)
    assert normalised("SUM(other.amount)", ORDERS) != normalised("SUM(amount)", ORDERS)
    assert normalised("COUNT_IF(region = 'EU')", ORDERS) != normalised("COUNT_IF(region = 'eu')", ORDERS)


def test_wi_m3g_33_records_with_nothing_to_merge_dump_as_before():
    assert merge_table(_table()).model_dump() == _table().model_dump()


# --- wiring: read_plan_semantics -------------------------------------------------------------------
def _column(name, type_text):
    return SimpleNamespace(name=name, type_text=type_text, comment=None, type_json=None)


def _space(sql):
    return json.dumps({"data_sources": {"tables": [{"identifier": ORDERS}]},
                       "instructions": {"sql_snippets": {"measures": [{"id": "m1", "alias": "revenue", "sql": [sql]}]}}})


class _Client:
    def __init__(self, spaces):
        info = SimpleNamespace(columns=[_column(c["name"], c["type"]) for c in COLUMNS], table_constraints=None)
        self.tables = SimpleNamespace(get=lambda full_name: info)
        self.genie = SimpleNamespace(get_space=self._space)
        self.spaces, self.asked = spaces, []

    def _space(self, space_id, include_serialized_space=False):
        self.asked.append((space_id, include_serialized_space))
        if space_id not in self.spaces:
            raise PermissionError("no")
        return SimpleNamespace(serialized_space=self.spaces[space_id])


def _resolution(*agents):
    asset = {"status": "ok", "read_as": "app_sp"}
    return {"assets": [{**asset, "ref": ORDERS, "kind": "table"},
                       *({**asset, "ref": a, "kind": "genie_agent", "read_as": "user"} for a in agents)]}


def test_wi_m3g_33_the_planners_semantics_carry_each_readable_agents_definitions():
    client = _Client({"a1": _space("SUM(orders.amount)")})
    (sem,) = read_plan_semantics(client, _resolution("a1"))
    assert [f.name for f in sem.measures] == ["COUNT(*)", "amount", "refund", "revenue"]  # Candidates, then the owner's
    assert dict(sem.sources)["revenue"].model_dump() == _src("genie_snippet", "a1/m1")
    assert client.asked == [("a1", True)]


def test_wi_m3g_33_an_agent_the_service_principal_cant_read_adds_nothing_and_logs_its_class_only(caplog):
    client = _Client({"a1": _space("SUM(orders.amount)")})
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.generate.semantics_read"):
        (sem,) = read_plan_semantics(client, _resolution("a1", "a2"))
    assert [f.name for f in sem.measures] == ["COUNT(*)", "amount", "refund", "revenue"]
    assert [r.getMessage() for r in caplog.records] == [
        "Genie One Eval semantics: an agent's definitions unread (PermissionError)"]


def test_wi_m3g_33_a_scope_with_no_agent_reads_no_space():
    client = _Client({})
    (sem,) = read_plan_semantics(client, _resolution())
    assert [f.name for f in sem.measures] == ["COUNT(*)", "amount", "refund"] and client.asked == []  # Candidates
