"""A table's semantics, read from its columns as the service principal (amended
2026-11-12 by the human; package/scope.yaml 1.5 ``table_semantics``). String and boolean columns are
dimensions, date and timestamp columns time dimensions, COUNT(*) a measure, key constraints join keys, and a numeric
column a measure only where an owner's definition names it, through the merge. A comment describes and never
defines. Each entry names its source; nothing unused is dropped silently."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml
from genie_one_eval.contracts import scope as sc
from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql
from genie_one_eval.generate.semantics_read import read_semantics, read_table_semantics
from genie_one_eval.generate.table_semantics import (
    COUNT_ALL,
    TableSemanticsError,
    table_semantics,
)
from hypothesis import given, settings
from hypothesis import strategies as st

SCOPE_YAML = Path(__file__).resolve().parents[4] / "contracts" / "package" / "scope.yaml"
REF = "main.demo.orders"


def col(name, type_, comment=None):
    return {"name": name, "type": type_, "comment": comment}


ORDERS = [
    col("order_id", "bigint"),
    col("region", "string"),
    col("is_refund", "boolean"),
    col("channel", "varchar(20)"),
    col("order_date", "date"),
    col("created_at", "timestamp"),
    col("amount", "decimal(18,2)", "Net amount in USD. [measure: sum]"),
    col("discount", "double", "The discount applied, summed by finance"),
    col("tags", "array<string>"),
]


def _names(entries):
    return [e.name for e in entries]


# --- AC-WI-M3G-26.1: the record ----------------------------------------------------------------------------
def test_wi_m3g_26_string_and_boolean_columns_are_dimensions_and_dates_time_dimensions():
    sem = table_semantics(REF, ORDERS)
    assert _names(sem.dimensions) == ["region", "is_refund", "channel", "order_date", "created_at"]
    assert sem.time_dimensions == ["order_date", "created_at"]
    assert {d.name: d.type for d in sem.dimensions}["channel"] == "varchar(20)"


def test_wi_m3g_26_count_star_is_always_the_first_measure():
    sem = table_semantics(REF, [col("region", "string")])
    assert [(m.name, m.type, m.expr) for m in sem.measures] == [(COUNT_ALL, "BIGINT", "COUNT(*)")]
    assert sem.measures[0].source == sc.SemanticSource(kind="table_columns", id=REF)


def test_wi_m3g_26_a_numeric_column_with_no_owner_definition_is_a_candidate_measure_and_an_identifier_never_is():
    # G4 (the lead's walk): a numeric column is a candidate measure, Inferred (SUM, or AVG for a rate); an identifier
    # column is never a measure or a dimension. The owner's definition is still what makes a measure Defined.
    sem = table_semantics(REF, ORDERS)
    assert [(m.name, m.expr) for m in sem.measures] == [(COUNT_ALL, "COUNT(*)"), ("amount", "SUM(amount)"),
                                                        ("discount", "SUM(discount)")]
    skipped = {s.name: s.reason for s in sem.skipped}
    assert skipped["order_id"] == "identifier"
    assert not {"order_id", "amount", "discount"} & set(_names(sem.dimensions))


@pytest.mark.parametrize("comment", ["[measure: sum]", "Net amount in USD. [measure: sum]", "SUM of the amount",
                                     "measure: avg", "[MEASURE: MAX]"])
def test_wi_m3g_26_a_comment_describes_and_never_defines_a_measure(comment):
    """Databricks has no convention for a measure in a comment, so none is read as one."""
    sem = table_semantics(REF, [col("x", "decimal(18,2)", comment), col("region", "string", comment)])
    assert _names(sem.measures) == [COUNT_ALL, "x"]  # X is an Inferred candidate from its type, never from the comment
    assert all(m.source.kind != "comment" for m in sem.measures)
    assert all(m.source.kind == "table_columns" for m in sem.measures)


def test_wi_m3g_26_the_record_lists_every_writable_column_for_the_lint():
    sem = table_semantics(REF, [*ORDERS, col("a`b", "string")])
    assert sem.columns == [c["name"] for c in ORDERS]


@pytest.mark.parametrize("type_", ["tinyint", "smallint", "int", "integer", "bigint", "long", "float", "real",
                                   "double", "decimal(10,2)", "DECIMAL(38, 0)", "numeric(5,1)", "dec(4,2)",
                                   "short", "byte"])
def test_wi_m3g_26_every_numeric_type_reads_as_numeric(type_):
    sem = table_semantics(REF, [col("x", type_)])  # A candidate measure (Inferred), never a dimension
    assert [(m.name, m.expr) for m in sem.measures[1:]] == [("x", "SUM(x)")] and sem.dimensions == [] and sem.skipped == []


@pytest.mark.parametrize("type_", ["timestamp_ntz", "TIMESTAMP", "Date"])
def test_wi_m3g_26_time_types_read_in_any_case(type_):
    assert table_semantics(REF, [col("t", type_)]).time_dimensions == ["t"]


@pytest.mark.parametrize("type_,reason", [
    ("array<string>", "unsupported_type"), ("map<string,int>", "unsupported_type"),
    ("struct<a:int>", "unsupported_type"), ("binary", "unsupported_type"), ("variant", "unsupported_type"),
    ("interval day", "unsupported_type"), (None, "no_type"), ("", "no_type"), (7, "no_type"),
])
def test_wi_m3g_26_a_column_of_another_type_is_skipped_with_its_reason(type_, reason):
    sem = table_semantics(REF, [col("region", "string"), col("x", type_)])
    assert [(s.name, s.reason) for s in sem.skipped] == [("x", reason)]
    assert _names(sem.dimensions) == ["region"]


@pytest.mark.parametrize("name", ["a`b", "line\nbreak", "", "   ", "x" * 256, None])
def test_wi_m3g_26_a_column_whose_name_cant_be_written_is_skipped_by_position(name):
    sem = table_semantics(REF, [col("region", "string"), col(name, "string")])
    assert [(s.name, s.reason) for s in sem.skipped] == [("col1", "bad_name")]
    assert _names(sem.dimensions) == ["region"]


def test_wi_m3g_26_a_column_named_count_star_is_reserved():
    sem = table_semantics(REF, [col("count(*)", "string"), col("region", "string")])
    assert [(s.name, s.reason) for s in sem.skipped] == [("count(*)", "name_reserved")]
    assert _names(sem.measures) == [COUNT_ALL] and _names(sem.dimensions) == ["region"]


def test_wi_m3g_26_every_entry_names_its_source():
    sem = table_semantics(REF, ORDERS, [
        {"kind": "primary", "name": "pk", "columns": ["order_id"], "parent_table": None, "parent_columns": []}])
    entries = [*sem.measures, *sem.dimensions, *sem.join_keys]
    assert entries and all(e.source.id == REF for e in entries)
    assert {e.source.kind for e in entries} == {"table_columns"}


# --- key constraints ---------------------------------------------------------------------------------------
def test_wi_m3g_26_key_constraints_are_recorded_as_join_keys():
    sem = table_semantics(REF, ORDERS, [
        {"kind": "primary", "name": "orders_pk", "columns": ["order_id"], "parent_table": None, "parent_columns": []},
        {"kind": "foreign", "name": "orders_region_fk", "columns": ["region"], "parent_table": "main.demo.regions",
         "parent_columns": ["region_code"]},
    ])
    assert [(k.kind, k.columns, k.parent_table, k.parent_columns) for k in sem.join_keys] == [
        ("primary", ["order_id"], None, []), ("foreign", ["region"], "main.demo.regions", ["region_code"])]
    assert all(k.source == sc.SemanticSource(kind="table_columns", id=REF) for k in sem.join_keys)


@pytest.mark.parametrize("constraint", [
    {"kind": "primary", "name": "pk", "columns": [], "parent_table": None, "parent_columns": []},
    {"kind": "primary", "name": "pk", "columns": ["no_such_column"], "parent_table": None, "parent_columns": []},
    {"kind": "foreign", "name": "fk", "columns": ["region"], "parent_table": "not a ref", "parent_columns": ["r"]},
    {"kind": "foreign", "name": "fk", "columns": ["region"], "parent_table": "main.demo.regions",
     "parent_columns": []},
    {"kind": "foreign", "name": "fk", "columns": ["region"], "parent_table": "main.demo.regions",
     "parent_columns": ["a`b"]},
    {"kind": "check", "name": "fk", "columns": ["region"], "parent_table": None, "parent_columns": []},
    {"kind": "primary", "name": "pk", "columns": "order_id", "parent_table": None, "parent_columns": []},
])
def test_wi_m3g_26_a_constraint_that_doesnt_read_whole_is_skipped_never_half_kept(constraint):
    sem = table_semantics(REF, ORDERS, [constraint])
    assert sem.join_keys == []
    assert [s for s in sem.skipped if s.reason == "bad_constraint"] == [sc.Skipped(name=constraint["name"],
                                                                                    reason="bad_constraint")]


# --- the record carries no values and no comment text ------------------------------------------------------
def test_wi_m3g_26_no_comment_text_lands_in_the_record():
    secret = "Revenue for ACME Corp, ask finance"
    sem = table_semantics(REF, [col("amount", "decimal(18,2)", secret), col("region", "string", secret)])
    dumped = json.dumps(sem.model_dump(mode="json"))
    assert "ACME" not in dumped and "finance" not in dumped


# --- a table that can't be read gives no record ------------------------------------------------------------
@pytest.mark.parametrize("columns", [None, [], "region", [{"name": "x"}], [col("a", "string"), col("A", "string")]])
def test_wi_m3g_26_columns_that_cant_be_read_raise_a_code_only(columns):
    with pytest.raises(TableSemanticsError) as e:
        table_semantics(REF, columns)
    assert e.value.args[0] in ("no_columns", "bad_column", "duplicate_name") and len(e.value.args) == 1


def test_wi_m3g_26_a_bad_ref_raises():
    with pytest.raises(TableSemanticsError) as e:
        table_semantics("orders", ORDERS)
    assert e.value.args == ("bad_asset_ref",)


# --- properties --------------------------------------------------------------------------------------------
TYPES = st.sampled_from(["string", "boolean", "date", "timestamp", "bigint", "double", "decimal(9,2)",
                         "array<int>", "binary", None])
COMMENTS = st.sampled_from([None, "", "[measure: sum]", "plain prose", "SUM of it"])
NAMES = st.text(alphabet="abcdefghij_", min_size=1, max_size=6)
COLUMNS = st.lists(st.tuples(NAMES, TYPES, COMMENTS), min_size=1, max_size=12,
                   unique_by=lambda c: c[0].casefold()).map(lambda cs: [col(*c) for c in cs])


@settings(max_examples=200, deadline=None)
@given(COLUMNS)
def test_wi_m3g_26_a_table_with_readable_columns_always_has_a_measure_and_accounts_for_every_column(columns):
    """Never semantics_missing for a readable table: COUNT(*) is always there. Every column is used once or
    skipped once, never both and never neither."""
    sem = table_semantics(REF, columns)
    assert sem.measures[0].expr == "COUNT(*)"  # COUNT(*) is always first (numeric candidates follow it)
    used = [m.name for m in sem.measures[1:]] + _names(sem.dimensions)
    skipped = [s.name for s in sem.skipped]
    assert sorted(used + skipped) == sorted(c["name"] for c in columns)
    assert set(sem.time_dimensions) <= set(_names(sem.dimensions))
    assert sem.columns == [c["name"] for c in columns]
    sc.TableSemantics.model_validate(sem.model_dump())  # the record is always the contract's shape


@settings(max_examples=100, deadline=None)
@given(COLUMNS, st.randoms(use_true_random=False))
def test_wi_m3g_26_permuting_the_columns_permutes_the_record_and_changes_nothing_else(columns, rnd):
    shuffled = list(columns)
    rnd.shuffle(shuffled)
    a, b = table_semantics(REF, columns), table_semantics(REF, shuffled)

    def as_sets(s):
        return ({(m.name, m.expr, m.source) for m in s.measures}, {(d.name, d.type) for d in s.dimensions},
                set(s.time_dimensions), {(k.name, k.reason) for k in s.skipped})

    assert as_sets(a) == as_sets(b)


# --- the contract -----------------------------------------------------------------------------------------
def test_wi_m3g_26_scope_1_5_holds_no_comment_definition():
    doc = load_yaml(SCOPE_YAML)
    assert "column_comment_definition" not in doc
    reasons = doc["table_semantics"]["properties"]["skipped"]["items"]["properties"]["reason"]["enum"]
    assert tuple(reasons) == sc.SKIP_REASONS and "comment_ambiguous" not in reasons


# --- the reader: tables.get as the service principal -------------------------------------------------------
def _column(name, type_text, comment=None):
    return SimpleNamespace(name=name, type_text=type_text, comment=comment, type_json=None)


def _resolution(*assets):
    return {"assets": [{"ref": r, "kind": k, "status": s} for r, k, s in assets]}


class FakeTables:
    def __init__(self, infos):
        self.infos, self.calls = infos, []

    def get(self, *, full_name):
        self.calls.append(full_name)
        info = self.infos[full_name]
        if isinstance(info, Exception):
            raise info
        return info


def _client(infos):
    return SimpleNamespace(tables=FakeTables(infos))


def test_wi_m3g_26_the_reader_reads_tables_and_views_as_the_sp_and_nothing_else():
    pk = SimpleNamespace(primary_key_constraint=SimpleNamespace(name="pk", child_columns=["order_id"]),
                         foreign_key_constraint=None, named_table_constraint=None)
    infos = {
        "main.demo.orders": SimpleNamespace(columns=[_column("order_id", "bigint"), _column("region", "string"),
                                                     _column("amount", "double", "[measure: sum]")],
                                            table_constraints=[pk]),
        "main.demo.v_orders": SimpleNamespace(columns=[_column("region", "string")], table_constraints=None),
    }
    sp = _client(infos)
    out = read_table_semantics(sp, _resolution(
        ("main.demo.orders", "table", "ok"), ("main.demo.v_orders", "view", "ok"),
        ("main.demo.mv_revenue", "metric_view", "ok"), ("f" * 32, "genie_agent", "ok"),
        ("main.demo.hidden", "table", "no_metadata_access")))
    assert sp.tables.calls == ["main.demo.orders", "main.demo.v_orders"]
    assert [s.asset_ref for s in out] == ["main.demo.orders", "main.demo.v_orders"]
    # the comment's marker defines nothing: amount is an Inferred candidate, never the comment's own measure
    assert [m.expr for m in out[0].measures] == ["COUNT(*)", "SUM(amount)"]
    assert all(m.source.kind == "table_columns" for m in out[0].measures)
    assert [(k.kind, k.columns) for k in out[0].join_keys] == [("primary", ["order_id"])]


def test_wi_m3g_26_the_reader_maps_a_foreign_key():
    fk = SimpleNamespace(primary_key_constraint=None, named_table_constraint=None,
                         foreign_key_constraint=SimpleNamespace(name="fk", child_columns=["region"],
                                                                parent_table="main.demo.regions",
                                                                parent_columns=["code"]))
    sp = _client({REF: SimpleNamespace(columns=[_column("region", "string")], table_constraints=[fk])})
    (sem,) = read_table_semantics(sp, _resolution((REF, "table", "ok")))
    assert [(k.kind, k.parent_table, k.parent_columns) for k in sem.join_keys] == [
        ("foreign", "main.demo.regions", ["code"])]


def test_wi_m3g_26_the_reader_skips_a_constraint_that_isnt_a_key_naming_it():
    named = SimpleNamespace(primary_key_constraint=None, foreign_key_constraint=None,
                            named_table_constraint=SimpleNamespace(name="a_check"))
    sp = _client({REF: SimpleNamespace(columns=[_column("region", "string")], table_constraints=[named])})
    (sem,) = read_table_semantics(sp, _resolution((REF, "table", "ok")))
    assert sem.join_keys == [] and sem.skipped == [sc.Skipped(name="a_check", reason="bad_constraint")]


@pytest.mark.parametrize("failure", [PermissionError("denied on main.demo.orders by someone@corp"),
                                     TimeoutError("slow"), RuntimeError("boom with text")])
def test_wi_m3g_26_an_unreadable_table_gives_no_record_and_logs_its_class_only(failure, caplog):
    sp = _client({REF: failure, "main.demo.ok": SimpleNamespace(columns=[_column("region", "string")],
                                                                table_constraints=None)})
    with caplog.at_level(logging.DEBUG, logger="genie_one_eval.generate.semantics_read"):
        out = read_table_semantics(sp, _resolution((REF, "table", "ok"), ("main.demo.ok", "table", "ok")))
    assert [s.asset_ref for s in out] == ["main.demo.ok"]
    text = caplog.text
    assert type(failure).__name__ in text and str(failure) not in text and REF not in text


@pytest.mark.parametrize("columns", [None, []])
def test_wi_m3g_26_a_table_with_no_columns_read_gives_no_record(columns):
    sp = _client({REF: SimpleNamespace(columns=columns, table_constraints=None)})
    assert read_table_semantics(sp, _resolution((REF, "table", "ok"))) == []


# --- until the plan wiring lands, a table record can't reach the metric-view builder ------------------------
def test_wi_m3g_26_read_semantics_still_reads_metric_views_only():
    sp = _client({REF: SimpleNamespace(columns=[_column("region", "string")], table_constraints=None,
                                       view_definition=None)})
    assert read_semantics(sp, _resolution((REF, "table", "ok"))) == []
    assert sp.tables.calls == []


def test_wi_m3g_26_the_metric_view_builder_refuses_a_table_record():
    with pytest.raises(MeasureSqlError) as e:
        measure_sql(table_semantics(REF, ORDERS), COUNT_ALL)
    assert e.value.args[0] == "bad_semantics"
