"""WI-M3G-03 W-05: a metric view's semantics from its YAML, failing closed on
malformed, partial and truncated YAML (lanes/semantics/requirements.md R-01)."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
import yaml

import genie_one_eval
from genie_one_eval.generate.semantics import (
    CODES,
    AssetSemantics,
    Field,
    SemanticsError,
    metric_view_semantics,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_03"
REVENUE = (FIXTURES / "mv_revenue.yaml").read_text()
TICKETS = (FIXTURES / "mv_tickets.yaml").read_text()
REF = "main.demo.mv_revenue"
TYPES = {"region": "STRING", "product_line": "STRING", "order_month": "TIMESTAMP", "order_date": "DATE",
         "net_revenue": "DECIMAL(18,2)", "order_count": "BIGINT"}


def _code(yaml_text: str, **kw) -> str:
    with pytest.raises(SemanticsError) as e:
        metric_view_semantics(kw.pop("ref", REF), yaml_text, **kw)
    assert len(e.value.args) == 1 and e.value.args[0] in CODES
    return e.value.args[0]


def test_wi_m3g_03_metric_view_yaml_lists_measures_dimensions_and_time_dimensions_with_types():
    s = metric_view_semantics(REF, REVENUE, column_types=TYPES)
    assert s == AssetSemantics(
        REF,
        measures=(Field("net_revenue", "DECIMAL(18,2)"), Field("order_count", "BIGINT")),
        dimensions=(Field("region", "STRING"), Field("product_line", "STRING"),
                    Field("order_month", "TIMESTAMP"), Field("order_date", "DATE")),
        time_dimensions=(Field("order_month", "TIMESTAMP"), Field("order_date", "DATE")),
        # JL-2 (benchmark 1.73): the measures' own expressions, the owner's definitions the quality judge reads
        exprs=(("net_revenue", "SUM(amount) - SUM(refund_amount)"), ("order_count", "COUNT(DISTINCT order_id)")),
    )
    assert set(s.time_dimensions) <= set(s.dimensions)


def test_wi_m3g_03_types_come_from_column_metadata_or_are_none():
    s = metric_view_semantics(REF, REVENUE)  # no metadata: every type None, DATE_TRUNC still a time dimension
    assert all(f.type is None for f in (*s.measures, *s.dimensions))
    assert [f.name for f in s.time_dimensions] == ["order_month"]
    t = metric_view_semantics("main.support.mv_tickets", TICKETS, column_types={"opened_on": "date"})
    assert [f.name for f in t.time_dimensions] == ["opened_on"]
    assert t.dimensions[0] == Field("priority", None)  # a name the metadata doesn't list
    assert metric_view_semantics("main.support.mv_tickets", TICKETS).time_dimensions == ()
    assert _code(REVENUE, column_types={"region": 1}) == "bad_column_types"


@pytest.mark.parametrize("text,code", [
    ("version: 1.1\nsource: [unclosed\n", "yaml_unparseable"),
    ("- a\n- b\n", "not_a_mapping"),
    ("plain words", "not_a_mapping"),
    ("version: 1.1\nversion: 0.1\nsource: s\n", "duplicate_key"),
    ("version: 9.9\nsource: s\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: []\n", "unsupported_version"),
    ("source: s\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: []\n", "unsupported_version"),
])
def test_wi_m3g_03_malformed_yaml_is_a_semantics_error_with_a_code_only(text, code):
    assert _code(text) == code


def test_wi_m3g_03_a_semantics_error_carries_no_source_text():
    secret = "SECRET_EXPR_42"
    for text in (f"version: 1.1\nsource: {secret}\nmeasures: [{{name: m, expr: '{secret}(' }}]\ndimensions: []\n",
                 f"version: 1.1\nsource: [{secret}\n"):
        with pytest.raises(SemanticsError) as e:
            metric_view_semantics(REF, text)
        assert secret not in repr(e.value.args) and e.value.__cause__ is None
        assert e.value.__suppress_context__ or e.value.__context__ is None


@pytest.mark.parametrize("text,code", [
    ("version: 1.1\nsource: s\ndimensions: []\n", "no_fields"),
    ("version: 1.1\nsource: s\n", "no_fields"),
    ("version: 1.1\nsource: s\nmeasures: {name: m}\ndimensions: []\n", "no_measures"),
    ("version: 1.1\nsource: s\nmeasures: []\nfields: {name: d}\n", "no_dimensions"),
    ("version: 1.1\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: []\n", "no_source"),
    ("version: 1.1\nsource: s\nmeasures: [{name: m}]\ndimensions: []\n", "bad_field"),
    ("version: 1.1\nsource: s\nmeasures: [{expr: COUNT(1)}]\ndimensions: []\n", "bad_field"),
    ("version: 1.1\nsource: s\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: [region]\n", "bad_field"),
])
def test_wi_m3g_03_partial_yaml_is_never_read_as_an_empty_list(text, code):
    assert _code(text) == code


@pytest.mark.parametrize("cut", [
    "    expr: SUM(amount",  # an open bracket
    "    expr: \"DATE_TRUNC('MONTH\"",  # an open quote inside the expr
    "    expr: ''",  # nothing left
])
def test_wi_m3g_03_truncated_yaml_is_a_semantics_error(cut):
    text = "version: 1.1\nsource: s\ndimensions: []\nmeasures:\n  - name: m\n" + cut + "\n"
    assert _code(text) == "bad_field"
    assert _code(REVENUE[: REVENUE.index("SUM(amount)") + 8]) in ("bad_field", "yaml_unparseable")


@pytest.mark.parametrize("text,code", [
    ("", "empty_yaml"),
    ("   \n", "empty_yaml"),
    ("version: 1.1\nsource: s\nmeasures: []\ndimensions: []\n", "no_fields"),
])
def test_wi_m3g_03_empty_yaml_or_no_fields_is_refused(text, code):
    assert _code(text) == code


def test_wi_m3g_03_stated_empty_dimensions_read_as_none():
    s = metric_view_semantics(REF, "version: 1.1\nsource: s\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: []\n")
    assert s.dimensions == () and s.time_dimensions == () and s.measures == (Field("m", None),)


@pytest.mark.parametrize("kw,text,code", [
    ({"ref": "demo.mv_revenue"}, REVENUE, "bad_asset_ref"),
    ({"ref": "main.demo.mv-revenue"}, REVENUE, "bad_asset_ref"),
    ({"ref": "main.demo.`x`"}, REVENUE, "bad_asset_ref"),
    ({}, "version: 1.1\nsource: s\nmeasures: [{name: 'm`) x', expr: COUNT(1)}]\ndimensions: []\n", "bad_name"),
    ({}, "version: 1.1\nsource: s\nmeasures: [{name: '   ', expr: COUNT(1)}]\ndimensions: []\n", "bad_name"),
    ({}, "version: 1.1\nsource: s\nmeasures: [{name: 7, expr: COUNT(1)}]\ndimensions: []\n", "bad_name"),
    ({}, "version: 1.1\nsource: s\nmeasures: [{name: m, expr: COUNT(1)}]\ndimensions: [{name: M, expr: m}]\n",
     "duplicate_name"),
])
def test_wi_m3g_03_bad_names_and_refs_are_refused(kw, text, code):
    assert _code(text, **kw) == code


# --- the lead's Q-09 ruling: display names, by a quoting rule ------------------------------------

REAL_NAMES = ("Defect Status", "Aircraft Age (Years)")  # from P-01's real view (slice 008 qualify lane)


def _view(dimension: str, measure: str = "Total Labor Cost") -> str:
    return yaml.safe_dump({"version": "1.1", "source": "c.s.t", "measures": [{"name": measure, "expr": "SUM(cost)"}],
                           "dimensions": [{"name": dimension, "expr": "status"}]})


@pytest.mark.parametrize("name", REAL_NAMES)
def test_wi_m3g_03_q09_a_real_display_name_is_read(name):
    s = metric_view_semantics(REF, _view(name))
    assert [f.name for f in s.dimensions] == [name] and [f.name for f in s.measures] == ["Total Labor Cost"]


@pytest.mark.parametrize("name", [
    "Defect `Status", "x` FROM t --",  # a back-quote would end the quoted name
    "Defect\nStatus", "Defect\rStatus",  # newlines
    "Defect\x00Status", "Defect\tStatus", "Defect​Status", "Defect‮Status",  # control and format (C*)
    "x" * 256,  # over 255 characters
    "",
])
def test_wi_m3g_03_q09_a_name_the_quoting_rule_refuses_refuses_the_view(name):
    with pytest.raises(SemanticsError) as e:
        metric_view_semantics(REF, _view(name))
    assert e.value.args == ("bad_name",)


def test_wi_m3g_03_q09_a_name_of_255_characters_is_read():  # the length rule's boundary
    assert metric_view_semantics(REF, _view("d" * 255)).dimensions[0].name == "d" * 255


# --- ADR-055: the catalog is the truth ------------------------------------------------------------

def catalog(*columns):
    """``semantics_read.catalog_columns``' shape: (name, type, role, expr)."""
    return [{"name": n, "type": t, "role": r, "expr": e} for n, t, r, e in columns]


REVENUE_CATALOG = catalog(
    ("region", "string", "dimension", "region"), ("product_line", "string", "dimension", "product_line"),
    ("order_month", "string", "dimension", "DATE_TRUNC('MONTH', order_ts)"), ("order_date", "date", "dimension", "d"),
    ("net_revenue", "decimal(18,2)", "measure", "SUM(amount)"), ("order_count", "bigint", "measure", "COUNT(1)"))


def test_wi_m3g_03_adr055_the_catalogs_roles_are_the_semantics_in_its_order_with_its_types():
    s = metric_view_semantics(REF, REVENUE, catalog=REVENUE_CATALOG)
    assert s == AssetSemantics(
        REF, measures=(Field("net_revenue", "decimal(18,2)"), Field("order_count", "bigint")),
        dimensions=(Field("region", "string"), Field("product_line", "string"), Field("order_month", "string"),
                    Field("order_date", "date")),
        time_dimensions=(Field("order_month", "string"), Field("order_date", "date")),  # DATE_TRUNC expr; date type
        counts_all=("order_count",),  # GQ-5 (scope 1.46): COUNT counts every row
        exprs=(("net_revenue", "SUM(amount)"), ("order_count", "COUNT(1)")))  # The catalog's own expressions


@pytest.mark.parametrize("text", [
    "version: 1.1\nsource: c.s.t\nfields:\n  - expr: '*'\nmeasures:\n  - expr: SUM(amount)\n",  # wildcard, derived
    "version: 9.9\nsource: c.s.t\n",  # a spec version this reader doesn't know
    "version: 1.1\nsource: c.s.t\nfields: [{name: a, expr: a}]\ndimensions: [{name: b, expr: b}]\n",
])
def test_wi_m3g_03_adr055_yaml_this_reader_cant_read_whole_leaves_the_catalog_standing(text):
    s = metric_view_semantics(REF, text, catalog=REVENUE_CATALOG)
    assert [f.name for f in s.measures] == ["net_revenue", "order_count"]


@pytest.mark.parametrize("columns", [
    REVENUE_CATALOG[:-1],  # the YAML names a measure the catalog doesn't
    [*REVENUE_CATALOG[:4], {**REVENUE_CATALOG[4], "role": "dimension"}, REVENUE_CATALOG[5]],  # a role flipped
    [*REVENUE_CATALOG, *catalog(("margin", "double", "measure", "SUM(m)"))],  # the catalog names one the YAML doesn't
])
def test_wi_m3g_03_adr055_a_catalog_and_yaml_that_disagree_refuse_the_view(columns):
    assert _code(REVENUE, catalog=columns) == "catalog_yaml_disagree"


def test_wi_m3g_03_adr055_names_agree_as_databricks_resolves_them():
    upper = [{**c, "name": c["name"].upper()} for c in REVENUE_CATALOG]
    assert [f.name for f in metric_view_semantics(REF, REVENUE, catalog=upper).measures] == ["NET_REVENUE",
                                                                                             "ORDER_COUNT"]


@pytest.mark.parametrize("columns,code", [
    ([*REVENUE_CATALOG[:5], {**REVENUE_CATALOG[5], "role": None}], "catalog_partial"),
    ([*REVENUE_CATALOG[:5], {**REVENUE_CATALOG[5], "role": "window_measure"}], "unknown_role"),
    ([{**REVENUE_CATALOG[0], "name": "a`b"}, *REVENUE_CATALOG[1:]], "bad_name"),
    ([{**REVENUE_CATALOG[0], "type": 7}, *REVENUE_CATALOG[1:]], "bad_catalog"),
    ([{"name": "region", "type": "string", "role": "dimension"}], "bad_catalog"),
    ("not a list", "bad_catalog"),
    ([*REVENUE_CATALOG, *catalog(("REGION", "string", "dimension", "r"))], "duplicate_name"),
])
def test_wi_m3g_03_adr055_a_catalog_it_cant_read_whole_refuses_the_view(columns, code):
    assert _code(REVENUE, catalog=columns) == code


def test_wi_m3g_03_adr055_a_catalog_with_no_roles_reads_the_yaml():
    """An older runtime or a double: no column carries a role, so the YAML is read, with the catalog's types."""
    plain = [{**c, "role": None, "expr": None} for c in REVENUE_CATALOG]
    assert metric_view_semantics(REF, REVENUE, catalog=plain, column_types=TYPES) == \
        metric_view_semantics(REF, REVENUE, column_types=TYPES)
    assert metric_view_semantics(REF, REVENUE, catalog=[], column_types=TYPES) == \
        metric_view_semantics(REF, REVENUE, column_types=TYPES)


@pytest.mark.parametrize("columns", [None, REVENUE_CATALOG])
def test_wi_m3g_03_adr055_a_parameterized_view_is_refused(columns):
    text = REVENUE + "parameters:\n  - {name: discount, data_type: double, default: 0}\n"
    assert _code(text, catalog=columns) == "parameterized"


def test_wi_m3g_03_adr055_fields_is_dimensions_synonym_and_a_view_may_have_only_one_kind():
    fields = metric_view_semantics(REF, "version: 1.1\nsource: s\nfields: [{name: d, expr: d}]\n")
    assert (fields.measures, [f.name for f in fields.dimensions]) == ((), ["d"])
    measures = metric_view_semantics(REF, "version: 1.1\nsource: s\nmeasures: [{name: m, expr: COUNT(1)}]\n")
    assert ([f.name for f in measures.measures], measures.dimensions) == (["m"], ())
    assert _code("version: 1.1\nsource: s\nfields: [{name: a, expr: a}]\ndimensions: [{name: b, expr: b}]\n") == \
        "fields_and_dimensions"
    only = catalog(("d", "string", "dimension", "d"))
    assert metric_view_semantics(REF, "version: 1.1\nsource: s\nfields: [{name: d, expr: d}]\n",
                                 catalog=only).measures == ()


def test_wi_m3g_03_semantics_modules_take_no_client():
    """R-01 and R-02 late and wrong owner: the generate modules read only what they are handed."""
    generate = Path(genie_one_eval.__file__).resolve().parent / "generate"
    for name in ("semantics.py", "measure_sql.py", "curated_sql.py"):
        tree = ast.parse((generate / name).read_text())
        imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        imported |= {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
        allowed = {"__future__", "re", "unicodedata", "dataclasses", "typing", "collections", "yaml",
                   "genie_one_eval.sqlcheck", "genie_one_eval.generate.semantics"}
        assert imported <= allowed, (name, imported - allowed)
