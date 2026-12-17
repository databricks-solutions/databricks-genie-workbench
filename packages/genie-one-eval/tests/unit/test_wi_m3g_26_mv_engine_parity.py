"""Metric-view parity with Auto-Optimize's shared engine (05:35; decision record
requests/human/2026-11-13-advisor-human-mv-engine-parity.md). Test-only: Genie One Eval keeps its own reader
(generate/semantics.py, generate/semantics_read.py) and imports nothing from genie_space_optimizer at run time.

Each fixture is one set of catalog facts: each asset's table type, view text and columns (name, type, and for a
metric view's column its role). Genie One Eval reads them as ``tables.get`` gives them; Auto-Optimize reads the same
facts as its ``DESCRIBE TABLE EXTENDED ... AS JSON`` envelope gives them, with no Genie-config signal (no
``data_sources`` shelf, no column_configs). Both must agree on which references are metric views, and on each metric
view's measures and dimensions. Hand-written; no workspace values.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import genie_one_eval
import pandas as pd
import pytest
from genie_one_eval.generate.scope import _table_type
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.semantics_read import EXPR, ROLE, catalog_columns
from genie_space_optimizer.common.asset_semantics import (
    KIND_METRIC_VIEW,
    build_asset_semantics,
)
from genie_space_optimizer.common.metric_view_catalog import (
    detect_metric_views_via_catalog_with_outcomes,
)

SALES_MV = """\
version: "1.1"
source: cat.sales.orders
dimensions:
  - name: region
    expr: region
  - name: order_month
    expr: DATE_TRUNC('MONTH', order_date)
measures:
  - name: revenue
    expr: SUM(amount)
  - name: order_count
    expr: COUNT(1)
"""
MIXED_CASE_MV = """\
version: 0.1
source: cat.sales.orders
dimensions:
  - name: Region
    expr: region
measures:
  - name: Net_Revenue
    expr: SUM(amount) - SUM(refund)
"""
MEASURES_ONLY_MV = """\
version: "1.1"
source: cat.sales.orders
measures:
  - name: revenue
    expr: SUM(amount)
"""
FIELDS_MV = """\
version: "1.1"
source: cat.sales.orders
fields:
  - name: region
    expr: region
measures:
  - name: revenue
    expr: SUM(amount)
"""


def _mv(ref, text, measures, dimensions):
    cols = [(n, "double", "measure", e) for n, e in measures] + [(n, "string", "dimension", e) for n, e in dimensions]
    return {"ref": ref, "table_type": "METRIC_VIEW", "view_text": text, "columns": cols}


def _table(ref, table_type="MANAGED", view_text=None, columns=(("order_id", "bigint"), ("amount", "double"))):
    return {"ref": ref, "table_type": table_type, "view_text": view_text,
            "columns": [(n, t, None, None) for n, t in columns]}


ORDERS = _table("cat.sales.orders")
CASES = {
    "a metric view and its source table": [
        _mv("cat.sales.sales_mv", SALES_MV, [("revenue", "SUM(amount)"), ("order_count", "COUNT(1)")],
            [("region", "region"), ("order_month", "DATE_TRUNC('MONTH', order_date)")]),
        ORDERS],
    "a plain view over the table": [
        _table("cat.sales.orders_v", "VIEW", "SELECT order_id, amount FROM cat.sales.orders"), ORDERS],
    "a mixed-case version 0.1 metric view": [
        _mv("cat.sales.net_mv", MIXED_CASE_MV, [("Net_Revenue", "SUM(amount) - SUM(refund)")], [("Region", "region")])],
    "a table whose name looks like a metric view": [_table("cat.sales.mv_daily"), _table("cat.sales.daily_mv")],
    "a metric view with measures only": [
        _mv("cat.sales.rev_mv", MEASURES_ONLY_MV, [("revenue", "SUM(amount)")], [])],
    "a metric view whose dimensions are listed as fields": [
        _mv("cat.sales.fields_mv", FIELDS_MV, [("revenue", "SUM(amount)")], [("region", "region")])],
}


def _column(name, type_text, role, expr):
    metadata = {ROLE: role, EXPR: expr} if role else {}
    return SimpleNamespace(name=name, type_text=type_text,
                           type_json=json.dumps({"name": name, "type": type_text, "metadata": metadata}))


def _g1e(assets) -> dict[str, tuple[set[str], set[str]]]:
    """Genie One Eval's reading: the kind from table_type, then each metric view's semantics."""
    out = {}
    for a in assets:
        if _table_type(SimpleNamespace(table_type=a["table_type"])) != "metric_view":
            continue
        columns = [_column(*c) for c in a["columns"]]
        sem = metric_view_semantics(a["ref"], a["view_text"], column_types={c.name: c.type_text for c in columns},
                                    catalog=catalog_columns(columns))
        out[a["ref"]] = ({f.name.casefold() for f in sem.measures}, {f.name.casefold() for f in sem.dimensions})
    return out


def _envelope(a) -> dict:
    mv = a["table_type"] == "METRIC_VIEW"
    return {"type": "METRIC_VIEW" if mv else ("VIEW" if a["table_type"] == "VIEW" else "MANAGED"),
            **({"language": "YAML"} if mv else {}), "view_text": a["view_text"],
            "columns": [{"name": n, "type": t, "is_measure": r == "measure"} for n, t, r, _ in a["columns"]]}


def _gso(assets) -> dict[str, tuple[set[str], set[str]]]:
    """Auto-Optimize's reading of the same facts: catalog detection, then the asset-semantics build."""
    by_ref = {a["ref"]: a for a in assets}

    def exec_sql(sql, spark, **_):
        ref = next((r for r in by_ref if ".".join(f"`{p}`" for p in r.split(".")) in sql), None)
        if ref is None or "AS JSON" not in sql:
            return pd.DataFrame()
        return pd.DataFrame([{"json_metadata": json.dumps(_envelope(by_ref[ref]))}])

    refs = [tuple(r.split(".")) for r in by_ref]
    _, yamls, outcomes = detect_metric_views_via_catalog_with_outcomes(None, refs, exec_sql=exec_sql)
    semantics = build_asset_semantics({}, table_refs=refs, catalog_yamls=yamls, catalog_outcomes=outcomes)
    return {ref: ({m.casefold() for m in e["measures"]}, {d.casefold() for d in e["dimensions"]})
            for ref, e in semantics.items() if e["kind"] == KIND_METRIC_VIEW}


DISAGREE = {"a metric view whose dimensions are listed as fields"}  # the scope lead's daily list, item 6


@pytest.mark.parametrize("case", [
    pytest.param(c, marks=pytest.mark.xfail(strict=True, reason="engines disagree; daily list item 6"))
    if c in DISAGREE else c for c in CASES])
def test_wi_m3g_26_both_engines_agree_on_metric_views_and_their_measures_and_dimensions(case):
    g1e, gso = _g1e(CASES[case]), _gso(CASES[case])
    assert set(g1e) == set(gso), "which references are metric views"
    assert g1e == gso, "each metric view's measures and dimensions"


def test_wi_m3g_26_the_fixtures_cover_both_kinds_and_both_roles():
    readings = [_g1e(assets) for assets in CASES.values()]
    assert any(r for r in readings) and any(not r for r in readings)
    assert any(m for r in readings for m, _ in r.values()) and any(d for r in readings for _, d in r.values())


def test_wi_m3g_26_genie_one_eval_imports_no_auto_optimize_code_at_run_time():
    src = Path(genie_one_eval.__file__).parent
    imports = {(str(p.relative_to(src)), line.strip()) for p in src.rglob("*.py") for line in p.read_text().splitlines()
               if re.match(r"\s*(from|import)\s+genie_space_optimizer\b", line)}
    # the model-call client only (the decision record's finding)
    assert imports == {("scorers/ai.py", "from genie_space_optimizer.optimization import llm_client, llm_route")}
