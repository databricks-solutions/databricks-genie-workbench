"""The guard that keeps generated benchmarks out of git, and the job that runs it.

Every plant goes through the production entry point, `check_tree`, on a git repo of its own, and asserts the exact
problems. Each repo carries the three TypeScript configs on UNPARSEABLE_OK, as the real tree does, so a plant's
problems are only its own.
"""

from __future__ import annotations

import copy
import csv
import io
import json
import os
import random
import shlex
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.guards import no_generated_benchmarks as guard
from tests.contract.g1e.contract_yaml import load_yaml

REPO = Path(__file__).resolve().parents[2]
JSONC = b'{\n  // a comment\n  "compilerOptions": {}\n}\n'
CONTRACT = "contracts/package/x.yaml"
FIXTURE = "packages/genie-one-eval/tests/fixtures/benchmark/item.json"

# package/benchmark.yaml's example item, cut to what the guard reads.
ROUTE = {
    "schema_version": 1, "kind": "metric_view",
    "asset_refs": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
    "sql": "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region",
    "measure": "net_revenue", "group_by": ["region"], "filters": [], "time_grain": "quarter",
    "as_of": "2026-10-15", "timezone": "America/New_York", "run_as": "app_sp", "curated": None,
    "corroboration": None, "agent": None,
    "accepted_sources": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
}
ITEM = {
    "item_id": "g-3fa94c0e1b2d7a65", "scope_id": "finance-revenue", "question": "Net revenue by region?",
    "turns": [], "golden_route": ROUTE, "key_strength": "governed",
    "provenance": {"schema_version": 1, "origin": "generated", "source": None},
    "pattern_id": "revenue.net_revenue:comparison",
}


def _item(**route_changes) -> dict:
    item = copy.deepcopy(ITEM)
    item["golden_route"].update(route_changes)
    return item


def _json(doc) -> bytes:
    return json.dumps(doc).encode()


def _csv(*rows) -> bytes:
    out = io.StringIO()
    csv.writer(out).writerows(rows)
    return out.getvalue().encode()


# An MLflow dataset record (mlflow_conventions' inputs, expectations and tags), as to_df() holds it.
RECORD_EXPECTATIONS = {"reference_sql": ROUTE["sql"], "golden_route": ROUTE, "key_strength": "governed"}
# pandas' to_json(orient="split") of benchmark_items: the column names in one list, the rows in another.
SPLIT = {"columns": ["item_id", "golden_route_json", "key_strength"], "index": [0],
         "data": [["g-3fa94c0e1b2d7a65", json.dumps(ROUTE), "governed"]]}
NOTEBOOK = {"cells": [{"cell_type": "code", "source": ["display(items)"], "metadata": {},
                       "outputs": [{"output_type": "display_data", "metadata": {},
                                    "data": {"application/json": ITEM}}]}],
            "metadata": {}, "nbformat": 4, "nbformat_minor": 5}
# The same item printed in a notebook: nbformat saves a multi-line output as a list of lines.
NOTEBOOK_LINES = {**NOTEBOOK, "cells": [{**NOTEBOOK["cells"][0], "outputs": [
    {"output_type": "stream", "name": "stdout", "text": json.dumps(ITEM, indent=2).splitlines(keepends=True)}]}]}
# A search_traces() dump of a benchmark run: each trace's expectations as MLflow 3.11's Assessment.to_dictionary()
# writes them (a mapping value goes in serialized_value, as JSON text), and as the assessment objects' repr.
def _assessment(name, value):
    payload = ({"serialized_value": {"serialization_format": "JSON_FORMAT", "value": json.dumps(value)}}
               if isinstance(value, dict) else {"value": value})
    return {"assessment_name": name, "trace_id": "tr-1", "source": {"source_type": "CODE", "source_id": "g1e"},
            "create_time": "2026-11-08T06:42:24.080Z", "expectation": payload}


TRACES = [{"trace_id": "tr-1", "state": "OK", "request": {"question": "Q?"},
           "assessments": [_assessment("golden_route", ROUTE), _assessment("key_strength", "governed")]}]
ASSESSMENT_REPR = ("[Expectation(name='golden_route', source=AssessmentSource(source_type='CODE', source_id='g1e'), "
                   "trace_id='tr-1', expectation=ExpectationValue(value={'kind': 'metric_view'}))]")
# "Columns plus rows" (F-096 review P1-1, G-BEN-05): item keys as column names in a descriptor list, values in row
# arrays. The Statement Execution API's reply, the engine's SqlResult, and a Databricks notebook's display output.
STATEMENT_REPLY = {"statement_id": "s-1", "status": {"state": "SUCCEEDED"},
                   "manifest": {"format": "JSON_ARRAY", "schema": {"column_count": 2, "columns": [
                       {"name": "item_id", "type_name": "STRING", "position": 0},
                       {"name": "golden_route_json", "type_name": "STRING", "position": 1}]}},
                   "result": {"chunk_index": 0, "row_count": 1, "data_array": [["g-1", json.dumps(ROUTE)]]}}
SQL_RESULT = {"columns": [{"name": "item_id", "type": "string"}, {"name": "key_strength", "type": "string"}],
              "rows": [["g-1", "governed"]], "truncated": False}
DISPLAY_OUTPUT = {**NOTEBOOK, "cells": [{**NOTEBOOK["cells"][0], "outputs": [{
    "output_type": "display_data", "metadata": {}, "data": {"application/vnd.databricks.v1+output": {
        "schema": [{"name": "question", "type": "\"string\""}, {"name": "golden_route", "type": "\"string\""}],
        "data": [["Q?", json.dumps(ROUTE)]], "type": "table"}}}]}]}
# A dataset frame's dict cell holding a value no parser reads (a date, from toPandas()).
UNREADABLE_CELL = repr(RECORD_EXPECTATIONS)[:-1] + ", 'as_of': datetime.date(2026, 10, 15)}"


def _tree(tmp_path: Path, files: dict[str, bytes], tsconfigs: bool = True) -> list[str]:
    """check_tree on a new git repo holding `files` (and the three listed TypeScript configs)."""
    if tsconfigs:
        files = {**{p: JSONC for p in guard.UNPARSEABLE_OK}, **files}
    for path, data in files.items():
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "-A", "-f"], check=True)
    return guard.check_tree(tmp_path)


# Each plant: (id, files, the exact problems). Outside the allowed paths first, then on them.
PLANTS = [
    ("json", {"docs/export.json": _json({"items": [ITEM]})},
     ["docs/export.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("yaml-second-doc", {"notes/run.yaml": b"a: 1\n---\n" + yaml.safe_dump(ITEM).encode()},
     ["notes/run.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("jsonl-line", {"data/items.jsonl": b'{"a": 1}\n' + _json(ITEM) + b"\n"},
     ["data/items.jsonl: item: 1 mapping(s) with golden_route or key_strength"]),
    ("nested", {"cfg/deep.json": _json({"a": [{"b": {"c": [{"golden_route": None}]}}]})},
     ["cfg/deep.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("spelling", {"x/camel.json": _json({"goldenRoute": {}, "Key-Strength": "governed"})},
     ["x/camel.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("one-key", {"x/one.yaml": b"key_strength: draft\n"},
     ["x/one.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("dataset-string", {"docs/run.json": _json({"dataset": "prod.genie_one_eval.benchmark_finance_revenue__b3"})},
     ["docs/run.json: dataset-ref: prod.genie_one_eval.benchmark_finance_revenue__b3"]),
    ("dataset-dir", {"dumps/benchmark_finance__b2/part-0.json": b"{}"},
     ["dumps/benchmark_finance__b2/part-0.json: dataset-path: the path names a benchmark_<s>__b<N> dataset"]),
    ("dataset-file", {"main.genie_one_eval.benchmark_finance__b2.json": b"{}"},
     ["main.genie_one_eval.benchmark_finance__b2.json: dataset-path: the path names a benchmark_<s>__b<N> dataset"]),
    ("csv-header", {"exports/items.csv": b"item_id,golden_route,key_strength\ng-1,{},governed\n"},
     ["exports/items.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("tsv-cell", {"exports/names.tsv": b"name\tvalue\nds\tmain.x.benchmark_s__b1\n"},
     ["exports/names.tsv: dataset-ref: main.x.benchmark_s__b1"]),
    # batch 3 review P1-1 and P2-1: ordinary dumps of benchmark_items and of a benchmark dataset
    ("csv-json-column", {"exports/items.csv": _csv(["item_id", "question", "golden_route_json"],
                                                   ["g-1", "Q?", json.dumps(ROUTE)])},
     ["exports/items.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("csv-dict-cell-repr", {"exports/ds.csv": _csv(["inputs", "expectations"],
                                                   [repr({"question": "Q?"}), repr(RECORD_EXPECTATIONS)])},
     ["exports/ds.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-dict-cell-json", {"exports/ds.csv": _csv(["inputs", "expectations"],
                                                   [json.dumps({"question": "Q?"}), json.dumps(RECORD_EXPECTATIONS)])},
     ["exports/ds.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-bom", {"exports/bom.csv": b"\xef\xbb\xbfkey_strength,x\ngoverned,1\n"},
     ["exports/bom.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("json-split", {"exports/split.json": _json(SPLIT)},
     ["exports/split.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("notebook-output", {"notebooks/debug.ipynb": _json(NOTEBOOK)},
     ["notebooks/debug.ipynb: item: 1 mapping(s) with golden_route or key_strength"]),
    ("xlsx", {"exports/items.xlsx": b"PK\x03\x04"},
     ["exports/items.xlsx: binary-data: .xlsx can't be read, so it's refused"]),
    ("pickle", {"exports/items.pkl": b"(dp0\nVgolden_route\np1\n(dp2\nss."},
     ["exports/items.pkl: binary-data: .pkl can't be read, so it's refused"]),
    # batch 3 P1 re-review r1: P2-A, P2-B, P3-A to P3-C
    ("csv-dict-cell-unreadable", {"exports/ds.csv": _csv(["inputs", "expectations"],
                                                         [repr({"question": "Q?"}), UNREADABLE_CELL])},
     ["exports/ds.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("notebook-lines", {"notebooks/print.ipynb": _json(NOTEBOOK_LINES)},
     ["notebooks/print.ipynb: item: 1 mapping(s) with golden_route or key_strength"]),
    ("json-string-of-json", {"exports/twice.json": _json({"payload": json.dumps(json.dumps(ITEM))})},
     ["exports/twice.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-qualified-header", {"exports/hive.csv": _csv(["b.item_id", "b.golden_route_json"], ["g-1", json.dumps(ROUTE)])},
     ["exports/hive.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("joblib", {"exports/model.joblib": b"(lp0\n."},
     ["exports/model.joblib: binary-data: .joblib can't be read, so it's refused"]),
    ("hdf5", {"exports/items.h5": b"\x89HDF"},
     ["exports/items.h5: binary-data: .h5 can't be read, so it's refused"]),
    ("deep-json", {"exports/deep.json": b"[" * 100_000 + b"]" * 100_000},
     ["exports/deep.json: unparseable: RecursionError"]),
    ("deep-walk", {"exports/deep.json": _json({"cell": "[" * 1500 + "]" * 1500})},
     ["exports/deep.json: unparseable: nested too deep to read"]),
    # the lead's scope decision: a benchmark run's traces are the benchmark in MLflow's form
    ("traces-json", {"notebooks/traces.json": _json(TRACES)},
     ["notebooks/traces.json: item: 2 mapping(s) with golden_route or key_strength"]),
    ("traces-csv", {"exports/traces.csv": _csv(["trace_id", "assessments"], ["tr-1", json.dumps(TRACES[0]["assessments"])])},
     ["exports/traces.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("traces-csv-repr", {"exports/traces.csv": _csv(["trace_id", "assessments"], ["tr-1", ASSESSMENT_REPR])},
     ["exports/traces.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("assessment-entity-dict", {"exports/a.json": _json({"name": "key_strength", "expectation": {"value": "governed"}})},
     ["exports/a.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("parquet", {"exports/items.parquet": b"PAR1"},
     ["exports/items.parquet: binary-data: .parquet can't be read, so it's refused"]),
    ("gzip", {"exports/items.JSON.gz": b"\x1f\x8b"},
     ["exports/items.JSON.gz: binary-data: .json.gz can't be read, so it's refused"]),
    ("generated", {"generated/items.yaml": b"a: 1\n"},
     ["generated/items.yaml: generated-folder: under the generate job's export folder generated/"]),
    # the ledger/guard review r1: P2-1 (CSV dialects, a preamble, extra cells), P2-2 (suffixes), P3-1 (case)
    ("csv-semicolon", {"exports/items.csv": b"item_id;golden_route;key_strength\ng-1;{};governed\n"},
     ["exports/items.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-tab-named-csv", {"exports/items.csv": b"item_id\tgolden_route\ng-1\t{}\n"},
     ["exports/items.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-sep-line", {"exports/items.csv": b"sep=;\nitem_id;golden_route\ng-1;{}\n"},
     ["exports/items.csv: item: 2 mapping(s) with golden_route or key_strength"]),
    ("csv-title-line", {"exports/items.csv": b"Benchmark export,2026-11-12\nitem_id,golden_route\ng-1,{}\n"},
     ["exports/items.csv: item: 1 mapping(s) with golden_route or key_strength"]),
    ("csv-extra-cells", {"exports/items.csv": _csv(["item_id", "question"], ["g-1", "Q?", json.dumps(ITEM)])},
     ["exports/items.csv: unparseable: RaggedRow"]),
    ("backup-bak", {"exports/items.json.bak": _json(ITEM)},
     ["exports/items.json.bak: item: 1 mapping(s) with golden_route or key_strength"]),
    ("backup-tilde", {"exports/items.yaml~": yaml.safe_dump(ITEM).encode()},
     ["exports/items.yaml~: item: 1 mapping(s) with golden_route or key_strength"]),
    ("backup-orig-csv", {"exports/items.csv.orig": b"item_id,golden_route\ng-1,{}\n"},
     ["exports/items.csv.orig: item: 2 mapping(s) with golden_route or key_strength"]),
    ("xml", {"exports/items.xml": (b"<?xml version='1.0' encoding='utf-8'?>\n<data>\n  <row>\n    <index>0</index>\n"
                                   b"    <golden_route>{}</golden_route>\n  </row>\n</data>\n")},
     ["exports/items.xml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("html", {"exports/items.html": (b'<table border="1" class="dataframe">\n  <thead>\n    <tr>\n      <th></th>\n'
                                     b"      <th>key_strength</th>\n    </tr>\n  </thead>\n</table>\n")},
     ["exports/items.html: item: 1 mapping(s) with golden_route or key_strength"]),
    ("html-allowed", {"packages/genie-one-eval/tests/fixtures/items.html": b"<table><tr><th>golden_route</th></tr></table>"},
     [("packages/genie-one-eval/tests/fixtures/items.html: allowed-path: "
       "an item key's value can't be read, so it can't be checked and it's refused")]),
    ("seven-zip", {"exports/items.7z": b"7z\xbc\xaf'\x1c\x00\x04"},
     ["exports/items.7z: binary-data: .7z can't be read, so it's refused"]),
    ("lz4", {"exports/items.json.lz4": b'\x04"M\x18d@'},
     ["exports/items.json.lz4: binary-data: .json.lz4 can't be read, so it's refused"]),
    ("not-text", {"exports/items.dat": b"\x00\xff\xfe\x80"},
     ["exports/items.dat: binary-data: .dat can't be read, so it's refused"]),
    ("not-text-no-suffix", {"exports/items": b"\xff\x00"},
     ["exports/items: binary-data: a file with no suffix can't be read, so it's refused"]),
    ("generated-case", {"Generated/items.yaml": b"a: 1\n"},
     ["Generated/items.yaml: generated-folder: under the generate job's export folder generated/"]),
    ("bad-json", {"x/broken.json": b"{"}, ["x/broken.json: unparseable: JSONDecodeError"]),
    ("bad-utf8", {"x/latin.yaml": b"\xff\xfe a: 1"}, ["x/latin.yaml: unparseable: UnicodeDecodeError"]),
    ("stale-exception", {"docs/tsconfig.json": b"{}"},
     ["docs/tsconfig.json: stale-exception: listed in UNPARSEABLE_OK but it parses"]),
    ("prefix-spoof", {"contracts-x/item.yaml": yaml.safe_dump(ITEM).encode()},
     ["contracts-x/item.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("nested-root", {"docs/contracts/item.yaml": yaml.safe_dump(ITEM).encode()},
     ["docs/contracts/item.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    # On the allowed paths: only main.demo refs pass.
    ("non-demo-ref", {CONTRACT: yaml.safe_dump(_item(asset_refs=[{"kind": "table", "ref": "main.sales.orders"}])).encode()},
     [f"{CONTRACT}: allowed-path: golden_route.asset_refs ref 'main.sales.orders' is not main.demo.<name>"]),
    ("unqualified-ref", {FIXTURE: _json(_item(asset_refs=[{"kind": "table", "ref": "orders"}]))},
     [f"{FIXTURE}: allowed-path: golden_route.asset_refs ref 'orders' is not main.demo.<name>"]),
    ("agent-kind", {FIXTURE: _json(_item(asset_refs=[{"kind": "genie_agent", "ref": "01ef0000"}]))},
     [f"{FIXTURE}: allowed-path: golden_route.asset_refs kind 'genie_agent' names no main.demo asset"]),
    ("accepted-sources", {FIXTURE: _json(_item(accepted_sources=[{"kind": "view", "ref": "prod.demo.v"}]))},
     [f"{FIXTURE}: allowed-path: golden_route.accepted_sources ref 'prod.demo.v' is not main.demo.<name>"]),
    ("refs-not-list", {FIXTURE: _json(_item(asset_refs="main.demo.x"))},
     [f"{FIXTURE}: allowed-path: golden_route.asset_refs is not a list"]),
    ("ref-missing", {FIXTURE: _json(_item(asset_refs=[{"kind": "table"}]))},
     [f"{FIXTURE}: allowed-path: golden_route.asset_refs holds an entry with no ref"]),
    ("sql-other-schema", {FIXTURE: _json(_item(sql="SELECT * FROM prod.sales.orders"))},
     [f"{FIXTURE}: allowed-path: golden_route.sql reads 'prod.sales.orders', not main.demo"]),
    ("sql-unqualified", {FIXTURE: _json(_item(sql="SELECT * FROM orders"))},
     [f"{FIXTURE}: allowed-path: golden_route.sql reads 'orders', not main.demo"]),
    ("sql-unparseable", {FIXTURE: _json(_item(sql="SELECT FROM WHERE ("))},
     [f"{FIXTURE}: allowed-path: golden_route.sql doesn't parse"]),
    ("sql-not-string", {FIXTURE: _json(_item(sql=["SELECT 1"]))},
     [f"{FIXTURE}: allowed-path: golden_route.sql is not a string"]),
    ("curated", {FIXTURE: _json(_item(curated={"source": "agent_benchmark", "ref": "a/q1"}))},
     [f"{FIXTURE}: allowed-path: golden_route.curated names an agent or dashboard"]),
    ("agent", {FIXTURE: _json(_item(agent={"agent_id": "a", "conversation_id": "c", "message_id": "m"}))},
     [f"{FIXTURE}: allowed-path: golden_route.agent names a Genie Agent"]),
    ("unknown-field", {FIXTURE: _json(_item(warehouse="abc"))},
     [f"{FIXTURE}: allowed-path: golden_route field 'warehouse' is not in package/benchmark.yaml"]),
    ("route-not-route", {FIXTURE: _json({**ITEM, "golden_route": "SELECT 1"})},
     [f"{FIXTURE}: allowed-path: golden_route is not a route"]),
    ("strength", {FIXTURE: _json({**ITEM, "key_strength": "gold"})},
     [f"{FIXTURE}: allowed-path: key_strength 'gold' is not one of package/benchmark.yaml's strengths"]),
    ("provenance-asset", {FIXTURE: _json({**ITEM, "provenance": {"origin": "real", "source": "agent_benchmark:a/q1"}})},
     [f"{FIXTURE}: allowed-path: provenance.source 'agent_benchmark:a/q1' names an asset"]),
    ("provenance-string", {FIXTURE: _json({**ITEM, "provenance": "agent_benchmark:a/q1"})},
     [f"{FIXTURE}: allowed-path: provenance is not a provenance"]),
    ("turn-route", {FIXTURE: _json({**ITEM, "turns": [{"turn": 2, "question": "And Q1?", "restatement": "Q1",
                                                       "golden_route": {**ROUTE, "sql": "SELECT * FROM main.sales.t"}}]})},
     [f"{FIXTURE}: allowed-path: golden_route.sql reads 'main.sales.t', not main.demo"]),
    ("dataset-not-demo", {CONTRACT: b"dataset: main.genie_one_eval.benchmark_x__b1\n"},
     [f"{CONTRACT}: allowed-path: dataset 'main.genie_one_eval.benchmark_x__b1' is not main.demo.benchmark_<s>__b<N>"]),
    ("tabular-allowed", {"packages/genie-one-eval/tests/fixtures/items.csv": b"golden_route,key_strength\n{},governed\n"},
     ["packages/genie-one-eval/tests/fixtures/items.csv: allowed-path: a tabular benchmark can't be checked, so it's refused"]),
    ("json-column-allowed", {FIXTURE: _json({**{k: v for k, v in ITEM.items() if k != "golden_route"},
                                             "golden_route_json": json.dumps(ROUTE)})},
     [f"{FIXTURE}: allowed-path: item key 'golden_route_json' is not in package/benchmark.yaml"]),
    ("split-allowed", {FIXTURE: _json(SPLIT)},
     [f"{FIXTURE}: allowed-path: a table of item columns can't be checked, so it's refused"]),
    ("unreadable-allowed", {FIXTURE: _json({"expectations": UNREADABLE_CELL})},
     [f"{FIXTURE}: allowed-path: an item key's value can't be read, so it can't be checked and it's refused"]),
    ("strength-not-string", {FIXTURE: _json({**ITEM, "key_strength": {"0": "governed"}})},
     [f"{FIXTURE}: allowed-path: key_strength {{'0': 'governed'}} is not one of package/benchmark.yaml's strengths"]),
    ("traces-allowed-not-demo", {FIXTURE: _json([{**TRACES[0], "assessments": [
        _assessment("golden_route", {**ROUTE, "sql": "SELECT * FROM main.sales.t"})]}])},
     [f"{FIXTURE}: allowed-path: golden_route.sql reads 'main.sales.t', not main.demo"]),
    ("traces-allowed-unread", {FIXTURE: _json([{"assessment_name": "golden_route", "expectation": {}}])},
     [f"{FIXTURE}: allowed-path: an item key's value can't be read, so it can't be checked and it's refused"]),
    # F-096 review P1-1 (G-BEN-05): "columns plus rows", off and on the allowed roots.
    ("statement-reply", {"docs/reply.json": _json(STATEMENT_REPLY)},
     ["docs/reply.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("sql-result", {"notes/result.yaml": yaml.safe_dump(SQL_RESULT).encode()},
     ["notes/result.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("display-output", {"notebooks/display.ipynb": _json(DISPLAY_OUTPUT)},
     ["notebooks/display.ipynb: item: 1 mapping(s) with golden_route or key_strength"]),
    ("statement-reply-allowed", {"packages/genie-one-eval/tests/fixtures/warehouse/reply.json": _json(STATEMENT_REPLY)},
     [("packages/genie-one-eval/tests/fixtures/warehouse/reply.json: allowed-path: "
       "a table of item columns can't be checked, so it's refused")]),
    # F-096 AC-20.1 (ledger/guard review r1, P1-1 again): a table's columns and rows in any layout the guard
    # didn't list. A header row first, a Sheets values grid, descriptors keyed by any name, columns and rows apart,
    # JSON Lines and YAML with a header row, and a column name spelled to dodge the key match (zero-width,
    # full-width, no-break space).
    ("header-first-rows", {"exports/grid.json": _json([["item_id", "golden_route_json", "key_strength"],
                                                       ["g-1", json.dumps(ROUTE), "governed"]])},
     ["exports/grid.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("sheets-values", {"exports/sheet.json": _json({"range": "A1:B2", "values": [
        ["item_id", "golden_route"], ["g-1", json.dumps(ROUTE)]]})},
     ["exports/sheet.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("descriptor-column-name", {"exports/cols.json": _json({
        "schema": {"columns": [{"columnName": "item_id", "dataType": "STRING"},
                               {"columnName": "golden_route_json", "dataType": "STRING"}]},
        "rows": [["g-1", json.dumps(ROUTE)]]})},
     ["exports/cols.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("descriptor-label", {"exports/labels.json": _json({"headers": [{"label": "key_strength"}],
                                                        "body": [["governed"]]})},
     ["exports/labels.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("columns-and-rows-apart", {"exports/apart.json": _json({"meta": {"fields": ["golden_route"]},
                                                             "rows": [[json.dumps(ROUTE)]]})},
     ["exports/apart.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("jsonl-header-then-rows", {"exports/grid.jsonl": b'["item_id", "golden_route"]\n["g-1", "{}"]\n'},
     ["exports/grid.jsonl: item: 1 mapping(s) with golden_route or key_strength"]),
    ("yaml-header-then-rows", {"exports/grid.yaml": b"- [item_id, golden_route]\n- [g-1, '{}']\n"},
     ["exports/grid.yaml: item: 1 mapping(s) with golden_route or key_strength"]),
    ("zero-width-column", {"exports/zw.json": _json([["item_id", "golden\u200broute"], ["g-1", "{}"]])},
     ["exports/zw.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("full-width-column", {"exports/fw.json": _json([["\uff47\uff4f\uff4c\uff44\uff45\uff4e_\uff52\uff4f\uff55\uff54\uff45", "x"],
                                                     ["1", "2"]])},
     ["exports/fw.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("no-break-space-column", {"exports/nb.json": _json([["key\u00a0strength"], ["governed"]])},
     ["exports/nb.json: item: 1 mapping(s) with golden_route or key_strength"]),
    ("header-first-allowed", {"packages/genie-one-eval/tests/fixtures/warehouse/grid.json": _json(
        [["item_id", "golden_route"], ["g-1", "{}"]])},
     [("packages/genie-one-eval/tests/fixtures/warehouse/grid.json: allowed-path: "
       "a table of item columns can't be checked, so it's refused")]),
    # Controls: a schema that names item columns with no rows is a schema, and an ordinary table passes.
    ("schema-name-list-no-rows", {"docs/schema.yaml": yaml.safe_dump({"required": ["item_id", "golden_route"]}).encode()},
     []),
    ("ordinary-table-passes", {"exports/plain.json": _json([["question", "answer"], ["Q?", "A"]])}, []),
    ("example-rows-of-another-width", {"docs/example.yaml": yaml.safe_dump(
        {"meta": {"columns": ["item_id", "golden_route"]}, "examples": [["EMEA", "2026-Q2", "1.20"]]}).encode()}, []),
]


@pytest.mark.parametrize("plant_id, files, expected", PLANTS, ids=[p[0] for p in PLANTS])
def test_wi_m3g_20_each_plant_fails_naming_its_file(tmp_path, plant_id, files, expected):
    assert _tree(tmp_path, files) == expected


def test_wi_m3g_20_a_listed_unparseable_file_no_longer_tracked_is_reported(tmp_path):
    files = {p: JSONC for p in guard.UNPARSEABLE_OK if p != "frontend/tsconfig.app.json"}
    assert _tree(tmp_path, files, tsconfigs=False) == [
        "frontend/tsconfig.app.json: stale-exception: listed in UNPARSEABLE_OK but not tracked"
    ]


def test_wi_m3g_20_images_and_fonts_on_the_binary_allow_list_pass(tmp_path):
    assert guard.BINARY_OK == frozenset({".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".woff", ".woff2", ".ttf",
                                         ".otf"})
    assert _tree(tmp_path, {"frontend/public/a.PNG": b"\x89PNG\r\n\x1a\n\xff\x00",
                            "frontend/public/fonts/b.woff2": b"wOF2\xff\xfe"}) == []


def test_wi_m3g_20_the_staged_blob_is_read_not_the_working_tree(tmp_path):
    """Review P3-2: a local run agrees with CI on what gets committed."""
    _tree(tmp_path, {"exports/items.json": _json(ITEM)})
    (tmp_path / "exports/items.json").write_bytes(b"{}")
    assert guard.check_tree(tmp_path) == ["exports/items.json: item: 1 mapping(s) with golden_route or key_strength"]
    subprocess.run(["git", "-C", str(tmp_path), "add", "exports/items.json"], check=True)
    (tmp_path / "exports/items.json").write_bytes(_json(ITEM))
    assert guard.check_tree(tmp_path) == []


DUMP_SHAPES = {
    "records": lambda items: items,
    "nested": lambda items: {"export": {"benchmark": {"items": items}}},
    "split": lambda items: {"columns": list(items[0]), "data": [[json.dumps(v) if isinstance(v, dict) else v
                                                                 for v in i.values()] for i in items]},
    "columns-rows": lambda items: {"columns": [{"name": k} for k in items[0]],
                                   "rows": [[json.dumps(v) if isinstance(v, dict) else v for v in i.values()]
                                            for i in items]},
    "statement-reply": lambda items: {"manifest": {"schema": {"columns": [{"name": k} for k in items[0]]}},
                                      "result": {"data_array": [[json.dumps(v) if isinstance(v, dict) else v
                                                                 for v in i.values()] for i in items]}},
}


@pytest.mark.parametrize("shape", DUMP_SHAPES)
def test_wi_m3g_20_mr_ben_03_every_dump_shape_of_one_export_gets_the_same_verdict(tmp_path, shape):
    """MR-BEN-03: re-serializing an exported benchmark into another dump shape never changes the verdict."""
    items = [_item(), {**_item(), "item_id": "g-3fa94c0e1b2d7a66", "key_strength": "draft"}]
    problems = _tree(tmp_path, {"exports/bench.json": _json(DUMP_SHAPES[shape](items))})
    assert len(problems) == 1 and problems[0].startswith("exports/bench.json: item: ")


def test_wi_m3g_20_pr_ben_01_any_document_with_item_keys_fails_and_one_with_neither_passes():
    """PR-BEN-01, seeded: for any document carrying golden_route or key_strength on an item in any dump shape the
    guard fails it; for any document carrying neither, it passes."""
    rng = random.Random(int(os.environ.get("G1E_PROPERTY_SEED", "20261112")))
    keys = ["item_id", "question", "golden_route", "key_strength", "golden_route_json", "pattern_id", "turns"]
    for n in range(60):
        chosen = rng.sample(keys, rng.randint(1, len(keys)))
        item = {k: (ROUTE if k == "golden_route" else "governed" if k == "key_strength" else f"v{n}") for k in chosen}
        shape = rng.choice(sorted(DUMP_SHAPES))
        problems = guard.check_file("exports/bench.json", _json(DUMP_SHAPES[shape]([item])))
        assert bool(problems) == any(guard._is_item_key(k) for k in chosen), (shape, chosen, problems)


def test_wi_m3g_20_a_column_list_with_no_rows_is_a_schema_and_passes(tmp_path):
    """The uc contract's shape: columns named after item keys, with no row arrays, describes a table; it isn't one."""
    schema = {"tables": {"benchmark_items": {"columns": [{"name": "item_id", "type": "STRING"},
                                                         {"name": "golden_route_json", "type": "STRING"}]}}}
    assert _tree(tmp_path, {"docs/uc.yaml": yaml.safe_dump(schema).encode(),
                            "contracts/uc/x.yaml": yaml.safe_dump(schema).encode()}) == []


def test_wi_m3g_20_the_plants_cover_every_form_the_guard_reports():
    reported = {problem.split(": ", 2)[1] for _id, _files, expected in PLANTS for problem in expected}
    assert reported == set(guard.FORMS)


# --- positive controls: what may be committed --------------------------------------------------------------------

CONTRACT_DOC = {
    "schemas": {"BenchmarkItem": {"type": "object", "properties": {
        "golden_route": {"oneOf": [{"$ref": "#/schemas/GoldenRoute"}, {"type": "null"}], "description": "Null."},
        "key_strength": {"type": "string", "enum": ["governed", "trusted", "corroborated", "routing", "draft"]},
        "provenance": {"$ref": "#/schemas/Provenance"},
        "turns": {"type": "array", "items": {"type": "object", "properties": {
            "golden_route": {"$ref": "#/schemas/GoldenRoute"}}}},
    }}},
    "question_set_mapping": {"golden_route": "golden_route", "key_strength": "key_strength",
                             "provenance": "provenance"},
    "examples": {"BenchmarkItem": ITEM},
}


def test_wi_m3g_20_contract_schema_examples_and_demo_fixtures_pass(tmp_path):
    cte = _item(sql="WITH t AS (SELECT * FROM main.demo.a) SELECT * FROM t JOIN `main`.demo.b USING (k)")
    files = {
        "contracts/package/benchmark.yaml": yaml.safe_dump(CONTRACT_DOC).encode(),
        FIXTURE: _json(cte),
        "packages/genie-one-eval/tests/fixtures/benchmark/run.yaml": b"dataset: main.demo.benchmark_finance__b1\n",
        "packages/genie-one-eval/src/genie_one_eval/generate/store.py": b"golden_route = item['golden_route']\n",
        "docs/recursive.yaml": b"a: &x [*x]\n",
        "packages/genie-one-eval/tests/fixtures/benchmark/traces.json": _json(TRACES),
    }
    assert _tree(tmp_path, files) == []


# An OpenAPI contract as architect stages one (api 1.17's shape): schema definitions, a list response, an example.
OPENAPI_DOC = {
    "openapi": "3.1.0",
    "components": {"schemas": {
        "BenchmarkItem": {"type": "object", "required": ["golden_route", "key_strength"], "properties": {
            "golden_route": {"oneOf": [{"$ref": "#/components/schemas/GoldenRoute"}, {"type": "null"}]},
            "key_strength": {"type": "string", "enum": ["governed", "trusted", "corroborated", "routing", "draft"]},
            "provenance": {"$ref": "#/components/schemas/Provenance"}}},
        "BenchmarkItemPage": {"type": "object", "properties": {
            "items": {"type": "array", "items": {"$ref": "#/components/schemas/BenchmarkItem"}}}},
    }},
    "paths": {"/api/genie-one-eval/benchmarks/{id}/items": {"get": {"responses": {"200": {"content": {
        "application/json": {"example": {"items": [ITEM]}}}}}}}},
}


def test_wi_m3g_20_the_same_item_is_refused_off_the_allowed_paths(tmp_path):
    """The positive control's item is found: off the allowed paths, the same bytes fail."""
    assert _tree(tmp_path, {"docs/benchmark.yaml": yaml.safe_dump(CONTRACT_DOC).encode()}) == [
        "docs/benchmark.yaml: item: 4 mapping(s) with golden_route or key_strength"
    ]


# --- the whole tree, the CLI, .gitignore and the CI job ----------------------------------------------------------


def test_wi_m3g_20_the_tracked_tree_holds_no_generated_benchmark():
    assert guard.check_tree(REPO) == []


def test_wi_m3g_20_cli_exits_1_on_a_hit_0_when_clean_2_when_it_cannot_read(tmp_path, capsys):
    _tree(tmp_path / "hit", {"generated/x.json": b"{}"})
    assert guard.main(["--root", str(tmp_path / "hit")]) == 1
    assert "generated/x.json: generated-folder" in capsys.readouterr().out
    _tree(tmp_path / "clean", {})
    assert guard.main(["--root", str(tmp_path / "clean")]) == 0
    (tmp_path / "not-a-repo").mkdir()
    assert guard.main(["--root", str(tmp_path / "not-a-repo")]) == 2


def test_wi_m3g_20_the_allowed_paths_and_listed_files_exist():
    """Each root exists, so a typo can't allow nothing."""
    for root in guard.ALLOWED_ROOTS:
        assert root and all(isinstance(p, str) for p in root), root
        assert REPO.joinpath(*root).is_dir(), root
    for path in guard.UNPARSEABLE_OK:
        assert (REPO / path).is_file(), path


def test_wi_m3g_20_the_scope_statement_is_in_the_guard():
    doc = guard.__doc__
    assert "Scope: a lint against committing a generated benchmark by accident" in doc
    assert "not a runtime security boundary" in doc


def test_wi_m3g_20_gitignore_keeps_the_generate_export_folder_out():
    for path in ("generated/", "generated/finance_revenue/b3/items.json"):
        result = subprocess.run(["git", "-C", str(REPO), "check-ignore", "-q", "--no-index", path])
        assert result.returncode == 0, f"{path} is not ignored"


def test_wi_m3g_20_the_guard_runs_in_the_fixture_hygiene_lints_ci_job():
    """One CI job runs ./scripts/test.sh, whose default suites hold both the fixture hygiene lint
    and this guard, so a hit fails that job."""
    workflow = yaml.safe_load((REPO / ".github" / "workflows" / "test.yml").read_text())
    jobs = [name for name, job in workflow["jobs"].items()
            if any(step.get("run", "").strip() == "./scripts/test.sh" for step in job.get("steps", []))]
    assert len(jobs) == 1, jobs

    script = (REPO / "scripts" / "test.sh").read_text()
    default = script[script.rindex("exec uv run"):].replace("\\\n", " ").splitlines()[0]
    args = shlex.split(default)
    assert "packages/genie-one-eval/tests" in args
    assert "scripts/tests" in args
    narrowing = ("--ignore", "--ignore-glob", "--deselect", "-k", "-m")
    pytest_args = args[args.index("pytest") + 1:]
    assert not [a for a in pytest_args if a.split("=", 1)[0] in narrowing], "test.sh's default run deselects tests"
    assert (REPO / "packages" / "genie-one-eval" / "tests" / "hygiene" / "test_fixture_hygiene.py").is_file()
    assert Path(__file__).parent == REPO / "scripts" / "tests"


# AC-20.1, adversarial: a seeded grammar of table layouts and column spellings. Every table that names an item column
# is refused, off the allowed roots as an item and on them as a table the guard can't check; a table with no item
# column passes. The grammar is the list of shapes the guard reads, widened by one rule (a table's columns and its
# rows anywhere in the same file), so a layout it doesn't list still fails closed.
GRID_LAYOUTS = {
    "header-first": lambda head, rows, ext: [head, *rows],
    "sheets-values": lambda head, rows, ext: {"values": [head, *rows]},
    "descriptor-name": lambda head, rows, ext: {"columns": [{"name": h} for h in head], "data": rows},
    "descriptor-columnName": lambda head, rows, ext: {"columns": [{"columnName": h} for h in head], "data": rows},
    "descriptor-label": lambda head, rows, ext: {"headers": [{"label": h} for h in head], "body": rows},
    "descriptor-title": lambda head, rows, ext: {"fields": [{"title": h, "type": "x"} for h in head], "rows": rows},
    "columns-apart": lambda head, rows, ext: {"meta": {"fields": head}, "rows": rows},
    "nested-apart": lambda head, rows, ext: {"schema": {"fields": head}, "result": {"data": rows}},
}
GRID_SPELLINGS = ["golden_route", "GoldenRoute", "golden route", "golden-route", "goldenRoute", "golden_route_json",
                  "key_strength", "KEY STRENGTH", "key-strength_json", "golden\u200broute", "key\u00a0strength",
                  "\uff47\uff4f\uff4c\uff44\uff45\uff4e_\uff52\uff4f\uff55\uff54\uff45"]
GRID_PLAIN = ["item_id", "question", "pattern_id", "rows_hash", "status"]
GRID_VALUES = [json.dumps(ROUTE), "governed", "Q?", "1", "", None]


def _grid(rng: random.Random, spelling: str | None, layout: str) -> tuple[list[str], list[list]]:
    """A header (the plain columns, with the item column at a random place when there is one) and 1-3 rows."""
    head = rng.sample(GRID_PLAIN, rng.randint(1, len(GRID_PLAIN)))
    if spelling is not None:
        head.insert(rng.randint(0, len(head)), spelling)
    rows = [[rng.choice(GRID_VALUES) for _ in head] for _ in range(rng.randint(1, 3))]
    return head, rows


def test_wi_m3g_20_ac_20_1_seeded_adversarial_table_layouts_are_refused():
    rng = random.Random(int(os.environ.get("G1E_PROPERTY_SEED", "20261119")))
    on_root = "packages/genie-one-eval/tests/fixtures/warehouse"
    for n in range(120):
        layout = rng.choice(sorted(GRID_LAYOUTS))
        spelling = rng.choice(GRID_SPELLINGS)
        head, rows = _grid(rng, spelling, layout)
        ext = "jsonl" if layout == "header-first" and n % 2 else "json"
        if ext == "jsonl":
            data = "".join(json.dumps(line) + "\n" for line in [head, *rows]).encode()
        else:
            data = _json(GRID_LAYOUTS[layout](head, rows, ext))
        off = guard.check_file(f"exports/grid-{n}.{ext}", data)
        on = guard.check_file(f"{on_root}/grid-{n}.{ext}", data)
        assert len(off) == 1 and off[0].startswith(f"exports/grid-{n}.{ext}: item: "), (layout, head, off)
        refused = "a table of item columns can't be checked, so it's refused"
        assert on == [f"{on_root}/grid-{n}.{ext}: allowed-path: {refused}"], (layout, head, on)
        plain = [h for h in head if h != spelling]
        control = [plain, *rows] if layout == "header-first" else GRID_LAYOUTS[layout](plain, rows, ext)
        assert guard.check_file(f"exports/plain-{n}.json", _json(control)) == [], (layout, plain)


def test_wi_m3g_20_the_guards_strengths_are_package_benchmark_yamls_key_strengths():
    # One home for the rule: the guard reads the strengths from the contract (1.19 added certified, defined and
    # inferred, which a stale list of its own refused in a recaptured fixture).
    doc = load_yaml(REPO / "contracts" / "package" / "benchmark.yaml")
    assert guard.KEY_STRENGTHS == frozenset(s["id"] for s in doc["key_strengths"])
