#!/usr/bin/env python3
"""Generated benchmarks are never committed.

    python3 scripts/guards/no_generated_benchmarks.py [--root DIR] [--rev REV]

A generated benchmark names workspace assets, so no tracked file may hold one. The guard reads every tracked file
as it would be committed (its staged blob, or its blob at REV, read in memory) and exits 1 naming each file that
does, 0 when none does, and 2 when it can't read the tree.

Scope: a lint against committing a generated benchmark by accident (copying the generate job's export, or a
dataset dump, into the repo), not a runtime security boundary. It reads structured data: JSON, JSONL and NDJSON,
YAML, CSV and TSV, and notebooks (as JSON), by suffix, read past a copy's backup suffix (`.bak`, `.orig`, `~`).
It searches XML and HTML (pandas' to_xml and to_html) for an item key as an element or a header cell. It refuses
binary, compressed, spreadsheet, pickled and array data outright because it can't read it, and any other file that
isn't UTF-8 text unless it's an image or a font. A CSV's header is looked for under each common delimiter and
under a title line, Excel's `sep=` line names its delimiter, and a row with more cells than its header doesn't
parse. A string that holds a document (a dumped dataset's dict cells, as
JSON, a JSON string of JSON, or Python's repr; a notebook output saved line by line) is read as one, and one that
neither parser reads is searched for a quoted item key. A table written column list beside row lists (pandas'
orient="split") is read by its column names, and so is one whose columns are descriptors (`{name: ...}`) with row
arrays anywhere in the same document (the Statement Execution API's reply, the engine's SqlResult, a notebook's
display output); descriptors with no rows describe a table and pass.
Any other table is refused too: a file whose column names, in any spelling (NFKC-folded, format
characters dropped), and row arrays of the same width sit together is an item table, whatever its layout, so an unlisted
layout fails closed rather than passing. A header qualified by its table
(`b.golden_route_json`) is read by its last part. An MLflow assessment named after an item key (a `search_traces()` dump of a benchmark run: the dataset's
golden_route and key_strength expectations, as each trace holds them) is that item. Code and prose mention
`golden_route` and `key_strength` legitimately and are out of scope. A deliberately disguised export (another
suffix, an encoded document) is out of scope too, and so is a table with no column names (a headerless CSV,
orient="values", a notebook's text or table rendering of a table).

It is an allow-list, in the shared guard kit's design (`packages/genie-one-eval/tests/unit/guardkit.py`), whose
rules read Python syntax trees, not data: everything below the declarations is one engine, and the declarations
are data only. Every form of a benchmark is refused, anywhere, except on the ALLOWED_ROOTS, and there only
when the file passes the structural check: every route reads only `main.demo` assets. Documents are parsed, and
routes are read field by field from package/benchmark.yaml's shape. Table refs in a route's SQL come from
sqlglot's parse, never from matching text. A structured file that doesn't parse is refused, unless
UNPARSEABLE_OK lists it.
"""

from __future__ import annotations

import argparse
import ast
import csv
import io
import json
import re
import subprocess
import sys
import unicodedata
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Iterator

import sqlglot
from sqlglot import exp
import yaml

# --- what the guard declares -------------------------------------------------------------------------------------

# The only paths a benchmark item may sit on, as path components: each exact, or a compiled pattern matched against
# one component. The contracts' examples and the package's test fixtures are held to the structural check below.
ALLOWED_ROOTS = (
    ("contracts",),
    ("packages", "genie-one-eval", "tests", "fixtures"),
)
# The one catalog and schema an allowed item may name.
DEMO = ("main", "demo")
# A benchmark item's keys, normalised (lower case, no "_", "-" or spaces): a key that is either one, or either one
# as a uc JSON column (benchmark_items.golden_route_json), makes a mapping an item.
ITEM_KEYS = frozenset({"goldenroute", "keystrength"})
ITEM_COLUMNS = ITEM_KEYS | {f"{k}json" for k in ITEM_KEYS}
# One part of a dotted name that is a generated benchmark's dataset: benchmark_<s>__b<N> (mlflow_conventions 1.7).
DATASET_NAME = re.compile(r"benchmark_[a-z0-9_]+__b[1-9][0-9]*")
# Structured data, by the file's last suffix once BACKUP_SUFFIXES and a trailing "~" are stripped. Markup (pandas'
# to_xml and to_html) is searched for an item key as an element or a header cell, not parsed.
STRUCTURED = {".json": "json", ".jsonl": "jsonl", ".ndjson": "jsonl", ".yaml": "yaml", ".yml": "yaml",
              ".csv": "csv", ".tsv": "tsv", ".ipynb": "json", ".xml": "markup", ".html": "markup",
              ".htm": "markup"}
# Suffixes an editor, a merge or a person adds to a copy of a file: the copy is read as the file it copies.
BACKUP_SUFFIXES = frozenset({".bak", ".orig", ".old", ".tmp", ".save", ".rej"})
# The delimiters a CSV may use (Excel writes ";" in many locales); a header is looked for under each.
CSV_DELIMITERS = (",", ";", "\t", "|")
# Data the guard can't read: refused on any suffix of the name, anywhere.
BINARY_DATA = frozenset({".parquet", ".avro", ".orc", ".arrow", ".feather", ".gz", ".tgz", ".zip", ".tar",
                         ".bz2", ".xz", ".zst", ".7z", ".rar", ".lz4", ".xlsx", ".xlsm", ".xls", ".xlsb", ".ods",
                         ".pkl", ".pickle", ".dill", ".joblib", ".h5", ".hdf5", ".npy", ".npz"})
# The only files whose bytes may be other than UTF-8 text, by their last suffix: images and fonts. Every other such
# file is refused, whatever its suffix.
BINARY_OK = frozenset({".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".woff", ".woff2", ".ttf", ".otf"})
# MLflow's form of an item: a benchmark dataset record's expectations hold golden_route and key_strength
# (mlflow_conventions 1.8), and a trace evaluated against it holds each as an assessment named after the key. The
# payloads that hold an assessment's value.
ASSESSMENT_PAYLOADS = ("expectation", "feedback")
# How an item key shows in a string that holds a document neither parser reads (a dict cell's repr holding a date,
# numpy or nan value; a cell of MLflow assessment objects): a quoted key before a colon, or an assessment's name=.
_ITEM_KEY = r"(?:golden[_ -]?route|key[_ -]?strength)(?:[_ -]?json)?"
ITEM_KEY_TEXT = re.compile(rf"""(['"])({_ITEM_KEY})\1\s*:|\bname\s*=\s*(['"])({_ITEM_KEY})\3""", re.IGNORECASE)
# An item key in markup: an element named after it, or a header or data cell that is only it. Spelled as a column
# is, so prose ("Key strength") isn't one.
_COLUMN_KEY = r"(?:golden_?route|key_?strength)(?:_?json)?"
MARKUP_ITEM_KEY = re.compile(rf"<({_COLUMN_KEY})[\s/>]|<t[hd]\b[^>]*>\s*({_COLUMN_KEY})\s*</t[hd]>", re.IGNORECASE)
# The keys a column descriptor names its column by: the Statement Execution API's manifest.schema.columns, the
# engine's SqlResult columns, a Databricks notebook display output's schema (F-096 review P1-1).
COLUMN_NAME_KEYS = ("name", "column_name", "col_name")
# The generate job's local export folder: no tracked path goes through a folder of this name.
EXPORT_FOLDER = "generated"
# Structured files that don't parse, each with its reason. One that parses, or is gone, is reported.
UNPARSEABLE_OK = {
    "docs/tsconfig.json": "TypeScript config: JSON with comments",
    "frontend/tsconfig.app.json": "TypeScript config: JSON with comments",
    "frontend/tsconfig.node.json": "TypeScript config: JSON with comments",
}
# package/benchmark.yaml 1.x: the strengths (read from the contract, its one home), a route's fields, the asset kinds
# that are main.demo refs, and the provenance sources that name no asset.
_BENCHMARK_CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "package" / "benchmark.yaml"
KEY_STRENGTHS = frozenset(s["id"] for s in yaml.safe_load(_BENCHMARK_CONTRACT.read_text(encoding="utf-8"))["key_strengths"])
ROUTE_FIELDS = frozenset({"schema_version", "kind", "asset_refs", "sql", "measure", "group_by", "filters",
                          "time_grain", "as_of", "timezone", "run_as", "curated", "corroboration", "agent",
                          "accepted_sources"})
ROUTE_REF_LISTS = ("asset_refs", "accepted_sources")
ROUTE_NULL_FIELDS = {"curated": "names an agent or dashboard", "agent": "names a Genie Agent"}
DEMO_ASSET_KINDS = frozenset({"table", "view", "metric_view"})
PROVENANCE_SOURCES = frozenset({None, "genie_one_history", "feedback"})
# A JSON Schema node: a mapping whose keys are all keywords. It describes an item; it isn't one.
SCHEMA_KEYWORDS = frozenset({"$ref", "oneOf", "anyOf", "allOf", "not", "type", "enum", "const", "description",
                             "title", "items", "properties", "required", "additionalProperties", "propertyNames",
                             "minItems", "maxItems", "uniqueItems", "minLength", "maxLength", "minimum", "maximum",
                             "pattern", "format", "default"})

# Every form the guard reports.
FORMS = ("item", "dataset-ref", "dataset-path", "binary-data", "generated-folder", "unparseable",
         "stale-exception", "allowed-path")

# --- the engine ---------------------------------------------------------------------------------------------------

_NAME_PART = r"`?[A-Za-z_][A-Za-z0-9_]*`?"
_DOTTED = re.compile(rf"{_NAME_PART}(?:\s*\.\s*{_NAME_PART})*")


def _norm_key(key: Any) -> str:
    """A key folded for matching: NFKC (full-width letters), format characters (zero-width spaces) dropped, lower
    case, and no space, "_" or "-"."""
    folded = "".join(ch for ch in unicodedata.normalize("NFKC", str(key)) if unicodedata.category(ch) != "Cf")
    return re.sub(r"[\s_\-]", "", folded.lower())


def _is_item_key(key: Any) -> bool:
    """An item key, or one qualified by its table (`b.golden_route_json`, a Hive client's header)."""
    return _norm_key(str(key).rsplit(".", 1)[-1]) in ITEM_COLUMNS


# The value of an item key the guard found by its text alone: the document holding it didn't parse.
UNREAD = type("Unread", (), {"__repr__": lambda self: "<unread>"})()


def _is_item(node: Any) -> bool:
    """A mapping with an item key, or a table of an item key's column beside its rows (orient="split")."""
    if not isinstance(node, dict):
        return False
    if any(_is_item_key(k) for k in node):
        return True
    lists = [v for v in node.values() if isinstance(v, list)]
    return (any(any(isinstance(s, str) and _is_item_key(s) for s in v) for v in lists)
            and any(v and all(isinstance(row, list) for row in v) for v in lists))


def _column_names(node: Any) -> list[str]:
    """The names a list of column descriptors gives, one per descriptor, or [] for any other value."""
    if not (isinstance(node, list) and node and all(isinstance(c, dict) for c in node)):
        return []
    names = [next((c[k] for k in COLUMN_NAME_KEYS if isinstance(c.get(k), str)), None) for c in node]
    return [n for n in names if n is not None] if all(n is not None for n in names) else []


def _column_tables(nodes: list[Any]) -> list[dict]:
    """One document's tables of item columns written as descriptors plus row arrays, wherever each sits in it (the
    Statement API keeps them apart). Descriptors with no row arrays describe a table; they aren't one."""
    lists = [v for n in nodes if isinstance(n, dict) for v in n.values() if isinstance(v, list)]
    if not any(v and all(isinstance(row, list) for row in v) for v in lists):
        return []
    tables = [_column_names(v) for v in lists]
    return [{"columns": names} for names in tables if any(_is_item_key(n) for n in names)]


def _embedded(text: str) -> Any:
    """The document a string holds (JSON, a JSON string of one, or a Python literal: a dumped dict cell's repr), else
    None. One neither parser reads, but whose text holds an item key, is that key with the value UNREAD."""
    start = text.lstrip()[:1]
    if start not in ("{", "[", '"'):
        return None
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        pass
    if start == '"':
        return None
    try:
        return ast.literal_eval(text.strip())
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        pass
    found = ITEM_KEY_TEXT.search(text)
    return {found.group(2) or found.group(4): UNREAD} if found else None


def _assessment_value(node: dict) -> Any:
    """An assessment's value: its payload's `value`, or the JSON its `serialized_value` holds (MLflow writes a
    mapping value that way); UNREAD when neither is there."""
    for payload in (node.get(p) for p in ASSESSMENT_PAYLOADS):
        if isinstance(payload, dict):
            if "value" in payload:
                return payload["value"]
            serialized = payload.get("serialized_value")
            if isinstance(serialized, dict) and isinstance(serialized.get("value"), str):
                try:
                    return json.loads(serialized["value"])
                except (ValueError, RecursionError):
                    return UNREAD
    return UNREAD


def _as_item(node: Any) -> dict | None:
    """The item a node is: itself (_is_item), an MLflow assessment named after an item key as {name: value}, or
    None. A bare `name` counts only beside an assessment's payload."""
    if _is_item(node):
        return node
    if not isinstance(node, dict):
        return None
    name = node.get("assessment_name")
    if name is None and any(p in node for p in ASSESSMENT_PAYLOADS):
        name = node.get("name")
    if isinstance(name, str) and _is_item_key(name):
        return {name: _assessment_value(node)}
    return None


def dotted_names(text: str) -> list[tuple[str, ...]]:
    """Every dotted name in a string, as lower-case parts without backticks: `main`.demo.x -> (main, demo, x)."""
    return [tuple(p.strip().strip("`").lower() for p in m.group(0).split(".")) for m in _DOTTED.finditer(text)]


def _is_dataset(name: tuple[str, ...]) -> bool:
    return any(DATASET_NAME.fullmatch(part) for part in name)


def _is_demo_ref(name: tuple[str, ...]) -> bool:
    return len(name) == 3 and name[:2] == DEMO


def _is_schema(node: Any) -> bool:
    return isinstance(node, dict) and bool(node) and all(isinstance(k, str) and k in SCHEMA_KEYWORDS for k in node)


def _walk(node: Any, seen: set[int]) -> Iterator[Any]:
    """Every mapping and every string (keys included) in a document, and in each document a string holds. Ends on
    YAML's recursive aliases."""
    if isinstance(node, (dict, list)):
        if id(node) in seen:
            return
        seen.add(id(node))
    if isinstance(node, dict):
        yield node
        for key, value in node.items():
            yield from _walk(key, seen)
            yield from _walk(value, seen)
    elif isinstance(node, list):
        yield node
        for value in node:
            yield from _walk(value, seen)
        if len(node) > 1 and all(isinstance(v, str) for v in node):  # a notebook's output, saved line by line
            inner = _embedded("".join(node))
            if isinstance(inner, (dict, list)):
                yield from _walk(inner, seen)
    elif isinstance(node, str):
        yield node
        inner = _embedded(node)
        if isinstance(inner, (dict, list)) or (isinstance(inner, str) and inner != node):
            yield from _walk(inner, seen)


class RaggedRow(ValueError):
    """A CSV row with more cells than its header: its extra cells have no column, so they'd go unread."""


def _csv_dialect(kind: str, text: str) -> tuple[str, str]:
    """The delimiter and the rows' text: Excel's first-line `sep=X` names X and isn't a row."""
    first, _, rest = text.partition("\n")
    if hint := re.fullmatch(r"sep=(.)\r?", first):
        return hint.group(1), rest
    return "\t" if kind == "tsv" else ",", text


def _csv_item_header(kind: str, text: str) -> list[str] | None:
    """The first row holding an item key, under the file's delimiter and then each of CSV_DELIMITERS: a header
    under a title line, or under a delimiter the suffix doesn't name, is still one."""
    delimiter, body = _csv_dialect(kind, text)
    for candidate in dict.fromkeys((delimiter, *CSV_DELIMITERS)):
        try:
            for row in csv.reader(io.StringIO(body, newline=""), delimiter=candidate):
                if any(_is_item_key(cell) for cell in row):
                    return row
        except csv.Error:
            continue
    return None


def _documents(kind: str, text: str) -> list[Any]:
    """The parsed documents; raises on anything that doesn't parse."""
    if kind == "json":
        return [json.loads(text)]
    if kind == "jsonl":
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    if kind == "yaml":
        return list(yaml.safe_load_all(text))
    if kind == "markup":
        found = MARKUP_ITEM_KEY.search(text)
        return [{found.group(1) or found.group(2): UNREAD}] if found else []
    delimiter, body = _csv_dialect(kind, text)
    rows = list(csv.reader(io.StringIO(body, newline=""), delimiter=delimiter, strict=True))
    if not rows:
        return []
    header = rows[0]
    if any(len(row) > len(header) for row in rows[1:]):
        raise RaggedRow
    return [header, *({h: cell for h, cell in zip(header, row)} for row in rows[1:])]


def _ref_problems(field: str, refs: Any) -> list[str]:
    if not isinstance(refs, list):
        return [f"golden_route.{field} is not a list"]
    out = []
    for ref in refs:
        if not isinstance(ref, dict) or not isinstance(ref.get("ref"), str):
            out.append(f"golden_route.{field} holds an entry with no ref")
        elif ref.get("kind") not in DEMO_ASSET_KINDS:
            out.append(f"golden_route.{field} kind {ref.get('kind')!r} names no main.demo asset")
        elif not _is_demo_ref(tuple(p.strip("`").lower() for p in ref["ref"].split("."))):
            out.append(f"golden_route.{field} ref {ref['ref']!r} is not main.demo.<name>")
    return out


def _sql_problems(sql: Any) -> list[str]:
    if sql is None:
        return []
    if not isinstance(sql, str):
        return ["golden_route.sql is not a string"]
    try:
        statements = [s for s in sqlglot.parse(sql, read="databricks") if s is not None]
    except sqlglot.errors.SqlglotError:
        return ["golden_route.sql doesn't parse"]
    out = []
    for statement in statements:
        ctes = {cte.alias_or_name.lower() for cte in statement.find_all(exp.CTE)}
        for table in statement.find_all(exp.Table):
            name = (table.catalog.lower(), table.db.lower(), table.name.lower())
            if not name[0] and not name[1] and name[2] in ctes:
                continue
            if name[:2] != DEMO:
                out.append(f"golden_route.sql reads {'.'.join(p for p in name if p)!r}, not main.demo")
    return out


def _route_problems(route: Any) -> list[str]:
    """A route on an allowed path: null, a schema node, the field's own name, or a route of main.demo assets."""
    if route is None or _is_schema(route) or route == "golden_route":
        return []
    if not isinstance(route, dict):
        return ["golden_route is not a route"]
    out = [f"golden_route field {k!r} is not in package/benchmark.yaml" for k in route if k not in ROUTE_FIELDS]
    for field in ROUTE_REF_LISTS:
        if field in route:
            out += _ref_problems(field, route[field])
    out += _sql_problems(route.get("sql"))
    out += [f"golden_route.{field} {why}" for field, why in ROUTE_NULL_FIELDS.items() if route.get(field) is not None]
    return out


def _item_problems(item: dict) -> list[str]:
    """One mapping holding an item key, on an allowed path."""
    if any(v is UNREAD for v in item.values()):
        return ["an item key's value can't be read, so it can't be checked and it's refused"]
    out = []
    keys = {_norm_key(k): k for k in item}
    out += [f"item key {k!r} is not in package/benchmark.yaml" for n, k in keys.items()
            if _is_item_key(n) and n not in ITEM_KEYS]
    if not any(_is_item_key(n) for n in keys):
        out.append("a table of item columns can't be checked, so it's refused")
    if "keystrength" in keys:
        value = item[keys["keystrength"]]
        if not (_is_schema(value) or (isinstance(value, str) and (value in KEY_STRENGTHS or value == "key_strength"))):
            out.append(f"key_strength {value!r} is not one of package/benchmark.yaml's strengths")
    if "goldenroute" in keys:
        out += _route_problems(item[keys["goldenroute"]])
    provenance = item.get("provenance")
    if isinstance(provenance, dict) and not _is_schema(provenance):
        if provenance.get("source") not in PROVENANCE_SOURCES:
            out.append(f"provenance.source {provenance.get('source')!r} names an asset")
    elif provenance is not None and not _is_schema(provenance) and provenance != "provenance":
        out.append("provenance is not a provenance")
    return out


def _component_matches(part: str, declared: str | re.Pattern) -> bool:
    return bool(declared.fullmatch(part)) if isinstance(declared, re.Pattern) else part == declared


def _allowed(parts: tuple[str, ...]) -> bool:
    return any(len(parts) > len(root) and all(_component_matches(p, d) for p, d in zip(parts, root))
               for root in ALLOWED_ROOTS)


def _kind(suffixes: list[str]) -> str | None:
    """The STRUCTURED kind of a file with these (lowercased) suffixes, read past a copy's backup suffixes."""
    read = [s.rstrip("~") for s in suffixes]
    while read and (read[-1] in BACKUP_SUFFIXES or read[-1] in ("", ".")):
        read.pop()
    return STRUCTURED.get(read[-1]) if read else None


def _is_text(data: bytes) -> bool:
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def check_file(path: str, data: bytes | None) -> list[str]:
    """Problems with one tracked file, `<path>: <form>: <detail>`, path rules first. `data` None: path rules
    only."""
    parts = PurePosixPath(path).parts
    problems: list[str] = []
    if EXPORT_FOLDER in (p.lower() for p in parts[:-1]):
        problems.append(f"{path}: generated-folder: under the generate job's export folder {EXPORT_FOLDER}/")
    if any(DATASET_NAME.fullmatch(p.lower()) for part in parts for p in part.split(".")):
        problems.append(f"{path}: dataset-path: the path names a benchmark_<s>__b<N> dataset")
    suffixes = [s.lower() for s in PurePosixPath(parts[-1]).suffixes]
    kind = _kind(suffixes)
    not_text = (kind is None and data is not None and (suffixes or [""])[-1] not in BINARY_OK
                and not _is_text(data))
    if not_text or any(s.rstrip("~") in BINARY_DATA for s in suffixes):
        problems.append(f"{path}: binary-data: {''.join(suffixes) or 'a file with no suffix'} can't be read, "
                        "so it's refused")
    if kind is None or data is None:
        return problems
    try:
        text = data.decode("utf-8-sig")
        documents = _documents(kind, text)
    except (UnicodeDecodeError, ValueError, yaml.YAMLError, csv.Error, RecursionError) as exc:
        if path not in UNPARSEABLE_OK:
            problems.append(f"{path}: unparseable: {type(exc).__name__}")
        return problems
    if path in UNPARSEABLE_OK:
        problems.append(f"{path}: stale-exception: listed in UNPARSEABLE_OK but it parses")
    seen: set[int] = set()
    try:
        per_document = [list(_walk(doc, seen)) for doc in documents]
    except RecursionError:
        problems.append(f"{path}: unparseable: nested too deep to read")
        return problems
    nodes = [n for doc_nodes in per_document for n in doc_nodes]
    items = [item for item in map(_as_item, nodes) if item is not None]
    items += [table for doc_nodes in per_document for table in _column_tables(doc_nodes)]
    if kind in ("csv", "tsv") and (header := _csv_item_header(kind, text)) is not None:
        items.insert(0, dict.fromkeys(header))
    datasets = sorted({".".join(name) for n in nodes if isinstance(n, str)
                       for name in dotted_names(n) if _is_dataset(name)})
    tabled = kind not in ("csv", "tsv") and _tabled(nodes, documents)
    if not _allowed(parts):
        if items or tabled:
            count = len(items) + (1 if tabled and not items else 0)
            problems.append(f"{path}: item: {count} mapping(s) with golden_route or key_strength")
        if datasets:
            problems.append(f"{path}: dataset-ref: {', '.join(datasets)}")
        return problems
    if kind in ("csv", "tsv") and items:
        reasons = ["a tabular benchmark can't be checked, so it's refused"]
    else:
        reasons = [r for item in items for r in _item_problems(item)]
    if tabled:
        reasons.append("a table of item columns can't be checked, so it's refused")
    reasons += [f"dataset {name!r} is not main.demo.benchmark_<s>__b<N>" for name in datasets
                if not _is_demo_ref(tuple(name.split(".")))]
    problems += [f"{path}: allowed-path: {r}" for r in dict.fromkeys(reasons)]
    return problems


def _tabled(nodes: list[Any], documents: list[Any]) -> bool:
    """A table of item columns, in any layout (AC-20.1): a file whose column names and row arrays have the same
    width. The names are a list holding an item key (a header row, a list of names, or descriptors whose values name
    their columns); the rows are lists of lists, or a document of a multi-document file (a JSON Lines header or row).
    The layouts the guard reads by name (_column_tables, _is_item) are cases of it, and this rule closes the rest, so
    a table it doesn't list still fails closed. A schema that names item columns with no row arrays is not one, and
    neither is a contract's example rows of another width."""
    widths = {len(r) for n in nodes if isinstance(n, list) for r in n if isinstance(r, list)}
    if len(documents) > 1:
        widths |= {len(d) for d in documents if isinstance(d, list)}
    if not widths:
        return False
    for n in nodes:
        if not (isinstance(n, list) and n and len(n) in widths):
            continue
        if any(isinstance(v, str) and _is_item_key(v) for v in n):
            return True
        if all(isinstance(d, dict) for d in n) and any(
                isinstance(v, str) and _is_item_key(v) for d in n for v in d.values()):
            return True
    return False


def _git(root: Path, *args: str) -> bytes:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, check=True).stdout


def tracked_files(root: Path, rev: str | None = None) -> Iterable[tuple[str, bytes]]:
    """(path, bytes) for every tracked file, as it would be committed: its staged blob (or its blob at REV), never
    the working tree's copy. Submodules have no blob and are skipped."""
    if rev is None:
        listing = _git(root, "ls-files", "-s", "-z")
    else:
        listing = _git(root, "ls-tree", "-r", "-z", "--full-tree", rev)
    blobs: list[tuple[str, str]] = []
    for entry in listing.decode().split("\0"):
        if entry:
            meta, path = entry.split("\t", 1)
            fields = meta.split()
            if fields[0] != "160000":
                blobs.append((path, fields[2] if rev is not None else fields[1]))
    out = subprocess.run(["git", "-C", str(root), "cat-file", "--batch"], check=True, capture_output=True,
                         input="".join(f"{blob}\n" for _, blob in blobs).encode()).stdout
    pos = 0
    for path, blob in blobs:
        end = out.index(b"\n", pos)
        header = out[pos:end].split()
        if len(header) != 3:
            raise OSError(f"{path}: git has no blob {blob}")
        size = int(header[2])
        yield path, out[end + 1:end + 1 + size]
        pos = end + 1 + size + 1


def check_tree(root: Path, rev: str | None = None) -> list[str]:
    """The production entry point: every tracked file's problems, then each exception that is no longer tracked."""
    problems: list[str] = []
    paths = set()
    for path, data in tracked_files(root, rev):
        paths.add(path)
        problems += check_file(path, data)
    problems += [f"{p}: stale-exception: listed in UNPARSEABLE_OK but not tracked" for p in sorted(UNPARSEABLE_OK)
                 if p not in paths]
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--rev", help="check the files at this commit, read in memory")
    args = parser.parse_args(argv)
    try:
        problems = check_tree(args.root, args.rev)
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"no_generated_benchmarks: can't read the tree: {exc}", file=sys.stderr)
        return 2
    for problem in problems:
        print(problem)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
