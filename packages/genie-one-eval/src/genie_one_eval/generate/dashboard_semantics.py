"""A dashboard's owner definitions, from its serialized body (package/scope.yaml 1.25
``dashboard_semantics``; SPK-39's shape in .harness/reports/spk-39-dashboard-shape.md).

Pure over the body it's handed (a JSON string, or None when it couldn't be read); nothing from Auto-Optimize
. The rules:

- a widget field whose expression is one aggregate (SUM, COUNT, COUNT(DISTINCT), COUNT_IF, AVG, MIN, MAX) over one
  back-quoted column, on a dataset that reads one table (bound by ``asset_name``, or SQL whose read set is one
  table), passing ``table_lint`` as ``SELECT <expr> FROM <table>``, is a measure definition with source
  ``dashboard_field`` and id ``<dashboard_id>/<dataset>/<field>``. A field used by several widgets is one entry; a
  second field with one name and another expression is ``duplicate_field`` (the first stays);
- a MEASURE() field is the metric view's own and is never a definition here (``function_not_allowed``);
- a query's filter on a one-table dataset that passes ``table_lint`` as ``SELECT COUNT(*) FROM <table> WHERE
  <expr>`` is a filter candidate, id ``<dataset>/filter-<n>``;
- a plain column or a time grain is a dimension and neither a definition nor a skip;
- every field, filter or dataset not used is skipped with its reason (``DASHBOARD_SKIP_REASONS``), and a body
  outside the shape is one ``dashboard`` entry, ``dashboard_unreadable``, with nothing else read from it.

No title, page or widget name reaches the record: only dataset and field names, as ids.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping

from genie_one_eval.contracts.scope import DashboardSemantics
from genie_one_eval.generate import table_lint
from genie_one_eval.generate.ported.usage import canonical_ref
from genie_one_eval.generate.scope import _AGGREGATES, _stated, query_tables
from genie_one_eval.generate.semantics import is_field_name
from genie_one_eval.sqlcheck import SqlParseError, tokenize

ONE_COLUMN = ("SUM", "COUNT", "COUNT_IF", "AVG", "MIN", "MAX")  # 32.1's aggregates
_LINT_REASONS = {"unknown_name": "unknown_name", "function_not_allowed": "function_not_allowed"}


class _Unreadable(Exception):
    """The body is outside the shape: the whole dashboard is one dashboard_unreadable entry."""


def _unreadable_record(dashboard_id: str) -> dict:
    return {"dashboard_id": dashboard_id, "measures": [], "filters": [],
            "skipped": [{"kind": "dashboard", "id": "", "reason": "dashboard_unreadable"}]}


def dashboard_semantics(dashboard_id: str, serialized_dashboard, columns_by_table: Mapping[str, Collection[str]]
                        ) -> DashboardSemantics:
    """The dashboard's measure definitions and filter candidates over ``columns_by_table`` (each table ref the scope
    read, to its column names)."""
    columns = {canonical_ref(ref): list(cols) for ref, cols in columns_by_table.items() if canonical_ref(ref)}
    record = {"dashboard_id": dashboard_id, "measures": [], "filters": [], "skipped": []}
    try:
        return DashboardSemantics.model_validate(_read(dashboard_id, serialized_dashboard, columns, record))
    except _Unreadable:
        return DashboardSemantics.model_validate(_unreadable_record(dashboard_id))


def _name(value) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _doc(body) -> dict:
    if not isinstance(body, str):
        raise _Unreadable
    try:
        doc = json.loads(body)
    except ValueError:
        raise _Unreadable from None
    if not isinstance(doc, dict):
        raise _Unreadable
    return doc


def _objects(value, *, required: bool = False) -> list[dict]:
    if value is None and not required:
        return []
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise _Unreadable
    return value


def _dataset_table(ds: dict, columns: Mapping[str, list]) -> tuple[str | None, str | None]:
    """(the one table the dataset reads, None), or (None, the dataset's reason)."""
    if ds.get("parameters"):
        return None, "parameterized"
    if ds.get("queryLines") is not None:
        try:  # the stated catalog and schema are read by scope's one reader (a value that isn't a name refuses)
            tables = query_tables("".join(ds["queryLines"]), catalog=_stated(ds, "catalog"),
                                  schema=_stated(ds, "schema"))
        except OSError:
            return None, "unparseable_sql"
        if not tables:
            return None, "not_one_table"
        if len(set(tables)) > 1:
            return None, "joined_dataset"
        return tables[0].lower(), None
    name = ds["asset_name"]
    try:
        catalog, schema = _stated(ds, "catalog"), _stated(ds, "schema")
    except OSError:
        return None, "not_one_table"
    full = canonical_ref(name) or (canonical_ref(f"{catalog}.{schema}.{name}") if catalog and schema else None)
    return (full, None) if full is not None else (None, "not_one_table")


def _read(dashboard_id: str, body, columns: Mapping[str, list], record: dict) -> dict:
    doc = _doc(body)
    datasets: dict[str, dict] = {}
    for ds in _objects(doc.get("datasets"), required=True):
        name = _name(ds.get("name"))
        if name is None or name in datasets:
            raise _Unreadable
        lines, asset = ds.get("queryLines"), ds.get("asset_name")
        if (lines is None) == (asset is None):  # exactly one of SQL or a bound asset
            raise _Unreadable
        if lines is not None and not (isinstance(lines, list) and lines and all(isinstance(x, str) for x in lines)):
            raise _Unreadable
        if asset is not None and _name(asset) is None:
            raise _Unreadable
        if any(key in ds and _name(ds[key]) is None for key in ("catalog", "schema")):
            raise _Unreadable
        computed = _objects(ds.get("columns"))
        if not all(_name(c.get("displayName")) is not None for c in computed):
            raise _Unreadable
        datasets[name] = {**ds, "_computed": {c["displayName"].casefold() for c in computed}}
    pages = _objects(doc.get("pages"), required=True)
    queries: list[tuple[str, list[dict], list[dict]]] = []
    for page in pages:
        for item in _objects(page.get("layout")):
            widget = item.get("widget")
            if widget is None:
                continue
            if not isinstance(widget, dict):
                raise _Unreadable
            for q in _objects(widget.get("queries")):
                query = q.get("query")
                if not isinstance(query, dict):
                    raise _Unreadable
                ds_name = _name(query.get("datasetName"))
                fields = _objects(query.get("fields"))
                filters = _objects(query.get("filters"))
                if ds_name is None or ds_name not in datasets:
                    raise _Unreadable
                if not all(_name(f.get("name")) is not None and isinstance(f.get("expression"), str) for f in fields):
                    raise _Unreadable
                if not all(isinstance(f.get("expression"), str) for f in filters):
                    raise _Unreadable
                queries.append((ds_name, fields, filters))

    info: dict[str, tuple[str | None, str | None]] = {}
    for name, ds in datasets.items():
        table, reason = _dataset_table(ds, columns)
        info[name] = (table, reason)
        if reason is not None:
            record["skipped"].append({"kind": "dataset", "id": name, "reason": reason})

    seen: dict[tuple[str, str], str] = {}
    filtered: set[tuple[str, str]] = set()
    for ds_name, fields, filters in queries:
        table, reason = info[ds_name]
        for field in fields:
            _field(dashboard_id, ds_name, field, datasets[ds_name], table, reason, columns, record, seen)
        for i, f in enumerate(filters):
            _filter(dashboard_id, ds_name, i, f["expression"], table, reason, columns, record, filtered)
    return record


def _field(dashboard_id, ds_name, field, ds, table, reason, columns, record, seen) -> None:
    name, expr = field["name"], field["expression"]
    key = (ds_name, name)
    if key in seen:
        if seen[key] != expr:
            record["skipped"].append({"kind": "field", "id": f"{ds_name}/{name}", "reason": "duplicate_field"})
        return
    seen[key] = expr
    kind = _kind(expr)
    if kind is None:  # a dimension
        return

    def skip(why: str) -> None:
        record["skipped"].append({"kind": "field", "id": f"{ds_name}/{name}", "reason": why})

    if reason is not None:
        return skip(reason)
    if kind != "measure":
        return skip(kind)
    if _computed_refs(expr, ds["_computed"]):
        return skip("computed_column")
    if table not in columns:
        return skip("table_unread")
    if not is_field_name(name):
        return skip("unknown_name")
    codes = table_lint.lint(f"SELECT {expr} FROM {table}", asset_ref=table, columns=columns[table])
    if codes:
        return skip(_LINT_REASONS.get(codes[0], "unparseable_sql"))
    record["measures"].append({"asset_ref": table, "name": name, "expr": expr,
                               "source": {"kind": "dashboard_field", "id": f"{dashboard_id}/{ds_name}/{name}"}})


def _filter(dashboard_id, ds_name, index, expr, table, reason, columns, record, filtered) -> None:
    fid = f"{ds_name}/filter-{index}"

    def skip(why: str) -> None:
        record["skipped"].append({"kind": "filter", "id": fid, "reason": why})

    if reason is not None:
        return skip(reason)
    if table not in columns:
        return skip("table_unread")
    try:
        tokens = tokenize(expr)
    except SqlParseError:
        return skip("unparseable_sql")
    if _has_aggregate(tokens):
        return skip("unparseable_sql")
    codes = table_lint.lint(f"SELECT COUNT(*) FROM {table} WHERE {expr}", asset_ref=table, columns=columns[table])
    if codes:
        return skip(_LINT_REASONS.get(codes[0], "unparseable_sql"))
    if (table, expr) in filtered:
        return
    filtered.add((table, expr))
    record["filters"].append({"asset_ref": table, "expr": expr,
                              "source": {"kind": "dashboard_field", "id": f"{dashboard_id}/{fid}"}})


def _has_aggregate(tokens) -> bool:
    return any(t.kind == "word" and t.value in _AGGREGATES and i + 1 < len(tokens) and tokens[i + 1].text == "("
               for i, t in enumerate(tokens))


def _kind(expr: str) -> str | None:
    """'measure' for one aggregate over one column; a reason for a field that is a definition's shape but not that;
    None for a dimension (a plain column, a time grain, any expression without an aggregate)."""
    try:
        tokens = tokenize(expr)
    except SqlParseError:
        return "unparseable_sql"
    if any(t.kind == "word" and t.value == "MEASURE" and i + 1 < len(tokens) and tokens[i + 1].text == "("
           for i, t in enumerate(tokens)):
        return "function_not_allowed"
    if not _has_aggregate(tokens):
        return None
    return "measure" if _one_column(tokens) else "not_one_aggregate"


def _one_column(tokens) -> bool:
    """``FN(col)`` or ``COUNT(DISTINCT col)`` over one back-quoted column, FN one of ONE_COLUMN."""
    if len(tokens) < 4 or tokens[0].kind != "word" or tokens[0].value not in ONE_COLUMN:
        return False
    if tokens[1].text != "(" or tokens[-1].text != ")":
        return False
    inner = tokens[2:-1]
    if inner and inner[0].kind == "word" and inner[0].value == "DISTINCT":
        if tokens[0].value != "COUNT":
            return False
        inner = inner[1:]
    return len(inner) == 1 and inner[0].kind == "ident"


def _computed_refs(expr: str, computed: set[str]) -> bool:
    tokens = tokenize(expr)
    return any(t.kind in ("word", "ident") and str(t.value).casefold() in computed for t in tokens)
