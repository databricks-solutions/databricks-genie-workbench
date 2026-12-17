"""Asset semantics: a metric view's measures, dimensions and time dimensions (F-076,
AC-WI-M3G-03.1, which the coverage planner imports).

The catalog is the truth: when the view's columns carry their roles (``catalog``: each column's name,
type, ``metric_view.type`` role and ``metric_view.expr``, as ``tables.get`` gives them), the measures and dimensions
are those columns, in their order, after Databricks has expanded wildcards and derived unnamed fields. The YAML is
then a cross-check: when this module can read its fields whole, their names must be the catalog's
(``catalog_yaml_disagree``); when it can't (a wildcard, a derived name, a spec version it doesn't know), the catalog
stands alone. Columns of which some carry a role and some don't are ``catalog_partial``.

With no roles in the catalog (an older runtime, a test double), ``metric_view_semantics`` reads the YAML itself
(versions 0.1 and 1.1; ``fields`` or its synonym ``dimensions``, not both). The YAML carries no column types, so they
come from the view's column metadata (``column_types``, name to type text); a name it doesn't list has type None.

Either way, a view with ``parameters`` is refused (``parameterized``): it is called as a table-valued function with
values a scope doesn't hold. A view may have only fields or only measures; one with neither is ``no_fields``. A
time dimension is one whose type is DATE, TIMESTAMP or TIMESTAMP_NTZ, or whose ``expr`` is a ``DATE_TRUNC``
call.

Fail closed: YAML that is malformed, partial or truncated is a ``SemanticsError`` whose only arg is a
code from ``CODES``. It carries no source text, and a list it can't read is never read as empty.
Every dimension and measure name must pass ``is_field_name``, since ``measure_sql`` writes these names, and
only these, into SQL, always back-quoted. Display names such as `Defect Status` pass; a name holding a
back-quote, a newline or any other control character, or over 255 characters, refuses the view (``bad_name``).
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

import yaml

from genie_one_eval.sqlcheck import SqlParseError, tokenize

VERSIONS = ("0.1", "1.1")
TIME_TYPES = frozenset({"DATE", "TIMESTAMP", "TIMESTAMP_NTZ"})
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")  # each part of an asset ref
# GQ-5 (scope 1.46 count_of_everything): a bare COUNT over the rows: COUNT(*), COUNT or COUNT(<column>), nothing
# before or after it (no DISTINCT, FILTER or CASE, no arithmetic): the measure counts every row of the asset.
_BARE_COUNT = re.compile(r"COUNT\(\s*(?:\*|1|`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)\s*\)", re.IGNORECASE)


def counts_every_row_expr(expr: object) -> bool:
    """Whether a measure's expression is a bare COUNT over every row (scope 1.46 count_of_everything); the reader
    marks such measures in ``AssetSemantics.counts_all``, and generate/question_rules.py reads that."""
    return isinstance(expr, str) and _BARE_COUNT.fullmatch(expr.strip()) is not None
MAX_FIELD_NAME = 255


def is_field_name(name: object) -> bool:
    """A dimension or measure name the builder may write, always back-quoted (the lead's Q-09 ruling, from
    P-01's real view: display names like `Defect Status` and `Aircraft Age (Years)`). It must be non-empty, at
    most 255 characters, and free of back-quotes and of every Unicode category C character, newlines included.
    A quoting rule, not an allow-list of shapes."""
    return (
        isinstance(name, str) and bool(name.strip()) and len(name) <= MAX_FIELD_NAME and "`" not in name
        and not any(unicodedata.category(ch).startswith("C") for ch in name)
    )

CODES = (
    "empty_yaml", "yaml_unparseable", "duplicate_key", "not_a_mapping", "unsupported_version", "no_source",
    "no_measures", "no_dimensions", "bad_field", "bad_name", "duplicate_name", "bad_asset_ref", "bad_column_types",
    "no_fields", "fields_and_dimensions", "parameterized", "bad_catalog", "catalog_partial", "unknown_role",
    "catalog_yaml_disagree",
)
ROLES = ("measure", "dimension")  # a metric view column's ``metric_view.type`` in the catalog


@dataclass(frozen=True)
class Field:
    name: str
    type: str | None  # as the metric view YAML or the column metadata writes it; None when absent


@dataclass(frozen=True)
class AssetSemantics:
    asset_ref: str  # ResolvedAsset.ref
    measures: tuple[Field, ...]
    dimensions: tuple[Field, ...]
    time_dimensions: tuple[Field, ...]  # a subset of dimensions, by name
    # "table" for a table or view's record (table_semantics.as_asset_semantics), which measure_sql never
    # builds over; and each measure's definition source, by name (a metric view's: none listed, the view itself).
    kind: str = "metric_view"
    sources: tuple[tuple[str, Any], ...] = ()  # (measure name, contracts.scope.SemanticSource)
    # AC-WI-M3G-34.10 (benchmark 1.36): the measures a second independent source confirms with no conflict, read off
    # the merged record (levels.measure_confirmed); the planner and the route read the same set
    confirmed: tuple[str, ...] = ()
    # G5 (the lead's walk): a table's identifier-like columns (its join keys: a code, an id), which are never dimensions
    # and so never a group-by, only a join's shared column.
    keys: tuple[str, ...] = ()
    # GQ-5 (scope 1.46 count_of_everything): a metric view's measures whose expression is a bare COUNT over every row
    # (counts_every_row_expr), read here once from the expressions the reader sees.
    counts_all: tuple[str, ...] = ()
    # DB5 (benchmark 1.71): a table's measure expressions, by name (table_semantics.as_asset_semantics), so the planner
    # and the route read one statement against one definition when they decide whether it answers a cell. JL-2
    # (benchmark 1.73): a metric view's too, as the reader sees them, the quality judge's definition text.
    exprs: tuple[tuple[str, str], ...] = ()


class SemanticsError(ValueError):
    """``args[0]`` is one of ``CODES``; carries no source text."""


class _UniqueKeyLoader(yaml.SafeLoader):
    """A safe loader that refuses a mapping holding one key twice (PyYAML keeps the last silently)."""


def _no_duplicates(loader: _UniqueKeyLoader, node: yaml.MappingNode, deep: bool = False) -> dict:
    seen = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in seen:
            raise SemanticsError("duplicate_key")
        seen.add(key)
    return loader.construct_mapping(node, deep)


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _no_duplicates)


def is_asset_ref(ref: Any) -> bool:
    """catalog.schema.name, each part a plain identifier."""
    parts = ref.split(".") if isinstance(ref, str) else []
    return len(parts) == 3 and all(NAME.fullmatch(p) for p in parts)


def _complete_expr(expr: Any) -> bool:
    """A non-empty expression that tokenizes and whose brackets balance (a truncated one doesn't)."""
    if not isinstance(expr, str) or not expr.strip():
        return False
    try:
        tokens = tokenize(expr)
    except SqlParseError:
        return False
    depth = 0
    for t in tokens:
        if t.kind == "semi":
            return False
        if t.kind == "punct" and t.text == "(":
            depth += 1
        elif t.kind == "punct" and t.text == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and bool(tokens)


def _is_date_trunc(expr: str) -> bool:
    tokens = tokenize(expr)
    if len(tokens) < 3 or tokens[0].kind != "word" or tokens[0].value != "DATE_TRUNC":
        return False
    if tokens[1].text != "(" or tokens[-1].text != ")":
        return False
    depth = 0
    for i, t in enumerate(tokens[1:], start=1):  # the call's own brackets close at the last token
        depth += t.text == "(" and t.kind == "punct"
        depth -= t.text == ")" and t.kind == "punct"
        if depth == 0 and i != len(tokens) - 1:
            return False
    return True


def _entries(document: Mapping, key: str, missing: str) -> list[tuple[str, str]]:
    """A field list's (name, expr) entries; an absent list is empty (a view may have only fields or only measures),
    a list that isn't one is ``missing``."""
    if key not in document:
        return []
    items = document[key]
    if not isinstance(items, list):
        raise SemanticsError(missing)
    out = []
    for item in items:
        if not isinstance(item, Mapping) or "name" not in item or "expr" not in item:
            raise SemanticsError("bad_field")
        name, expr = item["name"], item["expr"]
        if not is_field_name(name):
            raise SemanticsError("bad_name")
        if not _complete_expr(expr):
            raise SemanticsError("bad_field")
        out.append((name, expr))
    return out


def _document(yaml_text: Any) -> Mapping:
    if not isinstance(yaml_text, str) or not yaml_text.strip():
        raise SemanticsError("empty_yaml")
    try:
        document = yaml.load(yaml_text, Loader=_UniqueKeyLoader)  # noqa: S506 (a SafeLoader subclass)
    except SemanticsError:
        raise
    except Exception:  # any parser failure; its message quotes the source, so it is dropped
        raise SemanticsError("yaml_unparseable") from None
    if not isinstance(document, Mapping):
        raise SemanticsError("not_a_mapping")
    if document.get("parameters"):
        raise SemanticsError("parameterized")
    return document


def _yaml_fields(document: Mapping) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """The YAML's (measures, dimensions) as (name, expr) entries, read whole, or ``SemanticsError``."""
    if str(document.get("version")) not in VERSIONS:
        raise SemanticsError("unsupported_version")
    source = document.get("source")
    if not isinstance(source, str) or not source.strip():
        raise SemanticsError("no_source")
    if "fields" in document and "dimensions" in document:
        raise SemanticsError("fields_and_dimensions")
    measures = _entries(document, "measures", "no_measures")
    dimensions = _entries(document, "fields" if "fields" in document else "dimensions", "no_dimensions")
    if not measures and not dimensions:
        raise SemanticsError("no_fields")
    return measures, dimensions


def _semantics(asset_ref: str, measures: list[tuple[str, str | None, str | None]],
               dimensions: list[tuple[str, str | None, str | None]]) -> AssetSemantics:
    """(name, type, expr) entries to semantics: names unique as Databricks resolves them, time dimensions marked."""
    names = [n for n, _, _ in measures] + [n for n, _, _ in dimensions]
    if len({n.casefold() for n in names}) != len(names):
        raise SemanticsError("duplicate_name")
    dims = tuple(Field(n, t) for n, t, _ in dimensions)
    time = tuple(f for f, (_, _, expr) in zip(dims, dimensions)
                 if (f.type or "").strip().upper() in TIME_TYPES
                 or (isinstance(expr, str) and _complete_expr(expr) and _is_date_trunc(expr)))
    counts_all = tuple(n for n, _, expr in measures if counts_every_row_expr(expr))
    # JL-2 (benchmark 1.73): a metric view's measure expressions are its owner's definitions (levels.owner_definitions)
    exprs = tuple((n, expr.strip()) for n, _, expr in measures if isinstance(expr, str) and expr.strip())
    return AssetSemantics(asset_ref, tuple(Field(n, t) for n, t, _ in measures), dims, time, counts_all=counts_all,
                          exprs=exprs)


def _roles(catalog: Any) -> bool:
    """True when every column carries a role, False when none does (the YAML is read instead), and
    ``SemanticsError`` for a catalog that isn't a list of columns or in which only some carry one."""
    if not isinstance(catalog, (list, tuple)) or not all(
            isinstance(c, Mapping) and set(c) == {"name", "type", "role", "expr"} for c in catalog):
        raise SemanticsError("bad_catalog")
    roles = [c["role"] for c in catalog]
    if all(r is None for r in roles):
        return False
    if any(r is None for r in roles):
        raise SemanticsError("catalog_partial")
    if any(r not in ROLES for r in roles):
        raise SemanticsError("unknown_role")
    return True


def _from_catalog(asset_ref: str, catalog, document: Mapping) -> AssetSemantics:
    entries = {role: [] for role in ROLES}
    for c in catalog:
        if not is_field_name(c["name"]):
            raise SemanticsError("bad_name")
        if not all(v is None or isinstance(v, str) for v in (c["type"], c["expr"])):
            raise SemanticsError("bad_catalog")
        entries[c["role"]].append((c["name"], c["type"], c["expr"]))
    sem = _semantics(asset_ref, entries["measure"], entries["dimension"])
    try:
        yaml_measures, yaml_dimensions = _yaml_fields(document)
    except SemanticsError:  # a wildcard, a derived name, a version this reader doesn't know: the catalog stands
        return sem

    def fold(items) -> list[str]:
        return sorted(n.casefold() for n, *_ in items)

    if fold(yaml_measures) != fold(entries["measure"]) or fold(yaml_dimensions) != fold(entries["dimension"]):
        raise SemanticsError("catalog_yaml_disagree")
    return sem


def metric_view_source(yaml_text: str) -> str | None:
    """The table a metric view reads, from its YAML's ``source`` (decision (b), 2026-11-22: the join evidence is read
    from the source tables' keys). None when the YAML names none, or names one that isn't a string; a YAML that doesn't
    read raises ``SemanticsError``, as ``metric_view_semantics`` does."""
    value = _document(yaml_text).get("source")
    return value.strip() if isinstance(value, str) and value.strip() else None


def metric_view_semantics(asset_ref: str, yaml_text: str, *, column_types: Mapping[str, str] | None = None,
                          catalog: Sequence[Mapping[str, Any]] | None = None) -> AssetSemantics:
    """The view's measures, dimensions and time dimensions: the catalog's columns in their order when they carry
    their roles, else the YAML's entries in its order. Raises ``SemanticsError`` (a code only) on anything it can't
    read whole."""
    if not is_asset_ref(asset_ref):
        raise SemanticsError("bad_asset_ref")
    if column_types is not None and not (
        isinstance(column_types, Mapping)
        and all(isinstance(k, str) and isinstance(v, str) for k, v in column_types.items())
    ):
        raise SemanticsError("bad_column_types")
    document = _document(yaml_text)
    if catalog is not None and _roles(catalog):
        return _from_catalog(asset_ref, catalog, document)
    measures, dimensions = _yaml_fields(document)
    types = column_types or {}
    return _semantics(asset_ref, [(n, types.get(n), e) for n, e in measures],
                      [(n, types.get(n), e) for n, e in dimensions])
