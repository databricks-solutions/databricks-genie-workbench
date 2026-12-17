"""A table's or view's semantics, from its columns and key constraints (AC-WI-M3G-26.1 amended
2026-11-12 by the human; package/scope.yaml 1.5 ``table_semantics``).

Pure over the payload it's handed: ``generate/semantics_read.py`` makes the one ``tables.get`` call, as the
service principal, and hands this module plain mappings. The rules (Proposed):

- string, char, varchar and boolean columns are dimensions; date and timestamp columns are time dimensions too;
- ``COUNT(*)`` is always a measure, first, so a table with a readable column never reaches the planner with no
  semantics (``semantics_missing``);
- a numeric column is a measure where an owner's definition names it (a metric view, a Genie space SQL expression
  or a dashboard field, through WI-M3G-33's merge). A comment describes and never defines
 . G4 (the lead's walk): a numeric column that isn't identifier-like is also a candidate
  measure, Inferred: SUM, or AVG for a rate word (``aggregate_for``); its cells go to the two writers and the key is
  the agreed one, never one model's alone. An identifier-like column (``identifier_like``) is skipped with
  ``identifier``, and so is an identifier-like string column, which is never a dimension;
- key constraints are join keys, kept only when they read whole.

Every column is used once or skipped once with its reason, never dropped. A payload that isn't a list of columns
raises ``TableSemanticsError`` whose only arg is a code; it carries no payload text.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from genie_one_eval.contracts.scope import (
    JoinKey,
    SemanticSource,
    Skipped,
    TableDimension,
    TableMeasure,
    TableSemantics,
)
from genie_one_eval.generate import levels
from genie_one_eval.generate.semantics import (
    TIME_TYPES,
    AssetSemantics,
    Field,
    is_asset_ref,
    is_field_name,
)

COUNT_ALL = "COUNT(*)"
DIMENSION_TYPES = frozenset({"STRING", "CHAR", "VARCHAR", "BOOLEAN"})
NUMERIC_TYPES = frozenset({"TINYINT", "BYTE", "SMALLINT", "SHORT", "INT", "INTEGER", "BIGINT", "LONG", "FLOAT",
                           "REAL", "DOUBLE", "DECIMAL", "DEC", "NUMERIC"})
CODES = ("bad_asset_ref", "no_columns", "bad_column", "duplicate_name", "not_a_definition")
# measure_sql and the route refuse a field with no type; an untyped definition (a Genie expression) is handed over
# with this one, since table_lint, not the type, checks what its expression names.
UNTYPED = "UNTYPED"
_BASE_TYPE = re.compile(r"\s*([A-Za-z_]+)")


# G4 (the lead's walk): a name's tokens decide what a column is. An identifier (an id, a code, a number, a
# ticket) is never summed or grouped by; a rate word makes a numeric column an average, any other a sum.
ID_TOKENS = frozenset({"id", "ids", "key", "keys", "code", "codes", "no", "nbr", "num", "number", "numbers", "sku",
                       "uuid", "guid", "ref", "hash", "token", "serial", "zip", "postal", "phone", "ticket", "tickets",
                       "pnr", "barcode"})
RATE_TOKENS = frozenset({"rate", "rates", "pct", "percent", "percentage", "ratio", "share", "factor", "avg", "average",
                         "mean", "score", "index", "margin", "price"})
_TOKEN = re.compile(r"[a-z0-9]+")


def _tokens(name: str) -> list[str]:
    """A column name's words: split on _ and on a lower-to-upper camel boundary, lower-cased."""
    return _TOKEN.findall(re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower())


def identifier_like(name: str) -> bool:
    """Whether a column is an identifier by its name: one of its words is an identifier word (ID_TOKENS). A word that
    ends in ``number`` (invoice_number) counts too. Never a measure or a dimension."""
    return any(t in ID_TOKENS or t.endswith("number") for t in _tokens(name))


# G5 (the lead's walk): a numeric column named for a period is a time part of the table, never a measure: year, quarter,
# month, a fiscal period. With no date column, it is the table's grain: it groups (comparison, aggregation) and never sums.
TIME_PART_TOKENS = frozenset({"year", "years", "yr", "yrs", "quarter", "quarters", "qtr", "qtrs", "month", "months", "mo",
                              "week", "weeks", "wk", "day", "days", "hour", "hours", "minute", "minutes", "period",
                              "periods", "fiscal", "fy", "date", "dt"})


def entity_key_like(name: str) -> bool:
    """An identifier that names its entity (carrier_id, flight_number): identifier-like, with a word besides the
    identifier words. A bare id, code, key or number names only its own table's rows, so two tables sharing one relate
    nothing."""
    return identifier_like(name) and any(t not in ID_TOKENS and not t.endswith("number") for t in _tokens(name))


def time_part_like(name: str) -> bool:
    """Whether a column is a time part by its name: one of its words is a period word (TIME_PART_TOKENS)."""
    return any(t in TIME_PART_TOKENS for t in _tokens(name))


def measure_like(name: str, type_text: str | None) -> bool:
    """Whether a column is a candidate measure, the classifier's one rule: numeric, never an identifier
    (identifier_like) and never a time part (time_part_like). table_semantics' own classifier and an out_of_scope
    question's measure (special.outside_asset) both read it."""
    base = base_type(type_text) if isinstance(type_text, str) else None
    return base in NUMERIC_TYPES and not identifier_like(name) and not time_part_like(name)


def aggregate_for(name: str) -> str:
    """The aggregate a numeric candidate measure is computed with: AVG for a rate word in its name, else SUM."""
    return "AVG" if any(t in RATE_TOKENS for t in _tokens(name)) else "SUM"


# G9 (benchmark 1.54): a slowly changing dimension keeps its history in several rows per key. Its validity columns are found
# by name: a current flag (is_current, current_flag), or an end date (effective_to, valid_to, end_date, end_dt). A grouped
# cross joins on the current row only; a dimension with neither (and several rows per key) is never joined on its history.
VALIDITY_END_PAIRS = (("effective", "to"), ("valid", "to"), ("end", "date"), ("end", "dt"))
VALIDITY_TIME_TYPES = frozenset({"DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ"})


def current_flag_like(name: str) -> bool:
    """A current-row flag by name: one of its words is ``current`` (is_current, current_flag)."""
    return "current" in _tokens(name)


def validity_end_like(name: str) -> bool:
    """An end-of-validity column by name: two adjacent words are an end pair (effective_to, valid_to, end_date, end_dt)."""
    tokens = _tokens(name)
    return any(tuple(tokens[i:i + 2]) in VALIDITY_END_PAIRS for i in range(len(tokens) - 1))


# G9 (scope 1.43, the personal-name rule): a column that names a person is never a lookup, a grouping, a comparison, a top, a
# filter value or a grouped attribute in the default plan. By name: a person word beside ``name`` (first_name, full_name,
# passenger_name), or a contact word on its own (email, phone, mobile, ssn, dob, birthdate).
PERSON_NAME_WORDS = frozenset({"first", "last", "full", "given", "family", "middle", "surname", "passenger", "customer",
                               "employee", "contact", "traveler", "traveller", "person", "owner"})
PERSON_CONTACT_WORDS = frozenset({"email", "phone", "mobile", "ssn", "dob", "birthdate"})


def personal_name_like(name: str) -> bool:
    """Whether a column names a person, by its words (the personal-name rule, scope 1.43)."""
    tokens = set(_tokens(name))
    return bool(tokens & PERSON_CONTACT_WORDS) or ("name" in tokens and bool(tokens & PERSON_NAME_WORDS))


def current_row_sql(dimensions) -> str | None:
    """The filter that keeps a dimension table's current row: ``is_current`` true, else its end date null or after today.
    ``dimensions`` are (name, type) fields. None when the dimension has no validity column. Quoted names, as the route writes
    them; CURRENT_DATE is the closed list's bare built-in."""
    flag = next((n for n, t in dimensions if current_flag_like(n) and base_type(t) == "BOOLEAN"), None)
    if flag is not None:
        return f"`{flag}` = TRUE"
    end = next((n for n, t in dimensions if validity_end_like(n) and base_type(t) in VALIDITY_TIME_TYPES), None)
    if end is not None:
        return f"(`{end}` IS NULL OR `{end}` > CURRENT_DATE)"
    return None


class TableSemanticsError(ValueError):
    """``args[0]`` is one of ``CODES``; carries no payload text."""


def base_type(type_text: object) -> str | None:
    """The type's leading word, upper-cased (``decimal`` is DECIMAL, ``array<int>`` is ARRAY), or None."""
    match = _BASE_TYPE.match(type_text) if isinstance(type_text, str) else None
    return match.group(1).upper() if match else None


def _join_key(constraint: object, columns: set[str], source: SemanticSource) -> JoinKey | None:
    if not isinstance(constraint, Mapping):
        return None
    kind, cols = constraint.get("kind"), constraint.get("columns")
    parent, parent_cols = constraint.get("parent_table"), constraint.get("parent_columns")
    if kind not in ("primary", "foreign") or not isinstance(cols, (list, tuple)) or not cols:
        return None
    if not all(is_field_name(c) and c.casefold() in columns for c in cols):
        return None
    if kind == "primary":
        parent, parent_cols = None, []
    elif not (is_asset_ref(parent) and isinstance(parent_cols, (list, tuple)) and len(parent_cols) == len(cols)
              and all(is_field_name(c) for c in parent_cols)):
        return None
    return JoinKey(kind=kind, columns=list(cols), parent_table=parent, parent_columns=list(parent_cols),
                   source=source)


def table_semantics(asset_ref: str, columns: Sequence[Mapping], constraints: Sequence[Mapping] = ()) -> TableSemantics:
    """The table's record from its columns (``{name, type}`` each, in order) and its key constraints
    (``{kind, name, columns, parent_table, parent_columns}`` each)."""
    if not is_asset_ref(asset_ref):
        raise TableSemanticsError("bad_asset_ref")
    if not isinstance(columns, (list, tuple)) or not columns:
        raise TableSemanticsError("no_columns")
    if not all(isinstance(c, Mapping) and {"name", "type"} <= set(c) for c in columns):
        raise TableSemanticsError("bad_column")
    folded = [c["name"].casefold() for c in columns if isinstance(c["name"], str)]
    if len(folded) != len(set(folded)):
        raise TableSemanticsError("duplicate_name")

    by_table = SemanticSource(kind="table_columns", id=asset_ref)
    measures = [TableMeasure(name=COUNT_ALL, type="BIGINT", expr=COUNT_ALL, source=by_table)]
    dimensions, time, skipped = [], [], []
    for i, c in enumerate(columns):
        name, type_text = c["name"], c["type"]
        if not is_field_name(name):
            skipped.append(Skipped(name=f"col{i}", reason="bad_name"))
            continue
        if name.casefold() == COUNT_ALL.casefold():
            skipped.append(Skipped(name=name, reason="name_reserved"))
            continue
        base = base_type(type_text)
        if base is None:
            skipped.append(Skipped(name=name, reason="no_type"))
        elif base in TIME_TYPES or (base in DIMENSION_TYPES and not identifier_like(name)):
            dimensions.append(TableDimension(name=name, type=type_text, source=by_table))
            if base in TIME_TYPES:
                time.append(name)
        elif base in DIMENSION_TYPES:  # An identifier (ticket number, id) is never a dimension
            skipped.append(Skipped(name=name, reason="identifier"))
        elif base in NUMERIC_TYPES and time_part_like(name):  # A time part (year, quarter) is a dimension, never a measure
            dimensions.append(TableDimension(name=name, type=type_text, source=by_table))
            skipped.append(Skipped(name=name, reason="time_part"))
        elif base in NUMERIC_TYPES and identifier_like(name):  # An identifier is never summed
            skipped.append(Skipped(name=name, reason="identifier"))
        elif measure_like(name, type_text):  # A candidate measure, Inferred: agreed by two writers, never one model
            measures.append(TableMeasure(name=name, type=type_text, expr=f"{aggregate_for(name)}({name})",
                                         source=by_table))
        else:
            skipped.append(Skipped(name=name, reason="unsupported_type"))

    join_keys = []
    for constraint in constraints or ():
        key = _join_key(constraint, set(folded), by_table)
        if key is None:
            name = constraint.get("name") if isinstance(constraint, Mapping) else None
            skipped.append(Skipped(name=name if isinstance(name, str) else "", reason="bad_constraint"))
        else:
            join_keys.append(key)
    writable = [c["name"] for c in columns if is_field_name(c["name"])]
    return TableSemantics(asset_ref=asset_ref, columns=writable, measures=measures, dimensions=dimensions, time_dimensions=time,
                          join_keys=join_keys, skipped=skipped)


def as_asset_semantics(semantics: TableSemantics) -> AssetSemantics:
    """The record as the planner and the route read an asset's: kind ``table``, with each
    measure's definition source by name. A measure sourced from a comment is ``not_a_definition``: a comment
    describes and never defines."""
    if any(m.source.kind == "comment" for m in semantics.measures):
        raise TableSemanticsError("not_a_definition")
    dims = tuple(Field(d.name, d.type) for d in semantics.dimensions)
    return AssetSemantics(semantics.asset_ref, tuple(Field(m.name, m.type or UNTYPED) for m in semantics.measures),
                          dims, tuple(f for f in dims if f.name in semantics.time_dimensions), kind="table",
                          sources=tuple((m.name, m.source) for m in semantics.measures),
                          confirmed=tuple(m.name for m in semantics.measures if levels.measure_confirmed(semantics, m.name)),
                          keys=tuple(s.name for s in semantics.skipped if s.reason == "identifier"),
                          exprs=tuple((m.name, m.expr) for m in semantics.measures))
