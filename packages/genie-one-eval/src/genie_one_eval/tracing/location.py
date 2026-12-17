"""Where traces live, and the two forms a trace ID takes (mlflow_conventions 1.42 experiment.trace_location and
trace.id). No MLflow here: plain names and checks, read by tracing/ and the app.

- The location is the install's control schema, ``<catalog>.<schema>``, with one fixed table prefix
  (``TRACE_TABLE_PREFIX``), so every experiment shares one table set.
- A trace ID is MLflow's, opaque: ``tr-<32 hex>`` in an experiment's default storage, or
  ``trace:/<catalog>.<schema>.<prefix>/<32 hex>`` in a Unity Catalog location. It is stored, compared and passed whole;
  ``location_of`` reads its location part only to tell a UC trace's home.
"""

from __future__ import annotations

import os
import re

from genie_one_eval.contracts import mlflow_conventions as conventions

# A plain Unity Catalog name, as the app's settings take one (backend genie_one_eval_settings._IDENTIFIER).
_IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,254}")
_HEX = r"[0-9a-f]{32}"
DEFAULT_FORM = re.compile(rf"tr-{_HEX}")
UC_PREFIX = "trace:/"
UC_FORM = re.compile(rf"trace:/([^/\s]+)/{_HEX}")
TRACE_ID = re.compile(rf"{DEFAULT_FORM.pattern}|{UC_FORM.pattern}")


def is_trace_id(value: object) -> bool:
    """Either form, matched whole."""
    return isinstance(value, str) and TRACE_ID.fullmatch(value) is not None


def is_uc_trace_id(value: object) -> bool:
    """A Unity Catalog trace's ID (``trace:/...``). Read by its prefix, so a form MLflow widens still counts."""
    return isinstance(value, str) and value.startswith(UC_PREFIX)


def location_of(trace_id: object) -> str | None:
    """A UC trace ID's location, ``<catalog>.<schema>.<prefix>``; None for any other value."""
    if not is_uc_trace_id(trace_id):
        return None
    rest = trace_id[len(UC_PREFIX):]
    location, _, tid = rest.partition("/")
    return location if location and tid and "/" not in tid else None


def control_schema(catalog: object, schema: object) -> tuple[str, str] | None:
    """(catalog, schema) when both are plain names; None otherwise (nothing is bound then)."""
    if all(isinstance(v, str) and _IDENTIFIER.fullmatch(v) for v in (catalog, schema)):
        return catalog, schema  # type: ignore[return-value]
    return None


def full_prefix(catalog: str, schema: str) -> str:
    """``<catalog>.<schema>.<prefix>``: a bound experiment's location, as its UC trace IDs carry it."""
    return f"{catalog}.{schema}.{conventions.TRACE_TABLE_PREFIX}"


def trace_tables(catalog: str, schema: str) -> tuple[str, ...]:
    """The four table names MLflow makes for the location, in full."""
    return tuple(f"{catalog}.{schema}.{table}" for table in conventions.TRACE_TABLES)


def use_warehouse(warehouse_id: object) -> None:
    """MLflow's tracing warehouse, the install's own, when none is set: MLflow provisions the tables and reads UC traces
    through it. A deploy that sets one keeps it."""
    if isinstance(warehouse_id, str) and warehouse_id.strip():
        os.environ.setdefault(conventions.TRACING_WAREHOUSE_SETTING, warehouse_id.strip())
