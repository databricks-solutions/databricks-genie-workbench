"""The storage-invariant form of a trace's values. A trace read back from Unity Catalog holds inputs and outputs
as JSON text and scalar attributes as text; both sides of every comparison go through this one function.

This module imports neither tracing.build nor the scorers: build imports the scorers through gateway_join, and the
scorers compare traces, so a shared helper living in build made an import cycle."""

import json


def storage_value(value):
    """The one storage-invariant form of a value, applied to both sides of every comparison (P0 W50, UC read-back): MLflow
    stores a span's inputs and outputs as JSON text and reads scalar attributes back as text. So a JSON text decodes to its
    value; every scalar is its text (55447 and "55447" are one value); None, "" and "null" are one value (""), since a
    storage that writes None reads back as one of them; a dict or list is canonical item by item."""
    if isinstance(value, str):
        if value in ("", "null"):
            return ""
        if value[:1] in ("{", "["):
            try:
                return storage_value(json.loads(value))
            except ValueError:
                return value
        return value
    if isinstance(value, dict):
        return {str(k): storage_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [storage_value(v) for v in value]
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)
