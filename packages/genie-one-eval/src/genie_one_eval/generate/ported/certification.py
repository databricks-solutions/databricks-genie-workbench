"""Certification status from an asset's tag rows.

Port of the Ontology Map's certification module. Source: the ``ontology`` branch (ADR-026
records commit 49643e2a), which no ref on origin serves, so this is written from ADR-044 and
scope.yaml 1.0 ``resolved_asset.certification`` (lane resolve A-01, Q-02). Keep in sync with the
source if the branch is published.

Two sources, each an allow-list:
- ``system.certification_status``: ``certified`` or ``deprecated``;
- a boolean ``certified`` tag: ``true`` or ``false``.

Deprecated on either source wins. Otherwise any value outside its list, a tag stated twice with
different values, or one source certified while the other states ``false`` is ``unknown``: never
read as certified or as not certified. No row from either source is ``none``.
"""

from __future__ import annotations

from typing import Iterable

SYSTEM_TAG = "system.certification_status"
BOOLEAN_TAG = "certified"
SOURCES = {SYSTEM_TAG: SYSTEM_TAG, BOOLEAN_TAG: "certified_tag"}  # tag name -> the contract's source
_ALLOWED = {SYSTEM_TAG: {"certified": "certified", "deprecated": "deprecated"},
            BOOLEAN_TAG: {"true": "certified", "false": "not_certified"}}


def _value(name: str, values: set) -> str | None:
    """The source's reading, or None when it states nothing; ``"unknown"`` when it isn't one value
    from its list."""
    if not values:
        return None
    read = {_ALLOWED[name].get(raw.strip().lower(), "unknown") if isinstance(raw, str) else "unknown"
            for raw in values}
    if "deprecated" in read:  # stated deprecated at all: deprecated wins
        return "deprecated"
    return read.pop() if len(read) == 1 else "unknown"


def status(tag_rows: Iterable[tuple[str, object]]) -> tuple[str, str | None]:
    """(status, source) from one asset's ``(tag_name, tag_value)`` rows; other tags are ignored.

    status is one of certified, deprecated, none, unknown (scope.yaml); source is the contract's
    ``system.certification_status`` or ``certified_tag``, or None for none and unknown."""
    seen: dict[str, set] = {SYSTEM_TAG: set(), BOOLEAN_TAG: set()}
    for name, value in tag_rows:
        if name in seen:
            seen[name].add(value)
    read = {name: _value(name, values) for name, values in seen.items()}
    for name in (SYSTEM_TAG, BOOLEAN_TAG):  # deprecated wins, whatever the other says
        if read[name] == "deprecated":
            return "deprecated", SOURCES[name]
    if "unknown" in read.values():
        return "unknown", None
    stated = {name: r for name, r in read.items() if r is not None}
    if not stated:
        return "none", None
    if set(stated.values()) == {"certified"}:
        source = SYSTEM_TAG if SYSTEM_TAG in stated else BOOLEAN_TAG
        return "certified", SOURCES[source]
    if set(stated.values()) == {"not_certified"}:
        return "none", None
    return "unknown", None  # one source certified, the other false
