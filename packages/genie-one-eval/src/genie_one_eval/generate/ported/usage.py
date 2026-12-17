"""Usage normalisation: canonical asset names and 30-day use as a planning weight.

Port of the Ontology Map's usage module. Source: the ``ontology`` branch (ADR-026 records commit
49643e2a), which no ref on origin serves, so this is written from design §6.18 steps 1 and 2 and
scope.yaml 1.0. Keep in sync with the source if the branch is published.

- ``canonical_ref``: ``catalog.schema.name`` lower case with back-quotes removed, or None when the
  text isn't exactly three non-empty parts. Unity Catalog names are case-insensitive, so two
  spellings of one table are one asset.
- ``normalise``: counts to weights in [0, 1], ``log1p(n) / log1p(max)``, so one heavily used table
  doesn't flatten the rest. A None count (unread) weighs 0 and is never a count.
"""

from __future__ import annotations

import math
from typing import Mapping


def canonical_ref(text) -> str | None:
    if not isinstance(text, str):
        return None
    parts = [p.strip().strip("`").strip() for p in text.strip().split(".")]
    if len(parts) != 3 or not all(parts) or any("`" in p or " " in p for p in parts):
        return None
    return ".".join(p.lower() for p in parts)


def normalise(counts: Mapping[str, int | None]) -> dict[str, float]:
    known = [c for c in counts.values() if isinstance(c, int) and not isinstance(c, bool) and c >= 0]
    top = max(known, default=0)
    out = {}
    for ref, c in counts.items():
        ok = isinstance(c, int) and not isinstance(c, bool) and c >= 0
        out[ref] = math.log1p(c) / math.log1p(top) if ok and top > 0 else 0.0
    return out
