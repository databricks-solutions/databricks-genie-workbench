"""An item's deterministic ID (package/benchmark.yaml 1.4 §5 "item_id").

``item_id`` is "g-" and the first 16 lower-case hex characters of SHA-256 over the canonical JSON (sorted keys, no
spaces) of ``{scope_id, pattern_id, item_kind, route}``, where ``route`` is the golden route's meaning:
``{kind, asset_refs sorted, measure, group_by sorted, filters sorted, time_grain, run_as}``. An item with no route
(out_of_scope) holds ``question`` instead, lower-cased with its whitespace collapsed. No model output, ``as_of``, SQL
or timezone enters it, so an item carried into a later version keeps its ID.

The sort keys (benchmark 1.4): asset_refs by (kind, ref); group_by as strings; each filter's values sorted for eq and
in, which are sets, and kept in order for between, whose two bounds are ordered; then filters by (dimension, op,
values).

A follow_up's ID also holds ``turns``, its later turns' route meanings in turn order (benchmark 1.43).

Fail closed: a follow_up with no turns, another item with some, and an item with neither a route nor an out_of_scope
question have no ID; each is ``ValueError``, never a guessed ID.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from genie_one_eval.contracts.benchmark import ITEM_KINDS


def _filter_values(f: Any) -> list:
    return list(f.values) if f.op == "between" else sorted(f.values)


def route_meaning(route: Any) -> dict:
    """The golden route's fields the ID holds, each list in its canonical order."""
    return {
        "kind": route.kind,
        "asset_refs": sorted(({"kind": a.kind, "ref": a.ref} for a in route.asset_refs),
                             key=lambda a: (a["kind"], a["ref"])),
        "measure": route.measure,
        "group_by": sorted(route.group_by),
        "filters": sorted(({"dimension": f.dimension, "op": f.op, "values": _filter_values(f)} for f in route.filters),
                          key=lambda f: (f["dimension"], f["op"], f["values"])),
        "time_grain": route.time_grain,
        "run_as": route.run_as,
    }


def item_id(*, scope_id: str, pattern_id: str, item_kind: str, route: Any = None, question: str | None = None,
            turns: Any = None) -> str:
    """benchmark.yaml §5's ID of one item: by its route's meaning, or an out_of_scope item's folded question. A
    follow_up's (benchmark 1.43) also holds ``turns``, its later turns' routes in turn order; a follow_up with
    none, or any other item with some, has no ID."""
    if item_kind not in ITEM_KINDS:
        raise ValueError(f"item_kind: not one of {', '.join(ITEM_KINDS)}")
    if (item_kind == "follow_up") != bool(turns):
        raise ValueError("turns: a follow_up's ID holds its later turns' routes, and only a follow_up's does")
    doc: dict[str, Any] = {"scope_id": scope_id, "pattern_id": pattern_id, "item_kind": item_kind}
    if turns:
        doc["turns"] = [route_meaning(t) for t in turns]
    if route is not None:
        doc["route"] = route_meaning(route)
    elif item_kind == "out_of_scope" and isinstance(question, str) and question.strip():
        doc["question"] = " ".join(question.lower().split())
    else:
        raise ValueError("route: only an out_of_scope item has none, and it needs its question")
    text = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "g-" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
