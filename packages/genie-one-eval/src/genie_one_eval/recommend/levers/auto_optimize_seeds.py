"""The Auto-Optimize seeds lever (recommendation 1.11, ADR-116 A.1): the question's
SHAPE for the agent author, never its text.

A seed is what a question asks for, not how it is worded: the route kind, the measure, the grouping, the
time grain, the assets it reads and the dimensions it filters on (names only, never filter values). It's
built from the question's stored golden route (a generated item's ``golden_route``, with its ``pattern_id``).
A curated question has no stored shape, so it gets no seed here: ``build`` returns None and the lever falls
back to the template's form (recommend/templates.py, the question's ID and nothing else). The reference SQL,
the question text, the expected facts and the result rows never enter a seed.

The seed document is ``{"shapes": [...]}``. It is not Auto-Optimize's benchmark format (which needs a question
and its SQL): the agent author writes benchmark questions from the shape. The seed goes to the agent author's
destination (``agent_author``, gated like any text): ``recommend`` gates it, with the asset refs, the measure
and the dimension names as identifiers (gate.identifiers). Nothing here imports, links to or calls
Auto-Optimize.
"""

from __future__ import annotations

import json
from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext

REVIEW = (("review", "Write benchmark questions for the agent from these shapes, then run Auto-Optimize on the agent."),)
SHAPE_KEYS = frozenset({"pattern_id", "route_kind", "measure", "group_by", "time_grain", "assets", "filters"})


def shape(question) -> dict | None:
    """A question's shape from its stored golden route: None when the question has none (a curated question)."""
    route = question.golden_route
    if route is None:
        return None
    return {
        "pattern_id": question.pattern_id,
        "route_kind": route.kind,
        "measure": route.measure,
        "group_by": sorted(route.group_by),
        "time_grain": route.time_grain,
        "assets": [{"kind": a.kind, "ref": a.ref} for a in route.asset_refs],
        "filters": [{"dimension": dim, "op": op} for dim, op in sorted({(f.dimension, f.op) for f in route.filters})],
    }


def identifiers(shapes: Sequence[dict]) -> tuple[str, ...]:
    """Every name a shape holds, as the target's metadata writes it: asset refs, measure, grouping, filter
    dimensions and the pattern ID. The gate compares each whole (recommendation 1.2 ``gate.identifiers``)."""
    names: list[str] = []
    for s in shapes:
        if s.get("pattern_id"):
            names.append(s["pattern_id"])
        names += [a["ref"] for a in s["assets"]]
        if s.get("measure"):
            names.append(s["measure"])
        names += s["group_by"]
        names += [f["dimension"] for f in s["filters"]]
    return tuple(dict.fromkeys(names))


def build(members: Sequence[Diagnosis], ctx: LeverContext) -> Artifact | None:
    """One shape per grouped diagnosis's question that has a stored golden route (F-049 r2), in member
    order, each question once; None when none of them has one."""
    found = [ctx.questions.get(d.question_id) for d in members]
    questions = list({q.id: q for q in found if q is not None}.values())
    shapes = [s for s in (shape(q) for q in questions) if s is not None]
    if not shapes:
        return None
    content = json.dumps({"shapes": shapes}, ensure_ascii=False, indent=2) + "\n"
    return Artifact(lever="auto_optimize_seeds", action="seed_benchmark", content=content,
                    identifiers=identifiers(shapes), prerequisites=REVIEW)


def valid(text: str) -> bool:
    """A JSON object whose ``shapes`` is a non-empty list of shape objects, each holding only shape keys, a route
    kind and at least one asset. No question text and no SQL key (recommendation 1.11)."""
    try:
        doc = json.loads(text)
    except (TypeError, ValueError):
        return False
    items = doc.get("shapes") if isinstance(doc, dict) else None
    return (isinstance(items, list) and bool(items) and all(
        isinstance(s, dict) and set(s) <= SHAPE_KEYS and isinstance(s.get("route_kind"), str)
        and isinstance(s.get("assets"), list) and s["assets"] for s in items))
