"""The GSO handoff lever (ADR-120 step 3; recommendation 1.12, lever ``gso_handoff``): a Genie Agent's cause as the
Genie Space Optimizer (GSO) levers it runs for, pre-selected, for the agent's CAN_MANAGE holder to start.

The app never starts a run (ADR-120 answer 1). The artefact names the GSO lever IDs and the question's shape, and
nothing else: no question text, no reference SQL, no rows. GSO's lever IDs (package/fix_catalogue.yaml): 1 metadata,
2 metric views, 4 joins, 5 instructions and example SQL, 6 SQL snippets. Only lever 5's instructions row is built here;
the join, example SQL, snippet and table rows stay designed in the catalogue.

The document is ``{"agent", "gso_levers", "patch_types", "shapes"}``. ``shapes`` is the seeds lever's shape
(recommend/levers/auto_optimize_seeds.py), empty for a curated question. The artefact goes to the ``gso_gate``
destination, gated like any text, with the agent ID and the shape's names as identifiers. Nothing here imports,
links to or calls GSO.
"""

from __future__ import annotations

import json
from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers import auto_optimize_seeds

LEVER = "gso_handoff"
ACTION = "update_instruction_section"  # the catalogue row agent.update_instructions (GSO lever 5)
GSO_LEVERS = (5,)  # GSO's lever IDs this artefact pre-selects
GSO_LEVER_IDS = frozenset({1, 2, 4, 5, 6})  # every GSO lever ID the catalogue names
PATCH_TYPES = (ACTION,)
REVIEW = (("review", "Start a lever-scoped Genie Space Optimizer run on this agent with these levers, as its "
                     "CAN_MANAGE holder; the app never starts it."),)
DOC_KEYS = frozenset({"agent", "gso_levers", "patch_types", "shapes"})


def build(members: Sequence[Diagnosis], ctx: LeverContext) -> Artifact | None:
    """The handoff artefact for a group of one agent's diagnoses, or None when the target names no agent."""
    agent = (members[0].asset_ref or "").partition(":")[2]
    if not agent:
        return None
    found = [ctx.questions.get(d.question_id) for d in members]
    questions = list({q.id: q for q in found if q is not None}.values())
    shapes = [s for s in (auto_optimize_seeds.shape(q) for q in questions) if s is not None]
    doc = {"agent": agent, "gso_levers": list(GSO_LEVERS), "patch_types": list(PATCH_TYPES), "shapes": shapes}
    content = json.dumps(doc, ensure_ascii=False, indent=2) + "\n"
    return Artifact(lever=LEVER, action=ACTION, content=content,
                    identifiers=(agent, *auto_optimize_seeds.identifiers(shapes)), prerequisites=REVIEW)


def valid(text: str) -> bool:
    """A JSON object of the handoff keys only: an agent ID, GSO lever IDs and patch types the catalogue names, and
    seed-shaped ``shapes`` (no question text and no SQL key)."""
    try:
        doc = json.loads(text)
    except (TypeError, ValueError):
        return False
    if not isinstance(doc, dict) or set(doc) != DOC_KEYS:
        return False
    levers, patches, shapes = doc["gso_levers"], doc["patch_types"], doc["shapes"]
    return (isinstance(doc["agent"], str) and bool(doc["agent"])
            and isinstance(levers, list) and bool(levers) and set(levers) <= GSO_LEVER_IDS
            and isinstance(patches, list) and bool(patches) and set(patches) <= set(PATCH_TYPES)
            and isinstance(shapes, list) and all(
                isinstance(s, dict) and set(s) <= auto_optimize_seeds.SHAPE_KEYS and isinstance(s.get("route_kind"), str)
                for s in shapes))
