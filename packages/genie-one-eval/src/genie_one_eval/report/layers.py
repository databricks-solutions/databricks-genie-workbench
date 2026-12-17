"""Misses by layer (package/diagnosis.yaml ``categories``, ``layers``).

A miss is a ``diagnoses`` row. Each counts under its category's layer (context, routing, agent,
access), and a context miss also under its sublayer, from the kind of its ``asset_ref`` per
``context_sublayer_by_ref_kind`` (a kind not in the map, or a null ref, gives sublayer null).
A category with no layer (a Benchmark fix) counts under none; a not-evaluable question has no
row, so it counts nowhere. The backend computes the same counts from Delta without importing
this module; a contract test runs both on one fixture.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

from genie_one_eval.contracts.diagnosis import Diagnosis

# category -> layer, as diagnosis.yaml categories; tests/unit/test_wi_m2_21_layers.py compares
# these three tables with the file.
CATEGORY_LAYER: dict[str, str | None] = {
    "misunderstood_question": "routing",
    "hidden_from_identity": "access",
    "missing_context": "context",
    "uncertified_source": "context",  # diagnosis 1.26
    "stale_context": "context",
    "conflicting_definitions": "context",
    "vague_context": "context",
    "wrong_agent": "routing",
    "wrong_query_in_agent": "agent",
    "benchmark_fix": None,
    "unsupported_claim": "context",
    "lost_track": None,
    "access_alert": None,
    "out_of_scope_source": "context",  # diagnosis 1.19
    "too_much_access": "access",  # diagnosis 1.24
    "ambiguous_repeatable": "agent",  # diagnosis 1.22: the agent's answer changes with nothing changed
    "out_of_scope_agent": "routing",
}
LAYERS = ("context", "routing", "agent", "access")
CONTEXT_SUBLAYERS = ("pages", "metric_views", "comments", "domains")
SUBLAYER_BY_REF_KIND = {"page": "pages", "metric_view": "metric_views", "table": "comments", "column": "comments",
                        "domain": "domains", "view": "comments"}  # diagnosis 1.19: view


def layer_of(d: Diagnosis) -> tuple[str | None, str | None]:
    """(layer, sublayer) of one diagnosis; an unknown category has no layer."""
    layer = CATEGORY_LAYER.get(d.category)
    if layer != "context":
        return layer, None
    kind = d.asset_ref.split(":", 1)[0] if d.asset_ref and ":" in d.asset_ref else None
    return layer, SUBLAYER_BY_REF_KIND.get(kind) if kind else None


def misses_by_layer(diagnoses: Iterable[Diagnosis]) -> list[dict]:
    """``[{layer, sublayer, count, question_ids}]``, non-empty entries, in contract order:
    each layer, and context by sublayer then with none."""
    counted: dict[tuple[str, str | None], set[str]] = defaultdict(set)
    for d in diagnoses:
        layer, sublayer = layer_of(d)
        if layer in LAYERS:
            counted[(layer, sublayer)].add(d.question_id)
    order = [(layer, sub) for layer in LAYERS for sub in ((*CONTEXT_SUBLAYERS, None) if layer == "context" else (None,))]
    return [{"layer": layer, "sublayer": sub, "count": len(counted[(layer, sub)]), "question_ids": sorted(counted[(layer, sub)])}
            for layer, sub in order if counted.get((layer, sub))]
