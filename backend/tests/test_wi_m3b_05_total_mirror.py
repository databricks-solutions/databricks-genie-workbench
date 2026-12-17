""".3 at api 1.93: OntologyGraphLevel carries ``total``, the candidate
count before the cap. The backend mirror (backend/models.py) takes it as an optional, nullable, non-negative integer, so a
graph read before 1.93 still parses, and a graph with a cut carries a total above its kept count.
"""

import pytest
from pydantic import ValidationError

from backend.models import OntologyGraph, OntologyGraphLevel


def _level(**extra):
    return {"nodes": [], "edges": [], "truncated": False, **extra}


def test_wi_m3b_05_total_is_optional_so_a_graph_read_before_1_91_still_parses():
    assert OntologyGraphLevel.model_validate(_level()).total is None


def test_wi_m3b_05_total_is_the_candidate_count_when_the_level_was_cut():
    level = OntologyGraphLevel.model_validate(_level(truncated=True, total=2400))
    assert level.total == 2400 and level.truncated is True


def test_wi_m3b_05_total_is_null_when_unread_and_never_negative():
    assert OntologyGraphLevel.model_validate(_level(total=None)).total is None
    with pytest.raises(ValidationError):
        OntologyGraphLevel.model_validate(_level(total=-1))


def test_wi_m3b_05_the_graph_carries_total_on_both_levels():
    node = {"id": "table:main.s.t", "label": "t", "kind": "table", "x": 0, "y": 0, "size": 1}
    graph = OntologyGraph.model_validate({
        "domains": _level(total=0),
        "assets": _level(nodes=[node], truncated=True, total=2001),
        "layout": "tree", "node_count": 1, "edge_count": 0, "state": "fresh",
    })
    assert (graph.domains.total, graph.assets.total) == (0, 2001)
