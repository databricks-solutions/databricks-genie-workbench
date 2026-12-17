"""Asset centrality on the lineage graph: PageRank, degrading to degree.

Port of the Ontology Map's PageRank module. Source: the ``ontology`` branch (ADR-026 records
commit 49643e2a), which no ref on origin serves, so this is written from ADR-048 and scope.yaml
1.0 ``plan_cell.weight`` (lane resolve A-01, Q-02). Keep in sync with the source if the branch is
published.

- ``pagerank``: power iteration over directed edges (source -> target), damping 0.85; a node with
  no out-edge spreads its rank over every node. None when it doesn't converge within
  ``max_iter``, so the caller degrades to ``degree``.
- ``centrality``: scores scaled so the largest is 1 (all 0 when every score is 0), and the source
  the contract names, ``pagerank`` or ``degree``. Edges naming a node outside ``nodes``, and
  self-loops, are ignored.
"""

from __future__ import annotations

from typing import Iterable, Sequence


def _edges(nodes: Sequence[str], edges: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    known = set(nodes)
    return sorted({(a, b) for a, b in edges if a in known and b in known and a != b})


def pagerank(nodes: Sequence[str], edges: Iterable[tuple[str, str]], *, damping: float = 0.85,
             tol: float = 1e-10, max_iter: int = 100) -> dict[str, float] | None:
    nodes = sorted(set(nodes))
    n = len(nodes)
    if n == 0:
        return {}
    links = _edges(nodes, edges)
    out: dict[str, list[str]] = {v: [] for v in nodes}
    for a, b in links:
        out[a].append(b)
    rank = {v: 1.0 / n for v in nodes}
    for _ in range(max_iter):
        dangling = sum(rank[v] for v in nodes if not out[v])
        nxt = {v: (1 - damping) / n + damping * dangling / n for v in nodes}
        for v in nodes:
            for w in out[v]:
                nxt[w] += damping * rank[v] / len(out[v])
        if sum(abs(nxt[v] - rank[v]) for v in nodes) < tol:
            return nxt
        rank = nxt
    return None


def degree(nodes: Sequence[str], edges: Iterable[tuple[str, str]]) -> dict[str, float]:
    deg = {v: 0.0 for v in set(nodes)}
    for a, b in _edges(list(deg), edges):
        deg[a] += 1
        deg[b] += 1
    return deg


def _scaled(scores: dict[str, float]) -> dict[str, float]:
    top = max(scores.values(), default=0.0)
    return {v: (s / top if top > 0 else 0.0) for v, s in scores.items()}


def centrality(nodes: Sequence[str], edges: Iterable[tuple[str, str]], *,
               max_iter: int = 100) -> tuple[dict[str, float], str]:
    edges = list(edges)
    ranks = pagerank(nodes, edges, max_iter=max_iter)
    if ranks is not None:
        return _scaled(ranks), "pagerank"
    return _scaled(degree(nodes, edges)), "degree"
