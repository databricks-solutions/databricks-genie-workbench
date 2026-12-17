"""The canonical concept identity behind `pattern_id`, which `duplicate` compares (F-083,
AC-WI-M3G-08.3).

Source: package/benchmark.yaml 1.1, `pattern_id` and "concept_id by route kind" (architect's answer to the
qualify lane's Q-03). ADR-048 names the Ontology Map's canonical concept identity as the port, but that
source is on no ref the team can read: origin serves no `ontology` branch, and 49643e2a isn't in
the object store. So this module is written from the contract's rule, and is reviewed as new code.

- metric_view: `<the view's name, without a leading mv_>.<measure>`; with no measure (a governed lookup, benchmark
  1.8) the SQL rule's `<name>.lookup`, so a lookup's pattern_id is the same whichever route writes it.
- curated_sql and corroborated_sql: `<the name of asset_refs[0]>.<measure, or lookup when there is none>`.
- agent: `agent.<agent_id>.<measure, or lookup>`.
"Name" is the last part of the ref. The result is lower-cased, and every character outside `[a-z0-9_.]` becomes
`_`. Two views with one name in different schemas share a concept on purpose.

Fail closed: a concept that comes out empty, a route this rule doesn't cover, and a pattern_id off
`PATTERN_ID_PATTERN` are None, never a guessed id. The caller reads None as `duplicate` `undecidable`.
"""

from __future__ import annotations

import re
from typing import Any, Collection

from genie_one_eval.contracts.benchmark import PATTERN_ID_PATTERN
from genie_one_eval.contracts.scope import SHAPES

LOOKUP = "lookup"
_UNSAFE = re.compile(r"[^a-z0-9_.]")
_PATTERN = re.compile(PATTERN_ID_PATTERN)


def _fold(text: str) -> str:
    return _UNSAFE.sub("_", text.lower())


def _part(value: Any) -> str | None:
    """A non-empty string, else None."""
    return value if isinstance(value, str) and value.strip() else None


def _last_part(ref: Any) -> str | None:
    ref = _part(ref)
    return _part(ref.split(".")[-1]) if ref else None


def concept_id(route: Any) -> str | None:
    """The route's concept, by benchmark 1.1's rule for its kind; None when it can't be named."""
    kind, measure = route.kind, _part(route.measure)
    if kind == "metric_view" and route.measure is None and route.asset_refs:  # a blank measure stays unnamed
        parts = (_last_part(route.asset_refs[0].ref), LOOKUP)  # a governed lookup: the SQL rule's concept
    elif kind == "metric_view":
        if not route.asset_refs:
            return None
        name = _last_part(route.asset_refs[0].ref)
        if name is None:
            return None
        name = name[3:] if name.lower().startswith("mv_") else name
        parts = (name, measure)
    elif kind in ("curated_sql", "corroborated_sql", "table_sql"):
        if not route.asset_refs:
            return None
        parts = (_last_part(route.asset_refs[0].ref), measure or LOOKUP)
    elif kind == "agent":
        agent_id = _part(route.agent.agent_id) if route.agent is not None else None
        parts = ("agent", agent_id, measure or LOOKUP)
    else:
        return None
    if any(p is None or not p.strip() for p in parts):
        return None
    return ".".join(_fold(p) for p in parts)


def pattern_id(route: Any, shape: Any) -> str | None:
    """`<concept_id>:<shape>`, or None when either part can't be named or the result is off the pattern."""
    concept = concept_id(route)
    if concept is None or shape not in SHAPES:
        return None
    pid = f"{concept}:{shape}"
    return pid if _PATTERN.fullmatch(pid) else None


def pattern_key(pid: Any) -> str | None:
    """benchmark 1.21: what review's decisions match, the pattern_id less a leading ``mv_`` on its concept's first
    part. A metric view's cell is built or corroborated by its certification, under two rules that differ only
    there, so its key stays put when its pattern_id moves."""
    if not isinstance(pid, str):
        return None
    first, dot, rest = pid.partition(".")
    return f"{first[3:]}{dot}{rest}" if first.startswith("mv_") and len(first) > 3 else pid


def is_rejected(pid: Any, rejected: Collection[str]) -> bool:
    """A pattern_id whose key is a rejected one's, recorded under either form."""
    key = pattern_key(pid)
    return key is not None and key in {pattern_key(r) for r in rejected}
