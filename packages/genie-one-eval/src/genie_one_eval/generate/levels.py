"""Answer-key levels (package/benchmark.yaml 1.19 §1).

A key's level comes from its route kind and its asset's certification (package/scope.yaml ``certification.status``),
never from a stored or forecast strength word (the human's term 2, baae21a53):
- ``metric_view`` (``measure_sql``, no model call): certified over a certified view, defined over one that isn't
 ;
- ``curated_sql`` (an owner's statement, run as written): defined;
- ``table_sql`` (the table builder, from an owner's definition of the measure, no model call): defined (1.22,
  AC-WI-M3G-26.2);
- ``corroborated_sql``: inferred when the two writers agreed, else no key (draft);
- ``agent``: no level; the item is a Hand-off check.
An asset whose certification is unknown or deprecated is never built or curated, so none of its keys is certified;
its cells are corroborated, a deprecated one's route flagged.

From F-141 step d (benchmark 1.20) the job writes the level itself, never an old word (``WRITTEN_STRENGTHS``). A
stored word reads as its level through §1b's map and is never re-graded (``stored_level``); one
carried onto what the job writes, a saved plan's forecast, is written as its level (``written``).
"""

from __future__ import annotations

from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH

CERTIFICATIONS = ("certified", "deprecated", "none", "unknown")
OWNER_DEFINED = ("certified", "none")  # certification read and not deprecated: the owner's definition may key
# benchmark 1.22: a table measure's definition sources that are an owner's (package/scope.yaml TableMeasure.source);
# COUNT(*) from the table's columns is the engine's, and a comment describes and never defines.
OWNER_DEFINITIONS = ("genie_snippet", "metric_view", "dashboard_field")


def owner_defined(certification: str) -> bool:
    """Whether an asset's own definition (its metric view, an owner's curated statement) may key it."""
    if certification not in CERTIFICATIONS:
        raise ValueError(f"certification: {certification!r}")
    return certification in OWNER_DEFINED


def table_built(semantics, measure: str | None, certification: str) -> bool:
    """benchmark 1.22: whether a table cell over ``semantics`` (an ``AssetSemantics`` of kind table)
    is built table_sql: its certification read and not deprecated, and ``measure``'s definition an owner's. The plan
    forecasts by it and the route builds by it."""
    if not owner_defined(certification) or semantics is None or semantics.kind != "table" or measure is None:
        return False
    source = dict(semantics.sources).get(measure)
    return source is not None and source.kind in OWNER_DEFINITIONS


def owner_definitions(semantics) -> dict[str, str]:
    """JL-2 (benchmark 1.73): each measure's owner definition text, by name, the quality judge's definition. A metric
    view's own measure expressions (the view defines them); a table's measures whose source is an owner's
    (``OWNER_DEFINITIONS``, the rule ``table_built`` keys by), with the expression the table builder writes. A table's
    candidate from its columns, its row count and a measure with no expression are no definition. {} with none read."""
    if semantics is None:
        return {}
    exprs = dict(semantics.exprs)
    if semantics.kind != "table":
        return {name: exprs[name] for name in (f.name for f in semantics.measures) if exprs.get(name)}
    sources = dict(semantics.sources)
    return {name: exprs[name] for name in (f.name for f in semantics.measures)
            if exprs.get(name) and sources.get(name) is not None and sources[name].kind in OWNER_DEFINITIONS}


RANK = {"certified": 2, "defined": 1, "inferred": 0}  # the weakest part sets a cross answer's level
JOIN_EVIDENCE = ("uc_key", "owner_join_edge", "name_match")  # strongest first (benchmark 1.31 CrossJoin.evidence)
DEFINED_JOIN = ("uc_key", "owner_join_edge")  # a UC primary or foreign key, or an owner's agent join edge


def part_forecast(certification: str) -> tuple[str, str]:
    """A metric view part's (level, reason) in a cross answer, as ``plan._forecast`` reads a metric view (scope 1.24):
    certified over a certified view, defined over one that isn't, inferred when the certification is unknown or
    deprecated. The level is ``route_level``'s, so the planner and the route agree."""
    if not owner_defined(certification):
        return "inferred", "deprecated_asset" if certification == "deprecated" else "certification_unknown"
    level = route_level("metric_view", certification)
    return level, "certified_metric_view" if level == "certified" else "uncertified_metric_view"


def lookup_part_forecast(certification: str) -> tuple[str, str]:
    """A grouped_by cross's dimension part (the lead's walk): a lookup of the dimension table's own attribute and join
    key, with no aggregate and no model call. It is as certain as the table: its certification read and not deprecated is
    Defined; unknown or deprecated is Inferred."""
    if not owner_defined(certification):
        return "inferred", "deprecated_asset" if certification == "deprecated" else "certification_unknown"
    return "defined", "owner_definition"


def table_part_forecast(semantics, measure: str | None, certification: str) -> tuple[str, str]:
    """A table part's (level, reason) in a cross answer (scope 1.26): the measure's owner definition, built by the
    table builder (``table_built``, Defined), else inferred (no owner definition, which a cross cell never pairs). The
    cross route and the planner read it, so they cannot disagree."""
    if table_built(semantics, measure, certification):
        return route_level("table_sql", certification), "owner_definition"
    return "inferred", "no_owner_definition"


def join_level(evidence) -> str:
    """The join's level (benchmark 1.31): defined when a Unity Catalog key or an
    owner's join edge backs it, inferred on a name match alone. No evidence, or a word off the list, is refused."""
    if not evidence or any(e not in JOIN_EVIDENCE for e in evidence):
        raise ValueError(f"join evidence: {evidence!r}")
    return "defined" if any(e in DEFINED_JOIN for e in evidence) else "inferred"


def cross_forecast(parts, evidence) -> tuple[str, str]:
    """A cross-asset answer's (level, reason) from its two parts' (level, reason) and the join's evidence: the weakest
    of the parts and the join, never above Defined (the human's ceiling). A part below Defined sets the
    level and its reason; else the join: ``join_backed`` (Defined, both parts at least Defined) or ``join_name_match``
    (Inferred). Read by the planner's forecast and by the route's level, so the two cannot disagree."""
    parts = list(parts)
    if len(parts) != 2:
        raise ValueError("cross parts: two")
    weakest = min(parts, key=lambda p: RANK[p[0]])
    if RANK[weakest[0]] < RANK["defined"]:
        return weakest
    if join_level(evidence) == "defined":
        return "defined", "join_backed"
    return "inferred", "join_name_match"


SOURCE_STANDINGS = ("domain", "found_from_table", "explicit")  # AC-WI-M3G-34.9 (benchmark 1.36): a Genie Agent's or dashboard's


def source_level(standing: str, *, confirmed: bool = False, source_certified: bool = False) -> str:
    """AC-WI-M3G-34.9 (benchmark 1.36): the level of a curated statement from a Genie Agent or dashboard, by its
    source's standing. In the scope's domain, or certified, it is Defined. Found only from a table and not certified, it
    is Defined when a second independent source confirms the same definition with no conflict, else Inferred. Never
    Certified: an agent's or dashboard's statement is never a certified MEASURE() proof. The one place this is computed;
    ``route_level`` calls it."""
    if standing not in SOURCE_STANDINGS:
        raise ValueError(f"standing: {standing!r}")
    if standing == "domain" or source_certified:
        return "defined"
    return "defined" if confirmed else "inferred"


# D7 ("same rule as found"): each reason a Genie Agent or dashboard carries maps to one standing.
# A directly named one (explicit) follows the found rule: picking it by hand doesn't raise its standing.
_VIA_STANDING = {"domain": "domain", "found_from_table": "found_from_table", "explicit": "explicit"}
_NAMED_VIAS = ("genie_agent", "dashboard")  # a table reached through a named agent or dashboard (explicit)


def source_standings(resolution) -> dict[str, str]:
    """AC-WI-M3G-34.9/34.12 (benchmark 1.36): each Genie Agent's or dashboard's standing in the scope, as the
    resolution recorded it, the strongest reason winning: ``domain`` (its tag reaches it), else ``found_from_table`` (it
    reads a scope table), else ``explicit`` (it is named in the definition, or reached through a table as a named
    agent's or dashboard's)."""
    rank = {"domain": 0, "found_from_table": 1, "explicit": 2}
    out: dict[str, str] = {}

    def note(ref: str, standing: str) -> None:
        if ref not in out or rank[standing] < rank[out[ref]]:
            out[ref] = standing

    for asset in resolution.get("assets") or []:
        if asset.get("kind") in ("genie_agent", "dashboard"):  # a route row (scope 1.33 for a found dashboard too)
            for reason in asset.get("included_because") or []:
                if reason.get("via") in _VIA_STANDING:
                    note(asset["ref"], _VIA_STANDING[reason["via"]])
        for reason in asset.get("included_because") or []:
            if reason.get("via") in _NAMED_VIAS:
                note(reason["ref"], "explicit")
    return out


def measure_confirmed(record, measure: str | None) -> bool:
    """AC-WI-M3G-34.10 (benchmark 1.36): whether a second independent source confirms ``measure``'s definition with
    no conflict (F-140's more_sources on the merged table record). A conflict never confirms; no record, no measure, or
    no other source is not confirmed."""
    if record is None or measure is None:
        return False
    if any(c.name == measure for c in record.conflicts):
        return False
    return any(m.name == measure and m.more_sources for m in record.measures)


def curated_level(certification: str, owner: str | None, standings, *, confirmed: bool = False) -> str | None:
    """AC-WI-M3G-34.9/34.10: the level of a curated statement whose owner is ``owner`` (a Genie Agent or dashboard
    ID), from its recorded standing and whether a second source confirms it. An owner with no recorded standing (or
    None) keeps the owner's level as before. The one function the route and the planner both call."""
    standing = (standings or {}).get(owner) if owner is not None else None
    if standing is None:
        return route_level("curated_sql", certification)
    return route_level("curated_sql", certification, standing=standing, confirmed=confirmed)


def route_level(kind: str, certification: str, *, agreed: bool | None = None, proven: bool = False,
                standing: str | None = None, confirmed: bool = False, source_certified: bool = False) -> str | None:
    """The level of a key routed ``kind`` over an asset of ``certification``; None for a Hand-off check or no key.
    ``proven``: a curated_sql key whose statement's key equals the cell's own MEASURE() key over the same metric view
   . It is certified only over a certified view, since the proof is of a certified MEASURE.
    ``standing``: a curated_sql key from a Genie Agent or dashboard's statement, its source's standing
    in the scope (``domain`` or ``found_from_table``); ``confirmed``: a second independent source agrees, no conflict."""
    if standing is not None:
        if kind != "curated_sql":
            raise ValueError(f"standing applies to a curated_sql key, not {kind!r}")
        return source_level(standing, confirmed=confirmed, source_certified=source_certified)
    if kind == "agent":
        return None
    if kind == "corroborated_sql":
        owner_defined(certification)
        return "inferred" if agreed else None
    if kind not in ("metric_view", "curated_sql", "table_sql") or not owner_defined(certification):
        raise ValueError(f"{kind} over an asset certified {certification!r} has no owner's level")
    if proven and kind != "curated_sql":
        raise ValueError("proven: a curated_sql key only")
    if proven and certification == "certified":
        return "certified"
    return "certified" if kind == "metric_view" and certification == "certified" else "defined"


def route_flags(kind: str, certification: str) -> list[str]:
    """GoldenRoute.flags (benchmark 1.19): deprecated_asset on a corroborated route over a deprecated asset."""
    return ["deprecated_asset"] if kind == "corroborated_sql" and certification == "deprecated" else []


def stored_level(strength: str) -> str | None:
    """The level a stored key_strength reads as, for good (governed and trusted certified, corroborated
    inferred); None for routing and draft. A word off the contract is refused, never guessed."""
    if strength not in LEVEL_OF_STRENGTH:
        raise ValueError(f"key_strength: {strength!r}")
    return LEVEL_OF_STRENGTH[strength]


def written(strength: str) -> str:
    """The word the job writes for a stored or forecast ``strength``: its level, or routing or draft itself."""
    return stored_level(strength) or strength
