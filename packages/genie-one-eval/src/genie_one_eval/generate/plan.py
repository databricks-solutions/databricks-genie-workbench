"""The coverage plan and its cost estimate.

Shapes are scope.yaml 1.0's ``plan_cell``, ``plan`` and ``cost_estimate``, as plain dicts. The
planner is pure: it takes the resolution, the assets' semantics (built by the
caller) and, for a brief, an injected completer. It reads nothing itself.

- Only resolved assets with status ``ok`` are planned; ``no_metadata_access`` never is.
- No cell groups by a dimension it filters on (``filtered_dimension_grouped``): the planner
  never emits one, and ``validate_plan`` refuses a saved plan holding one, naming the cell.
- A brief, or the model's answer, naming an asset outside the ok assets is refused
  ``asset_outside_scope``, naming it. The answer is an allow-list: anything outside its shape is
  ``brief_invalid``; a completer that raises is ``brief_call_failed``. No plan comes from either.
- ``start_generation`` estimates the cost and refuses ``over_cost_cap`` before calling generate.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import statistics
from dataclasses import dataclass
from datetime import date, datetime
from fractions import Fraction
from types import SimpleNamespace
from typing import TYPE_CHECKING, Callable, Collection, Iterable, Mapping, Sequence

from genie_one_eval.generate import levels, question_rules
ROUTE_KINDS = ("genie_agent", "dashboard")  # scope 1.33: a route, never a data asset, in the planner
from genie_one_eval.generate.join_evidence import JoinInputs, declared_relationship, same_source
from genie_one_eval.generate.join_evidence import evidence as join_evidence
from genie_one_eval.generate.ported import concepts, pagerank, usage
from genie_one_eval.generate.ported.repair import MAX_REPAIRS
from genie_one_eval.generate.semantics import is_field_name
from genie_one_eval.generate.table_semantics import (
    COUNT_ALL,
    current_flag_like,
    entity_key_like,
    personal_name_like,
    time_part_like,
    validity_end_like,
)
from genie_one_eval.rules.known import Known, Unknown, known_value, total
from genie_one_eval.scorers.prompts import GraderPrompt

if TYPE_CHECKING:  # the semantics lane's module; the planner only reads its fields
    from genie_one_eval.generate.semantics import AssetSemantics

SHAPES = ("aggregation", "lookup", "comparison", "time_filter", "top_n")
ROUTE_TYPES = ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up", "out_of_scope",
               "ambiguous")  # scope 1.52: no persona route type; a persona is asked per question, never a cell
TIME_GRAINS = ("day", "week", "month", "quarter", "year")
FILTER_OPS = ("eq", "in", "range")
SEED_PROVENANCE = ("history", "agent_benchmark", "feedback")
NO_MEASURE_SHAPES = ("lookup",)
NO_MEASURE_ROUTES = ("out_of_scope", "ambiguous", "agent_handoff")
# scope 1.46: the planner's version, stamped on every plan it builds and on every save. Raise it whenever the
# planner's candidates change, so a plan an older planner built reads needs_recheck (planner_changed). 2: GQ-5 D2 and D3
# (no count of everything, no single-valued dimension); before 1.46 a plan carried none. 3: GQ-5 D4 (no lookup of a data
# asset, scope 1.47) and F-082 (out_of_scope and ambiguous built, the follow_up's measure and drill-downs by GQ-5's
# rules, scope 1.48): both changed the candidates and raised nothing, so a plan saved under 2 holds the old follow-up.
# 4: W81 (scope 1.49): the persona cell is planned from the scope's registered personas (the personas table), not the
# definition's list, so a plan saved under 3 for a scope with registered personas holds no persona cell.
# 5: W82 (no contract change): the persona cell's measure is one that qualifies (a count of everything is never its measure), so a
# plan saved under 4 may hold a persona cell on a count of everything.
# 6: lane WC (scope 1.50, 1.51): the candidate pools hold no key a live carried item holds, and a count-only table plans
# only grouped row counts, so a plan saved under 5 may re-plan carried questions or plan filtered row counts.
# 7: L5 (scope 1.52, the human's persona model): the persona cell is retired, so a plan saved under 6 or before may hold
# one; it reads needs_recheck and its persona cell is not planned again.
# 8: JL2 (scope 1.56): the planner owns structure (no grouping by an identifier on a metric view either,
# no ratio of two counts of every row of one table, no count of every row for an owner-defined bare COUNT), so a plan
# saved under 7 may hold such a cell.
# 9: JL3 (scope 1.57): a scalar aggregate is planned with a period (period_filter), so a plan saved
# under 8 may hold a scalar cell whose question names no period.
PLANNER_VERSION = 9
AGENT_HANDOFF = "agent_handoff"
PACE_RUNS = 20  # scope.yaml 1.11: the newest finished runs of a kind an estimate's minutes read
DEFAULT_TOTAL = 30
HEAD_ASSETS = 10  # scope.yaml 1.22: the top assets by score are the head
HEAD_SHARE = 2 / 3  # scope.yaml 1.22: the head's share of the total, when there is a tail
# The estimate and the generate gate cost a plan at StartRunRequest's default repeats (the backend and the job).
REPEATS = 2
# scope 1.26: a scope gets at most this
# many cross-asset cells. They are the top HEAD_ASSETS metric views and tables by score, in rank order, each with
# its best partner among the other views and tables (any rank) that share a non-time dimension and aren't yet paired. A
# pair across two schemas comes before a pair within one, then the score order. Deterministic.
CROSS_CELLS = 3

ASSET_OUTSIDE_SCOPE = "asset_outside_scope"
OVER_COST_CAP = "over_cost_cap"
FILTERED_DIMENSION_GROUPED = "filtered_dimension_grouped"
BRIEF_INVALID = "brief_invalid"
BRIEF_CALL_FAILED = "brief_call_failed"
SEMANTICS_MISSING = "semantics_missing"
CELL_ID_INVALID = "cell_id_invalid"  # scope 1.3: a saved plan's stale or repeated cell_id

PLAN_BRIEF_V1 = GraderPrompt(
    id="plan_brief",
    version=1,
    text=(
        "You turn a user's plain-language brief into a coverage plan for a benchmark. The input is a JSON "
        "object: the brief, the assets in scope (each with its ref, kind, measures, dimensions and time "
        "dimensions), and the allowed shapes, route types and time grains. Use only those assets, measures and "
        "dimensions; never invent one. Never group by a dimension you also filter on. Reply with one JSON "
        'object and nothing else: {"cells": [{"asset_ref": "...", "shape": "...", "route_type": "...", '
        '"measure": "..." or null, "group_by": ["..."], "filters": [{"dimension": "...", "op": "eq", "in" or '
        '"range", "values": ["..."]}], "time_grain": "..." or null, "target_count": 0}], "rubric_items": ["..."]}.'
    ),
)
# Lane BR2 (scope 1.59): the brief edits the plan the person sees. @1 asked for a whole grid from nothing, so an ordinary
# steer ("more on X, fewer on Y") made the model invent every cell, and an exact read refused its usual JSON.
PLAN_BRIEF_V2 = GraderPrompt(
    id="plan_brief",
    version=2,
    text=(
        "You change a benchmark's coverage plan to follow a user's plain-language brief. The input is a JSON object: "
        "brief; current_plan, the plan the user sees now, whose cells each have a cell_id, an asset_ref, a shape, a "
        "route_type, a measure, group_by, filters, a time_grain and a target_count (how many questions the cell asks); "
        "assets, the assets in scope, each with its ref, kind, measures, dimensions and time_dimensions; and the "
        "allowed shapes, route_types, time_grains and filter_ops. Most briefs shift weight between assets or kinds of "
        "question: answer those by changing the target_count of current cells. Reply with one JSON object and nothing "
        'else (no code fence, no prose): {"targets": {"<cell_id>": <whole number, 0 or more>}, "cells": [], '
        '"rubric_items": []}. targets: each cell_id you change, exactly as current_plan gives it, and its new '
        "target_count; a cell you don't name keeps its count, and 0 asks it nothing. cells: only a question no current "
        'cell asks, each {"asset_ref": one of the assets\' refs, exactly, "shape": one of shapes, "route_type": one of '
        'route_types other than cross_asset, "measure": one of that asset\'s measures, exactly, or null for a lookup, '
        '"group_by": [that asset\'s dimensions], "filters": [{"dimension": one of that asset\'s dimensions, "op": "eq" '
        '(one value), "in" (values) or "range" (two values), "values": ["...", as strings]}], "time_grain": one of '
        'time_grains or null, "target_count": a whole number}. Never group by a dimension you also filter on. Never '
        "name an asset, measure or dimension the input doesn't list. rubric_items: a check every answer must meet, "
        "only when the brief asks for one. When current_plan has no cells, put the whole plan in cells and leave "
        "targets out. When the input has a problem, your previous_answer was refused for that rule and part: answer "
        "again, fixing it."
    ),
)
PLAN_BRIEF = PLAN_BRIEF_V2  # the brief's pin today
BRIEF_REPAIRS = 1  # scope 1.59: at most one repair call, so a brief makes at most two model calls
PREVIOUS_ANSWER_CHARS = 20000  # a repair call's copy of the refused answer, cut to this length
# scope 1.59: the rule a brief or its answer broke, a fixed code (PlanRefused.rule; api BriefFailure.rule)
BRIEF_RULES = ("brief_empty", "brief_names_outside_asset", "answer_not_json", "answer_shape", "no_cells",
               "unknown_cell", "cell_fields", "answer_names_outside_asset", "shape_or_route_type", "cross_asset",
               "time_grain", "target_count", "measure", "group_by", "filter", "rubric_items", "no_questions")


class PlanRefused(ValueError):
    """``args[0]`` is ``"<code>: <detail>"`` or the code alone (built by ``refused``); ``code`` and
    ``detail`` read the parts back. It never carries source or gateway text. ``rule`` (scope 1.59): for a brief's
    refusal, which of ``BRIEF_RULES`` failed; None for any other."""

    rule: str | None = None

    @property
    def code(self) -> str:
        return str(self.args[0]).split(": ", 1)[0]

    @property
    def detail(self) -> str:
        parts = str(self.args[0]).split(": ", 1)
        return parts[1] if len(parts) == 2 else ""


def refused(code: str, detail: str = "", rule: str | None = None) -> PlanRefused:
    exc = PlanRefused(f"{code}: {detail}" if detail else code)
    exc.rule = rule
    return exc


@dataclass(frozen=True)
class PlanResult:
    plan: dict
    unplaced: tuple[tuple[dict, str], ...] = ()  # (seed, reason): never dropped silently
    dropped: tuple[tuple[dict, str], ...] = ()  # (cell, code): cells the planner wouldn't emit


def cell_id(cell: Mapping) -> str:
    """scope.yaml ``plan_cell.cell_id``: c- plus 16 hex of SHA-256 over the canonical identity."""
    ident = {"asset_ref": cell["asset_ref"], "shape": cell["shape"], "route_type": cell["route_type"],
             "measure": cell["measure"], "group_by": sorted(cell["group_by"]),
             "filters": sorted(cell["filters"], key=lambda f: (f["dimension"], f["op"], f["values"])),
             "time_grain": cell["time_grain"]}
    if cell.get("cross") is not None:  # scope 1.26a: a cross cell's second view is part of its identity; others are as before
        ident["cross"] = dict(cell["cross"])
    digest = hashlib.sha256(json.dumps(ident, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return "c-" + digest[:16]


def dimension_key(name, asset_ref: str) -> tuple[str, str] | None:
    """The (asset, field) a cell's dimension names: a bare field is the cell's own asset's, and
    ``catalog.schema.name.field`` names that asset's (cross_asset). The field is any name the builder may write,
    display names included (Q-09, ``is_field_name``). Back-quotes and case don't change it: Unity Catalog names are
    case-insensitive. None when the text is neither form."""
    if not isinstance(name, str):
        return None
    parts = [p.strip().strip("`").strip() for p in name.split(".")]
    if len(parts) == 1:
        asset, field = asset_ref, parts[0]
    elif len(parts) == 4:
        asset, field = usage.canonical_ref(".".join(parts[:3])), parts[3]
    else:
        return None
    if asset is None or not is_field_name(field):
        return None
    return asset, field.casefold()


def _dimension_keys(names: Iterable, asset_ref: str) -> set:
    # A name in neither form is compared by its own text, so two such spellings still collide (fail closed).
    return {dimension_key(n, asset_ref) or ("", str(n).strip().lower()) for n in names}


def _implied_time(cell: Mapping, sem) -> list[str]:
    """The time dimension a grain truncates without being named: the asset's only one, when
    group_by names none of its time dimensions (F-077 P1-1). Empty with no grain or no semantics."""
    if cell["time_grain"] is None or sem is None or len(sem.time_dimensions) != 1:
        return []
    ref, times = cell["asset_ref"], sem.time_dimensions
    named = _dimension_keys(cell["group_by"], ref) & _dimension_keys([t.name for t in times], ref)
    return [] if named else [times[0].name]


def filtered_and_grouped(cell: Mapping, semantics: Mapping[str, AssetSemantics] | None = None) -> bool:
    """A dimension in both group_by and filters, compared as (asset, field) identities, never as spellings.
    With ``semantics`` by asset ref, a grain's implied time dimension counts as grouped."""
    ref = cell["asset_ref"]
    implied = _implied_time(cell, (semantics or {}).get(ref))
    return bool(_dimension_keys([f["dimension"] for f in cell["filters"]], ref)
                & _dimension_keys([*cell["group_by"], *implied], ref))


def _ok_assets(resolution: Mapping) -> dict[str, dict]:
    if resolution.get("error") is not None:
        raise refused(resolution["error"]["code"], f"count {resolution['error']['count']}")
    return {a["ref"]: a for a in resolution["assets"] if a["status"] == "ok"}


def has_semantics(sem) -> bool:
    """Whether an asset's semantics read anything: a measure or a dimension. The one test every planner and every
    saved-plan check applies (review A P2-1, review C P2-4)."""
    return sem is not None and bool(sem.measures or sem.dimensions)


def unread(resolution: Mapping, semantics: Sequence[AssetSemantics]) -> list[str]:
    """The ok assets, other than a Genie Agent, whose semantics read as nothing, sorted by ref."""
    by_ref = {s.asset_ref: s for s in semantics}
    return [ref for ref, a in sorted(_ok_assets(resolution).items())
            if a["kind"] not in ROUTE_KINDS and not has_semantics(by_ref.get(ref))]


def without_unread(resolution: Mapping, semantics: Sequence[AssetSemantics], route_refused=()) -> dict:
    """``resolution`` with each unread asset's status set to no_metadata_access: it is listed
    unread, counted under assets_unread, and the rest of the scope plans. ``route_refused`` (scope 1.44): the assets
    the route can't read as the app SP (``semantics_read.route_refused_reads``), unread by the same rule. Resolve alone
    calls it, since it stores the resolution the scope check reads (scope 1.21); every planner refuses an unread ok asset."""
    gone = set(unread(resolution, semantics)) | set(route_refused)
    return {**resolution, "assets": [{**a, "status": "no_metadata_access"} if a["ref"] in gone else a
                                     for a in resolution["assets"]]}


def _semantics(semantics: Sequence[AssetSemantics]) -> dict[str, AssetSemantics]:
    return {s.asset_ref: s for s in semantics}


def _planned_semantics(resolution: Mapping, semantics: Sequence[AssetSemantics]) -> dict[str, AssetSemantics]:
    """A planner's semantics by ref. An ok asset whose semantics read nothing is refused semantics_missing, naming
    it (scope 1.21): only resolve lists one unread, so no later plan leaves it out unseen."""
    missing = unread(resolution, semantics)
    if missing:
        raise refused(SEMANTICS_MISSING, missing[0])
    return _semantics(semantics)


def curated_inputs(resolution: Mapping, semantics: Mapping) -> dict:
    """The planner's curated inputs: route.curated_context, the one function the route's level inputs come from."""
    from genie_one_eval.generate.route import curated_context

    return curated_context(resolution, semantics)


def _forecast(asset: Mapping, route_type: str, trusted: Collection[str], sem=None,
              measure: str | None = None, *, curated_owner: str | None = None, standings=None,
              confirmed: bool = False) -> tuple[str, str | None]:
    """The strongest key the asset allows, as the level routing will write (benchmark 1.20, ``levels``), and why
    (scope 1.24): a metric view certified or defined, a table with an owner's statement, or whose ``measure`` has
    an owner's definition in ``sem`` (benchmark 1.22, ``levels.table_built``), defined, else inferred; an asset whose
    certification is unknown or deprecated never forecasts above inferred. The reason is read in the
    same branches, so it can't say another thing than the level; a certification in Unity Catalog is never a reason
    to a level on its own (decision 3). None for a draft (no level, no reason the contract names)."""
    if route_type == "agent_handoff":
        return "routing", "handoff"
    if route_type in ("out_of_scope", "ambiguous"):
        return "draft", None
    if route_type == "cross_asset":  # two parts and a join: _cross_forecast (scope 1.26)
        raise ValueError("cross_asset: forecast by _cross_forecast, never _forecast")
    cert = asset["certification"]["status"]
    if not levels.owner_defined(cert):
        return "inferred", "deprecated_asset" if cert == "deprecated" else "certification_unknown"
    if asset["kind"] == "metric_view":
        return levels.part_forecast(cert)
    if route_type == "table_sql" and asset["ref"] in trusted:  # the route's curated branch runs before its builder
        return levels.curated_level(cert, curated_owner, standings, confirmed=confirmed), "owner_definition"
    if route_type == "table_sql" and levels.table_built(sem, measure, cert):
        return levels.route_level("table_sql", cert), "owner_definition"
    if asset["ref"] in trusted:  # AC-WI-M3G-34.9/34.10: the route's own function, with the same standing and confirmation
        return levels.curated_level(cert, curated_owner, standings, confirmed=confirmed), "owner_definition"
    return "inferred", "no_owner_definition"


def _strength(asset: Mapping, route_type: str, trusted: Collection[str], sem=None, measure: str | None = None) -> str:
    """The forecast's strength (``_forecast``), the level routing will write."""
    return _forecast(asset, route_type, trusted, sem, measure)[0]


def _evidence(joins: JoinInputs | None, first: str, second: str, shared: str) -> list[str]:
    """The join's evidence for a cross pair (decision (b)): the shared name, and what the inputs back (join_evidence)."""
    return join_evidence(joins or JoinInputs(), first, second, shared)


def _part_forecast(ref: str, measure: str, ok: Mapping[str, dict], sem: Mapping) -> tuple[str, str]:
    """One part of a cross cell (scope 1.26): a metric view's by its certification, a table's by its owner's
    definition of ``measure`` (``levels.table_part_forecast``, the route's own rule)."""
    if ok[ref]["kind"] != "metric_view":
        return levels.table_part_forecast(sem.get(ref), measure, ok[ref]["certification"]["status"])
    return levels.part_forecast(ok[ref]["certification"]["status"])


def _cross_forecast(c: Mapping, ok: Mapping[str, dict], sem: Mapping, joins: JoinInputs | None) -> tuple[str, str]:
    """A cross cell's forecast (scope 1.26): the weakest-part rule and the join, from ``levels.cross_forecast`` (the one
    function routing also reads). A second view outside the scope is refused asset_outside_scope, naming it."""
    cross = c["cross"]
    second = cross["second"]
    if second not in ok:
        raise refused(ASSET_OUTSIDE_SCOPE, second)
    fact = _part_forecast(c["asset_ref"], c["measure"], ok, sem)
    if cross.get("kind") == "grouped_by":  # The dimension table's attribute is a lookup, as certain as its table
        parts = [fact, levels.lookup_part_forecast(ok[second]["certification"]["status"])]
    else:
        parts = [fact, _part_forecast(second, cross["second_measure"], ok, sem)]
    return levels.cross_forecast(parts, _evidence(joins, c["asset_ref"], second, cross["shared"]))


def _cell_forecast(c: Mapping, ok: Mapping[str, dict], sem: Mapping, trusted: Collection[str],
                   joins: JoinInputs | None, curated: Mapping | None = None) -> tuple[str, str | None]:
    """Any cell's (forecast_strength, forecast_reason): a cross cell's by ``_cross_forecast``, the rest by ``_forecast``."""
    if c["route_type"] == "cross_asset":
        return _cross_forecast(c, ok, sem, joins)
    cur, ref = curated or {}, c["asset_ref"]  # AC-WI-M3G-34.9/34.10: the route's owner, standing and confirmation
    asset_sem = (sem or {}).get(ref)
    owner = None
    if c["route_type"] == "table_sql" and cur.get("statements"):
        # DB5 (benchmark 1.71): the statement that answers this cell, by the route's own call (route.curated_owner);
        # a statement over the table that answers another cell never trusts this one
        from genie_one_eval.generate.route import curated_owner

        owner = curated_owner(cur, c, asset_sem)
    here = set(trusted) | ({ref} if owner is not None else set())
    return _forecast(ok[ref], c["route_type"], here, asset_sem, c["measure"],
                     curated_owner=owner, standings=cur.get("standings"),
                     confirmed=(ref, c["measure"]) in (cur.get("confirmed") or ()))


def forecast_cells(plan: Mapping, resolution: Mapping, semantics: Sequence[AssetSemantics],
                   joins: JoinInputs | None = None) -> dict:
    """A saved plan with every cell's forecast recomputed live (scope 1.21, 1.24, 1.26): ``forecast_strength`` and
    ``forecast_reason`` both from the forecast function with the inputs the estimate's corroboration uses (no curated
    trust, the live semantics and the join's evidence), never the stored pair, which a plan saved before 1.24 lacks. The curated trust is route.curated_context's, the same the
    route reads, not none: a plan's forecast and its route's level are one rule.
    Nothing else in the plan changes. A cell on an asset whose semantics read nothing is refused semantics_missing,
    naming it (scope 1.21)."""
    ok, by_ref = _ok_assets(resolution), _semantics(semantics)
    cur = curated_inputs(resolution, by_ref)  # the production inputs, the same ones the route reads
    cells = []
    for c in plan["cells"]:
        asset = ok.get(c["asset_ref"])
        if asset is None:
            raise refused(ASSET_OUTSIDE_SCOPE, c["asset_ref"])
        if asset["kind"] not in ROUTE_KINDS and not has_semantics(by_ref.get(c["asset_ref"])):
            # scope 1.21: a cell on an asset whose semantics read nothing is refused, as the saved plan's estimate
            # and start refuse it, never forecast Inferred unseen (the Plan step's "Resolve the scope again" state).
            raise refused(SEMANTICS_MISSING, c["asset_ref"])
        strength, reason = _cell_forecast(c, ok, by_ref, (), joins, cur)  # the curated trust is per cell
        cells.append({**c, "forecast_strength": strength, "forecast_reason": reason})
    return {**plan, "cells": cells}


def _weights(ok: Mapping[str, dict], edges: Iterable[tuple[str, str]]) -> dict[str, dict]:
    refs = sorted(ok)
    use = usage.normalise({r: ok[r]["use_30d"] for r in refs})
    cent, source = pagerank.centrality(refs, edges)
    return {r: {"use": round(use[r], 6), "centrality": round(cent[r], 6), "centrality_source": source} for r in refs}


def _cell(asset_ref, shape, route_type, measure, group_by=(), filters=(), time_grain=None) -> dict:
    return {"asset_ref": asset_ref, "shape": shape, "route_type": route_type, "measure": measure,
            "group_by": list(group_by), "filters": [dict(f) for f in filters], "time_grain": time_grain}


def qualifying_measure(s) -> str | None:
    """scope 1.46 over one asset's semantics: its first measure that isn't a count of everything, by
    ``question_rules.count_of_everything``, the rule the candidates and the follow_up cell read. None if none."""
    return next((m.name for m in s.measures if not question_rules.count_of_everything(s, m.name)), None)


def follow_up_cell(data: Sequence[str], sem: Mapping, values: Mapping[str, Mapping[str, Sequence]]) -> dict | None:
    """scope 1.48: the follow_up cell, on the first of ``data`` (the data assets, highest
    weighted first) with a measure that isn't a count of everything when asked ungrouped (turn 1) and two plain
    dimensions that vary (GQ-5's shared rules: question_rules.count_of_everything and single_valued; no personal name,
    no time dimension). Its group_by names the drill-downs in order (follow_up.turn_cells). None when no asset has both."""
    from genie_one_eval.generate.follow_up import DRILL_DOWNS  # local: follow_up imports the route, which reads plans

    for ref in data:
        s = sem.get(ref)
        if s is None:
            continue
        measure = qualifying_measure(s)
        read = values.get(ref) or {}
        times = {t.name for t in s.time_dimensions}
        plain = [d.name for d in s.dimensions if d.name not in times and not personal_name_like(d.name)
                 and not question_rules.single_valued(read.get(d.name, ()))
                 and not question_rules.per_identifier(d.name)]  # JL-2 (scope 1.56): no drill-down by an identifier
        if measure is not None and len(plain) >= DRILL_DOWNS:
            return _cell(ref, "aggregation", "follow_up", measure, plain[:DRILL_DOWNS])
    return None


_PERIOD_YEAR = re.compile(r"((?:19|20)\d{2})")
_PERIOD_QUARTER = re.compile(r"((?:19|20)\d{2})[- ]?Q([1-4])|Q([1-4])[- ]((?:19|20)\d{2})", re.IGNORECASE)


def _period_end(value: str) -> date | None:
    """The last day of the period a value names: a year or a quarter (2025-Q3, 2025 Q3, 2025Q3, Q3 2025).
    None for any other value."""
    if (y := _PERIOD_YEAR.fullmatch(value.strip())) is not None:
        return date(int(y.group(1)), 12, 31)
    if (q := _PERIOD_QUARTER.fullmatch(value.strip())) is not None:
        year, quarter = (int(q.group(1)), int(q.group(2))) if q.group(1) else (int(q.group(4)), int(q.group(3)))
        month = 3 * quarter
        return date(year, 12, 31) if month == 12 else date.fromordinal(date(year, month + 1, 1).toordinal() - 1)
    return None


def period_filter(sem, values: Mapping[str, Sequence[str]] | None, as_of: date | None) -> dict | None:
    """scope 1.57: the period a scalar aggregate is planned with, or None.
    First a STRING dimension the values read holds whose every value is a year or a quarter: its latest value whose
    period ended before ``as_of`` (the plan's day), an eq filter. Else the asset's only time dimension: the calendar
    year before ``as_of``, a range filter (a DATE ends on 12-31, a timestamp at its last instant). None with no plan
    day, or with no period values and no date column or two (which date a period means is then the question's own
    ambiguity): the cell stays as it was."""
    if as_of is None or sem is None:
        return None
    for d in (f.name for f in sem.dimensions):
        read = (values or {}).get(d) or ()
        ends = {v: _period_end(v) for v in read if isinstance(v, str)}
        if len(read) < 2 or len(ends) != len(read) or None in ends.values():
            continue
        complete = [v for v, end in ends.items() if end < as_of]
        if complete:
            return {"dimension": d, "op": "eq", "values": [max(complete, key=lambda v: ends[v])]}
    if len(sem.time_dimensions) != 1:
        return None
    time, year = sem.time_dimensions[0], as_of.year - 1
    last = f"{year}-12-31" if (time.type or "").strip().upper() == "DATE" else f"{year}-12-31 23:59:59.999999"
    return {"dimension": time.name, "op": "range", "values": [f"{year}-01-01", last]}


def _with_period(cell: dict, period: dict | None) -> dict:
    """scope 1.57: a scalar aggregate (an aggregation with no group_by and no grain) gains ``period``; a cell already
    filtered on the period's dimension, and every other cell, is as it was."""
    if (period is None or cell["shape"] != "aggregation" or cell["group_by"] or cell["time_grain"] is not None
            or any(f["dimension"] == period["dimension"] for f in cell["filters"])):
        return cell
    return {**cell, "filters": [*cell["filters"], dict(period, values=list(period["values"]))]}


def plan_day(created_at: str) -> date | None:
    """The plan's day, from its created_at (ISO 8601): the day a period's completeness is judged by. None if unreadable."""
    try:
        return date.fromisoformat(str(created_at)[:10])
    except ValueError:
        return None


def candidate_cells(ref: str, asset: Mapping, sem, values: Mapping[str, Sequence[str]] | None = None,
                    benchmark_version: int = 1, *, as_of: date | None = None) -> list[dict]:
    """scope 1.27: one ok asset's candidates for the default plan, unique by cell ID. A Genie Agent's is
    its hand-off cell. Otherwise: (scope 1.47, GQ-5 D4: no lookup) an aggregation by each plain dimension, an aggregation per measure, a
    comparison and a top_n over the first two plain dimensions; a filtered cell for each dimension ``values`` holds (eq
    on one value, chosen by SHA-256 over the benchmark version, the asset and the dimension; never grouped by it); and a
    time_filter for every grain of each time dimension. The cross cells are the planner's, not the asset's.
    scope 1.57: each scalar aggregate (an aggregation with no group_by and no grain) gains ``period_filter``'s
    period as of ``as_of`` (the plan's day); None plans none."""
    if asset["kind"] in ROUTE_KINDS:
        return [_cell(ref, "lookup", AGENT_HANDOFF, None)]
    route = "metric_view" if asset["kind"] == "metric_view" else "table_sql"
    measures = [f.name for f in sem.measures]
    if route == "table_sql" and any(m != COUNT_ALL for m in measures):
        measures = [m for m in measures if m != COUNT_ALL]  # A table's question is its amount, not its row count
    times = [f.name for f in sem.time_dimensions]
    dims = {f.name for f in sem.dimensions}
    # G9 (scope 1.43, the personal-name rule): a column naming a person is never a lookup, grouping, comparison or filter.
    # GQ-5 D3 (scope 1.46 single_valued_dimension): nor is a dimension the values read holds exactly one value for.
    single = {d for d, vals in (values or {}).items() if question_rules.single_valued(vals)}
    # JL-2 (scope 1.56): nor is an identifier (a count per ticket number is no question; a table's never were dimensions)
    plain = [d for d in (f.name for f in sem.dimensions)
             if d not in times and not personal_name_like(d) and d not in single and not question_rules.per_identifier(d)]
    m = lambda i: measures[i % len(measures)] if measures else None  # noqa: E731 -- spread the measures over the cells
    out = []
    # GQ-5 D4 (scope 1.47; the human: "Drop the lookup shape"): no lookup of a data asset; its questions ask a quantity.
    for i, d in enumerate(plain):
        if measures:
            out.append(_cell(ref, "aggregation", route, m(i), [d]))
    # GQ-5 D2 (scope 1.46 count_of_everything): an ungrouped aggregation of a measure counting every row isn't planned.
    out.extend(_cell(ref, "aggregation", route, mm) for mm in measures
               if not question_rules.count_of_everything(sem, mm))
    # A dimension table whose only measure is its row count plans its aggregation cell
    # alone; a comparison or a top of the same counts ("top carrier types by count") gives the same answer.
    count_only = route == "table_sql" and measures == [COUNT_ALL]
    if measures and plain and not count_only:
        out.append(_cell(ref, "comparison", route, m(1), [plain[0]]))
        out.append(_cell(ref, "top_n", route, m(2), [plain[min(1, len(plain) - 1)]]))
    # Wave C fix 3 (scope 1.51): a count-only table's row count is its grouped aggregations alone: no value-filtered count
    # and no time_filter on it (a count of a subset of rows or a time bucket is a count of records)
    for d in sorted(values or {}):  # a filter on each dimension the read holds values for; one eq value, seeded
        # Never a filter on a person; JL-2 (scope 1.56): nor on an identifier
        vals = sorted(values[d]) if d in dims and not personal_name_like(d) and not question_rules.per_identifier(d) else []
        if not vals or d in single or not measures or count_only:  # GQ-5 D3: its only value filters nothing; D4: no lookup
            continue
        pick = vals[int(hashlib.sha256(f"{benchmark_version}:{ref}:{d}".encode()).hexdigest()[:8], 16) % len(vals)]
        out.append(_cell(ref, "aggregation", route, m(0), [],
                         [{"dimension": d, "op": "eq", "values": [pick]}]))
    if measures and not count_only:  # a grain's cell names its time dimension when there are two, else the view's only one
        # G7 (FD-15 follow-up): no time dimension, no time_filter; one time dimension is the view's (named by no column)
        for t in (times if len(times) > 1 else ([None] if times else [])):
            for g in TIME_GRAINS:
                out.append(_cell(ref, "time_filter", route, m(0), [t] if t else [], [], g))
    # scope 1.57: a scalar aggregate names a period (the one place the planner adds it); with as_of None, none
    period = period_filter(sem, values, as_of)
    out = [_with_period(c, period) for c in out]
    seen, unique = set(), []
    for c in out:
        if cell_id(c) not in seen:
            seen.add(cell_id(c))
            unique.append(c)
    return unique


def cell_pattern_key(cell: Mapping, certification: str) -> str | None:
    """A default cell's pattern key (benchmark 1.21) once routed: generate's ``predicted_pattern_id``, by the route kind
    the cell's asset and certification give. None for a cross cell (its pattern is its spec's)."""
    ref = cell["asset_ref"]
    if cell["route_type"] == "cross_asset":
        return None
    if cell["route_type"] == AGENT_HANDOFF:
        route = SimpleNamespace(kind="agent", measure=None, asset_refs=(SimpleNamespace(ref=ref),),
                                agent=SimpleNamespace(agent_id=ref))
    else:
        built = cell["route_type"] == "metric_view" and levels.owner_defined(certification)
        route = SimpleNamespace(kind="metric_view" if built else "corroborated_sql", measure=cell["measure"],
                                asset_refs=(SimpleNamespace(ref=ref),), agent=None)
    return concepts.pattern_key(concepts.pattern_id(route, cell["shape"]))


def _shared_dimension(a: AssetSemantics, b: AssetSemantics) -> str | None:
    """The first non-time dimension of ``a`` that ``b`` carries under the same name (scope 1.26): the shared dimension a
    cross cell groups by. None when the two views share none."""
    a_times, b_times = {f.name for f in a.time_dimensions}, {f.name for f in b.time_dimensions}
    b_dims = {f.name for f in b.dimensions}
    for f in a.dimensions:  # JL-2 (scope 1.56): never an identifier, which would ask the ratio per ticket or flight number
        if (f.name not in a_times and f.name not in b_times and f.name in b_dims
                and not question_rules.per_identifier(f.name)):
            return f.name
    return None


def _cross_measure(ref: str, ok: Mapping[str, dict], sem: Mapping[str, AssetSemantics]) -> str | None:
    """The measure a cross part asks: a metric view's first measure; a table's first measure its owner defines
    (the table builder's, with no model call), else its first measure (the agreed statement of two models, FD-10 follow-up).
    None when the table has no measure at all."""
    if ok[ref]["kind"] == "metric_view":
        return sem[ref].measures[0].name if sem[ref].measures else None
    cert = ok[ref]["certification"]["status"]
    owned = next((m.name for m in sem[ref].measures if levels.table_built(sem[ref], m.name, cert)), None)
    if owned:
        return owned
    candidates = [m.name for m in sem[ref].measures if m.name != COUNT_ALL]  # An additive candidate before a row count
    if candidates:
        return candidates[0]
    return sem[ref].measures[0].name if sem[ref].measures else None


def _aggregate(ref: str, measure: str | None, ok: Mapping[str, dict], sem: Mapping[str, AssetSemantics]) -> str:
    """A cross part's aggregate: COUNT, SUM or AVG for a table's candidate or row count, OWNED for a metric view's
    measure or a table's owner-defined one (its own definition, never guessed here)."""
    from genie_one_eval.generate.route import measure_aggregate  # local: route imports this module's neighbours

    return (measure_aggregate(sem.get(ref), measure) or "OWNED") if ok[ref]["kind"] != "metric_view" else "OWNED"


def _meaningful_ratio(first: str, second: str, first_agg: str, second_agg: str) -> bool:
    """A ratio is planned only where its two parts make a quantity a business user would ask for (the lead's walk,
    the shape chosen): not the same measure, never two counts of the same grain, never an average. A ratio of two
    additive amounts (revenue per passenger) is meaningful; a row count over a row count is not. Side by side is not
    built: the cross route's shape is a ratio (benchmark 1.31)."""
    return first != second and not (first_agg == second_agg == "COUNT") and "AVG" not in (first_agg, second_agg)


RATIO_RELATIONS = ("same_source", "declared_relationship", "shared_entity_key")


def ratio_relation(first: str, second: str, sem: Mapping[str, AssetSemantics], joins: JoinInputs | None) -> str | None:
    """GQ4 (benchmark, the walk's "elevation per seat"): what relates two facts' measures so that one per the other
    is a quantity, from the assets' own metadata, or None. ``same_source``: both parts read one source table, so one grain
    and one set of rows. ``declared_relationship``: the owner declared their source tables related (a UC foreign key either
    way, or an agent join edge). ``shared_entity_key``: the two tables carry one entity's key by name (``entity_key_like``:
    carrier_id, never a bare id). The metadata keeps no units and no grain beyond these, so nothing else is read. A shared
    dimension name alone relates nothing: two tables that both have a country are not about the same things."""
    inputs = joins or JoinInputs()
    if same_source(inputs, first, second):
        return "same_source"
    if declared_relationship(inputs, first, second):
        return "declared_relationship"
    a, b = sem.get(first), sem.get(second)
    if a is not None and b is not None:
        b_keys = {k.casefold() for k in b.keys}
        if any(entity_key_like(k) and k.casefold() in b_keys for k in a.keys):
            return "shared_entity_key"
    return None


def _part_built(ref: str, measure: str | None, ok: Mapping[str, dict], sem: Mapping[str, AssetSemantics]) -> bool:
    """Whether a cross part is owner-defined (its key built without a model call): a metric view, or a table whose
    ``measure`` its owner defines. The other parts are inferred (the agreed statement of two models)."""
    if ref not in ok:
        return False
    return ok[ref]["kind"] == "metric_view" or levels.table_built(sem.get(ref), measure, ok[ref]["certification"]["status"])


def _schema_of(ref: str) -> str:
    """A view's or table's catalog and schema, case-folded: two refs in one schema share it (FD-10's ordering)."""
    return ref.rsplit(".", 1)[0].casefold()


def _cross_cells(ok: Mapping[str, dict], sem: Mapping[str, AssetSemantics], scores: Mapping[str, float],
                 joins: JoinInputs | None = None) -> list[dict]:
    """The planner's cross-asset cells (scope 1.26): at most ``CROSS_CELLS``.
    The parts are the scope's metric views and tables with a measure (``_cross_measure``), by score then ref. Each of the
    top ``HEAD_ASSETS`` in that order takes one partner it shares a non-time dimension with, not yet paired. Deterministic:
    a pair across two schemas comes before a pair within one schema (the first pass), and each pass keeps the
    score order, the partner the highest score then ref. The measures are the same on every run, and no two cells share
    a cell_id."""
    refs = [r for r in ok if ok[r]["kind"] not in ROUTE_KINDS and has_semantics(sem.get(r))]
    measure = {r: _cross_measure(r, ok, sem) for r in refs}
    agg = {r: _aggregate(r, measure[r], ok, sem) for r in refs if measure[r] is not None}
    facts = {r for r in refs if measure[r] is not None and agg[r] != "COUNT"}  # a measure a person sums or averages
    dims = {r for r in refs if r not in facts and ok[r]["kind"] != "metric_view"}  # a dimension table: attributes only
    # A table fact whose measure is its owner's definition is built by table_sql, which groups by a dimension only
    owned = {r for r in facts if sem[r].kind == "table" and levels.table_built(sem[r], measure[r],
                                                                              ok[r]["certification"]["status"])}
    views = sorted(facts | dims, key=lambda r: (-scores[r], r))
    schema = {r: _schema_of(r) for r in views}
    built = {r: r in dims or _part_built(r, measure[r], ok, sem) for r in views}
    used: set[frozenset] = set()
    taken: set[str] = set()
    out: list[dict] = []
    # FD-10 follow-up: a pair of owner-defined parts comes first, then a pair with an inferred part; within each, the pairs
    # across two schemas come before the pairs within one, each in the score order. G5: a fact and a dimension table are a
    # grouped_by cross; two facts are a ratio, only where it is meaningful.
    for defined in (True, False):
        for across in (True, False):
            for ref in views[:HEAD_ASSETS]:
                if len(out) == CROSS_CELLS:
                    break
                if ref in taken:
                    continue
                for other in views:
                    if other == ref or frozenset({ref, other}) in used or (schema[other] != schema[ref]) != across:
                        continue
                    if (built[ref] and built[other]) != defined:
                        continue
                    cell = _pair_cell(ref, other, sem, measure, agg, facts, owned, joins)
                    if cell is None:
                        continue
                    used.add(frozenset({ref, other}))
                    taken.add(ref)
                    out.append(cell)
                    break
    return out


def _join_key(a: AssetSemantics, b: AssetSemantics) -> str | None:
    """The column a grouped_by cross joins on: an identifier (a join key, a code) or a dimension both views carry, not
    a time part; an identifier first, since a key is a code, not a grouping."""
    times = {f.name for f in a.time_dimensions} | {f.name for f in b.time_dimensions}
    b_names = {f.name for f in b.dimensions} | set(b.keys)
    return next((n for n in (*a.keys, *(f.name for f in a.dimensions)) if n not in times and n in b_names), None)


def _attribute(dim: AssetSemantics, key: str) -> str | None:
    """The dimension table's attribute a grouped_by cross groups by: its first dimension that isn't the join key, a
    time part or an identifier. None when it has none."""
    times = {f.name for f in dim.time_dimensions}
    # A validity column (a current flag, an end date) and a personal name are never the attribute
    return next((f.name for f in dim.dimensions if f.name != key and f.name not in times and not time_part_like(f.name)
                 and not (current_flag_like(f.name) or validity_end_like(f.name) or personal_name_like(f.name))),
                None)


def _pair_cell(ref: str, other: str, sem: Mapping[str, AssetSemantics], measure: Mapping[str, str | None],
               agg: Mapping[str, str], facts: set[str], owned: frozenset | set = frozenset(),
               joins: JoinInputs | None = None) -> dict | None:
    """The cross cell of one pair, or None when the pair makes no meaningful cell: two facts make a ratio over their shared
    dimension, where meaningful; a fact and a dimension table make a grouped_by cell (the fact's measure per the dimension
    table's attribute, joined on the shared column). The cell is asked of the fact. ``owned``: the facts whose measure is
    an owner's table definition, which groups by a dimension only, so their grouped_by joins on a dimension."""
    if ref in facts and other in facts:
        shared = _shared_dimension(sem[ref], sem[other])
        if shared is None or not _meaningful_ratio(measure[ref], measure[other], agg[ref], agg[other]):
            return None  # A pair that can't make a meaningful ratio is never planned
        relation = ratio_relation(ref, other, sem, joins)
        if relation is None:
            return None  # Two unrelated facts make no ratio, whatever dimension name they share
        if relation == "same_source" and all(question_rules.counts_every_row(sem[r], measure[r]) for r in (ref, other)):
            return None  # JL-2 (scope 1.56): two counts of every row of one source are counts of the same thing
        cell = _cell(ref, "aggregation", "cross_asset", measure[ref], [shared])
        cell["cross"] = {"second": other, "second_measure": measure[other], "shared": shared, "kind": "ratio"}
        return cell
    if (ref in facts) == (other in facts):
        return None  # two dimension tables group nothing a person asks
    fact, dim = (ref, other) if ref in facts else (other, ref)
    key = _join_key(sem[fact], sem[dim])
    attr = _attribute(sem[dim], key) if key else None
    if key is None or attr is None:
        return None
    if fact in owned and key not in {f.name for f in sem[fact].dimensions}:
        return None  # an owner-defined table fact can't be grouped by an identifier key (its record keeps no column type)
    cell = _cell(fact, "aggregation", "cross_asset", measure[fact], [attr])
    cell["cross"] = {"second": dim, "second_measure": None, "shared": key, "kind": "grouped_by"}
    return cell


def _largest_remainder(weights: Sequence[tuple[str, float]], total: int) -> dict[str, int]:
    """``total`` split by weight, by largest remainder, exactly (Fractions); a tie goes to the earlier entry."""
    whole = sum(Fraction(w) for _, w in weights)
    exact = [(k, total * Fraction(w) / whole) for k, w in weights]
    counts = {k: math.floor(x) for k, x in exact}
    order = sorted(range(len(exact)), key=lambda i: (-(exact[i][1] - counts[exact[i][0]]), i))
    for i in order[: total - sum(counts.values())]:
        counts[exact[i][0]] += 1
    return counts


def _allocate_head_tail(cells: list[dict], scores: Mapping[str, float], total: int) -> None:
    """Each cell's target count for the default plan (scope.yaml 1.22).

    Assets with cells are ranked by score, then ref; an asset with no cells is never counted. The top HEAD_ASSETS
    are the head, the rest the tail. With no tail the head gets the whole total. With a tail, the head's share is
    round(HEAD_SHARE x total) (half up), and the tail gets the rest: one question each, in rank order, to as many
    tail assets as there are questions. Any remainder no tail asset takes goes back to the head. The head's count is
    split over the assets by score, by largest remainder. An asset's count splits evenly over its cells, the extra
    ones to the first cells in cell order. The scope-wide cells sit on the top data asset, so they count in its share.
    """
    by_asset: dict[str, list[dict]] = {}
    for c in cells:
        by_asset.setdefault(c["asset_ref"], []).append(c)
    counts = _asset_counts({r: scores[r] for r in by_asset}, total)
    for r, members in by_asset.items():
        q, extra = divmod(counts.get(r, 0), len(members))
        for i, c in enumerate(members):
            c["target_count"] = q + (1 if i < extra else 0)


def _asset_counts(scores: Mapping[str, float], total: int, capacity: Mapping[str, int] | None = None) -> dict[str, int]:
    """Each asset's question count (scope 1.22): ranked by score then ref, the top HEAD_ASSETS are the head, the rest the
    tail. With no tail the head gets the whole total. With one, the head's share is round(HEAD_SHARE x total) (half up)
    and each tail asset in rank order gets one question, as many as the tail's share holds; the rest goes back to the
    head, split by score (largest remainder). With ``capacity`` (scope 1.27) a count is capped at its asset's candidates,
    and what the cap leaves goes, one each, in rank order, to assets with room."""
    ranked = sorted(scores, key=lambda r: (-scores[r], r))
    if not ranked:
        return {}
    head, tail = ranked[:HEAD_ASSETS], ranked[HEAD_ASSETS:]
    share = math.floor(total * HEAD_SHARE + 0.5) if tail else total
    given = tail[: total - share]
    counts = {r: 1 for r in given}
    counts.update(_largest_remainder([(r, scores[r]) for r in head], total - len(given)))
    if capacity is None:
        return counts
    counts = {r: min(counts.get(r, 0), capacity[r]) for r in ranked}
    spare = total - sum(counts.values())
    while spare > 0 and any(counts[r] < capacity[r] for r in ranked):
        for r in ranked:
            if spare > 0 and counts[r] < capacity[r]:
                counts[r] += 1
                spare -= 1
    return counts


SEED_IDENTITY = ("asset_ref", "shape", "route_type", "measure", "group_by", "filters", "time_grain")
SEED_KEYS = frozenset({"question", "provenance", "source_ref", *SEED_IDENTITY})
UNPLACED_REASONS = ("invalid", "underspecified", ASSET_OUTSIDE_SCOPE, "no_matching_cell", "ambiguous_cell")


def _identity(c: Mapping) -> tuple | None:
    """A cell's complete identity: asset, shape, route, measure, the grouping and the filters as
    (asset, field) identities, and the grain. None when a part isn't in its listed shape."""
    ref, group_by, filters = c["asset_ref"], c["group_by"], c["filters"]
    if (not isinstance(ref, str) or c["shape"] not in SHAPES or c["route_type"] not in ROUTE_TYPES
            or not (c["measure"] is None or isinstance(c["measure"], str))
            or not (c["time_grain"] is None or c["time_grain"] in TIME_GRAINS)
            or not isinstance(group_by, list) or not isinstance(filters, list)):
        return None
    groups = [dimension_key(g, ref) for g in group_by]
    keyed = []
    for f in filters:
        if not isinstance(f, Mapping) or set(f) != {"dimension", "op", "values"} or f["op"] not in FILTER_OPS \
                or not isinstance(f["values"], list) or not all(isinstance(v, str) for v in f["values"]):
            return None
        values = tuple(sorted(f["values"])) if f["op"] == "in" else tuple(f["values"])
        keyed.append((dimension_key(f["dimension"], ref), f["op"], values))
    if None in groups or any(k[0] is None for k in keyed) or len(set(groups)) != len(groups):
        return None
    return (ref, c["shape"], c["route_type"], c["measure"], frozenset(groups), frozenset(keyed), c["time_grain"])


def _place_seeds(cells: list[dict], ok: Mapping, seeds: Iterable) -> tuple[tuple[dict, str], ...]:
    """Each seed fills the one cell whose complete identity equals its own; never a loose first match.
    A seed that names less than the whole identity is ``underspecified``; one in no cell
    ``no_matching_cell``; both are returned unplaced, never dropped."""
    unplaced = []
    by_identity: dict = {}
    for c in cells:
        by_identity.setdefault(_identity(c), []).append(c)
    for seed in seeds:
        if not isinstance(seed, Mapping) or not set(seed) <= SEED_KEYS:
            unplaced.append((seed, "invalid"))
            continue
        if not all(k in seed for k in SEED_IDENTITY):
            unplaced.append((seed, "underspecified"))
            continue
        if (not isinstance(seed.get("question"), str) or not seed["question"].strip()
                or seed.get("provenance") not in SEED_PROVENANCE
                or not (seed.get("source_ref") is None or isinstance(seed.get("source_ref"), str))):
            unplaced.append((seed, "invalid"))
            continue
        if seed["asset_ref"] not in ok:
            unplaced.append((seed, ASSET_OUTSIDE_SCOPE))
            continue
        ident = _identity(seed)
        if ident is None:
            unplaced.append((seed, "invalid"))
            continue
        matches = by_identity.get(ident, [])
        if len(matches) != 1:
            unplaced.append((seed, "no_matching_cell" if not matches else "ambiguous_cell"))
            continue
        matches[0]["seeds"].append({"question": seed["question"].strip(), "provenance": seed["provenance"],
                                    "source_ref": seed.get("source_ref")})
    for c in cells:
        c["target_count"] = max(c["target_count"], len(c["seeds"]))
    return tuple(unplaced)


def _finish(cells: list[dict], ok, weights, trusted, seeds, sem, joins: JoinInputs | None = None,
            curated: Mapping | None = None) -> tuple[list[dict], tuple, tuple]:
    """Drop what is never emitted, fill strength, weight, seeds and IDs, merge duplicates."""
    dropped, kept, seen = [], [], {}
    for c in cells:
        if filtered_and_grouped(c, sem):
            dropped.append((c, FILTERED_DIMENSION_GROUPED))
            continue
        c["cell_id"] = cell_id(c)
        if c["cell_id"] in seen:
            seen[c["cell_id"]]["target_count"] += c.get("target_count", 0)
            continue
        c["forecast_strength"], c["forecast_reason"] = _cell_forecast(c, ok, sem or {}, trusted, joins, curated)
        c["weight"] = dict(weights[c["asset_ref"]])
        c["seeds"] = []
        c.setdefault("target_count", 0)
        seen[c["cell_id"]] = c
        kept.append(c)
    unplaced = _place_seeds(kept, ok, seeds)
    order = ("cell_id", "asset_ref", "shape", "route_type", "measure", "group_by", "filters", "time_grain",
             "target_count", "forecast_strength", "forecast_reason", "weight", "seeds")
    # scope 1.26: a cross cell carries its cross object (the second view, its measure and the shared dimension)
    return [{**{k: c[k] for k in order}, **({"cross": c["cross"]} if "cross" in c else {})} for c in kept], \
        unplaced, tuple(dropped)


def _plan(definition, resolution, source, brief, cells, rubric, *, plan_version, created_by, created_at) -> dict:
    return {"schema_version": 1, "scope_id": definition["scope_id"], "scope_version": resolution["scope_version"],
            "plan_version": plan_version, "source": source, "brief": brief, "cells": cells,
            "rubric_items": list(dict.fromkeys([*definition["rubric_items"], *rubric])),
            "planner_version": PLANNER_VERSION, "created_by": created_by, "created_at": created_at}


def registered_personas(rows: Iterable[Mapping]) -> tuple[str, ...]:
    """scope 1.49: the scope's personas as the planner reads them: the persona IDs of its personas table rows
    (the one source of a scope's personas), unique and sorted. The caller reads the rows of the scope; the planner reads
    none. No rows: the default persona only."""
    return tuple(sorted({r["persona_id"] for r in rows}))


def planner_changed(plan: Mapping) -> bool:
    """scope 1.46 planner_changed (GQ-5 D1): whether an older planner built or saved ``plan`` (its planner_version is
    absent or below PLANNER_VERSION), so its cells may miss what today's planner plans. The one rule the plan read and
    the generate start read."""
    version = plan.get("planner_version")
    return not isinstance(version, int) or isinstance(version, bool) or version < PLANNER_VERSION


def default_plan(definition: Mapping, resolution: Mapping, semantics: Sequence[AssetSemantics], *,
                 created_by: str, created_at: str, total: int = DEFAULT_TOTAL,
                 edges: Iterable[tuple[str, str]] = (), seeds: Iterable[Mapping] = (),
                 trusted_refs: Collection[str] = (), plan_version: int = 1,
                 joins: JoinInputs | None = None, benchmark_version: int = 1,
                 used_pattern_ids: Iterable[str] = (), values: Mapping[str, Mapping[str, Sequence[str]]] | None = None,
                 ) -> PlanResult:
    """The default grid (scope 1.27, 1.27b). The always-planned cells take their targets first: the
    scope-wide route types (on the highest-weighted data asset), the cross cells, and each cell a seed names.
    The rest of the total is allocated by the head-and-tail rule over the assets' picks: each asset's
    candidates (``candidate_cells``, with ``values`` the low-cardinality read), one per pattern key a version holds,
    ordered by unused concepts first (``used_pattern_ids``), then SHA-256 over the scope, the benchmark version and the
    cell ID (so a time_filter's grain is the seed's choice). A candidate past its asset's count isn't planned. Every
    cell targets one question."""
    seeds = list(seeds)
    ok = _ok_assets(resolution)
    sem = _planned_semantics(resolution, semantics)
    weights = _weights(ok, edges)
    scores = {r: 1.0 + w["use"] + w["centrality"] for r, w in weights.items()}
    values, used = values or {}, {concepts.pattern_key(p) for p in used_pattern_ids}
    mandatory: list[dict] = []
    data = [r for r in sorted(ok, key=lambda r: (-(weights[r]["use"] + weights[r]["centrality"]), r))
            if ok[r]["kind"] not in ROUTE_KINDS and sem[r].measures]
    if data:  # the scope-wide route types sit on the highest-weighted data asset (lane resolve A-07)
        top = data[0]
        # scope 1.48: the follow_up's measure and drill-downs by GQ-5's rules, on the first asset that has them
        follow = follow_up_cell(data, sem, values)
        if follow is not None:
            mandatory.append(follow)
        # scope 1.52: no persona cell; the registered personas are asked per question, not planned
        mandatory.append(_cell(top, "lookup", "out_of_scope", None))
        mandatory.append(_cell(top, "aggregation", "ambiguous", None))
    mandatory.extend(_cross_cells(ok, sem, scores, joins))
    certs = {r: (ok[r].get("certification") or {}).get("status", "") for r in ok}
    day = plan_day(created_at)  # scope 1.57: the day a scalar aggregate's latest complete period is judged by
    candidates = {ref: candidate_cells(ref, ok[ref], sem.get(ref), values.get(ref), benchmark_version, as_of=day)
                  for ref in sorted(ok)}
    # scope 1.27b: the always-planned cells (scope-wide, cross, and a cell a seed names) take their targets first
    always = list(mandatory)
    fixed_ids = {cell_id(c) for c in always}
    for ref in sorted(candidates):
        for seed in seeds:
            if not isinstance(seed, Mapping) or not all(k in seed for k in SEED_IDENTITY) or seed["asset_ref"] != ref:
                continue
            ident = _identity(seed)
            matches = [c for c in candidates[ref] if ident is not None and _identity(c) == ident]
            if len(matches) == 1 and cell_id(matches[0]) not in fixed_ids:
                always.append(matches[0])
                fixed_ids.add(cell_id(matches[0]))
    # the keys a version's built cells hold (a scope-wide follow-up is never built, so it holds none)
    always_keys = {cell_pattern_key(c, certs.get(c["asset_ref"], "")) for c in always
                   if c["route_type"] in ("metric_view", "table_sql", AGENT_HANDOFF)} - {None}

    # scope 1.35: an asset with measures asks about them before any lookup of its columns.
    measured = {ref for ref, cands in candidates.items() if any(c["measure"] is not None for c in cands)}

    def order(c: Mapping) -> tuple:  # unused concepts first, then measures before lookups, then SHA-256 over the cell
        key = cell_pattern_key(c, certs.get(c["asset_ref"], ""))
        lookup = c["asset_ref"] in measured and c["shape"] == "lookup" and c["measure"] is None
        return (key is not None and key in used, lookup,
                hashlib.sha256(f"{definition['scope_id']}:{benchmark_version}:{cell_id(c)}".encode()).hexdigest())

    # at most one cell per pattern key a version (benchmark 1.21); a time_filter's grain is the one the seed picks first.
    # Wave C fix 2 (scope 1.50): a pattern key a live carried item holds is never in a pool, so the planner doesn't
    # plan its route again (the duplicate check set those candidates aside); ``used`` only sorted them before this.
    pools: dict[str, list[dict]] = {}
    for ref, cands in candidates.items():
        kept, seen_keys = [], set(always_keys) | used
        for c in sorted((c for c in cands if cell_id(c) not in fixed_ids), key=order):
            key = cell_pattern_key(c, certs.get(ref, ""))
            if key is None or key not in seen_keys:
                kept.append(c)
                seen_keys.add(key)
        pools[ref] = kept
    assets = sorted(r for r in pools if pools[r])
    rest = max(total - len(always), 0)  # the rest of the total, allocated over the assets' picks
    counts = _asset_counts({r: scores[r] for r in assets}, rest, {r: len(pools[r]) for r in assets})
    picked: list[dict] = [{**c, "target_count": 1} for c in always]
    for ref in assets:
        picked.extend({**c, "target_count": 1} for c in pools[ref][: counts.get(ref, 0)])
    cur = curated_inputs(resolution, sem)
    out, unplaced, dropped = _finish(picked, ok, weights, set(trusted_refs), seeds, sem, joins, cur)
    plan = _plan(definition, resolution, "default", None, out, [], plan_version=plan_version,
                 created_by=created_by, created_at=created_at)
    return PlanResult(plan, unplaced, dropped)


_THREE_PART = re.compile(r"`?[A-Za-z0-9_][A-Za-z0-9_-]*`?\.`?[A-Za-z0-9_][A-Za-z0-9_-]*`?\.`?[A-Za-z0-9_][A-Za-z0-9_-]*`?")
# scope 1.59: a new cell's required keys; the rest default to none (no measure, no group_by, no filters, no
# grain), and a key outside the cell's fields is not read (a model's "rationale", or a copied cell_id or forecast).
_CELL_REQUIRED = ("asset_ref", "shape", "route_type", "target_count")
_CELL_DEFAULTS = {"measure": None, "group_by": [], "filters": [], "time_grain": None}
_OP_WORDS = {"=": "eq", "==": "eq", "equals": "eq", "between": "range"}
# The current plan's cell as the brief's model sees it: its identity, its cell_id and its count (scope 1.59).
_CURRENT_CELL_KEYS = ("cell_id", "asset_ref", "shape", "route_type", "measure", "group_by", "filters", "time_grain",
                      "target_count")
_FENCE = re.compile(r"```[A-Za-z]*\s*(.*?)```", re.S)
NOT_ONE_OBJECT = "not one JSON object with cells"


def _names_outside(brief: str, ok: Collection[str]) -> list[str]:
    named = [usage.canonical_ref(m.group(0)) for m in _THREE_PART.finditer(brief)]
    return sorted({n for n in named if n is not None and n not in ok})


def _invalid(detail: str, rule: str) -> PlanRefused:
    return refused(BRIEF_INVALID, detail, rule)


def _answer_object(text) -> dict:
    """scope 1.59: the answer's one JSON object: the whole text, the inside of a code fence, or the text from its first
    ``{`` to its last ``}`` (a line of prose around it). answer_not_json when none parses; answer_shape when what parses
    isn't an object."""
    if not isinstance(text, str):
        raise _invalid(NOT_ONE_OBJECT, "answer_not_json")
    fenced = _FENCE.search(text)
    first, last = text.find("{"), text.rfind("}")
    parsed = False
    for part in (text.strip(), fenced.group(1).strip() if fenced else None,
                 text[first:last + 1] if 0 <= first < last else None):
        if not part:
            continue
        try:
            obj = json.loads(part)
        except ValueError:
            continue
        if isinstance(obj, dict):
            return obj
        parsed = True
    raise _invalid(NOT_ONE_OBJECT, "answer_shape" if parsed else "answer_not_json")


def _whole(n) -> int | None:
    """A count: a whole number 0 or more (3.0 is 3); None for anything else, a bool included."""
    if isinstance(n, bool):
        return None
    if isinstance(n, float) and n.is_integer():
        n = int(n)
    return n if isinstance(n, int) and n >= 0 else None


def _word(value):
    return value.strip().lower() if isinstance(value, str) else value


def _answer_ref(name: str, ok: Mapping) -> str:
    """scope 1.59: the ok asset an answer's name means: the ref itself, the ref in another case or back-quoted, or a name
    that is the last part of exactly one ok ref. Anything else is returned as written (refused outside the scope)."""
    if name in ok:
        return name
    canon = usage.canonical_ref(name)
    if canon in ok:
        return canon
    last = name.strip().strip("`").casefold()
    hits = [r for r in ok if r.rsplit(".", 1)[-1].casefold() == last]
    return hits[0] if len(hits) == 1 else name


def _brief_cell(raw, ok: Mapping, sem: Mapping) -> dict:
    """One answer cell, checked field by field; ``PlanRefused`` naming what is wrong and its rule (scope 1.59)."""
    if isinstance(raw, dict) and ("cross" in raw or _word(raw.get("route_type")) == "cross_asset"):
        raise _invalid("cross_asset: the planner proposes it", "cross_asset")  # scope 1.26: only the planner's
    name = raw.get("asset_ref") if isinstance(raw, dict) else None
    ref = _answer_ref(name, ok) if isinstance(name, str) else None
    if isinstance(name, str) and ref not in ok:  # checked first: the refusal names the asset
        raise refused(ASSET_OUTSIDE_SCOPE, name, "answer_names_outside_asset")
    if not isinstance(raw, dict) or ref is None or any(k not in raw for k in _CELL_REQUIRED):
        raise _invalid("a cell's fields", "cell_fields")
    raw = {**raw, **{k: v for k, v in _CELL_DEFAULTS.items() if raw.get(k) is None}}
    shape, route, grain = _word(raw["shape"]), _word(raw["route_type"]), _word(raw["time_grain"])
    if shape not in SHAPES or route not in ROUTE_TYPES:
        raise _invalid("shape or route_type", "shape_or_route_type")
    if grain is not None and grain not in TIME_GRAINS:
        raise _invalid("time_grain", "time_grain")
    n = _whole(raw["target_count"])
    if n is None:
        raise _invalid("target_count", "target_count")
    s = sem.get(ref)
    measures = {f.name for f in s.measures} if s is not None else set()

    def canonical(name) -> str | None:
        """The dimension as one spelling: the field's own name for the cell's asset, and
        ``<asset>.<field>`` for another ok asset's (cross_asset); None when it names no known field."""
        key = dimension_key(name, ref)
        if key is None or key[0] not in ok or key[0] not in sem:
            return None
        fields = [f.name for f in sem[key[0]].dimensions if f.name.lower() == key[1]]
        if len(fields) != 1:  # none, or two fields one spelling can't tell apart
            return None
        return fields[0] if key[0] == ref else f"{key[0]}.{fields[0]}"

    m = raw["measure"]
    if isinstance(m, str) and m not in measures:  # scope 1.59: one measure in another case is that measure
        same = [x for x in measures if x.casefold() == m.strip().casefold()]
        m = same[0] if len(same) == 1 else m
    no_measure = shape in NO_MEASURE_SHAPES or route in NO_MEASURE_ROUTES
    if not ((m is None and no_measure) or (isinstance(m, str) and m in measures)):
        raise _invalid(f"measure {m!r} on {ref}", "measure")
    names = [raw["group_by"]] if isinstance(raw["group_by"], str) else raw["group_by"]
    group_by = [canonical(g) for g in names] if isinstance(names, list) else [None]
    if None in group_by or len(set(group_by)) != len(group_by):
        raise _invalid(f"group_by on {ref}", "group_by")
    filters = raw["filters"]
    if not isinstance(filters, list):
        raise _invalid("filters", "filter")
    out_filters = []
    for f in filters:
        f = _answer_filter(f)
        dim = canonical(f["dimension"]) if f is not None else None
        if dim is None:
            raise _invalid(f"a filter on {ref}", "filter")
        out_filters.append({**f, "dimension": dim})
    cell = _cell(ref, shape, route, m, group_by, out_filters, grain)
    cell["target_count"] = n
    return cell


def _answer_filter(f) -> dict | None:
    """scope 1.59: an answer's filter as the plan holds it, or None when it isn't one: its dimension, an op of FILTER_OPS
    (= and between read as eq and range), and its values as text (a number as its digits; a single value as a list of
    one). eq holds one value, range two, in one or more. A key outside the three is not read."""
    if not isinstance(f, dict) or not {"dimension", "op", "values"} <= set(f):
        return None
    op = _word(f["op"])
    op = _OP_WORDS.get(op, op)
    values = f["values"] if isinstance(f["values"], list) else [f["values"]]
    text = [v if isinstance(v, str) else str(v) for v in values
            if isinstance(v, str) or (isinstance(v, (int, float)) and not isinstance(v, bool))]
    if (op not in FILTER_OPS or not values or len(text) != len(values) or (op == "range" and len(text) != 2)
            or (op == "eq" and len(text) != 1)):
        return None
    return {"dimension": f["dimension"], "op": op, "values": text}


def plan_from_brief(brief: str, definition: Mapping, resolution: Mapping, semantics: Sequence[AssetSemantics],
                    complete: Callable[[GraderPrompt, dict], str], *, created_by: str, created_at: str,
                    edges: Iterable[tuple[str, str]] = (), seeds: Iterable[Mapping] = (),
                    trusted_refs: Collection[str] = (), plan_version: int = 1,
                    joins: JoinInputs | None = None, current: Mapping | None = None,
                    repairs: int = BRIEF_REPAIRS) -> PlanResult:
    """The brief turned into the same grid. A brief never proposes a cross cell.

    scope 1.59: ``current`` is the plan the person sees (the saved plan, else the default). The model is given
    its cells by cell_id and answers with new targets for them (``targets``) and any new cells (``cells``); a cell it
    doesn't name keeps its count. An answer with no ``targets`` is a whole new grid, as plan_brief@1's was. A refused
    answer (brief_invalid, or an asset outside the scope) gets at most ``repairs`` repair calls, each given the rule and
    the part that failed and the refused answer; a call that raises is tried again only within the same count, so a
    brief makes at most 1 + ``repairs`` calls. A repair call that raises keeps the refusal it was repairing."""
    ok = _ok_assets(resolution)
    sem = _planned_semantics(resolution, semantics)
    if not isinstance(brief, str) or not brief.strip():
        raise refused(BRIEF_INVALID, "brief", "brief_empty")
    outside = _names_outside(brief, ok)
    if outside:  # refused before any call
        raise refused(ASSET_OUTSIDE_SCOPE, ", ".join(outside), "brief_names_outside_asset")
    base = [dict(c) for c in ((current or {}).get("cells") or [])]
    for c in base:  # the caller's plan is one this resolution holds; anything else is never offered or kept
        if c.get("asset_ref") not in ok:
            raise refused(ASSET_OUTSIDE_SCOPE, str(c.get("asset_ref")))
    payload = {"brief": brief, "shapes": list(SHAPES), "route_types": list(ROUTE_TYPES),
               "time_grains": list(TIME_GRAINS), "filter_ops": list(FILTER_OPS),
               "assets": [{"ref": r, "kind": ok[r]["kind"],
                           "measures": [f.name for f in sem[r].measures] if r in sem else [],
                           "dimensions": [f.name for f in sem[r].dimensions] if r in sem else [],
                           "time_dimensions": [f.name for f in sem[r].time_dimensions] if r in sem else []}
                          for r in sorted(ok)],
               "current_plan": {"cells": [{k: c.get(k) for k in _CURRENT_CELL_KEYS} for c in base]}}

    def read(text) -> PlanResult:
        return _brief_result(text, brief, definition, resolution, ok, sem, base, current or {}, edges=edges,
                             seeds=seeds, trusted_refs=trusted_refs, plan_version=plan_version, joins=joins,
                             created_by=created_by, created_at=created_at)

    refusal, text = None, None
    for attempt in range(1 + max(0, repairs)):
        ask = payload if refusal is None else {
            **payload, "problem": {"rule": refusal.rule, "part": refusal.detail},
            "previous_answer": text[:PREVIOUS_ANSWER_CHARS] if isinstance(text, str) else None}
        try:
            text = complete(PLAN_BRIEF, ask)
        except Exception:  # noqa: BLE001 -- R-07 error: no plan, and no gateway text kept
            if refusal is not None:
                raise refusal from None
            if attempt < max(0, repairs):
                continue
            raise refused(BRIEF_CALL_FAILED) from None
        try:
            return read(text)
        except PlanRefused as exc:
            if exc.rule is None:  # not the answer's: never repaired
                raise
            refusal = exc
    raise refusal


def _answer_targets(raw, base_ids: Collection[str]) -> dict[str, int]:
    """scope 1.59: the answer's targets by cell_id, an object or a list of {cell_id, target_count}. A cell_id the current
    plan doesn't hold is unknown_cell; a count that isn't a whole number 0 or more is target_count."""
    if raw is None:
        return {}
    if isinstance(raw, list):
        pairs = [(t.get("cell_id"), t.get("target_count")) if isinstance(t, dict) else (None, None) for t in raw]
    elif isinstance(raw, dict):
        pairs = list(raw.items())
    else:
        raise _invalid(NOT_ONE_OBJECT, "answer_shape")
    out = {}
    for cid, n in pairs:
        if not isinstance(cid, str) or cid not in base_ids:
            raise _invalid("a target's cell_id", "unknown_cell")
        if _whole(n) is None:
            raise _invalid("target_count", "target_count")
        out[cid] = _whole(n)
    return out


def _brief_result(text, brief, definition, resolution, ok, sem, base, current, *, edges, seeds, trusted_refs,
                  plan_version, joins, created_by, created_at) -> PlanResult:
    """One answer read into the plan, or ``PlanRefused`` with its rule (scope 1.59)."""
    answer = _answer_object(text)
    if "targets" not in answer and "cells" not in answer:
        raise _invalid(NOT_ONE_OBJECT, "answer_shape")
    whole = "targets" not in answer or not base  # no targets: a whole grid, as plan_brief@1 asked
    raw_cells = answer.get("cells") if answer.get("cells") is not None else []
    if not isinstance(raw_cells, list):
        raise _invalid(NOT_ONE_OBJECT, "answer_shape")
    if whole and not raw_cells:
        raise _invalid("no cells", "no_cells")
    targets = _answer_targets(answer.get("targets"), {c["cell_id"] for c in base}) if base else {}
    rubric = answer.get("rubric_items") if answer.get("rubric_items") is not None else []
    if not isinstance(rubric, list) or not all(isinstance(x, str) and x.strip() for x in rubric):
        raise _invalid("rubric_items", "rubric_items")
    cells = [_brief_cell(c, ok, sem) for c in raw_cells]
    cur = curated_inputs(resolution, sem)
    new, unplaced, dropped = _finish(cells, ok, _weights(ok, edges), set(trusted_refs), seeds, sem, joins, cur)
    if whole:
        out = new
    else:  # the current cells with their new targets; a new cell equal to a current one sets that cell's count
        by_id = {c["cell_id"]: c for c in new}
        out = []
        for c in base:
            asked = by_id.pop(c["cell_id"], None)
            n = targets.get(c["cell_id"], asked["target_count"] if asked is not None else c["target_count"])
            out.append({**c, "target_count": max(n, len(c.get("seeds") or []))})
        out.extend(by_id.values())
    if not out or not any(c["target_count"] for c in out):
        raise _invalid("no cell left to emit", "no_questions")
    rubric = [*(current.get("rubric_items") or []), *(x.strip() for x in rubric)]
    plan = _plan(definition, resolution, "brief", brief, out, rubric, plan_version=plan_version,
                 created_by=created_by, created_at=created_at)
    return PlanResult(plan, unplaced, dropped)


def _check_cross(c: Mapping, ok: Mapping[str, dict], by_ref: Mapping[str, AssetSemantics]) -> None:
    """scope 1.26, FD-10: a cross cell's object names a second view in scope (a metric view or a table), a shared dimension
    both views carry, grouped by alone and never filtered, and no time grain. A table part's measure is one its owner
    defines. A shape it doesn't hold is refused brief_invalid, naming ``cross``."""
    cross = c.get("cross")
    # Kind is ratio (the default, as a stored cell has none) or grouped_by
    if (not isinstance(cross, Mapping) or not {"second", "shared"} <= set(cross)
            or set(cross) - {"kind", "second", "second_measure", "shared"} or c["time_grain"] is not None):
        raise refused(BRIEF_INVALID, "cross: its object")
    kind = cross.get("kind", "ratio")
    if kind not in ("ratio", "grouped_by"):
        raise refused(BRIEF_INVALID, "cross: its kind")
    second, shared = cross["second"], cross["shared"]
    if second not in ok:
        raise refused(ASSET_OUTSIDE_SCOPE, second)
    if not isinstance(shared, str) or any(f["dimension"] == shared for f in c["filters"]):
        raise refused(FILTERED_DIMENSION_GROUPED, c["cell_id"])
    if kind == "grouped_by":  # A fact's measure per a dimension table's attribute, joined on the shared column
        attr = c["group_by"][0] if len(c["group_by"]) == 1 else None
        if cross.get("second_measure") is not None or attr is None or attr == shared:
            raise refused(BRIEF_INVALID, "cross: a grouped_by names one attribute and no second measure")
        dim, fact = by_ref.get(second), by_ref.get(c["asset_ref"])
        if dim is None or attr not in {f.name for f in dim.dimensions} or shared not in set(dim.keys) | {
                f.name for f in dim.dimensions}:
            raise refused(BRIEF_INVALID, f"cross: {attr} is not an attribute of {second}")
        if fact is None or shared not in {f.name for f in fact.dimensions} | set(fact.keys):
            raise refused(BRIEF_INVALID, f"cross: {shared} is not a key of {c['asset_ref']}")
        return
    if c["group_by"] != [shared]:
        raise refused(BRIEF_INVALID, "cross: group_by is the shared dimension")
    if not _meaningful_ratio(c["measure"], cross["second_measure"], _aggregate(c["asset_ref"], c["measure"], ok, by_ref),
                             _aggregate(second, cross["second_measure"], ok, by_ref)):
        raise refused(BRIEF_INVALID, "cross: the two parts make no meaningful ratio")  # G4
    for ref, measure in ((c["asset_ref"], c["measure"]), (second, cross["second_measure"])):
        sem = by_ref.get(ref)
        if sem is None:
            raise refused(SEMANTICS_MISSING, ref)
        if sem.kind not in ("metric_view", "table") or shared not in {f.name for f in sem.dimensions}:
            raise refused(BRIEF_INVALID, f"cross: {shared} is not a dimension of {ref}")
        if sem.kind == "table" and measure not in {m.name for m in sem.measures}:
            raise refused(BRIEF_INVALID, f"cross: {measure} is not a measure of {ref}")


def validate_plan(plan: Mapping, resolution: Mapping, semantics: Sequence[AssetSemantics]) -> None:
    """A saved plan (scope.yaml ``plan`` rules): every cell on an ok asset whose semantics read, IDs unique and
    right, and no cell grouping by a dimension it filters on, an implied time dimension counting (AC-04.5). The
    semantics are read live by the caller, as plan and generate read them; a cell on an asset they don't read is
    refused ``semantics_missing``, naming it. Raises ``PlanRefused`` naming the first cell."""
    ok = _ok_assets(resolution)
    by_ref = _semantics(semantics)
    seen = set()
    for c in plan["cells"]:
        if c["asset_ref"] not in ok:
            raise refused(ASSET_OUTSIDE_SCOPE, c["asset_ref"])
        if ok.get(c["asset_ref"], {}).get("kind") not in ROUTE_KINDS and not has_semantics(by_ref.get(c["asset_ref"])):
            raise refused(SEMANTICS_MISSING, c["asset_ref"])
        if filtered_and_grouped(c, by_ref):
            raise refused(FILTERED_DIMENSION_GROUPED, c["cell_id"])
        if c["route_type"] == "cross_asset":
            _check_cross(c, ok, by_ref)
        if c["cell_id"] != cell_id(c):  # scope 1.3 cell_id_invalid: a field changed and the ID wasn't recomputed
            raise refused(CELL_ID_INVALID, f"{c['cell_id']} stale")
        if c["cell_id"] in seen:
            raise refused(CELL_ID_INVALID, f"{c['cell_id']} repeated")
        seen.add(c["cell_id"])


def _corroboration(cells: Sequence[Mapping], ok: Mapping[str, dict], by_ref: Mapping) -> int:
    """AC-WI-M3G-04.4, scope 1.17: two calls per item of a cell whose forecast reads inferred. The forecast is
    recomputed here from the cell's route, its asset's certification and the live semantics (review A P2-2), never
    the saved ``forecast_strength``, which a saved plan's body can write. A cell whose semantics don't read is
    Unknown; a total with an Unknown part is refused ``semantics_missing`` naming it, never 0."""
    parts = []
    for c in cells:
        asset = ok.get(c["asset_ref"])
        if asset is None:
            raise refused(ASSET_OUTSIDE_SCOPE, c["asset_ref"])
        if c["route_type"] == "cross_asset":  # scope 1.26: a cross answer is one statement and two calls, no corroboration
            # FD-10 follow-up: each table part with no owner's definition is the agreed statement of two writers (two calls
            # per question), as its table cell's corroboration counts; an owner-defined part costs none
            if c["cross"].get("kind") == "grouped_by":  # A grouped_by is one deterministic statement, no writers
                parts.append(Known(0))
                continue
            unowned = [ref for ref, m in ((c["asset_ref"], c["measure"]),
                                          (c["cross"]["second"], c["cross"]["second_measure"]))
                       if not _part_built(ref, m, ok, by_ref)]
            parts.append(Known(2 * c["target_count"] * len(unowned)))
            continue
        if asset["kind"] not in ROUTE_KINDS and not has_semantics(by_ref.get(c["asset_ref"])):
            parts.append(Unknown("semantics_missing"))
            continue
        forecast = _strength(asset, c["route_type"], (), by_ref.get(c["asset_ref"]), c["measure"])
        parts.append(Known(2 * c["target_count"] if levels.stored_level(forecast) == "inferred" else 0))
    count = total(parts or [Known(0)])
    if isinstance(count, Unknown):
        first = next(c for c, p in zip(cells, parts) if isinstance(p, Unknown))
        raise refused(SEMANTICS_MISSING, first["asset_ref"])
    return known_value(count)


def estimate(plan: Mapping, definition: Mapping, *, repeats: int, resolution: Mapping,
             semantics: Sequence[AssetSemantics], price_per_call: tuple[float, str] | None = None,
             pace: tuple[float | None, RunPace | None] | None = None, personas: Sequence[str] = ()) -> dict:
    """scope.yaml ``cost_estimate``. A seed is a real question, so it replaces the
    phrasing call only: every item, seeded or not, is still routed (two corroboration
    calls in a corroborated cell), round-tripped when keyed, and judged for quality. A hand-off cell
    makes one ``handoff_question`` call at most, and its routing item no round trip or quality
    call. 1.13: ``repair`` bounds the repair pass, so the cap holds whatever qualify finds: each item repaired once
    at most (``MAX_REPAIRS``), one call, then its quality and, when keyed, its round trip again.
    ``pace`` is (``generate_pace``, ``run_pace``); None reads no history and gives no minutes."""
    if not isinstance(repeats, int) or isinstance(repeats, bool) or repeats < 1:
        raise ValueError("repeats: at least 1")
    cells = plan["cells"]
    ok, by_ref = _ok_assets(resolution), _semantics(semantics)
    handoff = [c for c in cells if c["route_type"] == AGENT_HANDOFF]
    others = [c for c in cells if c["route_type"] != AGENT_HANDOFF]
    questions = sum(c["target_count"] for c in cells)
    persona_count = len(personas)  # scope 1.49: the registered personas; 1.50: each question is asked as base too
    asks = questions * repeats * (1 + persona_count)
    phrased = sum(max(0, c["target_count"] - len(c["seeds"])) for c in others)
    keyed = sum(c["target_count"] for c in others if c["route_type"] not in ("out_of_scope", "ambiguous"))
    judged = sum(c["target_count"] for c in others)
    calls = {
        "planning": 1 if plan["source"] == "brief" else 0,
        "phrasing": phrased + sum(1 for c in handoff if c["target_count"] >= 1),
        # scope 1.17: a table cell forecast defined is built by the table builder, with no model call
        "corroboration": _corroboration(cells, ok, by_ref),
        "round_trip": keyed,
        "quality": judged,
        "repair": MAX_REPAIRS * (2 * judged + keyed),
        "rubric": asks * len(plan["rubric_items"]),
    }
    total_calls = sum(calls.values())
    cap = definition["cost_cap"]
    over = (cap["asks"] is not None and asks > cap["asks"]) or (
        cap["model_calls"] is not None and total_calls > cap["model_calls"])
    amount, unit = (round(total_calls * price_per_call[0], 6), price_per_call[1]) if price_per_call else (None, None)
    out = {"scope_id": plan["scope_id"], "scope_version": plan["scope_version"], "plan_version": plan["plan_version"],
           "questions": questions, "repeats": repeats, "personas": persona_count, "asks": asks, "model_calls": calls,
           "estimated_cost": {"amount": amount, "unit": unit, "label": "Proposed"}, "over_cap": over}
    if pace is not None:
        out["estimated_minutes"] = {"generate": _minutes(pace[0], questions),
                                    "run": _run_minutes(pace[1], questions * repeats)}
    return out


def _minutes(seconds_each: float | None, count: int) -> int | None:
    return None if seconds_each is None else math.ceil(seconds_each * count / 60)


def _run_minutes(pace: RunPace | None, units: int) -> int | None:
    """A run's minutes are its start-up once, then each ask (questions times repeats) at its own pace."""
    if pace is None:
        return None
    if units <= 0:
        return 0
    return math.ceil((pace.startup + units * pace.per_ask) / 60)


GENERATE_FINISHED = ("succeeded", "partial")  # scope.yaml 1.12: a partial generate run ran every phase
RUN_FINISHED = ("succeeded",)


def generate_pace(rows: Iterable[Mapping]) -> float | None:
    """scope.yaml 1.12: seconds per planned question over the newest ``PACE_RUNS`` finished generate runs
    (``GENERATE_FINISHED``), each ``{status, started_at, finished_at, summary_json}``; None with none."""
    return _pace(rows, GENERATE_FINISHED, "summary_json", "planned")


@dataclass(frozen=True)
class RunPace:
    """A group run's time from its own history: ``startup`` seconds from the run's start to its first ask
    (the asking run's start-up, the library install included), then ``per_ask`` seconds for each ask (one question's
    repeat; the asking window holds every persona's asks, so no persona factor applies)."""

    startup: float
    per_ask: float


def run_pace(rows: Iterable[Mapping]) -> RunPace | None:
    """FX-16 (scope.yaml 1.11): the median of each newest finished run's own start-up and seconds per ask, read from
    its ``cost_json.asking_window`` (``{started_at, ended_at}``, the first ask's start to the last ask's end) and its
    ``cost_json.genie_calls`` (questions times repeats). A run with no readable window, or with no asks, is never history.
    The old pace divided the whole run by its asks, so start-up and every persona's asks were spread over each ask. None
    with none."""
    usable = []
    for row in rows:
        start, end = row.get("started_at"), row.get("finished_at")
        if row.get("status") not in RUN_FINISHED or not isinstance(start, datetime) or not isinstance(end, datetime):
            continue
        try:
            cost = json.loads(row.get("cost_json") or "null")
        except (TypeError, ValueError):
            continue
        if not isinstance(cost, dict):
            continue
        window = cost.get("asking_window")
        units = cost.get("genie_calls")
        if not isinstance(window, dict) or not isinstance(units, int) or isinstance(units, bool) or units <= 0:
            continue
        try:
            asked = datetime.fromisoformat(str(window["started_at"]))
            ended = datetime.fromisoformat(str(window["ended_at"]))
        except (KeyError, TypeError, ValueError):
            continue
        startup, window_seconds = (asked - start).total_seconds(), (ended - asked).total_seconds()
        if startup < 0 or window_seconds <= 0:
            continue
        usable.append((end, startup, window_seconds / units))
    newest = sorted(usable, key=lambda u: u[0])[-PACE_RUNS:]  # the newest finished runs, as _pace takes them
    if not newest:
        return None
    return RunPace(startup=statistics.median(s for _, s, _ in newest),
                   per_ask=statistics.median(p for _, _, p in newest))


def _pace(rows: Iterable[Mapping], finished: tuple[str, ...], column: str, field: str) -> float | None:
    """The median of each run's own seconds per unit (scope 1.15: a repair can move a run's finished_at hours past
    its work, and one such run must not set the pace); a row whose status isn't in ``finished``, or whose units or
    duration can't be read or are 0, is never history."""
    usable = []
    for row in rows:
        start, end = row.get("started_at"), row.get("finished_at")
        if row.get("status") not in finished or not isinstance(start, datetime) or not isinstance(end, datetime):
            continue
        try:
            units = json.loads(row.get(column) or "null")
        except (TypeError, ValueError):
            continue
        units = units.get(field) if isinstance(units, dict) else None
        seconds = (end - start).total_seconds()
        if isinstance(units, int) and not isinstance(units, bool) and units > 0 and seconds > 0:
            usable.append((end, seconds, units))
    newest = sorted(usable, key=lambda u: u[0], reverse=True)[:PACE_RUNS]
    return statistics.median(s / n for _, s, n in newest) if newest else None


def start_generation(plan: Mapping, definition: Mapping, resolution: Mapping, *, repeats: int,
                     generate: Callable[[Mapping, dict], object], semantics: Sequence[AssetSemantics],
                     personas: Sequence[str] = ()):
    """Validate and cost the plan, then generate; over the cap, refused before ``generate`` runs."""
    validate_plan(plan, resolution, semantics)
    est = estimate(plan, definition, repeats=repeats, resolution=resolution, semantics=semantics, personas=personas)
    if est["over_cap"] is not False:
        cap = definition["cost_cap"]
        raise refused(OVER_COST_CAP, f"asks {est['asks']}, model_calls {sum(est['model_calls'].values())}, "
                                         f"cap asks {cap['asks']}, model_calls {cap['model_calls']}")
    return generate(plan, est)
