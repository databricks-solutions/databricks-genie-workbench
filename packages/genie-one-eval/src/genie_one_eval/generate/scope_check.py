"""The scope check (package/scope.yaml 1.6 ``readiness.scope_check``).

``scope_check`` reads a resolution and its default plan, before anything is generated, and gives one verdict:
``adequate``; ``thin``, with each reason from ``REASONS``, its forecast number and the curation actions that would
clear it; or ``not_plannable``, the planner's refusal (``scope_empty``, ``scope_too_large``, ``semantics_missing``).
``thin`` warns and never blocks Generate. The app prints the actions and runs none.

The forecast (the scope lead's rulings, reversible):
- questions: one per cell of a kind the engine builds (``route.ROUTE_TYPES``, and a hand-off cell since 1.6b) with a
  target, since the phraser writes one question per routed cell (benchmark 1.5 ``phrase:one_per_cell``);
- held out: the questions times the store's share (``generate/store.py`` ``HOLDOUT_SHARE``), rounded down, since the
  holdout is drawn per item_id and the item_ids don't exist before generation;
- the share at each level of those cells' target_count, each cell's forecast strength read through
  package/benchmark.yaml §1b (governed and trusted are Certified, corroborated is Inferred, a level is itself), so a
  plan saved with the old words and one with the new forecast alike. A hand-off cell has no level: it's in the base
  and no level's share. The strong share is readiness's ``forecast_certified_or_defined_share`` (scope 1.16, 1.18),
  read from ``generate/scope.py`` rather than computed here, so a reason never quotes a number the Benchmark doesn't.
Unread is every asset listed ``no_metadata_access`` and every pick the resolver couldn't expand, so a scope it
couldn't fully read is never Ready.
A number that can't be computed (no plan and no refusal) is None, shown as unknown, never 0, and the verdict is
``thin`` with ``forecast_unknown``.
Every check names the planner (``plan.PLANNER_VERSION``) its default plan came from (scope 1.58, walk W23), so the app
can tell a check from an earlier plan's.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from genie_one_eval.contracts import scope as contract
from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH
from genie_one_eval.generate import kinds
from genie_one_eval.generate.plan import PLANNER_VERSION
from genie_one_eval.generate.scope import forecast_share, query_tables

LEVEL_RANK = {"inferred": 0, "defined": 1, "certified": 2}  # the answer-key levels, weakest first

# Held equal to generate/route.py ROUTE_TYPES and AGENT_ROUTE_TYPE and generate/store.py HOLDOUT_SHARE by tests.
# Not imported: route.py imports generate/scope.py, and resolve needs no store module.
BUILT_ROUTE_TYPES = ("metric_view", "table_sql")
BUILT_KINDS = kinds.BUILT_KINDS  # Every kind generate routes; the not-built figure is the planned cells outside it
HANDOFF_ROUTE_TYPE = "agent_handoff"  # built since 1.6b as a hand-off item, which has no level
HOLDOUT_SHARE = 0.2
# What the resolver couldn't expand (resolution.excluded): its assets are unknown, never none.
UNREAD_EXCLUSIONS = ("no_metadata_access", "tags_unreadable", "no_visible_tagged_assets")

VERDICTS, NOT_PLANNABLE, OWNER_ROLES = contract.VERDICTS, contract.NOT_PLANNABLE, contract.OWNER_ROLES
REASONS, ACTIONS = contract.THIN_REASONS, contract.CURATION_ACTIONS
MIN_QUESTIONS, MIN_HELD_OUT, MIN_STRONG_SHARE = 25, 5, 0.6  # Proposed: the human's starting values
STRONG_LEVELS = ("certified", "defined")
COUNT_STAR = "COUNT(*)"
APP_SP = "<app-sp-application-id>"
# Lane GR3 (scope 1.60, the human's 2026-12-12 walk): a grant names the app's service principal by its application ID
# when the app passes it; only without one is APP_SP kept, with this line first. The app's Setup rows say the same
# (backend genie_one_eval_grants.REPLACE_APP_SP_COMMENT; a test holds them equal).
REPLACE_APP_SP_COMMENT = (f"-- Replace {APP_SP} with the app's service principal application ID "
                          "(Setup and access shows it)")
_APPLICATION_ID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def _quoted(part: str) -> str:
    return "`" + part.replace("`", "``") + "`"


def _grant(ref: str, kind: str | None = None, app_id: str | None = None) -> str | None:
    """The metadata reader's grant (permissions.md, app_sp.scope_catalog.browse) for a data asset, a catalog or a
    schema; None for a Genie Agent or a dashboard, whose access is a sharing grant, not SQL, and for a domain.
    ``app_id``: the app's service principal application ID; anything but a full one keeps APP_SP and says so."""
    parts = ref.split(".")
    if kind in ("genie_agent", "dashboard", "domain") or len(parts) != {"catalog": 1, "schema": 2}.get(kind, 3) \
            or not all(parts):
        return None
    known = isinstance(app_id, str) and _APPLICATION_ID.fullmatch(app_id) is not None
    sp = _quoted(app_id if known else APP_SP)
    head = [] if known else [REPLACE_APP_SP_COMMENT]
    if kind in (None, "table", "view", "metric_view") and len(parts) == 3:  # G13 (scope 1.44): what the route reads with
        catalog, schema, asset = (_quoted(p) for p in parts)
        return "\n".join([*head, f"GRANT USE CATALOG ON CATALOG {catalog} TO {sp};",  # the route's SQL read (scope 1.45: the row's grant;
                          # BROWSE is the planner's read, its own app_sp.scope_catalog.browse row, never listed here)
                          f"GRANT USE SCHEMA ON SCHEMA {catalog}.{schema} TO {sp};",
                          f"GRANT SELECT ON TABLE {catalog}.{schema}.{asset} TO {sp};"])
    return "\n".join([*head, f"GRANT BROWSE ON CATALOG {_quoted(parts[0])} TO {sp};"])


def _unread(resolution: Mapping, app_id: str | None = None) -> list[dict]:
    """Request access for each asset listed no_metadata_access, then each pick the resolver couldn't expand: an
    agent, dashboard, catalog or schema it couldn't read, and a domain whose tag rows it couldn't read (the app's
    own tag read, so the platform admin's)."""
    out = [_action("request_access", "source_owner", a["ref"], _grant(a["ref"], app_id=app_id))
           for a in resolution["assets"] if a["status"] == "no_metadata_access"]
    for e in resolution.get("excluded") or []:
        if e["reason"] in UNREAD_EXCLUSIONS:
            owner = "platform_admin" if e["kind"] == "domain" else "source_owner"
            out.append(_action("request_access", owner, e["ref"], _grant(e["ref"], e["kind"], app_id)))
    return out


def _action(action: str, owner_role: str, asset_ref: str | None = None, grant: str | None = None,
            questions: int | None = None, raises_to: str | None = None) -> dict:
    return {"action": action, "owner_role": owner_role, "asset_ref": asset_ref, "grant": grant,
            "questions": questions, "raises_to": raises_to, "strong_share_after": None}


def _share_after(cells: Sequence[Mapping], refs: set[str], to: str) -> float | None:
    """scope 1.32: the Certified-or-Defined share once the built cells on ``refs``
    below ``to`` read ``to``. It is ``generate/scope.py``'s ``forecast_share`` over the same cells with those strengths
    raised, so the after-value is the forecast's own figure and never a second formula."""
    def raised(c: Mapping) -> Mapping:
        level = LEVEL_OF_STRENGTH.get(c["forecast_strength"])
        below = level is not None and LEVEL_RANK[level] < LEVEL_RANK[to]
        if c["route_type"] in BUILT_ROUTE_TYPES and c["asset_ref"] in refs and c["target_count"] >= 1 and below:
            return {**c, "forecast_strength": to}
        return c
    return forecast_share([raised(c) for c in cells])["value"]


def _defined(sem: Any) -> bool:
    """A table's semantics name a measure beyond COUNT(*), so an owner's definition exists for it."""
    return sem is not None and any(m.name != COUNT_STAR for m in sem.measures)


def _curated_reads(resolution: Mapping) -> set[str]:
    """The assets some statement in ``resolution.curated`` (scope 1.23) reads, by the relation parser generate's route
    uses (``_over``). A statement the parser can't place covers nothing here: the check still asks for one."""
    read: set[str] = set()
    for s in (resolution.get("curated") or {}).get("statements") or []:
        try:
            read |= set(query_tables(s["sql"])) if isinstance(s.get("sql"), str) else set()
        except Exception:  # noqa: BLE001 - unplaceable is no coverage, never an error in the check
            continue
    return read


def _strength_actions(weak: Sequence[str], assets: Mapping[str, dict], semantics: Mapping[str, Any],
                      raised: Callable[[str, str], int], cells: Sequence[Mapping],
                      curated_reads: frozenset[str] | set[str] = frozenset()) -> list[dict]:
    """What would raise each asset whose built cells forecast Inferred, every action that does, one row per action
    code (scope 1.24, as amended by 1.34: the human's CS-1 option A): certify a metric view; for a
    table, a measure definition when it has none (ADR-058's ladder), else a metric view; and, for either, an owner's
    curated SQL when no curated statement reads it yet, which generate routes with (raising it to
    Defined at least). Never add_comment: a comment describes and never defines (CS-2 option (a)).
    ``raised(ref, level)`` is the default plan's questions on ``ref`` below ``level``, the questions the action would
    raise (``questions``)."""
    out = []
    for ref in weak:
        kind = assets[ref]["kind"]
        if kind == "metric_view":
            out.append(_action("certify_metric_view", "curator", ref, questions=raised(ref, "certified"),
                               raises_to="certified"))
        elif kind in ("table", "view"):
            if not _defined(semantics.get(ref)):
                out.append(_action("add_measure_definition", "metric_view_author", ref,
                                   questions=raised(ref, "defined"), raises_to="defined"))
            else:
                out.append(_action("create_metric_view", "metric_view_author", ref,
                                   questions=raised(ref, "defined"), raises_to="defined"))
        if kind in ("metric_view", "table", "view") and ref not in curated_reads:
            out.append(_action("add_curated_sql", "agent_author", ref, questions=raised(ref, "defined"),
                               raises_to="defined"))
    # scope 1.32: one after-share per action code, over every asset that code names in this reason.
    for code in dict.fromkeys(a["action"] for a in out):
        group = [a for a in out if a["action"] == code]
        share = _share_after(cells, {a["asset_ref"] for a in group}, group[0]["raises_to"])
        for a in group:
            a["strong_share_after"] = share
    return out


def scope_check(resolution: Mapping, cells: Sequence[Mapping] | None, *, refusal: str | None = None,
                semantics: Mapping[str, Any] | None = None, app_id: str | None = None) -> dict:
    """package/scope.yaml 1.6 ``readiness.scope_check`` for ``resolution`` and its default plan's ``cells`` (None when
    the planner refused, with ``refusal`` its code, or when no plan could be made). ``app_id`` (scope 1.60): the app's
    service principal application ID, named in each request_access grant."""
    thresholds = {"questions": MIN_QUESTIONS, "held_out": MIN_HELD_OUT, "strong_share": MIN_STRONG_SHARE,
                  "label": "Proposed"}
    unknown = {"questions": None, "held_out": None, "certified": None, "defined": None, "inferred": None,
               "strong": None, "inferred_questions": None, "not_built": None}
    if refusal in NOT_PLANNABLE:
        return {"verdict": "not_plannable", "refusal": refusal, "forecast": unknown, "reasons": [],
                "thresholds": thresholds, "planner_version": PLANNER_VERSION}
    semantics = semantics or {}
    assets = {a["ref"]: a for a in resolution["assets"]}
    unread = _unread(resolution, app_id)
    reasons: dict[str, tuple[Any, list[dict]]] = {}
    if cells is None:
        forecast = unknown
        reasons["forecast_unknown"] = (None, [])
    else:
        planned = [c for c in cells if c["target_count"] >= 1]
        built = [c for c in planned if c["route_type"] in BUILT_KINDS]
        questions = len(built)
        held_out = int(questions * HOLDOUT_SHARE)
        levels = [LEVEL_OF_STRENGTH.get(c["forecast_strength"]) for c in built]
        total = sum(c["target_count"] for c in built)
        share = (lambda level: sum(c["target_count"] for c, cell_level in zip(built, levels) if cell_level == level)
                 / total) if total else (lambda level: None)
        certified, defined, inferred = share("certified"), share("defined"), share("inferred")
        strong = forecast_share(cells)["value"]
        # scope 1.32: exact counts of questions, one per built cell or planned cell (benchmark 1.5).
        inferred_questions = sum(1 for level in levels if level == "inferred")
        not_built = len(planned) - len(built)
        forecast = {"questions": questions, "held_out": held_out, "certified": certified, "defined": defined,
                    "inferred": inferred, "strong": strong, "inferred_questions": inferred_questions,
                    "not_built": not_built}

        def raised(ref: str, to: str) -> int:
            """The default plan's target_count on ``ref`` in built cells whose level is below ``to``."""
            return sum(c["target_count"] for c, level in zip(built, levels)
                       if c["asset_ref"] == ref and level is not None and LEVEL_RANK[level] < LEVEL_RANK[to])

        widen = [_action("widen_scope", "question_set_author")]
        if questions < MIN_QUESTIONS:
            reasons["few_questions"] = (questions, widen)
        if held_out < MIN_HELD_OUT:
            reasons["small_holdout"] = (held_out, widen)
        weak = list(dict.fromkeys(c["asset_ref"] for c, level in zip(built, levels) if level not in STRONG_LEVELS))
        reads = _curated_reads(resolution)
        if strong is None:
            reasons["forecast_unknown"] = (None, [])
        elif strong == 0:
            reasons["no_strong_keys"] = (0, _strength_actions(weak, assets, semantics, raised, cells, reads))
        elif strong < MIN_STRONG_SHARE:
            reasons["low_strong_share"] = (strong, _strength_actions(weak, assets, semantics, raised, cells, reads))
        if not_built:
            reasons["kinds_not_built"] = (not_built, [])  # engine work; no curation clears it
    if unread:
        reasons["assets_unread"] = (len(unread), unread)
    listed = [{"code": code, "number": reasons[code][0], "actions": reasons[code][1]}
              for code in REASONS if code in reasons]
    return {"verdict": "thin" if listed else "adequate", "refusal": None, "forecast": forecast, "reasons": listed,
            "thresholds": thresholds, "planner_version": PLANNER_VERSION}
