"""Review by pattern and the decision ledger.

api 1.16 ``listScopePatterns`` and ``decidePattern``, uc 1.17 ``benchmark_items`` and
``benchmark_decisions``, package/benchmark.yaml 1.3 ``BenchmarkItem.review``. As in
``genie_one_eval_scopes``: reads are SQL into backend models, every statement runs as
the app service principal, and a failure leaves as its class, never its text.

Each pattern has one card, but its approval covers particular members of the version the reviewer saw.
The example is for display only. Review and prepare use the same engine rule on unredacted items.
The ledger is updated in place, never the immutable benchmark_items rows. Rejections still stop generation.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from genie_one_eval import review_rule
from genie_one_eval.contracts.benchmark import undecidable_of
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.generate import store as generate_store
from genie_one_eval.scope_ownership import Viewer
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS, BENCHMARK_ITEMS

from backend.models import (
    BenchmarkItem,
    PatternCard,
    PatternCheck,
    PatternDecision,
    PatternDecisionRequest,
    PatternList,
    Resolution,
    ResolvedAsset,
    RouteAssetRef,
    SetAsideQuestion,
)
from backend.routers._validators import PATTERN_ID_PATTERN
from backend.services import genie_one_eval_inventory as inventory
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_scope_owners import owns_generated_scope
from backend.services.genie_one_eval_scopes import (
    ScopeNotFound,
    StoredRowInvalid,
    WriteConflict,
)
from backend.services.genie_one_eval_settings import EvalSettings

KEY_PREVIEW_ROWS = 5
# package/benchmark.yaml qualification_checks, in order (api 1.63: a card's checks read in this order); a test holds
# it equal to the contract. The asset kinds a cross-asset count and a domain's reach are about.
CHECK_ORDER: tuple[str, ...] = ("deterministic", "non_empty", "row_cap", "literal_values", "round_trip",
                                "degenerate_key", "quality", "duplicate", "leaks_context")
DATA_KINDS: frozenset[str] = frozenset(("metric_view", "table", "view"))
# package/benchmark.yaml 1.3 states and retired reasons, restated so reads don't import the
# engine; a test holds them equal to the engine's.
QUALIFICATION_STATES: tuple[str, ...] = ("qualified", "ambiguity_test", "excluded")
RETIRED_REASONS: tuple[str, ...] = ("route_failed", "key_wrong", "rotated", "stale", "over_target", "rejected")
_PATTERN_ID = re.compile(PATTERN_ID_PATTERN)


# Check excluded/retired rows too, even though they need no fingerprint.
_STATES_SQL = ", ".join(f"'{s}'" for s in QUALIFICATION_STATES)
_RETIRED_SQL = ", ".join(f"'{r}'" for r in RETIRED_REASONS)


def _pattern_rows(settings: EvalSettings, scope_id: str, benchmark_version: int | None,
                  *, newest: bool = False) -> list[dict]:
    """One read for all runnable members. Keep a sentinel for an excluded-only version."""
    table = settings.table("benchmark_items")
    cols = ", ".join(scopes._columns(BENCHMARK_ITEMS))
    if benchmark_version is None:
        dataset = "" if newest else f" AND {scopes._runnable_where()}"
        version_sql = f"(SELECT MAX(benchmark_version) FROM {table} WHERE scope_id = :scope_id{dataset})"
        params: dict[str, Any] = {"scope_id": scope_id}
    else:
        version_sql = "CAST(:benchmark_version AS INT)"
        params = {"scope_id": scope_id, "benchmark_version": benchmark_version}
    return store._rows_or_empty(
        settings,
        f"SELECT {cols}, is_run, total_invalid FROM ("
        f"SELECT {cols}, is_run, "
        "SUM(invalid) OVER () AS total_invalid, "
        "ROW_NUMBER() OVER (ORDER BY is_run DESC, item_id) AS rn "
        f"FROM (SELECT {cols}, "
        f"CASE WHEN {scopes._runnable_where()} THEN 1 ELSE 0 END AS is_run, "
        f"CASE WHEN get_json_object(qualification_json, '$.state') IN ({_STATES_SQL}) "
        f"AND (retired_reason IS NULL OR retired_reason IN ({_RETIRED_SQL})) THEN 0 ELSE 1 END AS invalid "
        f"FROM {table} WHERE scope_id = :scope_id AND benchmark_version = {version_sql}) AS v"
        ") AS w WHERE is_run = 1 OR rn = 1 ORDER BY item_id",
        params,
    )


def _version_rows(settings: EvalSettings, scope_id: str, benchmark_version: int | None,
                  *, newest: bool = False) -> tuple[int, list[dict]]:
    rows = _pattern_rows(settings, scope_id, benchmark_version, newest=newest)
    if not rows:
        raise ScopeNotFound(scope_id)
    if int(rows[0]["total_invalid"] or 0):
        raise StoredRowInvalid("benchmark_items: not a BenchmarkItem")
    version = int(rows[0]["benchmark_version"])
    rows = [raw for raw in rows if int(raw["is_run"])]
    if any(raw["scope_id"] != scope_id or int(raw["benchmark_version"]) != version for raw in rows):
        raise StoredRowInvalid("benchmark_items: a row of another scope or version came back")
    return version, rows


def _stored_items(rows: list[dict]):
    # _item hides the private draft binding. Check the route and its source across patterns
    # with the same validator prepare uses, before projecting the public review cards.
    try:
        return generate_store.items_from_rows(generate_store.item_columns(raw) for raw in rows)
    except (KeyError, TypeError, ValueError):
        raise StoredRowInvalid("benchmark_items: invalid member") from None


def _groups(rows: list[dict]) -> dict[str, list[BenchmarkItem]]:
    groups: dict[str, list[BenchmarkItem]] = {}
    seen = set()
    for raw in rows:
        item = scopes._item(raw)
        if item.item_id in seen:
            raise StoredRowInvalid("benchmark_items: duplicate member")
        seen.add(item.item_id)
        groups.setdefault(item.pattern_id, []).append(item)
    return groups


def _decision(raw: dict) -> PatternDecision:
    try:
        decision = PatternDecision(
            **{k: raw[k] for k in ("scope_id", "pattern_id", "decision", "reason", "decided_by")},
            decided_at=store.as_datetime(raw["decided_at"]))
    except (KeyError, TypeError, ValueError):
        raise StoredRowInvalid("benchmark_decisions: not a PatternDecision") from None
    if not _PATTERN_ID.fullmatch(decision.pattern_id) or not decision.decided_by:
        raise StoredRowInvalid("benchmark_decisions: not a PatternDecision")
    return decision


def _decision_rows(settings: EvalSettings, scope_id: str, pattern_id: str | None = None) -> list[dict]:
    where, params = "scope_id = :scope_id", {"scope_id": scope_id}
    if pattern_id is not None:
        where += " AND pattern_id = :pattern_id"
        params["pattern_id"] = pattern_id
    return store._rows_or_empty(
        settings,
        # Pre-1.82 ledgers have no coverage_json column. Read their rejections and require fresh approval.
        "SELECT * FROM "
        f"{settings.table('benchmark_decisions')} WHERE {where}",
        params,
    )


@dataclass(frozen=True)
class _Entry(review_rule.Decision):
    record: PatternDecision | None = None


def _decisions(settings: EvalSettings, scope_id: str) -> dict[str, _Entry]:
    """The scope's decisions by pattern_id; none while the table doesn't exist yet."""
    out: dict[str, _Entry] = {}
    for raw in _decision_rows(settings, scope_id):
        decision = _decision(raw)
        if decision.scope_id != scope_id:
            raise StoredRowInvalid("benchmark_decisions: a row of another scope came back")
        if decision.pattern_id in out:
            raise StoredRowInvalid("benchmark_decisions: two rows for one pattern")
        out[decision.pattern_id] = _Entry(decision.decision, raw.get("coverage_json"), decision)
    return out


def with_review(settings: EvalSettings, scope_id: str, items: list[BenchmarkItem]) -> list[BenchmarkItem]:
    """Only a matching member of the reviewed version or a compatible successor is reviewed."""
    if not items:
        return items
    decisions = _decisions(settings, scope_id)
    matched = {p: review_rule.decision_of(p, decisions) for p in {i.pattern_id for i in items}}
    result = []
    for item in items:
        entry = matched[item.pattern_id]
        member = review_rule.member(item)
        result.append(item.model_copy(update={
            "review": "reviewed" if entry and entry.covers(member) else "auto_qualified",
            "awaiting_approval": review_rule.pending(member, entry),
        }))
    return result


def run_item(settings: EvalSettings, run_id: str, question_id: str) -> BenchmarkItem | None:
    """The benchmark item a run's question is, read at the run's own scope and benchmark version
    (api 1.16: a benchmark run's dataset record ids are benchmark_items.item_id); None for a curated
    question, whose run has no scope."""
    rows = store._rows_or_empty(
        settings,
        f"SELECT {', '.join(scopes._columns(BENCHMARK_ITEMS))} FROM {settings.table('benchmark_items')} "
        "WHERE item_id = :question_id "
        f"AND scope_id = (SELECT scope_id FROM {store.figure_runs(settings)} WHERE run_id = :run_id) "
        f"AND benchmark_version = (SELECT benchmark_version FROM {store.figure_runs(settings)} WHERE run_id = :run_id)",
        {"run_id": run_id, "question_id": question_id},
    )
    return scopes._item(rows[0]) if rows else None


def _expected_path(item: BenchmarkItem) -> list[RouteAssetRef]:
    return item.golden_route.accepted_sources if item.golden_route else []


def approval_reasons(item: BenchmarkItem) -> list[str]:
    """api 1.63: why a card needs approval, in order, each once: the engine's one rule (review_rule, benchmark 1.29):
    ``inferred`` when its level is Inferred (a card over several assets is its route's, the weakest part's), then
    ``repaired:<check>`` per check its representative failed before its one repair pass."""
    return review_rule.approval_reasons(item.key_strength, item.qualification.repair.failed_before)


def section_of(reasons: list[str], decision: PatternDecision | None) -> str:
    """api 1.63: needs_approval exactly when there are approval reasons and no decision; ready otherwise (the rule)."""
    return review_rule.section_of(reasons, decision is not None)


def checks_of(item: BenchmarkItem) -> list[PatternCheck]:
    """api 1.63: the representative's qualification checks in qualification_checks order, each with its outcome."""
    return [PatternCheck(check=c.check, outcome=c.outcome, reason=c.reason)
            for c in sorted(item.qualification.checks, key=lambda c: CHECK_ORDER.index(c.check))]


def cross_asset_of(item: BenchmarkItem) -> bool:
    """api 1.63: expected_path names more than one data asset (metric view, table or view)."""
    return _reads_several(_expected_path(item))


def _reads_several(refs: list[RouteAssetRef]) -> bool:
    """The one cross-asset rule (api 1.63 PatternCard.cross_asset, 1.66 SetAsideQuestion.cross_asset)."""
    return sum(1 for ref in refs if ref.kind in DATA_KINDS) > 1


def domains_of(item: BenchmarkItem, assets: dict[str, ResolvedAsset]) -> list[str]:
    """api 1.63: the distinct domains (tag_key) the scope reached the card's expected-path assets through, sorted;
    ``assets`` is the item's scope version's stored resolution by ref (none when the version has none)."""
    found: set[str] = set()
    for ref in _expected_path(item):
        asset = assets.get(ref.ref)
        if asset is not None:
            found.update(reason.ref for reason in asset.included_because if reason.via == "domain")
    return sorted(found)


def _resolutions(settings: EvalSettings, scope_id: str, versions: set[int]) -> dict[int, dict[str, ResolvedAsset]]:
    """Each scope version's stored resolution by asset ref, in one statement (only the columns read). A version with
    no row, or no resolution, has none; a stored resolution that isn't its contract, or names another version, is
    StoredRowInvalid."""
    if not versions:
        return {}
    params: dict[str, Any] = {"scope_id": scope_id}
    names = []
    for n, version in enumerate(sorted(versions)):
        params[f"v{n}"] = version
        names.append(f":v{n}")
    rows = store._rows_or_empty(
        settings,
        f"SELECT version, resolved_assets_json FROM {settings.table('scopes')} "
        f"WHERE scope_id = :scope_id AND version IN ({', '.join(names)})",
        params,
    )
    out: dict[int, dict[str, ResolvedAsset]] = {}
    for raw in rows:
        version = int(raw["version"])
        doc = scopes._loads(raw["resolved_assets_json"], "resolved_assets_json")
        if doc is None:
            out[version] = {}
            continue
        try:
            resolution = Resolution.from_stored(doc)
        except ValueError:
            raise StoredRowInvalid("scopes: not a Resolution") from None
        if resolution.scope_id != scope_id or resolution.scope_version != version:
            raise StoredRowInvalid("scopes: a resolution names another version")
        out[version] = {asset.ref: asset for asset in resolution.assets}
    return out


def _set_aside(settings: EvalSettings, scope_id: str, version: int) -> list[SetAsideQuestion]:
    """api 1.63: every excluded, non-retired item of the version, held-out ones included, by item_id: its question, its
    first reason, and the assets its route reads with their kinds, sorted by ref (api 1.66). One statement, with only those columns; a stored item that
    isn't that shape is StoredRowInvalid. api 1.210: a ``<check>:undecidable`` reason's word, from its stored
    checks by the engine's one function (``undecidable_of``)."""
    rows = store._rows_or_empty(
        settings,
        "SELECT item_id, question, golden_route_json, "
        "get_json_object(qualification_json, '$.checks') AS checks, "
        "get_json_object(qualification_json, '$.reasons[0]') AS reason "
        f"FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id AND benchmark_version = CAST(:benchmark_version AS INT) "
        "AND get_json_object(qualification_json, '$.state') = 'excluded' AND retired_reason IS NULL "
        "ORDER BY item_id",
        {"scope_id": scope_id, "benchmark_version": version},
    )
    out: list[SetAsideQuestion] = []
    for raw in rows:
        try:
            route = scopes._loads(raw["golden_route_json"], "golden_route_json")
            sources = [] if route is None else [RouteAssetRef.model_validate(s) for s in route["accepted_sources"]]
            assets = sorted({(s.ref, s.kind): s for s in sources}.values(), key=lambda s: (s.ref, s.kind))
            word = undecidable_of(raw["reason"], scopes._loads(raw.get("checks"), "qualification_json") or [])
            out.append(SetAsideQuestion(item_id=raw["item_id"], question=raw["question"], reason=raw["reason"],
                                        assets=assets, cross_asset=_reads_several(assets), undecidable=word))
        except (KeyError, TypeError, ValueError):
            raise StoredRowInvalid("benchmark_items: not a SetAsideQuestion") from None
    return out


def _card(items: list[BenchmarkItem], decision: _Entry | None,
          resolved: dict[int, dict[str, ResolvedAsset]], owner: bool) -> PatternCard:
    """Prefer a visible waiting member. Never use a holdout as the reviewer's evidence."""
    members = [review_rule.member(i) for i in items]
    waiting = [m for m in members if review_rule.pending(m, decision)]
    visible = [m for m in waiting if review_rule.reviewable(m)]
    example = review_rule.representative(visible or members)
    item = next(i for i in items if i.item_id == example.item_id)
    hidden = item.holdout
    if not owner or hidden:
        item = scopes.keys_withheld(item)
    assets = resolved.get(item.scope_version, {})
    key = item.qualification.key_at_generate
    preview = key.model_copy(update={"rows_sample": key.rows_sample[:KEY_PREVIEW_ROWS]}) if key else None
    reasons = list(dict.fromkeys(reason for m in (waiting or members)
                                for reason in review_rule.approval_reasons(m.key_strength, m.failed_before)))
    reasons.sort(key=lambda reason: reason != review_rule.INFERRED)
    try:
        return PatternCard(
            pattern_id=item.pattern_id, question="Held-out question" if hidden else item.question,
            restatement=item.restatement, key_preview=preview, expected_path=[] if hidden else _expected_path(item),
            item_count=len(items), key_strength=item.key_strength, waiting_count=len(waiting),
            approval_blocked=bool(waiting and (not visible or not owner)),
            decision=decision.record if decision and not waiting else None,
            expected_inventory=[] if hidden else inventory.expected_inventory(item),
            section=review_rule.NEEDS_APPROVAL if waiting else review_rule.READY, approval_reasons=reasons,
            checks=[] if hidden else checks_of(item), domains=[] if hidden else domains_of(item, assets),
            cross_asset=not hidden and cross_asset_of(item))
    except ValueError:
        raise StoredRowInvalid("benchmark_items: not a PatternCard") from None


@scopes._contained
def list_patterns(settings: EvalSettings, scope_id: str, benchmark_version: int | None, viewer: Viewer) -> PatternList:
    """One card per pattern_id of the version's runnable items, by pattern_id, and the version's set aside. An absent
    version is the newest with a dataset; a version with no row at all is ScopeNotFound."""
    scope = scopes.latest_row(settings, scope_id)
    owner = owns_generated_scope(viewer, scope.definition["owners"], scope.created_by)
    version, rows = _version_rows(settings, scope_id, benchmark_version)
    if any(raw.get("correction_json") for raw in rows):
        _stored_items(rows)
    groups = _groups(rows)
    # Once the version is known, the decisions, the resolutions and the set aside don't depend on each other:
    # they run at once. store.together raises the first failure in this order, so each still fails closed.
    decisions, resolved, set_aside = store.together(
        lambda: _decisions(settings, scope_id) if groups else {},
        lambda: _resolutions(settings, scope_id, {i.scope_version for group in groups.values() for i in group}),
        lambda: _set_aside(settings, scope_id, version))
    # Apply the items route's projection *before* constructing the example and inventory (api 1.70).
    return PatternList(scope_id=scope_id, benchmark_version=version, viewer_is_owner=owner, patterns=[
        _card(group, review_rule.decision_of(pid, decisions), resolved, owner)
        for pid, group in sorted(groups.items())],
        set_aside=set_aside)


def _pattern_exists(settings: EvalSettings, scope_id: str, pattern_id: str) -> bool:
    rows = store._rows_or_empty(
        settings,
        f"SELECT COUNT(*) AS n FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id AND pattern_id = :pattern_id",
        {"scope_id": scope_id, "pattern_id": pattern_id},
    )
    return bool(rows) and int(rows[0]["n"]) > 0


def _write_decision(settings: EvalSettings, row: dict[str, Any]) -> None:
    """Check the latest version again in the MERGE source, not only before computing coverage."""
    guard = ""
    protect = "" if row["decision"] == "reject" else " AND t.decision <> 'reject'"
    if row["decision"] == "approve":
        guard = (f" WHERE CAST(:benchmark_version AS INT) = (SELECT MAX(benchmark_version) "
                 f"FROM {settings.table('benchmark_items')} WHERE scope_id = :scope_id)")
    store.execute(
        settings,
        f"MERGE INTO {settings.table('benchmark_decisions')} AS t USING (SELECT :scope_id AS scope_id, "
        ":pattern_id AS pattern_id, :decision AS decision, :reason AS reason, "
        f":decided_by AS decided_by, :decided_at AS decided_at, :coverage_json AS coverage_json{guard}) AS s "
        "ON t.scope_id = s.scope_id AND t.pattern_id = s.pattern_id "
        f"WHEN MATCHED{protect} THEN UPDATE SET t.decision = s.decision, t.reason = s.reason, "
        "t.decided_by = s.decided_by, t.decided_at = s.decided_at, t.coverage_json = s.coverage_json "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(scopes._columns(BENCHMARK_DECISIONS))}) "
        "VALUES (s.scope_id, s.pattern_id, s.decision, s.reason, s.decided_by, s.decided_at, s.coverage_json)",
        row)


@scopes._contained
def decide_pattern(settings: EvalSettings, scope_id: str, pattern_id: str, body: PatternDecisionRequest,
                   caller: str, viewer: Viewer | None = None) -> PatternDecision:
    """Return a receipt only after reading back the exact write, including any member coverage."""
    scope = scopes.latest_row(settings, scope_id)
    if not _pattern_exists(settings, scope_id, pattern_id):
        raise ScopeNotFound(scope_id)
    row = {"scope_id": scope_id, "pattern_id": pattern_id, "decision": body.decision, "reason": body.reason,
           "decided_by": caller, "decided_at": scopes._now(), "coverage_json": None}
    previous = None
    if body.decision != "reject":
        previous = review_rule.decision_of(pattern_id, _decisions(settings, scope_id))
        if previous and previous.decision == "reject":
            raise scopes.ScopeRefused(409, "approval_blocked", "This pattern is rejected.")
    if body.decision == "approve":
        viewer = viewer or Viewer(caller)
        if viewer.user != caller or not owns_generated_scope(viewer, scope.definition["owners"], scope.created_by):
            raise scopes.ScopeRefused(403, "approval_blocked", "Only a benchmark owner can review the answer key.")
        version, rows = _version_rows(settings, scope_id, None, newest=True)
        groups = _groups(rows)
        if body.benchmark_version != version or pattern_id not in groups:
            raise scopes.ScopeRefused(409, "stale_version", "Reload the latest benchmark before approving.")
        members = [review_rule.member(i) for i in groups[pattern_id]]
        waiting = [i for i in members if review_rule.pending(i, previous)]
        if not any(map(review_rule.reviewable, waiting or members)):
            raise scopes.ScopeRefused(409, "approval_blocked", "No outstanding answer key can be reviewed here.")
        # Rows are inserted in batches before the dataset is published. Even the corrected row
        # may not have landed yet. Check the whole version, not just the pattern being approved.
        items = _stored_items(rows)
        name = mlflow_uc.benchmark_ref(settings.catalog, settings.schema, scope_id, version)
        if (len({i.scope_version for i in items.values()}) != 1
                or mlflow_uc.benchmark_state(name, generate_store.dataset_records(items.values())) != "same"):
            raise scopes.ScopeRefused(409, "approval_blocked", "The benchmark version isn't fully published.")
        row.update(benchmark_version=version, coverage_json=review_rule.coverage_json(members, previous))
    scopes._ensure(settings, BENCHMARK_DECISIONS)
    _write_decision(settings, row)
    back = _decision_rows(settings, scope_id, pattern_id)
    if body.decision == "approve" and (not back or (len(back) == 1 and back[0].get("decision") == "reject")):
        raise scopes.ScopeRefused(409, "approval_blocked", "Reload the latest benchmark and review its decisions.")
    if len(back) != 1:
        raise WriteConflict("benchmark_decisions: not exactly the row written")
    stored = _decision(back[0])
    if (stored.scope_id, stored.pattern_id, stored.decision, stored.reason, stored.decided_by,
            stored.decided_at, back[0].get("coverage_json")) != (
            scope_id, pattern_id, body.decision, body.reason, caller, row["decided_at"], row["coverage_json"]):
        raise WriteConflict("benchmark_decisions: not exactly the row written")
    return stored
