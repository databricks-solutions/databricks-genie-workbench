"""The benchmark store (WI-M3G-09, F-085; design §6.18 step 6; lanes/store/requirements.md, slice 008).

``store_version`` writes a scope's benchmark version: every item to ``benchmark_items`` (excluded and retired
ones too, so nothing is dropped silently, except a carried item's excluded rebuild, below), and the runnable ones (qualified or ambiguity_test, not retired,
held-out included) to the version's MLflow dataset ``benchmark_<s>__b<N>`` through ``datasets.mlflow_uc``.

- Held-out slice (benchmark.yaml §7, 1.34): a scope's first version holds out an item when
  ``int(sha256("<seed>:<item_id>")[:8], 16) / 2**32 < share``, share 0.2 by default. A later version rotates the slice
  (AC-WI-M3G-29.5): half of the previous live held-out items stay held out by seed, the slice fills from new items, an
  item that leaves it is never held out again. With unused candidates, at least ``FRESH_SHARE`` of the live items are
  fresh: carried items retire ``rotated`` to make room (AC-WI-M3G-29.4).
- Rotation: every live item of the last version is carried into the new one; one retired now keeps its
  reason; fresh items, in the order given, fill the live count up to the plan's target, and a qualified one
  beyond it is stored retired ``over_target`` (benchmark 1.3 §7), so nothing built is dropped. Items already
  retired or excluded aren't carried again: their own version records them. A routing key is never retired
  ``key_wrong``. A carried item whose pattern is in ``rejected`` (the decisions the run read at route) retires
  ``rejected`` unless ``retire`` gives it another reason (benchmark 1.10, AC-WI-M3G-17.3); None, unread, is refused. A carried item is earlier than every fresh one (benchmark 1.7 §5): ``carried_ids`` gives the gate
  its IDs, and the fresh candidate it excludes as their duplicate isn't stored, since the carried row holds the key.
  A run that read the carried IDs passes them back, and a version that would carry others is refused.
- A version no run could read (every item excluded) is still written to the table, so its exclusions are on
  record, with no dataset (``StoredVersion.dataset_name`` None); the generate run then fails
  ``store: none_qualified``. A version with no item at all is refused (``EmptyVersion``).
- Fail closed and idempotent. The inputs are validated before any read. Both targets are checked before
  either is written: each is absent, the same as what would be written, or different, and different refuses
  the whole store (``StoreError``, naming the target), with nothing written. Only a recognized not-found makes
  the dataset absent; any other failed read refuses. A re-run writes nothing. The table is written insert-only
  (a row another writer holds under the same key is never overwritten), then re-read and compared (a
  concurrent writer is caught before the dataset), then the dataset in one write. No row is updated or deleted
  and no dataset is merged into again. Catching a concurrent writer doesn't undo it: the loser's new item
  rows stay in the version, so two generate runs of one scope must never store at once. Nothing serialises
  them yet (batch 1 review P2-1, a gate before the generate routes start runs).
- The SDK's and transport's diagnostics are withheld at the store's reads (``diagnostics.install()``). Errors
  name the target and step, never an item's text or a library's message.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from fractions import Fraction

from pydantic import ValidationError

from genie_one_eval import diagnostics
from genie_one_eval.contracts import ASSET_SOURCE_KIND
from genie_one_eval.contracts.benchmark import (
    DECISIONS,
    FRESH_SHARE,
    PATTERN_ID_PATTERN,
    RETIRED_REASONS,
    BenchmarkItem,
    Correction,
    first_error,
)
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.generate import recurring
from genie_one_eval.generate.ported import concepts
from genie_one_eval.scorers.reference_wrong import GENERATED_FIX, KEY_WRONG
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS, BENCHMARK_ITEMS, RECOMMENDATIONS
from genie_one_eval.store.reader import coerce
from genie_one_eval.store.sql import Param

HOLDOUT_SHARE = 0.2  # benchmark.yaml §7, configurable (AC-WI-M3G-09.2)
MERGE_ROWS = 100  # rows per MERGE statement
RUNNABLE = ("qualified", "ambiguity_test")  # benchmark.yaml §6: what a run reads
_IGNORED = ("created_at",)  # a row's write time: never part of "the same row"
_PATTERN_ID = re.compile(PATTERN_ID_PATTERN)
_ITEM_TYPES = {c.name: c.type for c in BENCHMARK_ITEMS.columns}


# benchmark 1.37 store_refusals (lane M3): each refusal as a fixed code with no value in it, which generate_runs.error
# names after the class ('<phase>: phase_error StoreError <refusal>'), so a failed store says why.
STORE_REFUSALS = ("bad_input", "listed_twice", "items_unreadable", "recommendations_unreadable", "decisions_unreadable",
                  "version_written_once", "version_out_of_order", "carried_changed", "version_holds_other_rows",
                  "dataset_unreadable", "dataset_differs", "items_write_failed", "changed_under_write",
                  "dataset_write_failed", "empty_version")


class StoreError(RuntimeError):
    """The store refused, or a read or write failed. The message names the target and step only; ``refusal`` is one
    of STORE_REFUSALS, the only part a generate run records. Raised through ``store_refusal`` when it names a refusal."""

    refusal: str = "bad_input"


class EmptyVersion(StoreError):
    """Nothing to write: no fresh item and none carried. A version is never empty."""

    refusal = "empty_version"


def store_refusal(message: str, refusal: str) -> StoreError:
    """A StoreError naming one of STORE_REFUSALS (benchmark 1.37 store_refusals)."""
    if refusal not in STORE_REFUSALS:
        raise ValueError("refusal: not one of STORE_REFUSALS")
    error = StoreError(message)
    error.refusal = refusal
    return error


@dataclass(frozen=True)
class StoredVersion:
    version: int
    items: tuple[BenchmarkItem, ...]
    dataset_name: str | None  # None: no item a run could read, so no dataset
    wrote_rows: bool
    wrote_dataset: bool
    holdout_count: int  # benchmark 1.15: held-out dataset records only
    retired_count: int  # over_target items included
    over_target: int  # qualified fresh items beyond the plan's target, stored retired over_target
    carried_split: dict[str, int]  # benchmark 1.23: key_strength -> carried items this version can still ask


def held_out(item_id: str, seed: int, share: float) -> bool:
    return int(hashlib.sha256(f"{seed}:{item_id}".encode()).hexdigest()[:8], 16) / 2**32 < share


def _canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _runnable(item: BenchmarkItem) -> bool:
    return item.qualification.state in RUNNABLE and item.retired_reason is None


def item_from_qualified(q, *, scope_id: str, scope_version: int, version: int) -> BenchmarkItem:
    """A ``Qualified`` (its candidate and qualification) as the version's BenchmarkItem; the store sets holdout. The one
    builder for every kind, cross items included (cross_asset.cross_item builds through it)."""
    c = q.candidate
    return BenchmarkItem.model_validate({
        "item_id": c.item_id, "scope_id": scope_id, "scope_version": scope_version, "benchmark_version": version,
        "question": c.question, "restatement": c.restatement, "item_kind": c.item_kind, "expect": c.expect,
        "turns": _turns(c), "personas": personas(c.item_kind, c.route.run_as if c.route is not None else None, c.expect),
        "golden_route": c.route.model_dump(mode="json") if c.route is not None else None,
        "key_strength": c.key_strength, "provenance": c.provenance.model_dump(mode="json"), "pattern_id": c.pattern_id,
        "qualification": q.qualification.model_dump(mode="json"), "holdout": False, "review": "auto_qualified",
        "retired_reason": None})


def _turns(c) -> list[dict]:
    """benchmark 1.44 (lane M14, F-082): a follow_up candidate's later turns as BenchmarkItem.turns, each with its own
    qualification when the gate gave one; [] for every other kind."""
    if c.item_kind != "follow_up":
        return []
    out = []
    for t in c.turns:
        turn = {"turn": t.turn, "question": t.question, "restatement": t.restatement,
                "golden_route": t.route.model_dump(mode="json")}
        if t.qualification is not None:
            turn["qualification"] = t.qualification.model_dump(mode="json")
        out.append(turn)
    return out


def personas(item_kind: str, run_as, expect: str) -> dict:
    """benchmark_items has no personas column: a persona item's one entry is its route's persona (``run_as``) and
    expect."""
    if item_kind != "persona" or not isinstance(run_as, str) or not run_as.startswith("persona:"):
        return {}
    return {run_as.split(":", 1)[1]: {"expect": expect}}


def item_row(item: BenchmarkItem, *, version: int, holdout: bool, created_at: datetime | None = None) -> dict:
    """The item as a ``benchmark_items`` row (uc 1.17), JSON columns canonical."""
    dump = item.model_dump(mode="json")
    return {
        "scope_id": item.scope_id, "benchmark_version": version, "item_id": item.item_id,
        "scope_version": item.scope_version, "question": item.question, "restatement": item.restatement,
        "item_kind": item.item_kind, "expect": item.expect,
        "golden_route_json": _canonical(dump["golden_route"]) if item.golden_route is not None else None,
        "key_strength": item.key_strength, "provenance": _canonical(dump["provenance"]), "pattern_id": item.pattern_id,
        "qualification_json": _canonical(dump["qualification"]), "holdout": holdout, "review": item.review,
        "retired_reason": item.retired_reason, "created_at": created_at or datetime.now(timezone.utc),
        "turns_json": _canonical(dump["turns"]) if item.turns else None,
        "correction_json": _canonical(dump["correction"]) if item.correction is not None else None,  # 1.102 (GT1)
    }


def item_from_row(row: dict) -> BenchmarkItem:
    """A ``benchmark_items`` row as the BenchmarkItem it was written from, or ValueError naming the column."""
    def loads(column):
        value = row.get(column)
        try:
            return json.loads(value) if value is not None else None
        except (TypeError, ValueError):
            raise ValueError(f"{column}: not JSON") from None

    golden_route, turns = loads("golden_route_json"), loads("turns_json")
    doc = {k: row.get(k) for k in ("item_id", "scope_id", "scope_version", "benchmark_version", "question",
                                   "restatement", "item_kind", "expect", "key_strength", "pattern_id", "holdout",
                                   "review", "retired_reason")}
    run_as = golden_route.get("run_as") if isinstance(golden_route, dict) else None
    doc.update(golden_route=golden_route, turns=turns or [], provenance=loads("provenance"),
               qualification=loads("qualification_json"), personas=personas(doc["item_kind"], run_as, doc["expect"]),
               correction=loads("correction_json"))  # 1.102 (GT1): a row from before the column reads as none
    try:
        item = BenchmarkItem.model_validate(doc)
    except ValidationError as exc:
        raise ValueError(f"{first_error(exc)[0]}: not a benchmark item") from None
    recurring.validate_effective(item)
    return item


def items_from_rows(rows: Iterable[dict]) -> dict[str, BenchmarkItem]:
    """One version's rows, with the same confirmation checks at preview, carry, retry and run."""
    items = {}
    for row in rows:
        item = item_from_row(row)
        if item.item_id in items:
            raise ValueError("benchmark_items: duplicate item")
        items[item.item_id] = item
    recurring.validate_sources(items)
    return items


def dataset_records(items: Iterable[BenchmarkItem]) -> list[dict]:
    """The entire publication, before review or retest filtering. Holdouts are records too."""
    return [dataset_record(item) for item in items if _runnable(item)]


def dataset_record(item: BenchmarkItem) -> dict:
    """The item as its version dataset's record (mlflow_conventions 1.7 datasets.benchmark.record)."""
    recurring.validate_effective(item)
    route = item.golden_route
    dump = item.model_dump(mode="json")
    if route is None:
        sources, expected_route, sql = [], None, None
    else:
        sources = [{"kind": ASSET_SOURCE_KIND[a.kind], "ref": a.ref}
                   for a in route.accepted_sources if a.kind in ASSET_SOURCE_KIND]
        expected_route = ({"kind": "agent", "ref": route.agent.agent_id} if route.kind == "agent" and route.agent
                          else {"kind": "table_or_metric_view", "ref": route.asset_refs[0].ref})
        sql = route.sql
    expectations = {"reference_sql": sql, "expected_sources": sources, "expected_route": expected_route,
                    "golden_route": dump["golden_route"], "key_strength": item.key_strength, "expect": item.expect}
    fixed = item.correction
    if fixed is not None:  # mlflow_conventions datasets.benchmark.record.corrected (1.33, GT1)
        if fixed.expected_answer and fixed.expected_answer.strip():
            expectations["expected_response"] = fixed.expected_answer
        if fixed.expected_facts:
            expectations["expected_facts"] = list(fixed.expected_facts)
        if fixed.expected_sources is not None:
            expectations["expected_sources"] = [s.model_dump(mode="json") for s in fixed.expected_sources]
    return {
        "inputs": {"question": item.question, "question_id": item.item_id},
        "expectations": expectations,
        "tags": {"item_kind": item.item_kind, "pattern_id": item.pattern_id, "holdout": item.holdout,
                 "review": item.review, "provenance_origin": item.provenance.origin},
    }


# --- validation, before any read ------------------------------------------------------------------
def _validate(scope_id, scope_version, version, fresh, retire, target, seed, share) -> list[BenchmarkItem]:
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise StoreError("version: must be an integer of at least 1")
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise StoreError("seed: must be an integer")
    if not isinstance(share, (int, float)) or isinstance(share, bool) or not 0 <= share <= 1:
        raise StoreError("share: must be between 0 and 1")
    if not isinstance(target, int) or isinstance(target, bool) or target < 0:
        raise StoreError("target: must be a non-negative integer")
    for item_id, reason in retire.items():
        if reason not in RETIRED_REASONS:
            raise StoreError(f"retire[{item_id}]: the reason must be one of {', '.join(RETIRED_REASONS)}")
        if reason == "over_target":
            raise StoreError(f"retire[{item_id}]: over_target is the store's own, for a fresh item")
    items = []
    for i, raw in enumerate(fresh):
        try:
            item = raw if isinstance(raw, BenchmarkItem) else BenchmarkItem.model_validate(raw)
        except ValidationError as exc:
            raise StoreError(f"fresh[{i}].{first_error(exc)[0]}: not a benchmark item") from None
        if item.scope_id != scope_id:
            raise StoreError(f"fresh[{i}].scope_id: not this scope")
        if item.scope_version != scope_version:
            raise StoreError(f"fresh[{i}].scope_version: not the scope version generated from")
        if item.retired_reason is not None:
            raise StoreError(f"fresh[{i}].retired_reason: a fresh item is live")
        if item.correction and item.correction.calculation:
            raise StoreError(f"fresh[{i}].correction.calculation: only a curated save can confirm a calculation")
        run_as = item.golden_route.run_as if item.golden_route is not None else None
        if ({k: v.model_dump() for k, v in item.personas.items()}
                != personas(item.item_kind, run_as, item.expect)):
            raise StoreError(f"fresh[{i}].personas: must be the route's persona and expect")
        items.append(item)
    items = _first_of_each_id(items)
    _no_repeat([i.item_id for i in items], "fresh")
    return items


def _own_duplicate(item: BenchmarkItem) -> bool:
    """The gate's exclusion of a later candidate whose item_id an earlier one (or a carried item) holds: its duplicate
    check names its own ID (qualify._later_duplicate)."""
    return any(c.check == "duplicate" and c.outcome == "fail" and c.detail.get("duplicate_of") == item.item_id
               for c in item.qualification.checks)


def _first_of_each_id(items: list[BenchmarkItem]) -> list[BenchmarkItem]:
    """benchmark 1.37 (lane M3): of the items one ID holds, the ones that aren't its own duplicates, else one own
    duplicate (a carried item's rebuild, which build_version then leaves out for the carried row). A later candidate
    of an ID isn't stored: the first holds the key, and GenerateSummary counts it. Two items of one ID that aren't one
    item and its own duplicates stay, so the version is refused listed_twice."""
    by_id: dict[str, list[BenchmarkItem]] = {}
    for item in items:
        by_id.setdefault(item.item_id, []).append(item)
    kept: set[int] = set()
    for group in by_id.values():
        others = [i for i in group if not _own_duplicate(i)]
        kept.update(id(i) for i in (others or group[:1]))
    return [i for i in items if id(i) in kept]


def _no_repeat(ids: list[str], where: str) -> None:
    seen = set()
    for k, item_id in enumerate(ids):
        if item_id in seen:
            raise store_refusal(f"{where}[{k}].item_id: listed twice", "listed_twice")
        seen.add(item_id)


# --- the table --------------------------------------------------------------------------------------
def item_columns(raw: dict) -> dict:
    """Convert a warehouse row for the draft preview and store. Unknown holdout is never visible."""
    held = str(raw.get("holdout")).lower()
    if held not in ("false", "true", "0", "1"):
        raise ValueError("holdout: not a boolean")
    return {k: held in ("1", "true") if k == "holdout" else coerce(v, _ITEM_TYPES[k])
            for k, v in raw.items() if k in _ITEM_TYPES}


def _read_scope(store: Store, scope_id: str) -> dict[int, list[dict]]:
    """Every benchmark_items row of the scope, by version, read whole or refused."""
    sql = f"SELECT * FROM {store.full(BENCHMARK_ITEMS)} WHERE `scope_id` = :scope_id"
    try:
        result = store.executor.execute(sql, [Param("scope_id", scope_id)])
    except Exception:  # the executor's, the SDK's, the transport's: never the text
        raise store_refusal("benchmark_items: read failed", "items_unreadable") from None
    if result.incomplete is not None:
        raise store_refusal("benchmark_items: read incomplete", "items_unreadable")
    by_version: dict[int, list[dict]] = {}
    for raw in result.dicts():
        try:
            row = item_columns(raw)
        except (TypeError, ValueError, KeyError):
            raise store_refusal("benchmark_items: a row doesn't parse", "items_unreadable") from None
        if row.get("scope_id") != scope_id or row.keys() != _ITEM_TYPES.keys():
            raise store_refusal("benchmark_items: a row of another scope or shape came back", "items_unreadable")
        by_version.setdefault(row["benchmark_version"], []).append(row)
    return by_version


def latest_version(store: Store, scope_id: str) -> int:
    """The scope's last stored benchmark version, 0 when none, read whole or refused (as ``store_version`` reads)."""
    diagnostics.install()
    return max(_read_scope(store, scope_id), default=0)


def carried_ids(store: Store, scope_id: str, version: int | None) -> frozenset[str]:
    """The IDs ``store_version`` will carry into ``version`` (the next one when None): the previous version's live
    items, by the rule ``build_version`` carries by. Read whole or refused, as ``store_version`` reads."""
    diagnostics.install()
    stored = _read_scope(store, scope_id)
    target = version if version is not None else max(stored, default=0) + 1
    return frozenset(p.item_id for p in _live(_items_of(stored.get(target - 1, []))))


def key_wrong_retirements(store: Store, scope_id: str, version: int, carried: Collection[str]) -> dict[str, str]:
    """The retire map of ``version`` (AC-WI-M3G-13.2, benchmark 1.32): each carried item that the scope's
    generated_benchmark_fix recommendations (recommendation 1.8) name key_wrong, for the version ``version`` carries
    (version - 1), by item_id. Nothing else retires an item key_wrong. Read whole or refused, as the benchmark is."""
    sql = f"SELECT * FROM {store.full(RECOMMENDATIONS)} WHERE `lever` = :lever"  # a fix is the benchmark_fix lever
    try:
        result = store.executor.execute(sql, [Param("lever", "benchmark_fix")])
    except Exception:  # the executor's, the SDK's, the transport's: never the text
        raise store_refusal("recommendations: read failed", "recommendations_unreadable") from None
    shown_whole = result.incomplete is None
    if not shown_whole:
        raise store_refusal("recommendations: read incomplete", "recommendations_unreadable")
    wanted = set(carried)
    out: dict[str, str] = {}
    for raw in result.dicts():
        try:
            evidence = json.loads(raw.get("evidence_json") or "{}")
        except ValueError:
            raise store_refusal("recommendations: an evidence doesn't parse", "recommendations_unreadable") from None
        for item in evidence.get("items") or []:
            if item.get("kind") != GENERATED_FIX:
                continue
            try:
                fix = json.loads(item.get("detail") or "{}")
            except ValueError:
                raise store_refusal("recommendations: a generated fix doesn't parse", "recommendations_unreadable") from None
            if (fix.get("scope_id") == scope_id and fix.get("benchmark_version") == version - 1
                    and fix.get("retired_as") == KEY_WRONG and fix.get("item_id") in wanted):
                out[fix["item_id"]] = KEY_WRONG
    return out


def rejected_patterns(store: Store, scope_id: str) -> frozenset[str]:
    """The scope's rejected pattern_ids in the decision ledger (AC-WI-M3G-17.3), read whole or refused like
    ``benchmark_items`` (see ``decisions``)."""
    return frozenset(p for p, d in decisions(store, scope_id).items() if d == "reject")


def decided_patterns(store: Store, scope_id: str) -> frozenset[str]:
    """The scope's pattern_ids with any decision (approve, reject or edit), read like ``decisions`` (lane K: prepare
    asks an approved or rejected pattern as before, and a waiting one only without a decision)."""
    return frozenset(decisions(store, scope_id))


def decisions(store: Store, scope_id: str) -> dict[str, str]:
    """The scope's decisions in the decision ledger, pattern_id to decision, read whole or refused like
    ``benchmark_items``: any failed read, a missing table included, an incomplete one, or a row of another scope or
    shape, off the contract, or a second row for one pattern refuses the whole read."""
    diagnostics.install()
    sql = f"SELECT * FROM {store.full(BENCHMARK_DECISIONS)} WHERE `scope_id` = :scope_id"
    try:
        read = store.executor.execute(sql, [Param("scope_id", scope_id)])
    except Exception:  # noqa: BLE001 -- the executor's, the SDK's, the transport's: never the text
        raise store_refusal("benchmark_decisions: read failed", "decisions_unreadable") from None
    if read.incomplete is not None:
        raise store_refusal("benchmark_decisions: read incomplete", "decisions_unreadable")
    types = {c.name: c.type for c in BENCHMARK_DECISIONS.columns}
    seen: set[str] = set()
    found: dict[str, str] = {}
    for raw in read.dicts():
        try:
            row = {k: coerce(v, types[k]) for k, v in raw.items() if k in types}
        except (TypeError, ValueError, KeyError):
            raise store_refusal("benchmark_decisions: a row doesn't parse", "decisions_unreadable") from None
        if set(row) != set(types) or row["scope_id"] != scope_id:
            raise store_refusal("benchmark_decisions: a row of another scope or shape came back", "decisions_unreadable")
        pattern_id = row["pattern_id"]
        if (not isinstance(pattern_id, str) or not _PATTERN_ID.fullmatch(pattern_id) or row["decision"] not in DECISIONS
                or not isinstance(row["decided_by"], str) or not row["decided_by"] or row["decided_at"] is None):
            raise store_refusal("benchmark_decisions: a row doesn't parse", "decisions_unreadable")
        if pattern_id in seen:
            raise store_refusal("benchmark_decisions: two rows for one pattern", "decisions_unreadable")
        seen.add(pattern_id)
        found[pattern_id] = row["decision"]
    return found


def _comparable(rows: list[dict]) -> dict[str, dict]:
    return {r["item_id"]: {k: v for k, v in r.items() if k not in _IGNORED} for r in rows}


def _items_of(rows: list[dict]) -> list[BenchmarkItem]:
    try:
        return list(items_from_rows(rows).values())
    except ValueError as exc:
        raise store_refusal(f"benchmark_items: {exc}", "items_unreadable") from None


# --- the version --------------------------------------------------------------------------------------
def _live(previous: Sequence[BenchmarkItem]) -> list[BenchmarkItem]:
    """The previous version's items a new version carries."""
    return [p for p in previous if _runnable(p)]


def _rebuild_of_carried(item: BenchmarkItem, live: Mapping[str, BenchmarkItem]) -> bool:
    """benchmark 1.7 §5: the gate's exclusion of a carried item's rebuild, its duplicate check naming its own ID. The
    carried row holds the key, so the rebuild isn't stored; the summary counts it."""
    return item.item_id in live and _own_duplicate(item)


def _order(seed: int, version: int, item_id: str, salt: str | None = None) -> str:
    """benchmark 1.34 §7's order: SHA-256 over the holdout seed, the benchmark version and the item ID; with ``salt``
    (``rotate``), the rotation's own order over the same parts."""
    text = f"{seed}:{version}:{item_id}" if salt is None else f"{seed}:{version}:{salt}:{item_id}"
    return hashlib.sha256(text.encode()).hexdigest()


def build_version(*, version: int, scope_version: int, previous: Sequence[BenchmarkItem],
                  fresh: Sequence[BenchmarkItem], retire: Mapping[str, str], rejected: Collection[str], target: int,
                  seed: int, share: float, history: Sequence[BenchmarkItem] = ()) -> tuple[list[BenchmarkItem], int]:
    """The new version's items and the count of qualified fresh items stored over_target (pure). ``history`` is every
    earlier version's items: the rotation reads their holdout flags and pattern keys (benchmark 1.34 §7).
    W83: a version is generated from one scope version (uc benchmark_items.scope_version, "the scopes.version
    generated from"), so a carried item's row takes ``scope_version`` as it takes ``version``; prepare refuses a
    version whose rows disagree (run_keys.benchmark_scope)."""
    if rejected is None:
        raise StoreError("rejected: the scope's decisions weren't read")
    carried = _live(previous)
    live = {p.item_id: p for p in carried}
    for item_id, reason in retire.items():
        if item_id not in live:
            raise StoreError(f"retire[{item_id}]: not a live item of the last version")
        if reason == "key_wrong" and live[item_id].key_strength == "routing":
            raise StoreError(f"retire[{item_id}]: a routing key is never retired key_wrong")
    out = [p.model_copy(update={"benchmark_version": version, "scope_version": scope_version, "retired_reason": retire.get(
        p.item_id, "rejected" if concepts.is_rejected(p.pattern_id, rejected) else None)}) for p in carried]
    fresh = [f for f in fresh if not _rebuild_of_carried(f, live)]  # any other fresh item with a carried ID is refused
    _no_repeat([i.item_id for i in out] + [f.item_id for f in fresh], "version")
    need = max(target - sum(1 for i in out if i.retired_reason is None), 0)
    over = 0
    for f in sorted(fresh, key=lambda f: f.item_id):  # benchmark 1.9: the target fills by item_id, never plan order
        if f.qualification.state not in RUNNABLE:
            out.append(f)  # an excluded item is stored, so no exclusion is silent; it fills no target
        elif need > 0:
            out.append(f)
            need -= 1
        else:
            out.append(f.model_copy(update={"retired_reason": "over_target"}))  # stored, never run or carried
            over += 1
    if version == 1:  # benchmark 1.34 §7: a scope's first version picks its slice by the hash rule
        final = [i.model_copy(update={"benchmark_version": version, "holdout": held_out(i.item_id, seed, share)})
                 for i in out]
        return sorted(final, key=lambda i: i.item_id), over
    return _later_version(out, carried, history, version, seed, share), over


def _later_version(out: list[BenchmarkItem], carried: Sequence[BenchmarkItem], history: Sequence[BenchmarkItem],
                   version: int, seed: int, share: float) -> list[BenchmarkItem]:
    """benchmark 1.34 §7, a later version: half of the previous live held-out items still live stay held out (the lowest
    by seed; a retired one leaves its place); with unused candidates, carried items retire rotated until at least
    FRESH_SHARE of the live items are fresh; the slice fills to its share from new items, never one held out before."""
    carried_ids = {p.item_id for p in carried}
    prev_held = sorted((p for p in carried if p.holdout), key=lambda p: _order(seed, version, p.item_id))
    still_live = {i.item_id for i in out if i.retired_reason is None}
    keep = [p.item_id for p in prev_held[: len(prev_held) // 2] if p.item_id in still_live]
    used = {concepts.pattern_key(i.pattern_id) for i in history}
    ever_held = {i.item_id for i in history if i.holdout}
    unused = any(_runnable(i) and i.item_id not in carried_ids and concepts.pattern_key(i.pattern_id) not in used
                 for i in out)
    if unused:  # fresh share: fresh / live >= FRESH_SHARE, so retire ceil(live - fresh / FRESH_SHARE) carried items
        live_now = [i for i in out if _runnable(i)]
        fresh_now = sum(i.item_id not in carried_ids for i in live_now)
        retire_n = max(0, math.ceil(len(live_now) - Fraction(fresh_now) / Fraction(FRESH_SHARE)))
        rotatable = sorted((i for i in out if i.item_id in carried_ids and _runnable(i) and i.item_id not in keep),
                           key=lambda i: _order(seed, version, i.item_id, "rotate"))
        cut = {i.item_id for i in rotatable[:retire_n]}
        out = [i.model_copy(update={"retired_reason": "rotated"}) if i.item_id in cut else i for i in out]
    live_final = [i for i in out if _runnable(i)]
    slice_size = math.floor(share * len(live_final) + 0.5)
    slice_ids = [i for i in keep if i in {x.item_id for x in live_final}][:slice_size]
    fill = sorted((i for i in live_final if i.item_id not in carried_ids and i.item_id not in ever_held),
                  key=lambda i: _order(seed, version, i.item_id))
    slice_ids += [i.item_id for i in fill][: slice_size - len(slice_ids)]
    held = set(slice_ids)
    return sorted((i.model_copy(update={"benchmark_version": version, "holdout": i.item_id in held})
                   for i in out), key=lambda i: i.item_id)


def store_version(store: Store, *, catalog: str, schema: str, experiment_id: str, scope_id: str, scope_version: int,
                  version: int, fresh: Sequence, retire: Mapping[str, str], rejected: Collection[str], target: int,
                  seed: int, share: float = HOLDOUT_SHARE, carried: Collection[str] | None = None) -> StoredVersion:
    """Write ``version`` of the scope's benchmark, or refuse with nothing written. ``version`` is the one the
    generate run assigned (S8-08): the last stored version + 1, or the last one again on a re-run. ``carried`` is
    the ``carried_ids`` the run's gate read; None when it read none."""
    items_in = _validate(scope_id, scope_version, version, list(fresh), dict(retire), target, seed, share)
    diagnostics.install()  # before the first read (F-101 review r1 R1)
    stored = _read_scope(store, scope_id)
    latest = max(stored, default=0)
    if latest > version:
        raise store_refusal(f"benchmark_items: version {latest} exists; version {version} is written once", "version_written_once")
    if version > latest + 1 or (version == latest + 1 and version > 1 and version - 1 not in stored):
        raise store_refusal(f"benchmark_items: version {version} follows version {latest}", "version_out_of_order")
    previous = _items_of(stored.get(version - 1, []))
    carried_from = {p.item_id for p in _live(previous)}
    if carried is not None and carried_from != set(carried):
        raise store_refusal(f"benchmark_items: the items version {version} carries changed under the run", "carried_changed")
    history = [i for v in sorted(stored) if v < version for i in _items_of(stored[v])]  # 1.34 §7: the holdout and fresh rules
    items, over = build_version(version=version, scope_version=scope_version, previous=previous, fresh=items_in, retire=dict(retire),
                                rejected=rejected, target=target, seed=seed, share=share, history=history)
    if not items:
        raise EmptyVersion("benchmark_items: no items; a version is never empty")
    name, wrote_rows, wrote_dataset = _write(store, catalog=catalog, schema=schema, experiment_id=experiment_id,
                                             scope_id=scope_id, version=version, items=items, stored=stored)
    return StoredVersion(version=version, items=tuple(items), dataset_name=name, wrote_rows=wrote_rows,
                         wrote_dataset=wrote_dataset, holdout_count=sum(i.holdout for i in items if _runnable(i)),
                         retired_count=sum(i.retired_reason is not None for i in items), over_target=over,
                         carried_split=dict(Counter(i.key_strength for i in items
                                                    if i.item_id in carried_from and _runnable(i))))


def _write(store: Store, *, catalog: str, schema: str, experiment_id: str, scope_id: str, version: int,
           items: Sequence[BenchmarkItem], stored: Mapping[int, list[dict]]) -> tuple[str | None, bool, bool]:
    """Write the version's rows (insert-only) and its dataset (once), both checked before either is written: the
    store's one write, for a generated version and a curated one alike. Returns (dataset name, rows written,
    dataset written)."""
    rows = [item_row(i, version=version, holdout=i.holdout) for i in items]
    records = dataset_records(items)
    name = mlflow_uc.benchmark_ref(catalog, schema, scope_id, version) if records else None

    # Both targets checked before either is written.
    wanted, held = _comparable(rows), _comparable(stored.get(version, []))
    if any(item_id not in wanted or wanted[item_id] != row for item_id, row in held.items()):
        raise store_refusal(f"benchmark_items: version {version} holds rows that aren't this version's", "version_holds_other_rows")
    dataset = "none"
    if name is not None:
        try:
            dataset = mlflow_uc.benchmark_state(name, records)
        except Exception:  # noqa: BLE001 -- anything but a recognized not-found: the code alone, never the message
            raise store_refusal(f"mlflow_unavailable:dataset_write: dataset {name} can't be read", "dataset_unreadable") from None
    if dataset == "different":
        raise store_refusal(f"mlflow_unavailable:dataset_write: dataset {name} exists with other records", "dataset_differs")

    lacking = [r for r in rows if r["item_id"] not in held]  # a partial earlier write is completed, never rewritten
    for start in range(0, len(lacking), MERGE_ROWS):
        try:
            store.insert_new(BENCHMARK_ITEMS, lacking[start:start + MERGE_ROWS])
        except Exception:
            raise store_refusal("benchmark_items: write failed", "items_write_failed") from None
    if lacking and _comparable(_read_scope(store, scope_id).get(version, [])) != wanted:
        raise store_refusal(f"benchmark_items: version {version} changed under the write (another writer?)", "changed_under_write")
    if dataset == "absent":
        try:
            mlflow_uc.write_benchmark(name, experiment_id, records)
        except Exception:  # the code alone (mlflow_conventions 1.7): no message, and no reflection (WI-M2-27)
            raise store_refusal("mlflow_unavailable:dataset_write: the dataset write failed", "dataset_write_failed") from None
    return name, bool(lacking), dataset == "absent"


def store_curated_version(store: Store, *, catalog: str, schema: str, experiment_id: str, scope_id: str, version: int,
                          corrections: Mapping[str, Correction]) -> StoredVersion:
    """1.39 (ADR-112 phase 2b, the human's GT1; benchmark.yaml §11 curated_version): the scope's version ``version``
    as the newest version (``version`` - 1) with a person's corrections, through the store's own carry and write.

    Every live item keeps its ID, pattern, holdout flag and review. Only a confirmed calculation can replace its
    route, restatement and qualified key with another existing measure. No fresh item, no rotation, no new held-out
    slice. Refused with nothing written: a version that isn't the next one, a correction of an item that isn't live
    in the newest version, an empty newest version."""
    if not isinstance(version, int) or isinstance(version, bool) or version < 2:
        raise StoreError("version: a curated version follows a generated one")
    diagnostics.install()
    stored = _read_scope(store, scope_id)
    latest = max(stored, default=0)
    if latest >= version:
        raise store_refusal(f"benchmark_items: version {latest} exists; version {version} is written once", "version_written_once")
    if version != latest + 1:
        raise store_refusal(f"benchmark_items: version {version} follows version {latest}", "version_out_of_order")
    live = _live(_items_of(stored[latest]))
    unknown = sorted(set(corrections) - {i.item_id for i in live})
    if unknown:
        raise store_refusal(f"benchmark_items: {len(unknown)} corrected items aren't live in version {latest}", "bad_input")
    if not live:
        raise EmptyVersion("benchmark_items: no live items; a version is never empty")
    try:
        items = recurring.curated(live, corrections, version)
    except ValueError:
        raise store_refusal("calculation_replacements: unavailable", "bad_input") from None
    name, wrote_rows, wrote_dataset = _write(store, catalog=catalog, schema=schema, experiment_id=experiment_id,
                                             scope_id=scope_id, version=version, items=items, stored=stored)
    return StoredVersion(version=version, items=tuple(items), dataset_name=name, wrote_rows=wrote_rows,
                         wrote_dataset=wrote_dataset, holdout_count=sum(i.holdout for i in items),
                         retired_count=0, over_target=0,
                         carried_split=dict(Counter(i.key_strength for i in items)))
