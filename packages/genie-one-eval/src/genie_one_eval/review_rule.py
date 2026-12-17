"""Benchmark 1.74: review and prepare use the same member evidence. Examples are for display only."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from typing import TypeVar

from genie_one_eval.contracts.benchmark import (
    CORRECTION_DRAFT_KEYS,
    ITEM_ID_PATTERN,
    LEVEL_OF_STRENGTH,
)
from genie_one_eval.generate.ported.concepts import pattern_key

D = TypeVar("D", bound="Decision")

INFERRED = "inferred"  # the approval reason of an Inferred level (approval.reasons)
REPAIRED = "repaired:"  # the approval reason prefix of a check failed before its one repair pass
NEEDS_APPROVAL = "needs_approval"
READY = "ready"
RUNNABLE_STATES: tuple[str, ...] = ("qualified", "ambiguity_test")  # benchmark 1.3; what a dataset holds


@dataclass(frozen=True)
class Item:
    """The fields of a benchmark item the rule reads."""

    item_id: str
    pattern_id: str
    holdout: bool
    key_strength: str
    failed_before: tuple[str, ...]  # Qualification.repair.failed_before, in order
    runnable: bool  # a runnable state and not retired
    benchmark_version: int = 0
    signature: str | None = None


KEYLESS = "draft"  # benchmark 1.62 approval.keyless_has_none: an item with no key (out_of_scope, ambiguous)


def _canonical(doc: object) -> str:
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _meaning(doc: dict) -> dict:
    """Keep query text and ordered operands exact. Discard execution IDs, previews, clocks and display order."""
    route = doc["golden_route"]
    if route:
        for constraint in route["filters"]:
            if constraint["op"] == "in":  # unlike BETWEEN, there is no lower and upper bound
                constraint["values"].sort()
        for field in ("asset_refs", "accepted_sources", "group_by", "filters", "flags"):
            if field in route:
                route[field].sort(key=_canonical)
        if route.get("agent"):
            for field in ("conversation_id", "message_id"):
                route["agent"].pop(field, None)
        if route.get("corroboration"):
            route["corroboration"]["models"].sort()
    if doc.get("qualification"):
        doc["qualification"]["repair"]["failed_before"].sort()
    return doc


def _has_meaning(item) -> bool:
    route = item.golden_route
    return bool(item.question.strip() and item.restatement.strip() and route
                and ((route.sql and route.sql.strip()) or (route.kind == "agent" and route.agent)))


def member(item) -> Item:
    """Project the parsed engine or API item *before* viewer redaction, never the display preview."""
    q = item.qualification
    runnable = q.state in RUNNABLE_STATES and item.retired_reason is None
    signature = None
    if (runnable and item.key_strength != KEYLESS and q.key_at_generate is not None
            and _has_meaning(item) and all(map(_has_meaning, item.turns))):
        evidence = {"state", "repair"}
        doc = item.model_dump(mode="json", include={
            "scope_id": True, "scope_version": True, "question": True, "restatement": True, "item_kind": True,
            "expect": True, "personas": True, "golden_route": True, "key_strength": True, "provenance": True,
            "qualification": evidence, "correction": True,
            "turns": {"__all__": {"turn": True, "question": True, "restatement": True,
                                  "golden_route": True, "qualification": evidence}},
        })
        doc["pattern"] = pattern_key(item.pattern_id)
        doc["turns"] = [_meaning(t) for t in doc["turns"]]
        correction = doc.get("correction")
        if correction:
            # A validated calculation is already bound by the effective route and restatement.
            for field in ("corrected_at", "corrected_by", *CORRECTION_DRAFT_KEYS):
                correction.pop(field, None)
            correction["expected_facts"].sort()
            sources = correction["expected_sources"]
            if sources is not None:
                correction["expected_sources"] = sorted((s["kind"], s["ref"]) for s in sources)
        signature = hashlib.sha256(_canonical(_meaning(doc)).encode()).hexdigest()
    return Item(item.item_id, item.pattern_id, item.holdout, item.key_strength, tuple(q.repair.failed_before),
                runnable, item.benchmark_version, signature)


def _unique(pairs: list[tuple]) -> dict:
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate coverage key")
    return result


@dataclass(frozen=True)
class Decision:
    decision: str
    coverage_json: str | None = None

    @cached_property
    def _coverage(self) -> tuple[int, dict[str, str]] | None:
        """Unknown and malformed versions offer no proof. They never cancel a rejection."""
        if self.decision != "approve" or not isinstance(self.coverage_json, str):
            return None
        try:
            doc = json.loads(self.coverage_json, object_pairs_hook=_unique)
        except (ValueError, RecursionError):
            return None
        if not isinstance(doc, dict) or set(doc) != {"schema_version", "benchmark_version", "members"}:
            return None
        version, members = doc["benchmark_version"], doc["members"]
        if (type(doc["schema_version"]) is not int or doc["schema_version"] != 1
                or type(version) is not int or version < 1 or not isinstance(members, dict)
                or not all(re.fullmatch(ITEM_ID_PATTERN, k) and isinstance(v, str) and re.fullmatch("[0-9a-f]{64}", v)
                           for k, v in members.items())):
            return None
        return version, members

    def covers(self, item: Item) -> bool:
        return bool(item.runnable and item.signature and self._coverage
                    and self._coverage[0] <= item.benchmark_version
                    and self._coverage[1].get(item.item_id) == item.signature)


def reviewable(item: Item) -> bool:
    return item.runnable and not item.holdout and item.signature is not None


def coverage_json(items: Sequence[Item], previous: Decision | None = None) -> str:
    """Approve this version's visible members. Carry hidden proof only if the meaning still matches."""
    if (not items or len({i.benchmark_version for i in items}) != 1 or items[0].benchmark_version < 1
            or len({i.pattern_id for i in items}) != 1 or len({i.item_id for i in items}) != len(items)
            or not any(map(reviewable, items))):
        raise ValueError("no reviewable pattern")
    members = {i.item_id: i.signature for i in items if reviewable(i) or (previous and previous.covers(i))}
    return _canonical({"schema_version": 1, "benchmark_version": items[0].benchmark_version, "members": members})


def pending(item: Item, decision: Decision | None) -> bool:
    """A new/changed sibling of an approval needs proof even if its own key was originally automatic."""
    if not item.runnable or item.key_strength == KEYLESS:
        return False
    if decision:
        # An edit cannot turn an unproven approval into an automatic pass.
        return decision.decision != "reject" and not decision.covers(item)
    return not item.signature or bool(approval_reasons(item.key_strength, item.failed_before))


def approval_reasons(key_strength: str, failed_before: Iterable[str]) -> list[str]:
    """Why a card needs approval, in contract order, each once: ``inferred`` when its level is Inferred, then
    ``repaired:<check>`` per check that failed before its one repair pass. Empty: no approval needed. Lane SK2 (the
    human's EV-2; benchmark 1.62): approval vets an answer key, so an item with no key has none, even when a repair was
    tried before qualify settled it (dev evaluation 22: an ambiguity_test's failed round trip held its pattern)."""
    if key_strength == KEYLESS:
        return []
    reasons = [INFERRED] if LEVEL_OF_STRENGTH[key_strength] == INFERRED else []
    reasons += [f"{REPAIRED}{check}" for check in failed_before]
    return list(dict.fromkeys(reasons))


def waits(reasons: Sequence[str], decided: bool) -> bool:
    """A pattern waits exactly when it has approval reasons and no decision."""
    return bool(reasons) and not decided


def section_of(reasons: Sequence[str], decided: bool) -> str:
    """api 1.63: the card's section, needs_approval exactly when it waits, ready otherwise."""
    return NEEDS_APPROVAL if waits(reasons, decided) else READY


def representative(items: Iterable[Item]) -> Item:
    """The pattern's representative: the lowest item_id outside the held-out slice, else the lowest held-out one."""
    return min(items, key=lambda item: (item.holdout, item.item_id))


def decision_of(pattern_id: str, decisions: Mapping[str, D]) -> D | None:
    """A rejection on either spelling wins, as in generation. Otherwise prefer the exact spelling."""
    key = pattern_key(pattern_id)
    if key is None:
        return None
    other = key if key != pattern_id else "mv_" + pattern_id
    alias = decisions.get(other) if pattern_key(other) == key else None
    exact = decisions.get(pattern_id)
    if exact is None or (exact.decision != "reject" and alias is not None and alias.decision == "reject"):
        return alias
    return exact


def waiting_patterns(items: Iterable[Item], decided: Collection[str] | Mapping[str, Decision]) -> frozenset[str]:
    """Compatibility summary: pattern IDs alone carry no positive evidence."""
    decisions = ({p: d if isinstance(d, Decision) else Decision(d) for p, d in decided.items()}
                 if isinstance(decided, Mapping) else dict.fromkeys(decided, Decision("approve")))
    return frozenset(i.pattern_id for i in items if pending(i, decision_of(i.pattern_id, decisions)))
