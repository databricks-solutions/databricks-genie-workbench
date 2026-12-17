"""Confirmed measure changes on a generated version (benchmark 1.74).

Only the metric-view builder leaves a complete, reproducible invocation in the stored route.
In particular, a table route doesn't retain the owner's expression. Neither a claimed measure
nor a successful round trip can establish what arbitrary SQL computes. Never parse it to guess.
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Iterable, Mapping

from genie_one_eval.contracts.benchmark import (
    QUALIFICATION_CHECKS,
    BenchmarkItem,
    Calculation,
    Correction,
    GoldenRoute,
)
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.generate.measure_sql import measure_sql
from genie_one_eval.generate.qualify_checks import _complete
from genie_one_eval.generate.semantics import AssetSemantics, Field


def _canonical(route: GoldenRoute, *, context_only: bool = False) -> str:
    exclude = {"measure", "sql"} if context_only else set()
    return json.dumps(route.model_dump(mode="json", exclude=exclude), sort_keys=True, separators=(",", ":"))


def route_hash(route: GoldenRoute) -> str:
    return hashlib.sha256(_canonical(route).encode()).hexdigest()


def _qualified_measure(item: BenchmarkItem) -> bool:
    route, gate = item.golden_route, item.qualification
    key = gate.key_at_generate
    if (item.item_kind != "keyed" or item.expect != "answer" or item.holdout
            or item.key_strength not in ("defined", "certified", "governed")
            or item.provenance.origin != "generated" or item.provenance.source is not None
            or gate.state != "qualified" or gate.repair.attempted or gate.repair.failed_before
            or tuple(c.check for c in gate.checks) != QUALIFICATION_CHECKS
            or any(c.outcome != "pass" for c in gate.checks)
            or not _complete(key) or not key.row_count
            or route is None or route.kind != "metric_view" or route.run_as != "app_sp"
            or not route.measure or route.time_grain is not None or len(route.asset_refs) != 1
            or route.asset_refs[0].kind != "metric_view" or route.accepted_sources != route.asset_refs):
        return False
    if ([c.name for c in key.columns] != [*route.group_by, route.measure]
            or any(not c.type_text.strip() for c in key.columns)
            or any(len(row) != len(key.columns) for row in key.rows_sample)
            or all(row[-1] is None for row in key.rows_sample)
            or len({json.dumps(row[:-1], sort_keys=True) for row in key.rows_sample}) != key.row_count):
        # One result per group (one total without grouping), with at least one actual measure.
        return False
    # Render for byte comparison only. Filter columns aren't projected; their original type
    # is not stored. The builder renders every filter value as a string regardless of type.
    fields = [Field(c.name, c.type_text) for c in key.columns]
    dims = (*fields[:-1], *(Field(f.dimension, "unprojected") for f in route.filters))
    view = AssetSemantics(route.asset_refs[0].ref, (fields[-1],), dims, ())
    try:
        return (route.sql == measure_sql(view, route.measure, group_by=route.group_by, filters=route.filters)
                and key.rows_hash == rows_hash([c.model_dump() for c in key.columns], key.rows_sample))
    except (ValueError, TypeError):
        return False


def options(items: Iterable[BenchmarkItem]) -> dict[str, dict[str, Calculation]]:
    """Group by every input except the measure. A new choice never borrows a holdout or a repaired key."""
    groups = defaultdict(list)
    for item in items:
        if item.retired_reason is None and _qualified_measure(item):
            types = tuple(c.type_text for c in item.qualification.key_at_generate.columns)
            groups[item.scope_id, item.scope_version, item.benchmark_version, item.key_strength, types,
                   _canonical(item.golden_route, context_only=True)].append(item)
    out = {}
    for group in groups.values():
        for source in group:
            if source.correction is not None and source.correction.calculation is not None:
                continue  # no chains, including through an earlier version
            calc = Calculation(schema_version=1, base_version=source.benchmark_version,
                               source_item_id=source.item_id, route_hash=route_hash(source.golden_route))
            for target in group:
                if target.golden_route.measure.casefold() != source.golden_route.measure.casefold():
                    out.setdefault(target.item_id, {})[source.item_id] = calc
    return out


def label(before: GoldenRoute, after: GoldenRoute) -> str:
    """No question, SQL, sample values, reviewer or draft identity in a choice."""
    parts = [f"{before.measure} → {after.measure}", after.asset_refs[0].ref]
    if after.group_by:
        parts.append("by " + ", ".join(after.group_by))
    operators = {"eq": "=", "gte": "≥", "lte": "≤", "between": "between", "in": "in"}
    for f in after.filters:
        joiner = " and " if f.op == "between" else ", "
        parts.append(f"{f.dimension} {operators[f.op]} {joiner.join(json.dumps(v, ensure_ascii=False) for v in f.values)}")
    if after.as_of:
        parts.append(f"as of {after.as_of}")
    return " · ".join([*parts, after.timezone])


def validate_effective(item: BenchmarkItem) -> None:
    """Recheck a carried confirmation without depending on a source still being live, or any new reads."""
    fixed = item.correction
    if fixed is None or fixed.calculation is None:
        return
    calc = fixed.calculation
    if (not fixed.draft_id or not fixed.draft_revision or not fixed.corrected_by.strip()
            or calc.base_version >= item.benchmark_version or calc.source_item_id == item.item_id
            or not _qualified_measure(item) or calc.route_hash != route_hash(item.golden_route)):
        raise ValueError("correction_json: invalid calculation")


def validate_sources(items: Mapping[str, BenchmarkItem]) -> None:
    """The confirming version must carry the same visible source. Later rotation may retire it."""
    for item in items.values():
        calc = item.correction.calculation if item.correction else None
        if not calc or calc.base_version + 1 != item.benchmark_version:
            continue
        source = items.get(calc.source_item_id)
        if (not source or source.holdout or source.retired_reason or item.retired_reason
                or source.scope_id != item.scope_id or source.scope_version != item.scope_version
                or source.benchmark_version != item.benchmark_version or source.key_strength != item.key_strength
                or source.provenance != item.provenance or source.item_kind != item.item_kind
                or source.golden_route != item.golden_route or source.qualification != item.qualification
                or source.restatement != item.restatement or (source.correction and source.correction.calculation)):
            raise ValueError("benchmark_items: calculation source mismatch")


def curated(items: list[BenchmarkItem], corrections: Mapping[str, Correction], version: int) -> list[BenchmarkItem]:
    """Resolve from the store's own base rows. A note on a corrected item cannot drop its route binding."""
    by_id = {i.item_id: i for i in items}
    selected = {k: c.calculation for k, c in corrections.items() if c.calculation is not None}
    if selected:
        allowed = options(items)
        if (len(by_id) != len(items) or any(
                calc.source_item_id in selected or allowed.get(k, {}).get(calc.source_item_id) != calc
                for k, calc in selected.items())):
            raise ValueError("calculation_replacements: unavailable")
    out = []
    for item in items:
        fixed = corrections.get(item.item_id, item.correction)
        change = {"benchmark_version": version}
        if item.item_id in selected:
            source = by_id[selected[item.item_id].source_item_id]
            change.update(golden_route=source.golden_route, qualification=source.qualification,
                          restatement=source.restatement)
        elif item.correction and item.correction.calculation and item.item_id in corrections:
            fixed = fixed.model_copy(update={"calculation": item.correction.calculation})
        carried = item.model_copy(update={**change, "correction": fixed})
        validate_effective(carried)
        out.append(carried)
    return sorted(out, key=lambda i: i.item_id)
