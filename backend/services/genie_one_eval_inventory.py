"""The answer inventory: what a right answer uses beside what one repeat used.

api 1.56 InventoryLine and api 1.58 InventoryRow, ObservationView.inventory. (Accepted, the human's Q4;
): the builder is the engine's (``genie_one_eval.inventory``), the one source the grade and the view share;
this module wraps its lines and rows in the backend's models. The question's item is read by its caller
(genie_one_eval_review.run_item for a benchmark run; the question's own expectations for a curated one), and the
repeat's scores come from its caller too.

- ``expected_inventory`` is the one expected builder: the PatternCard's lines (api 1.56) and a question's detail
  share it, so the review and the Question panel show the same right answer.
- ``inventory_rows`` pairs each expected line with the observed line of its kind, grades each pair by the check
  behind it, and orders the rows. Each observed read and agent line carries its scope from the repeat's
  scope_match row (api 1.154), the grade's own verdict.
- ``CHECKS_BY_KIND`` is the engine's, the one home of which check grades which line.
"""

from __future__ import annotations

from typing import Any

from genie_one_eval import inventory as engine

from backend.models import (
    BenchmarkItem,
    CheckScore,
    InventoryLine,
    InventoryRow,
    ObservationView,
)

CHECKS_BY_KIND = engine.CHECKS_BY_KIND
OVERALL_KIND = engine.OVERALL_KIND
GROUP_BY_KIND = engine.GROUP_BY_KIND
GROUPS = engine.GROUPS
NO_CHECK = engine.NO_CHECK
SHOWN_ONLY = engine.SHOWN_ONLY
SCOPE_CHECK = "scope_match"


def _model(item: dict[str, Any] | None) -> InventoryLine | None:
    return None if item is None else InventoryLine(**item)


def _plain(item: InventoryLine) -> dict[str, Any]:
    return item.model_dump()


def expected_inventory(item: BenchmarkItem) -> list[InventoryLine]:
    """api 1.56: a generated item's expected answer inventory (the engine's builder)."""
    return [InventoryLine(**x) for x in engine.expected_inventory(item)]


def curated_expected(expectations: dict | None) -> list[InventoryLine]:
    """A curated question's expected lines: its expected sources, in order (the engine's builder)."""
    return [InventoryLine(**x) for x in engine.curated_expected(expectations)]


def _scoped(view: ObservationView, scores: list[CheckScore]) -> list[dict[str, Any]]:
    lines = engine.observed_lines(engine.used_from_view(view))
    scope = next((s for s in scores if s.check_id == SCOPE_CHECK), None)
    decided = scope is not None and scope.outcome in ("pass", "fail")
    named = (scope.evidence or {}).get("out_of_scope") if decided else None
    return engine.scope_of_evidence(lines, named if isinstance(named, list) else [], decided)


def observed_lines(view: ObservationView, scores: list[CheckScore] | None = None) -> list[InventoryLine]:
    """What one repeat used, from its observation (the engine's builder), each read and agent line in or out of the
    scope by the repeat's scope_match row when it decided."""
    return [InventoryLine(**x) for x in _scoped(view, scores or [])]


def inventory_rows(expected: list[InventoryLine], view: ObservationView,
                   scores: list[CheckScore]) -> list[InventoryRow]:
    """One repeat's graded inventory (api 1.58 to 1.60): ``scores`` are that repeat's CheckScores (the engine's
    pairing and grading)."""
    rows = engine.inventory_rows([_plain(x) for x in expected], _scoped(view, scores), scores)
    return [InventoryRow(**{**row, "expected": _model(row["expected"]), "observed": _model(row["observed"])})
            for row in rows]
