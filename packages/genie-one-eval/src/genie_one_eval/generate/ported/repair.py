"""The bounded repair pass.

Ported from Auto-Optimize
`packages/genie-space-optimizer/src/genie_space_optimizer/optimization/benchmark_repair.py` @ ae8c4367,
`run_bounded_benchmark_repair`: the bounded shape only. Discovery (the caller's first pass of checks), then one
repair sweep over the invalid items, then re-validation of each repaired one; the items still invalid are
exclusions. Two deliberate differences:
- the bound is `MAX_REPAIRS = 1`, not the source's default of 3 (`DEFAULT_BENCHMARK_REPAIR_MAX_TRIES`);
- every pass counts. The source doesn't consume a try on a sweep that clears every failure; with a bound of one
  there is never a second sweep, whatever the first one did.
Not ported: top-up, the corpus floor, and the source's dict rows. This module works on `Candidate` and `Check`,
and records each item's pass as a contract `Repair`. ADR-001 forbids importing the source module.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Sequence

from genie_one_eval.contracts.benchmark import Check, Repair
from genie_one_eval.generate.qualify_checks import Candidate
from genie_one_eval.rules.certify import allow_list

MAX_REPAIRS = 1
# A check holds in exactly these (outcome, reason) states: passed, or didn't apply for want of a key, or (benchmark
# 1.18) on a routing item.
HOLDING = allow_list(("pass", None), ("not_run", "no_key"), ("not_run", "routing_item"))


@dataclass(frozen=True)
class Swept:
    """One item after the sweep: its candidate and checks (the repaired ones when a pass re-validated them)."""

    candidate: Candidate
    checks: list[Check]
    repair: Repair


def holds(checks: Sequence[Check]) -> bool:
    """Valid: at least one check, and every check in a HOLDING state."""
    return HOLDING.every(((c.outcome, c.reason) for c in checks), reason="check_not_held").passed


def failed(checks: Sequence[Check]) -> list[str]:
    """The ids of the checks that failed, in their order."""
    return [c.check for c in checks if c.outcome == "fail"]


def run_bounded_repair(
    passes: Sequence[tuple[Candidate, list[Check]]], *, eligible: Callable[[list[Check]], bool],
    reword: Callable[[Candidate, list[Check]], Candidate | None],
    recheck: Callable[[Candidate, list[Check]], list[Check]],
) -> list[Swept]:
    """One sweep over ``passes`` (each item's candidate and first-pass checks), in order.

    An item with no failed check, or one ``eligible`` refuses, isn't attempted. Otherwise ``reword`` makes the one
    repair attempt: None (it failed, or gave nothing new) keeps the first pass and is still failing; a new
    candidate is re-validated once by ``recheck``, and is repaired only when every check then holds."""
    out = []
    for candidate, checks in passes:
        before = failed(checks)
        if not before or not eligible(checks):
            out.append(Swept(candidate, checks, Repair(attempted=False, failed_before=before, outcome=None)))
            continue
        new = reword(candidate, checks)
        if new is None:
            out.append(Swept(candidate, checks, Repair(attempted=True, failed_before=before, outcome="still_failing")))
            continue
        again = recheck(new, checks)
        outcome = "repaired" if holds(again) else "still_failing"
        out.append(Swept(new, again, Repair(attempted=True, failed_before=before, outcome=outcome)))
    return out
