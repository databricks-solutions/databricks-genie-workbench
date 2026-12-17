"""What a retest will ask, and whether it can give a verdict, from the engine's own planner.

The control and held-out sets are chosen by ``genie_one_eval.verify.control.plan`` and read by
``genie_one_eval.verify.publish.run_readings``, the same functions prepare runs at the start. This module only adapts the
backend's reads to the store interface those functions take. Nothing here re-derives the rule.

``decisive`` counts the questions that would count toward a verdict: those whose key isn't Inferred (the engine's rule,
``control.inferred``; curated and Certified or Defined keys count). A question with an Inferred key never decides one.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace

from genie_one_eval.verify import control as engine_control
from genie_one_eval.verify.publish import run_readings
from genie_one_eval.verify.verdict import MIN_READ, VERIFIED, reachable

from backend.services import genie_one_eval_store as store

FIX_ALL_INFERRED = "fix_all_inferred"
FIX_BELOW_MIN_READ = "fix_below_min_read"
CONTROL_BELOW_MIN_READ = "control_below_min_read"
NO_BEFORE_RUN = "no_before_run"


class _Reads:
    """The store interface the engine's planner and readings take, over the backend's reads of one settings."""

    def __init__(self, settings):
        self.settings = settings

    def get_run(self, run_id: str) -> dict:
        return store.get_run(self.settings, run_id) or {}

    def questions(self, run_id: str) -> list[dict]:
        return store.questions(self.settings, run_id)

    def diagnoses(self, run_id: str) -> list:
        return [SimpleNamespace(question_id=r["question_id"], persona=r.get("persona"), category=r.get("category"),
                                asset_ref=r.get("asset_ref"))
                for r in store.diagnoses(self.settings, run_id)]

    def scores(self, run_id: str) -> list[dict]:
        # The combined verdicts (repeat 0) are what readings() reads; base asks only, as run_readings takes them.
        return [{**r, "repeat": 0} for r in store.combined_scores(self.settings, [run_id])]

    def calibrations(self, run_id: str) -> list[dict]:
        row = store.run_calibration(self.settings, run_id)
        if row is None:
            return []
        return [{"judge": "correctness", "status": row.get("status"), "pairs": row.get("pairs"), "kappa": row.get("kappa")}]


@dataclass(frozen=True)
class Planned:
    control_ids: tuple[str, ...]
    held_out_ids: tuple[str, ...]
    decisive_fix: int
    decisive_control: int
    can_verdict: bool  # W68 (api 1.188): whether it can reach Verified
    verdict_reason: str | None  # why it can't reach Verified
    reachable: tuple[str, ...] = ()  # The verdicts it can reach, the engine's verify.verdict.reachable


def _reason(before: dict, decisive_fix: int, decisive_control: int, fix_questions: int) -> str | None:
    if not before:
        return NO_BEFORE_RUN
    if fix_questions > 0 and decisive_fix == 0:
        return FIX_ALL_INFERRED
    if decisive_fix < MIN_READ:
        return FIX_BELOW_MIN_READ
    if decisive_control < MIN_READ:
        return CONTROL_BELOW_MIN_READ
    return None


def planned(settings, record: dict, guard_run_id: str | None) -> Planned:
    """The retest's control and held-out sets (the engine's plan, excluding the fixes' and the guard's questions, as
    prepare excludes them), and what it can claim, for the retest record ``record`` (its fixes and target version)."""
    reads = _Reads(settings)
    fixes = [SimpleNamespace(recommendation_id=f["recommendation_id"], before_run_id=f["before_run_id"],
                             question_ids=tuple(f["question_ids"])) for f in record["fixes"]]
    fix_ids = set(record["question_ids"])
    guard_ids = {q["question_id"] for q in reads.questions(guard_run_id)} if guard_run_id else set()
    chosen = engine_control.plan(reads, lambda run_id: run_readings(reads, run_id), fixes,
                                 record["target_version"], fix_ids | guard_ids)
    control = sorted({q for ids in chosen.control.values() for q in ids} - fix_ids - guard_ids)
    held = sorted({q for ids in chosen.held_out.values() for q in ids} - fix_ids - guard_ids)
    # Each question's key, from the before runs' rows (the rows the engine's plan keys its control by).
    keys: dict[str, str | None] = {}
    for fix in fixes:
        for row in reads.questions(fix.before_run_id):
            keys.setdefault(row["question_id"], engine_control.flags(row.get("expectations_json"))[0])

    def decisive(ids) -> int:
        return sum(1 for q in ids if q in keys and not engine_control.inferred(keys[q]))

    decisive_fix = decisive(sorted(fix_ids))
    decisive_control = decisive(control)
    before = reads.get_run(fixes[0].before_run_id) if fixes else {}
    # W68 (api 1.188): what it can reach is the engine's decide, asked at these counts (at most these
    # are read in both runs) with the must-never-break check it will meet; no before run reads nothing, so it reaches none.
    reach = reachable(decisive_fix, decisive_control, guarded=guard_run_id is not None) if before else ()
    can_verify = VERIFIED in reach
    reason = None if can_verify else _reason(before, decisive_fix, decisive_control, len(fix_ids))
    return Planned(control_ids=tuple(control), held_out_ids=tuple(held), decisive_fix=decisive_fix,
                   decisive_control=decisive_control, can_verdict=can_verify, verdict_reason=reason, reachable=reach)
