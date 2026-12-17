"""Score: one check outcome, one row of ``scores`` (contract uc/genie_one_eval.yaml@1).

``repeat`` 0 holds the combined verdict across repeats, with
``inconsistent`` in its evidence.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Outcome = Literal["pass", "fail", "not_evaluable", "uncalibrated"]

# JUDGE-1 (uc 1.75, diagnosis 1.28): an AI judge's outcome is its verdict. ``uncalibrated`` is
# only what runs before it wrote; it is never written now.
LEGACY_UNCALIBRATED = "uncalibrated"
# A pick judge's pick that reads fail: the pick that judges the key wrong (reference_wrong's KEY_WRONG_PICK).
PICK_FAILS: dict[str, frozenset[str]] = {"reference_wrong": frozenset({"reference_wrong"})}


def judged_outcome(check_id: str, *, verdict: str | None = None, pick: str | None = None) -> str:
    """JUDGE-1: an AI judge's outcome from its answer, the one rule every judge writes by: a yes/no judge's verdict, a
    pick judge's pick (fail when it judges the key wrong, else pass); not_evaluable when neither is a real answer."""
    if verdict in ("pass", "fail"):
        return verdict
    if isinstance(pick, str) and pick:
        return "fail" if pick in PICK_FAILS.get(check_id, frozenset()) else "pass"
    return "not_evaluable"


def combined_outcome(outcomes: Iterable[str]) -> str:
    """A question's outcome for one check from its repeats', the one rule: not_evaluable when no repeat is
    pass or fail, pass when every one that is passes, else fail. attribution/combine.py writes repeat 0 by it, and an
    older combined row is read by it (counted_outcome)."""
    evaluable = [o for o in outcomes if o in ("pass", "fail")]
    if not evaluable:
        return "not_evaluable"
    return "pass" if all(o == "pass" for o in evaluable) else "fail"


def counted_outcome(check_id: str, outcome: str, evidence: dict[str, Any] | None) -> str:
    """JUDGE-1: the outcome a stored row counts as. A row an older run wrote ``uncalibrated`` reads as its evidence's
    verdict (judged_outcome over its ``verdict`` or ``pick``), else not_evaluable; any other outcome is as written.
    An older combined row (repeat 0) holds its repeats' verdicts in ``verdicts`` (combine.py, CD2g): it reads as those
    verdicts combined by combined_outcome (evaluation 23 showed it read not_evaluable before)."""
    if outcome != LEGACY_UNCALIBRATED:
        return outcome
    ev = evidence or {}
    verdicts = ev.get("verdicts")
    if "verdict" not in ev and "pick" not in ev and isinstance(verdicts, Mapping):
        return combined_outcome(judged_outcome(check_id, verdict=v) for v in verdicts.values())
    return judged_outcome(check_id, verdict=ev.get("verdict"), pick=ev.get("pick"))


class Score(BaseModel):
    model_config = ConfigDict(extra="ignore")

    @model_validator(mode="before")
    @classmethod
    def _counted(cls, data: Any) -> Any:
        """JUDGE-1: every Score built from a stored row reads an older ``uncalibrated`` outcome as its verdict."""
        if isinstance(data, dict) and data.get("outcome") == LEGACY_UNCALIBRATED:
            return {**data, "outcome": counted_outcome(str(data.get("check_id") or ""), LEGACY_UNCALIBRATED,
                                                       data.get("evidence") if isinstance(data.get("evidence"), dict)
                                                       else None)}
        return data

    run_id: str
    question_id: str
    repeat: int = Field(ge=0)
    check_id: str
    outcome: Outcome
    reason: str | None = None
    grader_kind: Literal["exact", "decision", "ai", "human"] = "exact"
    probability: float | None = None
    grader_ref: str | None = None
    evidence: dict[str, Any] = Field(default_factory=dict)
    trace_id: str | None = None  # The MLflow trace this score was assessed on
    persona: str | None = None  # uc 1.41: the persona whose observation this grades; None reads as base
    turn: int | None = Field(default=None, ge=1)  # uc 1.56: a conversation turn's rows; None is 0

    def evidence_json(self) -> str:
        return json.dumps({"schema_version": 1, **self.evidence}, sort_keys=True, default=str)
