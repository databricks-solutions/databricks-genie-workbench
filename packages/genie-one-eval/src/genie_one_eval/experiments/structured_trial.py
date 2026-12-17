"""Task 7 arm B+ trial runner (M9-4/5): the three arms and the official judge on the synthetic failure-mode suite.

For each case and check, production's own fields (scorers/facts.py and scorers/sources.py) are sent once per arm:
``official`` (the registered prompt, as production builds it), ``rationale_first``, ``structured`` and ``both``
(structured_judges.trial_arms). A case production wouldn't judge (no expectation, or no source text) isn't sent. Each
call is recorded with its result, issue or refusal code, error class and latency, and written only to the output
directory. No retries: a failed call is ``no_result``. The budget stops the run at its call or dollar cap.

``ask`` is injected: the opt-in live test builds each judge on the official gateway route (scorers/ai._judge with
the arm's fields) and tags every call with the trial's run and the arm, so its tokens can be priced from
system.ai_gateway.usage afterwards. Nothing in production imports this module.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from genie_one_eval.experiments.structured_judges import (
    CANDIDATES,
    ISSUES,  # noqa: F401 - the report reads the closed issue lists through this module
    OFFICIAL,
    read_candidate,
    trial_arms,
)
from genie_one_eval.scorers.ai import GraderError, Verdict
from genie_one_eval.scorers.prompts import GraderPrompt

CHECKS = ("correctness", "groundedness")
ARMS = ("official", "rationale_first", "structured", "both")
TRIAL_SCOPE = "task7_bplus"
YES_NO = ("yes", "no")

Ask = Callable[[str, str, GraderPrompt, "dict[str, Any] | None", "dict[str, Any]"], "tuple[Any, str]"]


@dataclass
class TrialBudget:
    """A hard cap on calls and on the running dollar estimate (calls x usd_per_call, a conservative bound)."""

    max_calls: int
    cap_usd: float
    usd_per_call: float
    calls: int = 0

    def allows(self) -> bool:
        return self.calls < self.max_calls and (self.calls + 1) * self.usd_per_call <= self.cap_usd + 1e-9

    def charge(self) -> None:
        self.calls += 1

    @property
    def estimate_usd(self) -> float:
        return round(self.calls * self.usd_per_call, 4)


def case_fields(case: dict, check: str) -> dict[str, Any] | None:
    """Production's fields for this check, or None when production wouldn't ask the judge."""
    if check == "correctness":
        facts, answer = list(case.get("expected_facts") or []), case.get("expected_answer")
        if not facts and not answer:
            return None
        fields: dict[str, Any] = {"question": case["question"], "answer": case["answer"]}
        if facts:
            fields["expected_facts"] = facts
        if answer:
            fields["expected_response"] = answer
        return fields
    if check == "groundedness":
        if not case.get("sources"):
            return None
        return {"question": case["question"], "answer": case["answer"], "sources": case["sources"], "result_rows": []}
    raise KeyError(check)


def _error_kind(exc: Exception) -> str:
    """A closed category for a failed call; never its text."""
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, GraderError):
        return "grader_error"
    return "error"


def _arm(check: str, arm: str) -> tuple[GraderPrompt, dict[str, Any] | None]:
    if arm == "official":
        return OFFICIAL[check], None
    fields = {a.name: a.fields for a in trial_arms(check)}[arm]
    return (OFFICIAL[check] if arm == "rationale_first" else CANDIDATES[check]), fields


def _read(check: str, arm: str, value: Any) -> dict[str, Any]:
    if arm in ("official", "rationale_first"):
        v = value.strip().lower() if isinstance(value, str) else None
        return {"result": v, "issue": None, "refusal": None} if v in YES_NO else {
            "result": None, "issue": None, "refusal": "not_yes_no"}
    cand = read_candidate(check, value)
    return {"result": cand.result, "issue": cand.issue, "refusal": cand.refusal}


def run_trial(cases: Sequence[dict], ask: Ask, budget: TrialBudget, out_dir: Path,
              clock: Callable[[], float] = time.monotonic) -> list[dict[str, Any]]:
    """Every case x check x arm, one row each, in order. Writes calls.jsonl and replies.jsonl to ``out_dir`` only."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []
    with (out_dir / "replies.jsonl").open("w", encoding="utf-8") as replies:
        for case in cases:
            for check in CHECKS:
                fields = case_fields(case, check)
                for arm in ARMS:
                    row: dict[str, Any] = {"case_id": case["id"], "split": case["split"], "mode": case["mode"],
                                           "check": check, "arm": arm, "result": None, "issue": None,
                                           "refusal": None, "error": None, "latency_ms": None}
                    if fields is None:
                        rows.append({**row, "status": "not_sent"})
                        continue
                    if not budget.allows():
                        rows.append({**row, "status": "budget_stopped"})
                        continue
                    prompt, arm_fields = _arm(check, arm)
                    budget.charge()
                    started = clock()
                    try:
                        value, rationale = ask(check, arm, prompt, arm_fields, fields)
                    except Exception as exc:  # noqa: BLE001 - recorded as no_result, never retried
                        row.update(status="no_result", error=_error_kind(exc))
                    else:
                        row.update(status="answered", **_read(check, arm, value))
                        replies.write(json.dumps({"case_id": case["id"], "check": check, "arm": arm,
                                                  "value": value, "rationale": rationale}, default=str) + "\n")
                    row["latency_ms"] = round((clock() - started) * 1000)
                    rows.append(row)
    with (out_dir / "calls.jsonl").open("w", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row) + "\n")
    return rows


def facet_predictions(rows: Iterable[dict], check: str, arm: str, case_ids: Sequence[str]) -> list[tuple[str, Any]]:
    """One prediction per case for the facet report: an issue pick, or None for anything without one."""
    picked: dict[str, Any] = dict.fromkeys(case_ids)
    for row in rows:
        if (row["case_id"] in picked and row["check"] == check and row["arm"] == arm and row["status"] == "answered"
                and row["refusal"] is None):
            picked[row["case_id"]] = Verdict(passed=row["result"] == "yes", rationale="", pick=row["issue"])
    return list(picked.items())
