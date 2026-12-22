"""Task 7 B+ trial runner (M9-4/5), offline: a fake judge stands in for the gateway.

One request per case, check and arm when production would send one; the budget stops the run at its cap; a failed or
malformed reply is recorded, never retried; results are written only to the output directory. The live run is
test_task7_trial_live.py, opt-in. Synthetic suite only; no accuracy is claimed from a fake judge.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from genie_one_eval.experiments import structured_trial as trial
from genie_one_eval.experiments.structured_judges import OFFICIAL

SUITE = Path(__file__).resolve().parents[1] / "fixtures" / "diagnostic_failure_modes.yaml"


@pytest.fixture(scope="module")
def cases():
    return yaml.safe_load(SUITE.read_text())["cases"]


def _labelled(check, arm, prompt, arm_fields, fields, *, case_of):
    case = case_of(fields)
    issue = case["labels"][check]
    issue = "other" if issue == "insufficient_evidence" else issue
    result = "yes" if issue == "none" else "no"
    if arm in ("official", "rationale_first"):
        return result, "synthetic"
    return {"result": result, "issue": issue}, "synthetic"


class Recorder:
    def __init__(self, cases, reply=None):
        self.asked = []
        self.by_answer = {c["answer"]: c for c in cases}
        self.reply = reply

    def __call__(self, check, arm, prompt, arm_fields, fields):
        self.asked.append((check, arm, fields["answer"]))
        if self.reply is not None:
            return self.reply(check, arm, prompt, arm_fields, fields)
        return _labelled(check, arm, prompt, arm_fields, fields, case_of=lambda f: self.by_answer[f["answer"]])


def test_one_request_per_sendable_case_check_and_arm(cases, tmp_path):
    ask = Recorder(cases)
    rows = trial.run_trial(cases, ask, trial.TrialBudget(max_calls=1000, cap_usd=100.0, usd_per_call=0.01), tmp_path)
    sendable = [(c, check) for c in cases for check in trial.CHECKS if trial.case_fields(c, check) is not None]
    assert len(ask.asked) == len(sendable) * len(trial.ARMS)
    assert len(rows) == len(cases) * len(trial.CHECKS) * len(trial.ARMS)
    unsent = [r for r in rows if r["status"] == "not_sent"]
    assert unsent and all(trial.case_fields(next(c for c in cases if c["id"] == r["case_id"]), r["check"]) is None
                          for r in unsent)


def test_the_fields_are_productions_for_each_check(cases):
    case = next(c for c in cases if c["id"] == "fm-wrong-headline-2")
    assert trial.case_fields(case, "correctness") == {
        "question": case["question"], "answer": case["answer"], "expected_facts": case["expected_facts"]}
    assert trial.case_fields(case, "groundedness") == {
        "question": case["question"], "answer": case["answer"], "sources": case["sources"], "result_rows": []}
    nothing = next(c for c in cases if c["id"] == "fm-insufficient-1")
    assert trial.case_fields(nothing, "correctness") is None and trial.case_fields(nothing, "groundedness") is None


def test_each_arm_asks_its_own_prompt_and_fields(cases, tmp_path):
    seen = {}

    def reply(check, arm, prompt, arm_fields, fields):
        seen[(check, arm)] = (prompt.ref, None if arm_fields is None else arm_fields["name"])
        return ("yes", "r") if arm in ("official", "rationale_first") else ({"result": "yes", "issue": "none"}, "r")

    trial.run_trial(cases[:1], Recorder(cases, reply), trial.TrialBudget(100, 10.0, 0.01), tmp_path)
    # The trial's official is its frozen correctness@4 (structured_judges.OFFICIAL), not production's newer pin.
    official = OFFICIAL["correctness"]
    assert seen[("correctness", "official")] == (official.ref, None)
    assert seen[("correctness", "rationale_first")][0] == official.ref
    assert seen[("correctness", "structured")][0] == "correctness@5"


def test_the_budget_stops_the_run_at_its_cap(cases, tmp_path):
    ask = Recorder(cases)
    rows = trial.run_trial(cases, ask, trial.TrialBudget(max_calls=7, cap_usd=100.0, usd_per_call=0.01), tmp_path)
    assert len(ask.asked) == 7
    assert sum(r["status"] == "budget_stopped" for r in rows) > 0
    ask = Recorder(cases)
    trial.run_trial(cases, ask, trial.TrialBudget(max_calls=1000, cap_usd=0.05, usd_per_call=0.01), tmp_path / "usd")
    assert len(ask.asked) == 5


def test_a_failed_or_malformed_reply_is_recorded_and_never_retried(cases, tmp_path):
    calls = []

    def reply(check, arm, prompt, arm_fields, fields):
        calls.append((check, arm))
        if arm == "structured":
            raise TimeoutError("synthetic")
        if arm == "both":
            return "not a dict", "r"
        return "maybe", "r"

    rows = trial.run_trial(cases[:1], Recorder(cases, reply), trial.TrialBudget(100, 10.0, 0.01), tmp_path)
    assert len(calls) == len(set(calls))
    by_arm = {(r["check"], r["arm"]): r for r in rows if r["status"] != "not_sent"}
    assert by_arm[("correctness", "structured")]["status"] == "no_result"
    assert by_arm[("correctness", "structured")]["error"] == "timeout"
    assert by_arm[("correctness", "both")]["refusal"] == "not_an_object"
    assert by_arm[("correctness", "official")]["refusal"] == "not_yes_no"


def test_results_are_written_only_to_the_output_directory(cases, tmp_path):
    out = tmp_path / "run"
    trial.run_trial(cases[:2], Recorder(cases), trial.TrialBudget(100, 10.0, 0.01), out)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["run"]
    assert sorted(p.name for p in out.iterdir()) == ["calls.jsonl", "replies.jsonl"]


def test_predictions_feed_the_facet_report(cases, tmp_path):
    from ._eval_quality import facet_report

    rows = trial.run_trial(cases, Recorder(cases), trial.TrialBudget(1000, 100.0, 0.01), tmp_path)
    predictions = trial.facet_predictions(rows, "groundedness", "structured", [c["id"] for c in cases])
    report = facet_report(cases, predictions, "groundedness", trial.ISSUES["groundedness"])
    assert report.unsafe_hard_negatives == 0


def test_a_split_report_holds_only_that_splits_cases(cases, tmp_path):
    rows = trial.run_trial(cases, Recorder(cases), trial.TrialBudget(1000, 100.0, 0.01), tmp_path)
    tune = [c["id"] for c in cases if c["split"] == "tune"]
    assert [k for k, _ in trial.facet_predictions(rows, "correctness", "structured", tune)] == tune
