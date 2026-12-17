"""JUDGE-1: the per-run calibration gate is retired. An AI judge's outcome is its verdict
(pass or fail) and counts wherever its check counts; a stored row an older run wrote as ``uncalibrated`` reads as its
evidence's verdict through one rule (contracts.score.counted_outcome); grade calibrates nothing. Synthetic data only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.score import Score, counted_outcome
from genie_one_eval.scorers.ai import FakeGrader, Judge
from genie_one_eval.scorers.judges import Requests, judge_feedback
from genie_one_eval.scorers.prompts import GROUNDEDNESS

from .test_wi_m2_06_sources_and_graders import _ctx, _obs


def _row(outcome: str, **evidence) -> Score:
    return Score(run_id="r", question_id="q", repeat=1, check_id="groundedness", outcome=outcome, grader_kind="ai",
                 evidence=evidence)


@pytest.mark.parametrize("evidence, read", [
    ({"verdict": "pass"}, "pass"), ({"verdict": "fail"}, "fail"), ({}, "not_evaluable"), ({"verdict": "?"}, "not_evaluable"),
])
def test_judge1_an_older_uncalibrated_row_reads_as_its_evidences_verdict(evidence, read):
    assert counted_outcome("groundedness", "uncalibrated", evidence) == read
    assert _row("uncalibrated", **evidence).outcome == read  # every engine read of a stored row goes through it


@pytest.mark.parametrize("pick, read", [("reference_wrong", "fail"), ("genie_one_correct", "pass"),
                                        ("reference_right", "pass")])
def test_judge1_a_pick_judges_older_row_reads_fail_when_it_picked_the_key_wrong(pick, read):
    assert counted_outcome("reference_wrong", "uncalibrated", {"pick": pick}) == read


# Evaluation 23 (dev): an older run's combined row (repeat 0, attribution/combine.py) holds its repeats'
# verdicts in ``verdicts``, not ``verdict``; it read not_evaluable, so every older judge figure on the screens did.
@pytest.mark.parametrize("verdicts, read", [
    ({"1": "fail", "2": "fail"}, "fail"), ({"1": "pass", "2": "pass"}, "pass"), ({"1": "pass", "2": "fail"}, "fail"),
    ({"1": "pass", "2": None}, "pass"), ({"1": None, "2": None}, "not_evaluable"), ({}, "not_evaluable"),
])
def test_judge1_an_older_combined_row_reads_as_its_repeats_verdicts_combined(verdicts, read):
    evidence = {"outcomes": {k: "uncalibrated" for k in verdicts}, "verdicts": verdicts, "inconsistent": False}
    assert counted_outcome("groundedness", "uncalibrated", evidence) == read


def test_judge1_one_rule_combines_repeats_for_the_grader_and_for_an_older_row():
    from genie_one_eval.contracts.score import combined_outcome
    assert combined_outcome(["pass", "not_evaluable", "pass"]) == "pass"
    assert combined_outcome(["pass", "fail"]) == "fail"
    assert combined_outcome(["not_evaluable", "not_evaluable"]) == "not_evaluable"
    assert combined_outcome([]) == "not_evaluable"


def test_judge1_any_other_outcome_is_read_as_it_is():
    for outcome in ("pass", "fail", "not_evaluable"):
        assert counted_outcome("groundedness", outcome, {"verdict": "fail"}) == outcome


def test_judge1_an_ai_check_writes_its_verdict_as_its_outcome():
    obs = _obs()
    yes = _ctx(grader=FakeGrader(answer=lambda prompt, fields: SimpleNamespace(passed=True, rationale="ok", pick=None,
                                                                                 uri=None)))
    s = __import__("genie_one_eval.scorers.ai", fromlist=["ai_score"]).ai_score(obs, "groundedness", GROUNDEDNESS, {}, yes)
    assert (s.outcome, s.evidence["verdict"]) == ("pass", "pass")


def test_judge1_a_judges_feedback_value_is_its_verdict():
    def build(w, endpoint, prompt, text, *, run_id):
        return lambda *, inputs: SimpleNamespace(value="no", rationale="not grounded", error=None)

    requests = Requests()
    with pytest.raises(Exception):  # the first pass records the request; the judge runs in evaluate
        requests.grade(GROUNDEDNESS, {"answer": "9"}, run_id="r", at=("q", 1, "base"))
    from genie_one_eval.scorers.prompts.registry import FakeRegistry, PromptRegistry

    judge = Judge(None, "databricks-x", PromptRegistry("c", "s", backend=FakeRegistry()), build=build)
    feedback = judge_feedback(requests, ("q", 1, GROUNDEDNESS.id, "base"), judge, run_id="r", evaluation_id="e")
    assert feedback.value == "fail"


def test_judge1_grade_calibrates_nothing():
    from genie_one_eval import pipeline

    assert not hasattr(pipeline, "_calibrate")
