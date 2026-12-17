"""Calibration is ours, once. The Correctness judge is checked against a fixed labelled set
in the repo (tests/fixtures/correctness_labelled.yaml) by the calibration code (scorers/calibration.py), before a
release; no customer run waits on it, and no grade reads it as a gate (rules/answer.py).

- Offline: the set is one the calibration code can decide: a judge that agrees with the labels is calibrated, and
  one that says yes to everything, or no, is not.
- The release check: the live judge (correctness, on a gateway route) against the set. It calls a workspace, so it
  runs only when the four G1E_RELEASE_* settings below are given, before a release, by us; otherwise it's skipped.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import yaml

from genie_one_eval.scorers import calibration as cal

LABELLED = Path(__file__).resolve().parents[1] / "fixtures" / "correctness_labelled.yaml"
RELEASE = ("G1E_RELEASE_PROFILE", "G1E_RELEASE_ENDPOINT", "G1E_RELEASE_CATALOG", "G1E_RELEASE_SCHEMA")


def _pairs() -> list[dict]:
    return yaml.safe_load(LABELLED.read_text(encoding="utf-8"))["pairs"]


def _calibration(judge_pass) -> cal.Calibration:
    pairs = [cal.Pair(item_id=p["id"], judge=bool(judge_pass(p)), value=p["label"] == "right") for p in _pairs()]
    return cal.calibrate(cal.CORRECTNESS, "release", pairs)


def test_a_judge_that_agrees_with_the_labels_is_calibrated_and_a_constant_one_is_not():
    assert _calibration(lambda p: p["label"] == "right").status == cal.CALIBRATED
    assert _calibration(lambda p: True).status == cal.UNCALIBRATED
    assert _calibration(lambda p: False).status == cal.UNCALIBRATED


@pytest.mark.skipif(not all(os.environ.get(name) for name in RELEASE),
                    reason="the release check calls a workspace: set " + ", ".join(RELEASE))
def test_release_the_correctness_judge_is_calibrated_on_the_labelled_set():  # pragma: no cover - live only
    from databricks.sdk import WorkspaceClient

    from genie_one_eval.scorers.ai import Judge
    from genie_one_eval.scorers.prompts import CORRECTNESS
    from genie_one_eval.scorers.prompts.registry import PromptRegistry

    env = {name: os.environ[name] for name in RELEASE}
    judge = Judge(WorkspaceClient(profile=env["G1E_RELEASE_PROFILE"]), env["G1E_RELEASE_ENDPOINT"],
                  PromptRegistry(env["G1E_RELEASE_CATALOG"], env["G1E_RELEASE_SCHEMA"]))

    def asked(p: dict) -> bool:
        fields = {"question": p["question"], "answer": p["answer"], "expected_response": p["expected"]}
        verdict, _ = judge.ask(CORRECTNESS, fields, run_id="release-calibration")
        return verdict.passed

    result = _calibration(asked)
    assert result.status == cal.CALIBRATED, (result.reason, result.kappa)
