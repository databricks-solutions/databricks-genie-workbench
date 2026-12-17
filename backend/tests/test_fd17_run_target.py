"""FD-17 (api 1.183): a run's Genie One target on the run detail, and the compare's note when two runs used different targets.

The words are the engine's (contracts/target); the backend only reads the record and counts the repeats the API asked.
"""

from __future__ import annotations

import json

from backend.models import RunComparisonTargets, RunTarget
from backend.services import genie_one_eval_results as results
from genie_one_eval.contracts.target import API, MCP, switched_words, targets_differ_words


def _row(target=None):
    doc = {} if target is None else {"target": target}
    return {"run_id": "r", "config_json": json.dumps(doc)}


SWITCHED = {"initial": "mcp", "switched_to": "api", "at": {"question_id": "q3", "repeat": 2},
            "reason": "guardrail_refused"}


def test_a_run_with_no_recorded_target_has_none():
    assert results._run_target(_row(), []) is None


def test_a_switched_run_names_the_api_asks_in_its_words():
    observations = [{"observation": {"target": "mcp"}}, {"observation": {"target": "api"}},
                    {"observation": {"target": "api"}}, {"observation": {}}]
    target = results._run_target(_row(SWITCHED), observations)
    assert isinstance(target, RunTarget)
    assert target.switched_to == "api" and target.reason == "guardrail_refused"
    assert target.at is not None and (target.at.question_id, target.at.repeat) == ("q3", 2)
    assert target.words == switched_words(2)
    assert target.words == "Asked through the Genie One API after the MCP route's policy refused (2 asks)"


def test_a_run_that_did_not_switch_has_no_words():
    target = results._run_target(_row({"initial": "mcp", "switched_to": None, "at": None, "reason": None}), [])
    assert target.switched_to is None and target.words is None and target.initial == "mcp"


def test_a_compare_notes_when_the_targets_differ_and_not_when_they_agree():
    switched = results._run_target(_row(SWITCHED), [])
    plain = results._run_target(_row({"initial": "mcp", "switched_to": None, "at": None, "reason": None}), [])
    assert results._current_target(switched) == API
    assert results._current_target(plain) == MCP
    assert results._current_target(None) == MCP  # a run from before the record asked through MCP
    note = targets_differ_words() if results._current_target(switched) != results._current_target(None) else None
    assert note == targets_differ_words()
    assert RunComparisonTargets(run=switched, with_=None).with_ is None
