"""G2 (api, RunDetail.mlflow_issues): the one parser of runs.config_json.mlflow_errors reads names and counts only."""

from __future__ import annotations

import pytest

from genie_one_eval.rules import mlflow_issues


@pytest.mark.parametrize("entry, expected", [
    ("grade.trace_rebuild: not_landed: 14", {"step": "grade.trace_rebuild", "reason": "not_landed", "count": 14}),
    ("grade.trace_rebuild: not_in_sync:answer+polls+reads: 3",
     {"step": "grade.trace_rebuild", "reason": "not_in_sync:answer+polls+reads", "count": 3}),
    ("grade.feedback_missing: 214", {"step": "grade.feedback_missing", "reason": None, "count": 214}),
    ("grade.trace_stale: 14", {"step": "grade.trace_stale", "reason": None, "count": 14}),
    ("prepare.snapshot: missing", {"step": "prepare.snapshot", "reason": "missing", "count": None}),
    ("grade.evaluate: Exception", {"step": "grade.evaluate", "reason": "Exception", "count": None}),
    # Retired, nothing writes it now, but a run prepared before it still carries it
    ("prepare.judges: judges_unregistered:model_differs",
     {"step": "prepare.judges", "reason": "judges_unregistered:model_differs", "count": None}),
])
def test_each_recorded_entry_is_a_step_a_reason_and_a_count(entry, expected):
    assert mlflow_issues.parse([entry]) == [expected]


def test_entries_keep_their_order_and_a_run_with_none_has_none():
    assert mlflow_issues.parse(["grade.trace_stale: 2", "grade.feedback_missing: 5"]) == [
        {"step": "grade.trace_stale", "reason": None, "count": 2},
        {"step": "grade.feedback_missing", "reason": None, "count": 5}]
    assert mlflow_issues.parse([]) == [] and mlflow_issues.parse(None) == []


def test_entries_that_are_not_strings_or_have_no_step_are_skipped_never_guessed():
    assert mlflow_issues.parse([None, 7, "", ": x", "   "]) == []
