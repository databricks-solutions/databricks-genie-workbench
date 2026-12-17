"""Task 6A on one installation: the admin's advisor_binding app setting.

The newest row's value is a JSON object with exactly the binding's fields, each in its closed format. Anything else,
an unreadable table or no row is no binding: the Advisor stays off. Synthetic values only.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from genie_one_eval import app_settings as app

from .test_ts1_app_settings import Executor

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
GOOD = {"agent_id": "a" * 32, "warehouse_id": "b" * 16, "serving_schema": "genie_one_eval_advisor",
        "volume_path": "/Volumes/main/genie_one_eval_advisor/advisor_guide",
        "definition_hash": "c" * 64, "manifest_hash": "d" * 64}


def _row(value, at=T0):
    return {"setting_key": app.ADVISOR_BINDING, "value": value, "reads": None, "source": "installer",
            "set_by": "admin@example.com", "set_at": at}


def test_a_complete_binding_reads_exactly_as_saved():
    assert app.parse_advisor_binding(json.dumps(GOOD)) == GOOD
    assert app.read_advisor_binding(Executor([_row(json.dumps(GOOD))]), "main", "genie_one_eval") == GOOD


@pytest.mark.parametrize("change", [
    {"agent_id": "A" * 32}, {"agent_id": "a" * 31}, {"warehouse_id": "b" * 15}, {"serving_schema": "genie_one_eval"},
    {"serving_schema": "x; DROP"}, {"volume_path": "/Volumes/main/genie_one_eval_advisor"},
    {"volume_path": "/tmp/guide"}, {"definition_hash": "c" * 63}, {"manifest_hash": None}, {"extra": "x"},
])
def test_any_other_shape_is_no_binding(change):
    value = {**GOOD, **change}
    if change.get("manifest_hash", 1) is None:
        value.pop("manifest_hash")
    assert app.parse_advisor_binding(json.dumps(value)) is None


@pytest.mark.parametrize("value", [None, "", "not json", "[]", json.dumps(json.dumps(GOOD))])
def test_unparseable_values_are_no_binding(value):
    assert app.parse_advisor_binding(value) is None


def test_the_newest_row_wins_and_a_cleared_row_turns_it_off():
    rows = [_row(json.dumps(GOOD)), _row(None, T0 + timedelta(minutes=1))]
    assert app.read_advisor_binding(Executor(rows), "main", "genie_one_eval") is None
    assert app.read_advisor_binding(Executor(), "main", "genie_one_eval") is None
    assert app.read_advisor_binding(Executor(missing=True), "main", "genie_one_eval") is None
