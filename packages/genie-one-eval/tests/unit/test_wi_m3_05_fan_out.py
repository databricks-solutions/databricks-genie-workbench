"""WI-M3-18.1, .2 at 5.2: the run's zone is one source for the question set or, for a dataset, the scope.

The persona fan-out now runs on the asking-group path: a persona's questions ask as
its role group, one group's asking run at a time, and an unregistered persona or a group the run doesn't name is refused,
never asked as base. Those tests are in test_lane_b28p_group_ask.py. The old role-token fan-out is gone.
"""

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval import pipeline
from genie_one_eval.errors import PreflightError
from genie_one_eval.pipeline import Services
from genie_one_eval.store.ddl import PERSONAS

from ._run_config import run_config

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
SCOPE = "demo-airline"
ZONE = "Europe/London"


class FakeStore:
    def __init__(self, *, scope_rows=()):
        self._scope_rows = list(scope_rows)

    def get_run(self, run_id):
        return {"scope_id": SCOPE, "config_json": "{}"}

    def select(self, table, **where):
        if table is PERSONAS:
            return []
        if table.name == "scopes":
            return list(self._scope_rows)
        raise AssertionError(table.name)


def _config(**overrides):
    return run_config(question_set_ref="/Volumes/main/genie_one_eval/question_sets/finance.yaml", **overrides)


def test_wi_m3_18_1_a_yaml_set_pins_its_own_zone(monkeypatch):
    monkeypatch.setattr(pipeline, "load_from_volume", lambda files, ref: SimpleNamespace(
        question_set=SimpleNamespace(user_timezone=ZONE)))
    s = Services(store=FakeStore(), files=None)
    assert pipeline._run_zone(RUN, _config(), s) == ZONE


def test_wi_m3_18_2_a_yaml_set_with_no_zone_records_unset(monkeypatch):
    monkeypatch.setattr(pipeline, "load_from_volume", lambda files, ref: SimpleNamespace(
        question_set=SimpleNamespace(user_timezone=None)))
    s = Services(store=FakeStore(), files=None)
    assert pipeline._run_zone(RUN, _config(), s) == "unset"


DATASET = "main.genie_one_eval.dataset_finance"


def _dataset_config():
    return run_config(question_set_ref=DATASET, repeats=1, concurrency=1, experiment_folder="/Users/app/genie-one-eval")


def test_wi_m3_18_1_a_dataset_set_takes_the_zone_from_its_scopes_latest_version():
    rows = [{"scope_id": SCOPE, "version": 1, "definition_json": json.dumps({"user_timezone": "America/New_York"})},
            {"scope_id": SCOPE, "version": 2, "definition_json": json.dumps({"user_timezone": ZONE})}]
    s = Services(store=FakeStore(scope_rows=rows), files=None)
    assert pipeline._run_zone(RUN, _dataset_config(), s) == ZONE


def test_wi_m3_18_2_a_dataset_whose_scope_cannot_be_read_stops_prepare_and_never_records_unset():
    class Unreadable(FakeStore):
        def select(self, table, **where):
            raise OSError("scopes unreadable")

    s = Services(store=Unreadable(), files=None)
    with pytest.raises(PreflightError, match="user_timezone"):
        pipeline._run_zone(RUN, _dataset_config(), s)


def test_wi_m3_18_2_a_dataset_scope_with_no_definition_records_unset():
    """The scope is the dataset's only zone source; one with no definition pins no zone, which is recorded as unset."""
    s = Services(store=FakeStore(scope_rows=[]), files=None)
    assert pipeline._run_zone(RUN, _dataset_config(), s) == "unset"
