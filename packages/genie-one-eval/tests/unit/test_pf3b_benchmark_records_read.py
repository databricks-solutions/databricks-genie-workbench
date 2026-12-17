"""PF3b: a benchmark version's records are MLflow's own read (``mlflow.genai.get_dataset`` then ``to_df``; MLflow
first), and each stage's time is given to the reader for its timing line (systematic debugging, phase 1.4): the lead's
sandbox measure left ~8 s of a version's items in this read, and the line shows which stage it is.

The sync databricks-agents' read runs for a dataset not marked UC-native (rag_eval/datasets/api.py:99) needs pyspark or
databricks-connect (clients/managedevals/dataset_utils.py:179-187), which the app doesn't install; a sync there would
fail the read, and live reads succeed with no sync error logged: our datasets are UC-native, so no read writes."""

from __future__ import annotations

import pandas as pd
import pytest
from mlflow.exceptions import MlflowException
from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST

from genie_one_eval.datasets import mlflow_uc

NAME = "main.genie_one_eval.benchmark_finance_checks__b1"
RECORD = {"inputs": {"question": "What was net revenue?", "question_id": "q-1"},
          "expectations": {"expected_response": "3.9 million dollars."}, "tags": {"origin": "chat"}}


class _Dataset:
    def to_df(self):
        return pd.DataFrame.from_records([dict(RECORD)])


@pytest.fixture
def read(monkeypatch):
    asked: list[str] = []

    def get_dataset(name):
        asked.append(name)
        if name != NAME:
            raise MlflowException("no such dataset", error_code=RESOURCE_DOES_NOT_EXIST)
        return _Dataset()

    monkeypatch.setattr(mlflow_uc.mlflow.genai, "get_dataset", get_dataset)
    return asked


def test_pf3b_the_records_are_mlflows_read_with_each_stages_time(read):
    timings: dict = {}
    assert mlflow_uc.benchmark_records(NAME, timings=timings) == [RECORD]
    assert read == [NAME]
    assert set(timings) == {"get_dataset", "to_df"} and all(t >= 0 for t in timings.values())


def test_pf3b_a_missing_dataset_is_none_with_its_get_dataset_time(read):
    timings: dict = {}
    assert mlflow_uc.benchmark_records(NAME.replace("__b1", "__b2"), timings=timings) is None
    assert set(timings) == {"get_dataset"}


def test_pf3b_any_other_failure_raises_and_no_timings_are_asked_for_by_default(monkeypatch):
    def refused(name):
        raise RuntimeError("upstream")

    monkeypatch.setattr(mlflow_uc.mlflow.genai, "get_dataset", refused)
    with pytest.raises(RuntimeError):
        mlflow_uc.benchmark_records(NAME)
