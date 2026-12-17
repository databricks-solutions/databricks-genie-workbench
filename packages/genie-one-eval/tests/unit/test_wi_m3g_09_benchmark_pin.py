"""WI-M3G-09 (mlflow_conventions 1.7 datasets.benchmark; question_set.yaml's name-implies-kind rule): a run on a
generated benchmark version pins the dataset the generate job wrote. Run 6, on dev, failed in prepare
(mlflow_unavailable:dataset_pin ValueError) because the reader demanded tags.set_kind and a benchmark record, by
its own contract, carries none.

These tests pass the generate job's own writer (generate/store.py dataset_record) to the run's own reader
(datasets/mlflow_uc.py read_pinned), so the two are never tested apart again. MLflow is the wi_m2_03 fake;
items are synthetic."""

import pytest

from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.datasets.mlflow_uc import read_pinned
from genie_one_eval.generate.store import dataset_record

from .test_wi_m2_03_datasets_and_experiment import DATASET, fake_mlflow  # noqa: F401 (fixture)
from .test_wi_m3g_09_store import _item

BENCHMARK = "main.genie_one_eval.benchmark_finance_revenue__b1"


def _written(f, name, items):
    ds = f.create_dataset(name=name)
    ds.merge_records([dataset_record(BenchmarkItem.model_validate(i)) for i in items])
    return ds


def test_wi_m3g_09_a_benchmark_version_the_generate_job_wrote_is_pinned_as_a_target_set(fake_mlflow):
    f = fake_mlflow()
    items = [_item(1), _item(2), _item(3, state="ambiguity_test")]
    _written(f, BENCHMARK, items)
    pinned, refused = None, None
    try:
        pinned = read_pinned(BENCHMARK)
    except ValueError as exc:  # what run 6 hit: the pin refused the generate job's own records
        refused = str(exc)
    assert refused is None, f"the pin refused a benchmark version's dataset: {refused}"
    assert pinned.kind == "target"
    assert [q.id for q in pinned.questions] == sorted(i["item_id"] for i in items)


def test_wi_m3g_09_a_benchmark_record_carrying_another_set_kind_still_refuses_the_pin(fake_mlflow):
    f = fake_mlflow()
    ds = f.create_dataset(name=BENCHMARK)
    record = dataset_record(BenchmarkItem.model_validate(_item(1)))
    record["tags"]["set_kind"] = "must_never_break"
    ds.merge_records([record])
    with pytest.raises(ValueError, match=r"^kind: ") as err:
        read_pinned(BENCHMARK)
    assert BENCHMARK in str(err.value)


def test_wi_m3g_09_a_question_set_record_with_no_set_kind_is_still_refused(fake_mlflow):
    f = fake_mlflow()
    ds = f.create_dataset(name=DATASET)
    ds.merge_records([{"inputs": {"question": "h", "question_id": "h1"}, "expectations": {}, "tags": {}}])
    with pytest.raises(ValueError, match=r"set_kind"):
        read_pinned(DATASET)
