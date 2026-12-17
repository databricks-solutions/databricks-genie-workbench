"""Lane B11 (the MVP journeys' seam 3): the engine suite's fake MLflow answers a missing dataset as MLflow does, with a
not-found the engine recognises (datasets/mlflow_uc.py not_found), so a benchmark version not yet written reads as
absent on it, never as a failed read."""

from genie_one_eval.datasets import mlflow_uc

from .test_wi_m2_03_datasets_and_experiment import FakeMlflow, fake_mlflow  # noqa: F401 - the fixture


def test_a_missing_dataset_is_mlflows_not_found():
    try:
        FakeMlflow().get_dataset(name="main.genie_one_eval.benchmark_none__b1")
    except Exception as exc:  # noqa: BLE001 - the fake's own error, judged by the engine's rule
        assert mlflow_uc.not_found(exc)
    else:
        raise AssertionError("a missing dataset was found")


def test_a_version_not_yet_written_reads_as_absent(fake_mlflow):
    fake_mlflow()
    assert mlflow_uc.benchmark_state("main.genie_one_eval.benchmark_none__b1", []) == "absent"
