"""On the real MLflow 3.17.2 package with a local tracking store (no
workspace), ``mlflow.log_input`` accepts the evaluation dataset, so the shipped form is (a): the run
lists the pinned dataset as its input, with its digest, and the tags stay.

If an MLflow change makes it refuse the dataset, the first test turns red and the choice of form is
made again (mlflow_conventions 1.3 ``run.input``).
"""

import mlflow
import mlflow.genai
import pytest

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.mlflow_conventions import TagKey
from genie_one_eval.scorers.run import open_run

from .test_wi_m2_23_trace_builder import RUN_ID, local_mlflow, new_experiment  # noqa: F401 (the fixture)


def _dataset(experiment_id: str):
    ds = mlflow.genai.create_dataset(name="main.genie_one_eval.dataset_log_input", experiment_id=experiment_id)
    return ds.merge_records([{"inputs": {"question": "How many flights?", "question_id": "q01"},
                              "expectations": {"expected_facts": ["412"]}, "tags": {"set_kind": "target"}}])


def test_wi_m2_24_log_input_accepts_the_evaluation_dataset(local_mlflow):
    assert mlflow.__version__ == conventions.MLFLOW_VERSION == "3.17.2"
    experiment_id = new_experiment("/Users/x/genie-one-eval/log-input")
    ds = _dataset(experiment_id)
    with mlflow.start_run(experiment_id=experiment_id) as run:
        mlflow.log_input(ds, context="evaluation")  # form (a): accepted, no exception
    (logged,) = mlflow.get_run(run.info.run_id).inputs.dataset_inputs
    assert (logged.dataset.name, logged.dataset.digest) == (ds.name, ds.digest)
    assert logged.dataset.source_type == "mlflow_evaluation_dataset"
    assert {t.key: t.value for t in logged.tags}.get("mlflow.data.context") == "evaluation"


def test_wi_m2_24_open_run_lists_the_pinned_dataset_as_the_runs_input(local_mlflow):
    experiment_id = new_experiment("/Users/x/genie-one-eval/open-run")
    ds = _dataset(experiment_id)
    tags = {TagKey.RUN_ID: RUN_ID, TagKey.DATASET_ID: ds.dataset_id, TagKey.QUESTION_SET_VERSION: "a-pins-version"}
    run_id = open_run(experiment_id, "airline", RUN_ID, tags, dataset=ds)
    got = mlflow.get_run(run_id)
    inputs = got.inputs.dataset_inputs
    assert len(inputs) == 1, f"the run lists {len(inputs)} inputs, not the one pinned dataset"
    (logged,) = inputs
    assert logged.dataset.digest == ds.digest  # MLflow's own, lineage only: not the pin's version (mlflow_conventions 1.13)
    assert got.data.tags["g1e.question_set_version"] == "a-pins-version"
    assert got.data.tags["g1e.dataset_id"] == ds.dataset_id  # the tags stay
    assert {t.key: t.value for t in logged.tags}.get("mlflow.data.context") == conventions.RUN_INPUT_CONTEXT


def test_wi_m2_24_open_run_refuses_to_open_without_a_pinned_dataset(local_mlflow):
    experiment_id = new_experiment("/Users/x/genie-one-eval/no-dataset")
    with pytest.raises(ValueError, match="no pinned dataset"):
        open_run(experiment_id, "airline", RUN_ID, {TagKey.RUN_ID: RUN_ID}, dataset=None)
    assert mlflow.search_runs(experiment_ids=[experiment_id]).empty  # nothing opened
