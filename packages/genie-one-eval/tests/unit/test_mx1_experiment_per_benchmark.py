"""MX-1 (gaps G1 to G4): a benchmark's runs, datasets and Chat asks live in the benchmark's own MLflow experiment.

- The key is the benchmark's identity (mlflow_conventions experiment.key), never a YAML's scope: an imported set is
  ``set_`` and 12 hex of its ref's SHA-256 (the BH-1 reader's benchmark_id), a dataset set is its dataset_scope.
- A key the run start recorded (config_json.benchmark_key) is used as it is, and must be a benchmark key.
- The reserved names (contracts.run RESERVED_KEYS, and the imported keys) are taken by no benchmark.
- An imported set's dataset that an earlier import made under another experiment is associated with this one.
"""

from __future__ import annotations

import hashlib

import pytest

from genie_one_eval.contracts import run as run_contract
from genie_one_eval.contracts.run import ASKS_KEY, RESERVED_KEYS, imported_key, is_reserved_key
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.tracing.experiment import experiment_key_for

REF = "/Volumes/main/genie_one_eval/question_sets/finance-revenue.yaml"
DATASET = "main.genie_one_eval.dataset_finance_revenue__v0123abcd"


def test_an_imported_sets_key_is_set_and_12_hex_of_its_ref_sha256():
    assert imported_key(REF) == "set_" + hashlib.sha256(REF.encode()).hexdigest()[:12]
    assert run_contract.BENCHMARK_KEY.match(imported_key(REF))
    assert not run_contract.BENCHMARK_KEY.match(ASKS_KEY)  # a reserved name holds a dot, so no benchmark key is it


def test_a_yaml_run_is_keyed_by_its_set_not_its_scope():
    key = experiment_key_for(REF, {})
    assert key == imported_key(REF)
    assert key != "finance_revenue"  # the YAML's scope never names the experiment


def test_two_sets_that_name_one_scope_have_their_own_experiments():
    other = "/Volumes/main/genie_one_eval/question_sets/finance_revenue_copy.yaml"
    assert experiment_key_for(REF, None) != experiment_key_for(other, None)


def test_a_dataset_set_is_keyed_by_its_dataset_scope_when_none_is_recorded():
    assert experiment_key_for("main.genie_one_eval.dataset_finance_revenue", {}) == "finance_revenue"
    assert experiment_key_for("main.genie_one_eval.benchmark_airline__b2", {}) == "airline"


def test_a_recorded_key_is_used_as_it_is():
    recorded = {run_contract.BENCHMARK_KEY_FIELD: "airline_q3"}
    assert experiment_key_for(DATASET, recorded) == "airline_q3"
    assert experiment_key_for(REF, {run_contract.BENCHMARK_KEY_FIELD: imported_key(REF)}) == imported_key(REF)


@pytest.mark.parametrize("recorded", ["chat.asks", "Airline", "has space", "", "a" * 65, 7, ["x"]])
def test_a_recorded_key_that_is_not_a_benchmark_key_is_refused(recorded):
    with pytest.raises(ValueError, match="^benchmark_key: not a benchmark key"):
        experiment_key_for(REF, {run_contract.BENCHMARK_KEY_FIELD: recorded})


def test_the_reserved_names_and_the_imported_keys_are_taken_by_no_benchmark():
    assert ASKS_KEY == "chat.asks" and ASKS_KEY in RESERVED_KEYS
    assert is_reserved_key(ASKS_KEY) and is_reserved_key(imported_key(REF))
    assert not is_reserved_key("chat") and not is_reserved_key("finance_revenue")


class _Dataset:
    def __init__(self, experiment_ids):
        self.dataset_id = "d-1"
        self.experiment_ids = experiment_ids


def test_an_existing_dataset_is_associated_with_the_sets_experiment(monkeypatch):
    calls = []
    monkeypatch.setattr(mlflow_uc.mlflow.genai.datasets, "add_dataset_to_experiments",
                        lambda dataset_id, experiment_ids: calls.append((dataset_id, experiment_ids)))
    dataset = _Dataset(["old-exp"])
    assert mlflow_uc._in_experiment(dataset, "new-exp") is dataset  # the same dataset: its records are unchanged
    assert calls == [("d-1", ["new-exp"])]


def test_a_dataset_already_in_the_sets_experiment_is_left_as_it_is(monkeypatch):
    monkeypatch.setattr(mlflow_uc.mlflow.genai.datasets, "add_dataset_to_experiments",
                        lambda **kw: pytest.fail("an association already there is not written again"))
    dataset = _Dataset(["new-exp", "old-exp"])
    assert mlflow_uc._in_experiment(dataset, "new-exp") is dataset
