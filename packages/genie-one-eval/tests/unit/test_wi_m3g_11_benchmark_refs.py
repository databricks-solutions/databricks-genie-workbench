"""A generated benchmark version's dataset, ``<catalog>.<schema>.benchmark_<s>__b<N>``, is a
valid question_set_ref and a dataset run (job_params 1.5, mlflow_conventions 1.7 datasets.benchmark). Its scope key
is ``<s>`` and its benchmark version ``<N>``, and the one parse of the name lives in contracts/run.py."""

import pytest

from genie_one_eval.contracts.run import (RunConfig, benchmark_version_of, dataset_kind, dataset_scope,
                                          dataset_version, is_dataset_ref, validate_question_set_ref)

CAT, SCH = "main", "genie_one_eval"
BENCH = f"{CAT}.{SCH}.benchmark_finance_revenue__b2"


def test_wi_m3g_11_a_benchmark_ref_is_a_valid_dataset_ref():
    assert is_dataset_ref(BENCH, CAT, SCH) is True
    assert validate_question_set_ref(BENCH, CAT, SCH) == BENCH


@pytest.mark.parametrize("ref", [
    f"{CAT}.{SCH}.benchmark_x__b1",
    f"{CAT}.{SCH}.benchmark_x__b12",
    f"{CAT}.{SCH}.benchmark_" + "a" * 64 + "__b1",  # the scope key at its 64-character ceiling
    f"{CAT}.{SCH}.benchmark_a_b__b3_x__b10",  # a scope key holding __b<digits> inside it, then the version
])
def test_wi_m3g_11_a_well_formed_benchmark_ref_is_accepted(ref):
    assert is_dataset_ref(ref, CAT, SCH) is True
    assert validate_question_set_ref(ref, CAT, SCH) == ref


@pytest.mark.parametrize("ref", [
    f"{CAT}.{SCH}.benchmark_x__b0",  # the version starts at 1
    f"{CAT}.{SCH}.benchmark_x__b01",  # no leading zero
    f"{CAT}.{SCH}.benchmark_x__b",  # no version
    f"{CAT}.{SCH}.benchmark_x",  # no version suffix at all
    f"{CAT}.{SCH}.benchmark_Finance__b1",  # uppercase scope
    f"{CAT}.{SCH}.benchmark_fin-rev__b1",  # a hyphen: the key writes it as _
    f"{CAT}.{SCH}.benchmark_" + "a" * 65 + "__b1",  # over the 64-character scope ceiling
    f"{CAT}.{SCH}.benchmark_x__b1__must_never_break",  # extra suffix
    f"{CAT}.{SCH}.benchmark_x__b1__v1a2b3c4d",  # a version suffix is not a benchmark's
    f"{CAT}.{SCH}.benchmark_x__v1a2b3c4d__b1",  # a version suffix inside the scope
    f"{CAT}.{SCH}.benchmark_x__b1x",
    f"other.{SCH}.benchmark_x__b1",  # wrong catalog
    f"{CAT}.other.benchmark_x__b1",  # wrong schema
    f"{CAT}.{SCH}.benchmark_x__b1 ",  # trailing space
])
def test_wi_m3g_11_a_malformed_benchmark_ref_is_refused(ref):
    assert is_dataset_ref(ref, CAT, SCH) is False
    with pytest.raises(ValueError, match=r"^question_set_ref: "):
        validate_question_set_ref(ref, CAT, SCH)


def test_wi_m3g_11_a_benchmark_name_gives_its_scope_key_version_and_kind():
    assert dataset_scope(BENCH) == "finance_revenue"
    assert benchmark_version_of(BENCH) == 2
    assert dataset_kind(BENCH) == "target"
    assert dataset_version(BENCH) is None


def test_wi_m3g_11_a_dataset_name_has_no_benchmark_version():
    assert benchmark_version_of(f"{CAT}.{SCH}.dataset_finance_revenue") is None
    assert benchmark_version_of(f"{CAT}.{SCH}.dataset_finance_revenue__v1a2b3c4d") is None


def test_wi_m3g_11_a_benchmark_run_is_a_dataset_run_and_needs_an_experiment_folder():
    config = RunConfig(question_set_ref=BENCH, catalog=CAT, schema=SCH, experiment_folder="/Users/x/g1e")
    assert config.uses_dataset is True
    with pytest.raises(ValueError, match=r"^question_set_ref: a dataset needs experiment_folder"):
        RunConfig(question_set_ref=BENCH, catalog=CAT, schema=SCH)


def test_wi_m3g_11_a_benchmark_ref_under_a_yaml_path_still_loads_as_a_yaml_path():
    path = f"/Volumes/{CAT}/{SCH}/question_sets/finance.yaml"
    assert is_dataset_ref(path, CAT, SCH) is False
    assert RunConfig(question_set_ref=path, catalog=CAT, schema=SCH).uses_dataset is False


def test_wi_m3g_11_a_dataset_scope_ending_in_b_digits_stays_a_plain_dataset():
    name = f"{CAT}.{SCH}.dataset_x__b1"  # the other prefix: a plain dataset scope "x__b1", not a benchmark
    assert benchmark_version_of(name) is None
    assert dataset_scope(name) == "x__b1"
    assert is_dataset_ref(name, CAT, SCH) is True
