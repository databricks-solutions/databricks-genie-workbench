"""The benchmark dataset name is built by datasets/mlflow_uc.benchmark_ref and read by the one
parse, contracts/run.benchmark_parts. The two are inverse: a name built from (scope, version) parses back to the
scope key and version it was built from, and a parsed name builds back to itself (mlflow_conventions 1.7)."""

import pytest

from genie_one_eval.contracts.run import benchmark_parts, is_dataset_ref, scope_key
from genie_one_eval.datasets.mlflow_uc import benchmark_ref

CAT, SCH = "main", "genie_one_eval"

# Scope ids the scope contract admits (package/scope.yaml 1.x scope_id: ^[a-z0-9][a-z0-9_-]{0,63}$), including the
# 64-character ceiling, a hyphen written as _, a key ending in _, and a key that holds __b<digits> inside it.
SCOPE_IDS = ["finance", "finance-revenue", "q1_2", "a" * 64, "x-y-z", "x_", "a-b__b3", "sales-2026-q1"]
VERSIONS = [1, 2, 10, 123]


@pytest.mark.parametrize("scope_id", SCOPE_IDS)
@pytest.mark.parametrize("version", VERSIONS)
def test_wi_m3g_11_a_built_benchmark_name_parses_back_to_its_scope_key_and_version(scope_id, version):
    name = benchmark_ref(CAT, SCH, scope_id, version)
    assert benchmark_parts(name) == (scope_key(scope_id), version)
    assert is_dataset_ref(name, CAT, SCH) is True


@pytest.mark.parametrize("scope_id", SCOPE_IDS)
@pytest.mark.parametrize("version", VERSIONS)
def test_wi_m3g_11_a_parsed_benchmark_name_builds_back_to_itself(scope_id, version):
    name = benchmark_ref(CAT, SCH, scope_id, version)
    key, number = benchmark_parts(name)
    assert benchmark_ref(CAT, SCH, key, number) == name  # the key is already written with _


@pytest.mark.parametrize("scope_id", [
    "Finance",  # uppercase: the parse reads lower-case keys only
    "a" * 65,  # over the 64-character ceiling
    "fin__v1a2b3c4d",  # a dataset version suffix inside the scope
    "",  # no scope at all
])
def test_wi_m3g_11_the_builder_refuses_a_scope_the_parse_would_not_read(scope_id):
    with pytest.raises(ValueError, match=r"^benchmark_ref: "):
        benchmark_ref(CAT, SCH, scope_id, 1)


@pytest.mark.parametrize("version", [0, -1, True, 1.0, "2"])
def test_wi_m3g_11_the_builder_refuses_a_version_that_is_not_a_positive_integer(version):
    with pytest.raises(ValueError, match=r"^benchmark_version: "):
        benchmark_ref(CAT, SCH, "finance", version)
