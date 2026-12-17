"""Chat request r's addendum: the asset-kind to expected-source mapping is public, one definition, and matches
benchmark.yaml's ``question_set_mapping``."""

from __future__ import annotations

from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval import contracts
from genie_one_eval.contracts import ASSET_SOURCE_KIND, expected_source_kind
from genie_one_eval.generate import store as generate_store

BENCHMARK = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"


def _mapping_from_benchmark_yaml() -> dict[str, str]:
    """benchmark.yaml's ``question_set_mapping.expected_sources`` sentence, read as {asset kind: source kind}."""
    text = load_yaml(BENCHMARK)["question_set_mapping"]["expected_sources"]
    mapping: dict[str, str] = {}
    for clause in text.split(";"):
        kinds, _, target = clause.partition("->")
        if not target.strip():
            continue
        kinds = kinds.rsplit(":", 1)[-1]  # the first clause is prefixed "golden_route.accepted_sources:"
        for kind in kinds.replace(" and ", ",").split(","):
            if kind.strip():
                mapping[kind.strip()] = target.strip()
    return mapping


@pytest.mark.skipif(not BENCHMARK.exists(), reason="needs contracts/package/benchmark.yaml")
def test_the_public_mapping_matches_benchmark_yaml():
    # A dashboard has no question-set kind (question_set 1.12), so benchmark.yaml names none for it.
    assert dict(ASSET_SOURCE_KIND) == _mapping_from_benchmark_yaml() == {
        "metric_view": "table_or_metric_view",
        "table": "table_or_metric_view",
        "view": "table_or_metric_view",
        "genie_agent": "agent",
    }


def test_expected_source_kind_maps_a_picked_asset_or_says_none():
    assert expected_source_kind("metric_view") == "table_or_metric_view"
    assert expected_source_kind("genie_agent") == "agent"
    assert expected_source_kind("dashboard") is None
    assert expected_source_kind("page") is None


def test_generate_uses_the_one_public_definition():
    assert generate_store.ASSET_SOURCE_KIND is ASSET_SOURCE_KIND is contracts.ASSET_SOURCE_KIND
    assert not hasattr(generate_store, "_SOURCE_KIND")
