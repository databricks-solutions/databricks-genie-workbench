"""Contract tests: package/diagnosis.yaml@1 and package/recommendation.yaml@1.

Mock target: the contracts' own examples. The value lists (check IDs, categories, owner roles,
layers, levers) are the ones the uc and api contracts point to, so they are checked across files.
The engine's models are compared once WI-M2-28's code lands.
"""

from __future__ import annotations

import hashlib

import pytest

from ._contracts import assert_pin, errors, load_contract, validator

DIAGNOSIS = "package/diagnosis.yaml"
RECOMMENDATION = "package/recommendation.yaml"


@pytest.fixture(scope="module")
def diagnosis() -> dict:
    return load_contract(DIAGNOSIS)


@pytest.fixture(scope="module")
def recommendation() -> dict:
    return load_contract(RECOMMENDATION)


def _ids(rows) -> set[str]:
    return {r["id"] if isinstance(r, dict) else r for r in rows}


def test_pins_diagnosis_v1(diagnosis):
    assert_pin(DIAGNOSIS, diagnosis)
    assert diagnosis["schema"]["properties"]["schema_version"]["enum"] == [1]


def test_pins_recommendation_v1(recommendation):
    assert_pin(RECOMMENDATION, recommendation)
    assert recommendation["schema"]["properties"]["schema_version"]["enum"] == [1]


@pytest.mark.parametrize("rel", [DIAGNOSIS, RECOMMENDATION])
def test_examples_validate(rel):
    contract = load_contract(rel)
    v = validator(contract["schema"])
    assert contract["examples"], f"{rel} has no examples"
    for i, doc in enumerate(contract["examples"]):
        assert errors(v, doc) == [], f"{rel} examples[{i}]"


@pytest.mark.parametrize("rel", [DIAGNOSIS, RECOMMENDATION])
def test_value_lists_have_unique_ids(rel):
    contract = load_contract(rel)
    for key, rows in contract.items():
        if isinstance(rows, list) and rows and isinstance(rows[0], dict) and "id" in rows[0]:
            ids = [r["id"] for r in rows]
            assert len(ids) == len(set(ids)), f"{rel} {key} has a duplicate id"


def test_recommendation_id_is_the_sha256_of_its_key(recommendation):
    # recommendation.yaml: lowercase SHA-256 hex of "<run_id>|<lever>|<target_ref>|<category>".
    for doc in recommendation["examples"]:
        key = f"{doc['run_id']}|{doc['lever']}|{doc['target_ref']}|{doc['category']}"
        assert doc["recommendation_id"] == hashlib.sha256(key.encode()).hexdigest(), key


def test_recommendation_examples_use_the_diagnosis_lists(diagnosis, recommendation):
    categories = _ids(diagnosis["categories"])
    roles = _ids(diagnosis["owner_roles"])
    levers = _ids(recommendation["levers"])
    for doc in recommendation["examples"]:
        assert doc["category"] in categories, doc["category"]
        assert doc["owner_role"] in roles, doc["owner_role"]
        assert doc["lever"] in levers, doc["lever"]
        assert doc["evidence"]["category"] == doc["category"]


def test_diagnosis_examples_use_the_diagnosis_lists(diagnosis):
    categories = _ids(diagnosis["categories"])
    roles = _ids(diagnosis["owner_roles"])
    for doc in diagnosis["examples"]:
        assert doc["category"] in categories, doc["category"]
        assert doc["owner_role"] in roles, doc["owner_role"]
