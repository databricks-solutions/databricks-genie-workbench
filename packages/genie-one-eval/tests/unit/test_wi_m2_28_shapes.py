"""WI-M2-28 AC-WI-M2-28.2: Diagnosis and Recommendation (package/diagnosis.yaml@1,
package/recommendation.yaml@1), and their rows in uc/genie_one_eval.yaml@1.2."""

import json
import typing
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

from genie_one_eval.contracts.diagnosis import REF_KINDS, Category, Diagnosis, OwnerRole
from genie_one_eval.contracts.recommendation import LEVERS, Action, Lever, Recommendation, recommendation_id
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.fake import FakeSqlEngine

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
pytestmark = pytest.mark.skipif(not CONTRACTS.is_dir(), reason="contract files are not in this checkout")


def _contract(name):
    return load_yaml(CONTRACTS / "package" / f"{name}.yaml")


def _uc_columns(table):
    uc = load_yaml(CONTRACTS / "uc" / "genie_one_eval.yaml")
    return [c["name"] for c in next(t for t in uc["tables"] if t["name"] == table)["columns"]]


def _store():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    return Store(engine, "main", "genie_one_eval")


@pytest.mark.parametrize("model, name, table", [(Diagnosis, "diagnosis", "diagnoses"),
                                                (Recommendation, "recommendation", "recommendations")])
def test_wi_m2_28_shapes_round_trip_with_schema_version_and_match_contract_and_columns(model, name, table):
    contract = _contract(name)
    assert set(model.model_fields) == set(contract["schema"]["properties"])
    for example in contract["examples"]:
        parsed = model.model_validate(example)
        text = parsed.to_json()
        assert json.loads(text)["schema_version"] == 1
        assert json.loads(text) == example  # every field kept, nothing added
        assert model.from_json(text) == parsed
        row = parsed.to_row()
        assert set(row) == set(_uc_columns(table))  # the persisted fields are exactly the columns
        assert model.from_row(row) == parsed


def test_wi_m2_28_shapes_persist_through_the_store():
    store = _store()
    diagnoses = [Diagnosis.model_validate(e) for e in _contract("diagnosis")["examples"]]
    recommendations = [Recommendation.model_validate(e) for e in _contract("recommendation")["examples"]]
    store.upsert_diagnoses(diagnoses)
    store.upsert_recommendations(recommendations)
    store.upsert_recommendations(recommendations)  # a publish re-run overwrites by key
    run_id = diagnoses[0].run_id
    assert store.diagnoses(run_id) == sorted(diagnoses, key=lambda d: d.question_id)
    assert store.recommendations(run_id) == sorted(recommendations, key=lambda r: r.recommendation_id)
    rows = store.executor.table("recommendations").rows
    assert len(rows) == 2 and all("category" not in r for r in rows)  # category isn't a column
    assert sorted(json.loads(r["evidence_json"])["category"] for r in rows) == ["conflicting_definitions", "hidden_from_identity"]


def test_wi_m2_28_shapes_value_lists_match_the_contracts():
    d, r = _contract("diagnosis"), _contract("recommendation")
    assert list(typing.get_args(Category)) == d["schema"]["properties"]["category"]["enum"]
    assert list(typing.get_args(OwnerRole)) == d["owner_roles"]
    assert list(REF_KINDS) == d["ref_kinds"]
    assert list(typing.get_args(Lever)) == r["schema"]["properties"]["lever"]["enum"]
    assert list(typing.get_args(Action)) == r["schema"]["properties"]["action"]["enum"]
    assert LEVERS == {lv["id"]: (lv["media_type"], lv["ext"], tuple(lv["actions"])) for lv in r["levers"]}


@pytest.mark.parametrize("field, value", [
    ("confidence", "Likely: definition sufficient"),  # M3's label
    ("confidence", "exact"),  # a diagnosis tier, not a label
    ("confidence", None),
    ("verification_status", "Verified"),  # M4
    ("verification_status", None),
])
def test_wi_m2_28_shapes_recommendation_label_rule_names_the_field(field, value):
    example = _contract("recommendation")["examples"][0]
    Recommendation.model_validate(example)
    with pytest.raises(ValidationError) as e:
        Recommendation.model_validate({**example, field: value})
    assert [err["loc"] for err in e.value.errors()] == [(field,)]
    assert field in str(e.value)


def test_wi_m2_28_shapes_reject_another_schema_version_and_an_inconsistent_recommendation():
    d = _contract("diagnosis")["examples"][0]
    r = _contract("recommendation")["examples"][0]
    for model, example in ((Diagnosis, d), (Recommendation, r)):
        with pytest.raises(ValidationError) as e:
            model.model_validate({**example, "schema_version": 2})
        assert [err["loc"] for err in e.value.errors()] == [("schema_version",)]
        with pytest.raises(ValidationError, match="extra"):
            model.model_validate({**example, "layer": "context"})  # additionalProperties: false
    with pytest.raises(ValidationError, match="recommendation_id"):
        Recommendation.model_validate({**r, "recommendation_id": "0" * 64})
    with pytest.raises(ValidationError, match="evidence.category"):
        Recommendation.model_validate({**r, "evidence": {**r["evidence"], "category": "stale_context"}})
    with pytest.raises(ValidationError, match="action"):
        Recommendation.model_validate({**r, "action": "grant_access"})  # not a page action
    with pytest.raises(ValueError, match="secondary_json.schema_version"):
        Diagnosis.from_row({**Diagnosis.model_validate(d).to_row(), "secondary_json": '{"schema_version": 2, "items": []}'})


def test_wi_m2_28_shapes_recommendation_id_and_filename():
    r = Recommendation.model_validate(_contract("recommendation")["examples"][0])
    assert r.recommendation_id == recommendation_id(r.run_id, r.lever, r.target_ref, r.category)
    assert r.filename == f"page-{r.recommendation_id[:12]}.md"
