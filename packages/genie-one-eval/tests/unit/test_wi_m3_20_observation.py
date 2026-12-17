"""WI-M3-20 AC-WI-M3-20.3: observation 1.7's fields are optional and nullable, so an or
document parses with persona and run_as null, and an document keeps them."""

from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

from genie_one_eval.contracts.observation import Observation, PathEvent

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "observation.yaml"
needs_contracts = pytest.mark.skipif(not CONTRACT.is_file(), reason="contract files are not in this checkout")
M3A = ("persona", "run_as", "turn", "session_id")


def _examples():
    return load_yaml(CONTRACT)["examples"]


@needs_contracts
def test_wi_m3_20_m1_and_m2_observations_parse_with_persona_and_run_as_null():
    examples = _examples()
    assert len(examples) >= 2  # the examples and the one
    for doc in examples:
        assert doc["schema_version"] == 1 and not set(M3A) & set(doc)
        obs = Observation.model_validate(doc)
        assert (obs.persona, obs.run_as, obs.turn, obs.session_id) == (None, None, None, None)
        assert Observation.from_json(obs.to_json()) == obs  # and through the stored JSON


@needs_contracts
def test_wi_m3_20_observation_m3_fields_parse_and_round_trip():
    contract = load_yaml(CONTRACT)["schema"]
    for name in M3A:
        assert name in contract["properties"] and name not in contract.get("required", [])
        assert name in Observation.model_fields, name
        field = Observation.model_fields[name]
        assert field.default is None and not field.is_required()
    doc = {**_examples()[0], "persona": "analyst", "run_as": "finance-analysts", "turn": 2, "session_id": "s-1"}
    obs = Observation.from_json(Observation.model_validate(doc).to_json())
    assert (obs.persona, obs.run_as, obs.turn, obs.session_id) == ("analyst", "finance-analysts", 2, "s-1")
    with pytest.raises(ValidationError):
        Observation.model_validate({**doc, "turn": 0})  # turns count from 1


@needs_contracts
def test_wi_m3_20_path_kinds_are_the_contract_path_kinds():
    path = load_yaml(CONTRACT)["schema"]["properties"]["path"]
    kinds = path["items"]["properties"]["kind"]["enum"] if "items" in path else path["oneOf"][0]["items"]["properties"]["kind"]["enum"]
    assert set(PathEvent.model_fields["kind"].annotation.__args__) == set(kinds)
