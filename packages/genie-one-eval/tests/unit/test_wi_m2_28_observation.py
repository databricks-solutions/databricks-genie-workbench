"""WI-M2-28 AC-WI-M2-28.3: an M1 Observation still parses under package/observation.yaml@1.2."""

import json
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import load_fixture

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "observation.yaml"
M2_FIELDS = ("handoff", "gateway", "path", "missing", "path_reasons", "trace_id", "trace_status")
needs_contract = pytest.mark.skipif(not CONTRACT.is_file(), reason="contract files are not in this checkout")


def _examples():
    return load_yaml(CONTRACT)["examples"]


@needs_contract
def test_wi_m2_28_observation_m1_documents_parse_with_the_m2_fields_null():
    m1 = [e for e in _examples() if not set(M2_FIELDS) & set(e)]
    assert len(m1) == 2 and all(e["schema_version"] == 1 for e in m1)
    for example in m1:
        obs = Observation.model_validate(example)
        assert {f: getattr(obs, f) for f in M2_FIELDS} == dict.fromkeys(M2_FIELDS)
        assert Observation.from_json(obs.to_json()) == obs


def test_wi_m2_28_observation_a_stored_m1_row_parses_with_the_m2_fields_null():
    # What code wrote to observations.observation: no keys at all.
    doc = json.loads(observation_from_fixture(load_fixture("q13"), run_id="r", question_id="q13", repeat=1).to_json())
    m1_doc = {k: v for k, v in doc.items() if k not in M2_FIELDS}
    obs = Observation.from_json(json.dumps(m1_doc))
    assert obs.schema_version == 1 and all(getattr(obs, f) is None for f in M2_FIELDS)
    assert obs.citations and obs.result  # the fields are all still there


@needs_contract
def test_wi_m2_28_observation_m2_document_keeps_its_m2_fields():
    (m2,) = [e for e in _examples() if set(M2_FIELDS) & set(e)]
    obs = Observation.model_validate(m2)
    assert obs.schema_version == 1
    assert (obs.handoff.status, obs.gateway.join_status, obs.trace_status) == ("matched", "pending", "ok")
    assert [p.kind for p in obs.path] == ["step", "handoff", "sql_table", "citation", "answer"]
    assert obs.missing[0].reason == "uncited" and obs.path_reasons == [] and obs.trace_id == m2["trace_id"]
    assert Observation.from_json(obs.to_json()) == obs


@needs_contract
@pytest.mark.parametrize("field, value", [("schema_version", 2), ("trace_status", "pending"),
                                          ("handoff", {"status": "guessed", "agent_id": "a"})])
def test_wi_m2_28_observation_rejects_values_outside_the_contract_naming_the_field(field, value):
    with pytest.raises(ValidationError) as e:
        Observation.model_validate({**_examples()[0], field: value})
    assert {err["loc"][0] for err in e.value.errors()} == {field}
