"""The engine's actual stored shape, the warehouse reader and the public recommendation contract."""

import copy
import json

import pytest
from genie_one_eval.contracts.recommendation import Recommendation

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run


@pytest.mark.parametrize("case", ["legacy", "bound", "crossed", "future"])
def test_only_the_promised_check_reaches_the_api_from_an_engine_row(g1e, case):  # noqa: F811
    # A synthetic pre-existing Page proposal, not a request to issue new Page edits.
    doc = copy.deepcopy(contract("package/recommendation.yaml")["examples"][0])
    effect = doc["expected_effect"]
    qid, = effect["question_ids"]
    if case != "legacy":
        effect["prediction"] = {
            "schema_version": 1, "kind": "required_citation", "binding": "a" * 64,
            "links": [{"question_id": qid, "repeat": n, "grader_ref": "citation_match@1",
                       "check_id": "citation_match", "requirement_hash": "b" * 64,
                       "expectation_hash": "c" * 64, "evidence_hash": str(n) * 64} for n in (1, 2)],
        }
    proposal = Recommendation.model_validate(doc)
    row = proposal.to_row()
    assert Recommendation.from_row(row) == proposal
    if case in ("crossed", "future"):
        stored = json.loads(row["expected_effect_json"])
        if case == "crossed":
            stored["prediction"]["links"][0]["question_id"] = "other"
        else:
            stored["prediction"]["schema_version"] = 2
        row["expected_effect_json"] = json.dumps(stored)
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, proposal.run_id)
    insert_questions(wh, proposal.run_id, [qid])
    wh.insert("recommendations", **row)
    response = g1e.get(f"/runs/{proposal.run_id}/recommendations")
    assert all(name not in response.text for name in ("evidence_hash", "requirement_hash", "binding", "grader_ref"))
    if case in ("crossed", "future"):
        assert response.status_code == 502 and proposal.proposed_content not in response.text
        return
    assert response.status_code == 200
    data = response.json()
    validate_against(contract("api/openapi.yaml"), "RunRecommendations", data)
    rec, = data["groups"][0]["levers"][0]["recommendations"]
    expected = {"schema_version": 1, "question_ids": [qid]}
    if case == "bound":
        expected["check"] = "required_citation"
    assert rec["expected_effect"] == expected
    assert rec["recommendation_id"] == proposal.recommendation_id and rec["verification"] is None
