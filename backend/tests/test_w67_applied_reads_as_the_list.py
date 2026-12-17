"""After Mark applied, a fix card's question links fell back to question IDs.
The applied response is the card the Fixes tab swaps in, and the Recommendation schema says every recommendation carries
its source questions as its run reads them (api 1.168); mark_applied returned the fix without them. One rule
builds a recommendation's view, so the applied fix reads as the list shows it. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_ux2_18_api import R1, day, g1e, ux  # noqa: F401 - ux and g1e are fixtures
from backend.tests.test_wi_ux2_19_api import fix, fx, target_run  # noqa: F401 - fx is a fixture


def _listed(rig, run_id: str, rec: str) -> dict:
    response = rig.get(f"/runs/{run_id}/recommendations")
    assert response.status_code == 200, response.text
    return next(r for g in response.json()["groups"] for lever in g["levers"] for r in lever["recommendations"]
                if r["recommendation_id"] == rec)


def test_w67_the_applied_fix_carries_its_source_questions_as_the_list_does(fx):
    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1, question_ids=("q1", "q2"))

    response = fx.post(f"/recommendations/{rec}/applied")

    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "Recommendation", body)
    listed = _listed(fx, R1, rec)
    assert [q["question_id"] for q in body["source_questions"]] == ["q1", "q2"]
    assert body["source_questions"] == listed["source_questions"]
    assert all(q["text"] and q["run_id"] == R1 and q["run_started_at"] for q in body["source_questions"])
    assert (body["fix_state"], body["applied"]) == (listed["fix_state"], listed["applied"])
