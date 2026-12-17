"""api 1.119, the API mirror of package/benchmark.yaml 1.44's Turn.qualification.

Generate now writes a follow_up's later turns with their own gate checks. The items route serves a stored turn
through BenchmarkTurn, which forbids extra properties, so a turn with qualification must be served with it, and a
turn stored before 1.44 (none) is served without the key, as before.
"""

from __future__ import annotations

import pytest

from backend import models
from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_m3g_34_route_flags_api import ROUTE

QUALIFICATION = {
    "schema_version": 1, "state": "qualified",
    "checks": [
        {"check": "deterministic", "outcome": "pass", "reason": None, "detail": {}},
        {"check": "duplicate", "outcome": "not_run", "reason": "follow_up_turn", "detail": {}},
    ],
    "reasons": [], "repair": {"attempted": False, "failed_before": [], "outcome": None}, "key_at_generate": None,
}
TURN = {"turn": 2, "question": "And by region?", "restatement": "Amount by region.", "golden_route": ROUTE}


def test_lead_m14_a_turn_with_its_gate_checks_is_served_with_them():
    served = models.BenchmarkTurn.model_validate({**TURN, "qualification": QUALIFICATION}).model_dump(mode="json")
    assert served["qualification"]["checks"][1]["reason"] == "follow_up_turn"
    validate_against(contract("api/openapi.yaml"), "BenchmarkTurn", served)


@pytest.mark.parametrize("stored", [TURN])
def test_lead_m14_a_turn_stored_before_1_44_is_served_as_before(stored):
    served = models.BenchmarkTurn.model_validate(stored).model_dump(mode="json")
    assert "qualification" not in served
    validate_against(contract("api/openapi.yaml"), "BenchmarkTurn", served)
