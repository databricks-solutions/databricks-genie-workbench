"""Chat request n, part 2 (api 1.87): ``QuestionResult.personas``.

Each other persona's own combined verdict on a question, built from its rows only and never folded into the
question's own fields. The question's own asker and base are never listed. Synthetic rows in the fake warehouse.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import RUN_A, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3_21_6_persona_rows_in_base_readers import FINANCE, RUN, _seed, _seed_persona_question

BASE_QUESTION = "qb"
PERSONA_QUESTION = "qp"


def _expect(warehouse, question_id: str, expectations: dict) -> None:
    warehouse.db.execute("UPDATE questions SET expectations_json = ? WHERE run_id = ? AND question_id = ?",
                         (json.dumps(expectations), RUN, question_id))
    warehouse.db.commit()


def test_wi_r_n2_a_base_question_lists_the_other_persona_verdict_and_keeps_its_own(g1e):
    _seed(g1e.warehouse)
    # L5 (benchmark 1.68): the persona's expectation and its unreadable assets are its persona_outcome row's evidence
    g1e.warehouse.insert("scores", run_id=RUN, question_id=BASE_QUESTION, repeat=0, check_id="persona_outcome",
                         outcome="fail", reason="access_leak", grader_kind="exact", persona=FINANCE,
                         evidence_json=json.dumps({"expect": "refusal", "unreadable": ["main.demo.carrier_maintenance_cost"]}))

    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)

    qb = next(q for q in body["questions"] if q["question_id"] == BASE_QUESTION)
    assert qb["outcome"] == "pass"  # the base verdict, never the persona's
    assert [(c["check_id"], c["outcome"]) for c in qb["checks"]] == [("rows_match", "pass")]
    assert qb["personas"] == [{
        "persona": FINANCE, "outcome": "fail", "checks": [
            {"check_id": "rows_match", "outcome": "fail", "reason": None, "object": None}],
        "expect": "refusal", "reason": "access_leak", "unreadable": ["main.demo.carrier_maintenance_cost"],
        "access_reason": None, "cant_tell": [],  # api 1.209: the access was read
        "expected": None,  # api 1.113: no ground truth of its own
    }]


def test_px2_an_access_unknown_persona_verdict_says_why(g1e):
    # api 1.209: the row's codes reach the screen; a message in a code's place never does
    _seed(g1e.warehouse)
    g1e.warehouse.insert("scores", run_id=RUN, question_id=BASE_QUESTION, repeat=0, check_id="persona_outcome",
                         outcome="not_evaluable", reason="access_unknown", grader_kind="exact", persona=FINANCE,
                         evidence_json=json.dumps({
                             "expect": None, "unreadable": [], "access_reason": None, "cant_tell": [
                                 {"asset": "main.demo.carrier_maintenance_cost", "reason": "grants_unreadable"},
                                 {"asset": "main.demo.other", "reason": "Permission denied for user x"}]}))
    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    verdict = next(q for q in body["questions"] if q["question_id"] == BASE_QUESTION)["personas"][0]
    assert (verdict["outcome"], verdict["reason"], verdict["access_reason"]) == (
        "not_evaluable", "access_unknown", None)
    assert verdict["cant_tell"] == [{"asset": "main.demo.carrier_maintenance_cost", "reason": "grants_unreadable"}]

    g1e.warehouse.db.execute("UPDATE scores SET evidence_json = ? WHERE check_id = 'persona_outcome'", (json.dumps({
        "expect": None, "unreadable": [], "access_reason": "scope_unpinned", "cant_tell": []}),))
    g1e.warehouse.db.commit()
    verdict = next(q for q in g1e.get(f"/runs/{RUN}").json()["questions"]
                   if q["question_id"] == BASE_QUESTION)["personas"][0]
    assert verdict["access_reason"] == "scope_unpinned"


def test_wi_r_n2_a_persona_question_lists_no_base_or_own_verdict(g1e):
    _seed(g1e.warehouse)
    _seed_persona_question(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)

    qp = next(q for q in body["questions"] if q["question_id"] == PERSONA_QUESTION)
    assert qp["personas"] == []  # its own asker's verdict is its own fields, and base's row is never listed


def test_wi_r_n2_a_run_without_personas_has_empty_personas(g1e):
    from backend.tests._g1e_fakes import seed_completed_run

    seed_completed_run(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN_A}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)

    assert all(q["personas"] == [] for q in body["questions"])


def test_wi_r_n2_persona_verdict_fields_match_the_contract():
    from backend.models import PersonaVerdict

    schema = contract("api/openapi.yaml")["components"]["schemas"]["PersonaVerdict"]
    assert set(PersonaVerdict.model_fields) == set(schema["properties"])
    assert set(schema["required"]) == {"persona", "outcome", "checks"}
