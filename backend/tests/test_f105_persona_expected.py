"""(api 1.113): ``PersonaVerdict.expected``, what a persona's answer was graded against when the question
set gives that persona ground truth of its own (question_set 1.20); null when it reads the question's. Synthetic rows
in the fake warehouse.
"""

from __future__ import annotations

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3_21_6_persona_rows_in_base_readers import FINANCE, RUN, _seed
from backend.tests.test_wi_r_n2_question_personas import BASE_QUESTION, _expect

EMEA_TABLE = "syn_cat.syn_fin.mv_revenue_emea"


def _persona_of(body: dict) -> dict:
    question = next(q for q in body["questions"] if q["question_id"] == BASE_QUESTION)
    return next(p for p in question["personas"] if p["persona"] == FINANCE)


def test_f105_a_persona_with_its_own_ground_truth_shows_it_each_field_falling_back_to_the_question_s(g1e):
    _seed(g1e.warehouse)
    _expect(g1e.warehouse, BASE_QUESTION, {
        "schema_version": 1, "expected_answer": "About 3.9 million.", "expected_facts": ['"3.9 million"'],
        "personas": {FINANCE: {"expect": "answer", "expected_facts": ['"1.2 million"'],
                               "expected_sources": [{"kind": "table_or_metric_view", "ref": EMEA_TABLE, "name": "EMEA revenue"}]}},
    })
    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    expected = _persona_of(body)["expected"]
    assert expected["expected_facts"] == ['"1.2 million"']
    assert expected["expected_answer"] == "About 3.9 million."  # not overridden: the question's
    assert [(s["kind"], s["ref"], s["name"]) for s in expected["expected_sources"]] == [
        ("table_or_metric_view", EMEA_TABLE, "EMEA revenue")]


def test_f105_a_persona_without_ground_truth_of_its_own_has_none(g1e):
    _seed(g1e.warehouse)
    _expect(g1e.warehouse, BASE_QUESTION, {"schema_version": 1, "personas": {FINANCE: {"expect": "answer", "facts": ['"x"']}}})
    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    assert _persona_of(body)["expected"] is None
