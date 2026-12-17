"""F-105 (question_set 1.21): a question's expected answer, facts and sources may differ by persona.
A persona's own ground truth, where the set gives one, is what that persona's asks are graded against; the base and every
other persona keep the question's. Absent, nothing changes: not the grading, and not the stored expectations. Synthetic
data only.
"""

from datetime import datetime, timezone

import pytest

from genie_one_eval import scorers
from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import QuestionSetError, parse_question_set

RUN = "00000000-0000-4000-8000-0000000000f5"
NOW = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)
ALL = "syn_cat.syn_fin.mv_revenue"
EMEA = "syn_cat.syn_fin.mv_revenue_emea"


def _set(personas: dict | None = None, **top) -> dict:
    question = {"id": "q-syn-1", "question": "What was net revenue last quarter?",
                "expected_sources": [{"kind": "table_or_metric_view", "ref": ALL}],
                "expected_facts": ['"3.9 million"']}
    if personas is not None:
        question["personas"] = personas
    return {"schema_version": 1, "scope": "syn-finance", "kind": "target", "questions": [question], **top}


def _obs(persona: str, cites: str) -> Observation:
    return Observation(run_id=RUN, question_id="q-syn-1", repeat=1, identity="app", status="completed",
                       final_answer="Net revenue was 1.2 million.", asked_at=NOW, completed_at=NOW, polls=1,
                       persona=persona, citations=[Citation(kind="table_or_metric_view", ref=cites, label="mv", url="#")])


def _outcome(rows, persona: str, check: str) -> str:
    return next(r.outcome for r in rows if r.persona == persona and r.check_id == check and r.repeat == 0)


def test_f105_a_persona_entry_takes_its_own_expected_answer_facts_and_sources():
    q = parse_question_set(_set({"emea": {"expect": "answer", "expected_answer": "About 1.2 million.",
                                          "expected_facts": ['"1.2 million"'],
                                          "expected_sources": [{"kind": "table_or_metric_view", "ref": EMEA}]}})).questions[0]
    emea = q.personas["emea"]
    assert emea.expected_answer == "About 1.2 million."
    assert emea.expected_facts == ['"1.2 million"']
    assert [(s.kind, s.ref) for s in emea.expected_sources] == [("table_or_metric_view", EMEA)]


def test_f105_a_persona_is_graded_against_its_own_sources_and_the_base_against_the_question_s():
    q = parse_question_set(_set({"emea": {"expect": "answer",
                                          "expected_sources": [{"kind": "table_or_metric_view", "ref": EMEA}]}})).questions[0]
    rows = scorers.grade_by_persona(q, [_obs("base", EMEA), _obs("emea", EMEA)], None)
    assert _outcome(rows, "emea", "citation_match") == "pass"
    assert _outcome(rows, "base", "citation_match") == "fail"


def test_f105_a_persona_is_graded_against_its_own_facts():
    q = parse_question_set(_set({"emea": {"expect": "answer", "expected_facts": ['"1.2 million"']}})).questions[0]
    rows = scorers.grade_by_persona(q, [_obs("base", ALL), _obs("emea", EMEA)], None)
    assert _outcome(rows, "base", "facts_match") == "fail"  # the answer lacks the question's 3.9 million
    assert _outcome(rows, "emea", "facts_match") != "fail"  # the persona's own 1.2 million is in it


def test_f105_a_persona_without_ground_truth_of_its_own_reads_the_question_s():
    q = parse_question_set(_set({"analyst": {"expect": "answer"}})).questions[0]
    rows = scorers.grade_by_persona(q, [_obs("base", EMEA), _obs("analyst", EMEA)], None)
    assert _outcome(rows, "analyst", "citation_match") == _outcome(rows, "base", "citation_match") == "fail"


def test_f105_absent_persona_ground_truth_leaves_the_stored_expectations_as_they_were():
    stored = parse_question_set(_set({"analyst": {"expect": "partial", "facts": ['"finance"']}})).questions[0].expectations()
    assert set(stored["personas"]["analyst"]) == {"expect", "facts", "outside_access"}


@pytest.mark.parametrize("field, value, path", [
    ("expected_facts", ["revenue was fine"], "questions[0].personas.emea.expected_facts[0]"),
])
def test_f105_a_declared_contract_version_checks_a_persona_s_facts_and_sources_as_the_question_s(field, value, path):
    doc = _set({"emea": {"expect": "answer", field: value}}, contract_version="1.12")
    with pytest.raises(QuestionSetError) as err:
        parse_question_set(doc)
    assert err.value.path == path


def test_f105_a_persona_s_snippet_source_loads_in_a_1_12_file():
    """Lane B26 (amends CD2a): a snippet names a source, for a persona as for the question."""
    doc = _set({"emea": {"expect": "answer", "expected_sources": [{"kind": "snippet", "ref": "s-1"}]}},
               contract_version="1.12")
    assert parse_question_set(doc).questions[0].personas["emea"].expected_sources[0].kind == "snippet"
