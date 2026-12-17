"""The backend's question-set validator reads question_set 1.11 (the coordinator's
decision). The package's loader and the backend's validator refuse the same facts, under the same rule
(genie_one_eval.contracts.checkable), so a set Screens lists and a set the run imports agree."""

from __future__ import annotations

import copy

import pytest

from backend.services import genie_one_eval_question_sets as question_sets
from genie_one_eval.contracts.question_set import QuestionSetError as PackageError
from genie_one_eval.contracts.question_set import parse_question_set

BASE = {
    "schema_version": 1,
    "scope": "finance-revenue",
    "kind": "target",
    "questions": [{"id": "q1", "question": "What was net revenue last quarter?"}],
}


def doc(**overrides) -> dict:
    out = copy.deepcopy(BASE)
    for key, value in overrides.items():
        if key in ("expected_facts", "expected_answer", "provenance"):
            out["questions"][0][key] = value
        else:
            out[key] = value
    return out


def test_expected_answer_is_text_and_loads():
    question_sets.validate(doc(expected_answer="Net revenue was about 3.9 million dollars."))


def test_expected_answer_that_is_not_text_is_refused_naming_the_field():
    with pytest.raises(question_sets.QuestionSetError, match=r"^questions\[0\]\.expected_answer: must be a string"):
        question_sets.validate(doc(expected_answer=3))


def test_provenance_origin_chat_loads_and_another_origin_is_refused():
    question_sets.validate(doc(provenance={"schema_version": 1, "origin": "chat", "source": None}))
    with pytest.raises(question_sets.QuestionSetError, match=r"^questions\[0\]\.provenance\.origin"):
        question_sets.validate(doc(provenance={"schema_version": 1, "origin": "typed", "source": None}))


def test_a_1_11_file_refuses_an_uncheckable_fact_naming_the_field():
    with pytest.raises(question_sets.QuestionSetError) as exc:
        question_sets.validate(doc(contract_version="1.11", expected_facts=["the top region is EMEA"]))
    assert str(exc.value).startswith("questions[0].expected_facts[0]: ")
    assert "number or a double-quoted value" in str(exc.value)


def test_a_1_11_file_accepts_a_number_and_a_quoted_value():
    question_sets.validate(doc(contract_version="1.11",
                               expected_facts=["net revenue was 3.9 million", 'the top region is "EMEA"']))


def test_an_older_file_with_prose_facts_still_validates():
    question_sets.validate(doc(expected_facts=["the top region is EMEA"]))


def test_contract_version_other_than_1_11_is_refused_naming_the_key():
    with pytest.raises(question_sets.QuestionSetError, match=r"^contract_version: "):
        question_sets.validate(doc(contract_version="1.10"))


@pytest.mark.parametrize("fact", [
    "net revenue last quarter was 3.9 million",
    'the top region is "EMEA"',
    "the top region is EMEA",
    "Q3 was strong",
    "",
])
def test_the_backend_and_the_package_refuse_the_same_facts(fact):
    document = doc(contract_version="1.11", expected_facts=[fact])
    backend_refuses = False
    try:
        question_sets.validate(copy.deepcopy(document))
    except question_sets.QuestionSetError:
        backend_refuses = True
    package_refuses = False
    try:
        parse_question_set(copy.deepcopy(document))
    except PackageError:
        package_refuses = True
    assert backend_refuses == package_refuses
