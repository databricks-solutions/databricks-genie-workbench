"""Lane L2, question_set 1.11.

The checkable-fact predicate lives in the contracts layer (contracts/checkable.py); scorers/facts.py reads the same
number and quote grammar, so the rule that refuses a fact and the rule that grades it are one rule. A file that declares
contract_version "1.11" must name a number or a double-quoted value in every expected fact. A file without it keeps
loading as it did, and so does every stored version.
"""

from __future__ import annotations

import copy

import pytest

from genie_one_eval.contracts import checkable
from genie_one_eval.contracts.question_set import QuestionSetError, load_question_set, parse_question_set
from genie_one_eval.scorers import exact, facts

BASE = {
    "schema_version": 1,
    "scope": "finance-revenue",
    "kind": "target",
    "questions": [{"id": "q1", "question": "What was net revenue last quarter?"}],
}


def doc(**overrides) -> dict:
    out = copy.deepcopy(BASE)
    question = out["questions"][0]
    for key, value in overrides.items():
        if key in ("expected_facts", "expected_answer", "provenance"):
            question[key] = value
        else:
            out[key] = value
    return out


# --- one rule, shared -----------------------------------------------------------------------

def test_the_scorer_reads_the_contracts_number_and_quote_grammar():
    assert exact.NUMBER is checkable.NUMBER
    assert facts._QUOTED is checkable.QUOTED


@pytest.mark.parametrize("fact", [
    "net revenue last quarter was 3.9 million",
    "gross margin was 42%",
    'the top region is "EMEA"',
    "the top region is EMEA",
    "Revenue rose 3.9M $ in Q3",
    "Q3 was strong",
    "a strong quarter",
    "",
    "   ",
])
def test_the_predicate_is_exactly_what_facts_match_can_check(fact):
    numbers, strings = facts.expected_values(fact)
    assert checkable.checkable_fact(fact) == bool(numbers or strings)


# --- expected_answer and provenance ---------------------------------------------------------

def test_expected_answer_is_text_kept_on_the_question_and_never_graded():
    qs = parse_question_set(doc(expected_answer="Net revenue was about 3.9 million dollars."))
    question = qs.questions[0]
    assert question.expected_answer == "Net revenue was about 3.9 million dollars."
    # lane N (CD2d): kept on the run's record for display, in expectations_json; graded only through its facts.
    assert question.expectations()["expected_answer"] == "Net revenue was about 3.9 million dollars."
    # Absent, it stays out of the record (null-when-absent reads as absent: no digest or record moves for an old set).
    assert "expected_answer" not in parse_question_set(doc()).questions[0].expectations()


def test_provenance_origin_chat_loads():
    qs = parse_question_set(doc(provenance={"schema_version": 1, "origin": "chat", "source": None}))
    assert qs.questions[0].provenance.origin == "chat"


def test_provenance_origin_outside_the_list_is_refused_naming_the_field():
    with pytest.raises(QuestionSetError) as exc:
        parse_question_set(doc(provenance={"schema_version": 1, "origin": "typed", "source": None}))
    assert exc.value.path == "questions[0].provenance.origin"


# --- the fact rule, for a file that declares 1.11 -------------------------------------------

def test_a_1_11_file_refuses_a_fact_facts_match_cannot_check_naming_the_field():
    with pytest.raises(QuestionSetError) as exc:
        parse_question_set(doc(contract_version="1.11", expected_facts=["the top region is EMEA"]))
    assert exc.value.path == "questions[0].expected_facts[0]"
    assert "number or a double-quoted value" in exc.value.problem


def test_a_1_11_file_names_the_first_uncheckable_fact_by_index():
    document = doc(contract_version="1.11", expected_facts=["net revenue was 3.9 million", "EMEA led"])
    with pytest.raises(QuestionSetError) as exc:
        parse_question_set(document)
    assert exc.value.path == "questions[0].expected_facts[1]"


def test_a_1_11_file_accepts_a_number_and_a_quoted_value():
    qs = parse_question_set(doc(contract_version="1.11",
                                expected_facts=["net revenue was 3.9 million", 'the top region is "EMEA"']))
    assert qs.contract_version == "1.11"


def test_an_older_file_with_prose_facts_still_loads():
    qs = parse_question_set(doc(expected_facts=["the top region is EMEA"]))
    assert qs.contract_version is None
    assert qs.questions[0].expected_facts == ["the top region is EMEA"]


def test_only_1_11_is_declared_so_another_version_is_refused_naming_the_key():
    with pytest.raises(QuestionSetError) as exc:
        parse_question_set(doc(contract_version="1.10"))
    assert exc.value.path == "contract_version"


def test_load_question_set_applies_the_same_rule_to_yaml_bytes():
    yaml_bytes = b"""schema_version: 1
scope: finance-revenue
kind: target
contract_version: "1.11"
questions:
  - id: q1
    question: What was net revenue?
    expected_facts: ["the top region is EMEA"]
"""
    with pytest.raises(QuestionSetError) as exc:
        load_question_set(yaml_bytes)
    assert exc.value.path == "questions[0].expected_facts[0]"
