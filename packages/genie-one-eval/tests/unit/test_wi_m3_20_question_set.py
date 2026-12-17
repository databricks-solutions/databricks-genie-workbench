"""The question-set loader reads question_set 1.7.

A set without the fields loads unchanged with each None; the loader's errors name the field
(``questions[<i>].personas.<id>.expect``, ``user_timezone``) and carry no value."""

import copy
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.benchmark import EXPECTS, KEY_STRENGTHS, REVIEWS, GoldenRoute, Provenance, Qualification
from genie_one_eval.contracts.persona import PERSONA_EXPECTS
from genie_one_eval.contracts.question_set import Question, QuestionSet, QuestionSetError, parse_question_set

PKG = Path(__file__).resolve().parents[4] / "contracts" / "package"
needs_contracts = pytest.mark.skipif(not (PKG / "question_set.yaml").is_file(),
                                     reason="contract files are not in this checkout")
M3A_QUESTION = ("domains", "personas", "memory_scenario")
M3G_QUESTION = ("golden_route", "key_strength", "provenance", "qualification", "pattern_id", "holdout", "review")
M3A_SET = ("owners", "personas_ref", "user_timezone")
BASE = {"schema_version": 1, "scope": "finance-revenue", "kind": "target",
        "questions": [{"id": "q1", "question": "What was net revenue last quarter?"}]}


def _contract():
    return load_yaml(PKG / "question_set.yaml")


def _fails(document):
    with pytest.raises(QuestionSetError) as err:
        parse_question_set(document)
    return err.value


@needs_contracts
def test_wi_m3_20_question_keys_are_the_contract_question_keys():
    schema = _contract()["schema"]
    assert set(QuestionSet.model_fields) == set(schema["properties"])
    assert {n for n, f in QuestionSet.model_fields.items() if f.is_required()} == set(schema["required"])
    item = schema["properties"]["questions"]["items"]
    assert set(Question.model_fields) == set(item["properties"])
    assert {n for n, f in Question.model_fields.items() if f.is_required()} == set(item["required"])
    persona = item["properties"]["personas"]["additionalProperties"]
    assert PERSONA_EXPECTS == tuple(persona["properties"]["expect"]["enum"])
    assert set(PERSONA_EXPECTS) <= set(EXPECTS)
    assert KEY_STRENGTHS == tuple(item["properties"]["key_strength"]["enum"])
    assert REVIEWS == tuple(item["properties"]["review"]["enum"])
    for name in ("personas", "memory_scenario"):  # closed, as the contract's additionalProperties: false
        with pytest.raises(QuestionSetError, match="unknown key"):
            doc = copy.deepcopy(BASE)
            doc["questions"][0][name] = {"exec": {"expect": "answer", "typo": 1}} if name == "personas" else \
                {"setup": ["a"], "probe": "b", "expected_recall": ["c"], "typo": 1}
            parse_question_set(doc)


@needs_contracts
def test_wi_m3_20_schema1_set_without_m3_fields_loads_with_each_null():
    qs = parse_question_set(_contract()["examples"]["valid"])
    assert all(getattr(qs, name) is None for name in M3A_SET)
    assert all(getattr(q, name) is None for q in qs.questions for name in M3A_QUESTION)
    # A run also stores domains and personas, the grade's and the matrix's inputs; a set without
    # them stores them as null. Every other key is what a run stored before 1.7.
    assert set(qs.questions[0].expectations()) == {"schema_version", "expected_facts", "reference_sql",
                                                   "order_sensitive", "rows_match", "expected_sources",
                                                   "expected_route", "key_terms", "domains", "personas"}


@needs_contracts
def test_wi_m3_20_valid_m3_example_loads_and_the_invalid_cases_still_fail():
    contract = _contract()
    qs = parse_question_set(contract["examples"]["valid_m3"])
    q = qs.questions[0]
    assert (qs.owners, qs.personas_ref, qs.user_timezone) == (["group:finance-curators"], "finance-revenue",
                                                              "America/New_York")
    assert q.domains == ["finance", "sales"]
    assert {k: v.expect for k, v in q.personas.items()} == {"exec": "answer", "analyst": "partial",
                                                            "outsider": "refusal"}
    assert q.personas["analyst"].outside_access == ["sales pipeline value"]
    assert q.personas["exec"].facts is None
    assert q.memory_scenario.expected_recall == ["EMEA", "net revenue"]
    for case in contract["examples"]["invalid"]:
        assert str(_fails(case["document"])) == case["error"]


@pytest.mark.parametrize("expect", ["Answer", "clarify", "no_data", "", None, 1])
def test_wi_m3_20_persona_expect_outside_the_list_fails_naming_expect(expect):
    doc = copy.deepcopy(BASE)
    doc["questions"].insert(0, {"id": "q0", "question": "x"})
    doc["questions"][1]["personas"] = {"exec": {"expect": "answer"}, "analyst": {"expect": expect}}
    err = _fails(doc)
    assert err.path == "questions[1].personas.analyst.expect"
    assert err.problem == "must be answer, partial or refusal"


def test_wi_m3_20_personas_ref_is_a_scope_and_a_persona_key_a_persona_id():
    # batch 3 review P2-5: personas_ref names a scope; a personas key, a persona_id (contracts/persona.py)
    err = _fails({**BASE, "personas_ref": "Finance Revenue"})
    assert (err.path, err.problem) == ("personas_ref", "must match ^[a-z0-9][a-z0-9_-]{0,63}$")
    doc = copy.deepcopy(BASE)
    doc["questions"][0]["personas"] = {"Exec Team": {"expect": "answer"}}
    err = _fails(doc)
    assert (err.path, err.problem) == ("questions[0].personas.Exec Team.[key]", "must match ^[a-z0-9][a-z0-9_-]{0,63}$")
    assert parse_question_set({**BASE, "personas_ref": "finance-revenue"}).personas_ref == "finance-revenue"


def test_wi_m3_20_persona_entry_without_expect_is_required_never_answer():
    doc = copy.deepcopy(BASE)
    doc["questions"][0]["personas"] = {"exec": {"facts": ["x"]}}
    err = _fails(doc)
    assert (err.path, err.problem) == ("questions[0].personas.exec.expect", "required")


@pytest.mark.parametrize("zone", ["Mars/Olympus", "EST+5", "america/new_york", "localtime", "", "  UTC", 5, None])
def test_wi_m3_20_user_timezone_not_an_iana_name_fails_naming_the_field(zone):
    doc = {**BASE, "user_timezone": zone}
    if zone is None:  # an explicit null is no zone: absent, as a set without the field
        assert parse_question_set(doc).user_timezone is None
        return
    err = _fails(doc)
    assert err.path == "user_timezone"
    for good in ("America/New_York", "UTC", "Europe/Berlin"):
        assert parse_question_set({**BASE, "user_timezone": good}).user_timezone == good


@pytest.mark.parametrize("change, path", [
    ({"user_timezone": "Secret/Zone-42"}, "user_timezone"),
    ({"questions": [{"id": "q1", "question": "x", "personas": {"exec": {"expect": "s3cret-expect"}}}]},
     "questions[0].personas.exec.expect"),
    ({"questions": [{"id": "q1", "question": "x", "key_strength": "s3cret-strength"}]}, "questions[0].key_strength"),
    ({"questions": [{"id": "q1", "question": "x", "pattern_id": "s3cret pattern"}]}, "questions[0].pattern_id"),
    ({"questions": [{"id": "q1", "question": "x", "memory_scenario": {"setup": [], "probe": "p",
                                                                         "expected_recall": ["s3cret"]}}]},
     "questions[0].memory_scenario.setup"),
])
def test_wi_m3_20_loader_errors_name_the_field_and_carry_no_value(change, path):
    err = _fails({**BASE, **change})
    assert err.path == path
    assert "s3cret" not in str(err) and "Secret" not in str(err)


@needs_contracts
def test_wi_m3_20_m3g_item_fields_absent_read_as_absent():
    # A schema 1 set without the fields loads unchanged; each reads as absent.
    for name in ("valid", "valid_m3"):
        qs = parse_question_set(_contract()["examples"][name])
        assert all(getattr(q, f) is None for q in qs.questions for f in M3G_QUESTION)
        assert all(not Question.model_fields[f].is_required() for f in M3G_QUESTION)


@needs_contracts
def test_wi_m3_20_m3g_item_fields_validate_as_benchmark_shapes():
    item = load_yaml(PKG / "benchmark.yaml")["examples"]["BenchmarkItem"]
    question = {"id": item["item_id"], "question": item["question"],
                **{f: item[f] for f in M3G_QUESTION}}
    q = parse_question_set({**BASE, "questions": [question]}).questions[0]
    assert isinstance(q.golden_route, GoldenRoute) and isinstance(q.provenance, Provenance)
    assert isinstance(q.qualification, Qualification)
    assert (q.key_strength, q.pattern_id, q.holdout, q.review) == ("governed", "revenue.net_revenue:comparison",
                                                                    False, "auto_qualified")
    # benchmark.yaml's closed shapes: an unknown key inside the route fails, naming it
    bad = copy.deepcopy(question)
    bad["golden_route"]["tier"] = "gold"
    err = _fails({**BASE, "questions": [bad]})
    assert (err.path, err.problem) == ("questions[0].golden_route.tier", "unknown key")
