"""Contract tests: package/question_set.yaml@1.1.

The contract's valid and invalid examples are the mock target. qa's reading of
the first-error format ("<field path>: <reason>") is checked against the
contract's own error strings; the engine's QuestionSet is checked once
packages/genie-one-eval/src/genie_one_eval/contracts/question_set.py lands.
"""

from __future__ import annotations

import copy

import pytest

from ._contracts import G1E_SRC, assert_pin, errors, first_error, load_contract, validator

REL = "package/question_set.yaml"
QUESTION_SET_FILE = G1E_SRC / "contracts" / "question_set.py"

needs_engine = pytest.mark.skipif(
    not QUESTION_SET_FILE.exists(),
    reason="needs packages/genie-one-eval/src/genie_one_eval/contracts/question_set.py (WI-M1-04, F-015), not on the trunk yet",
)


@pytest.fixture(scope="module")
def contract() -> dict:
    return load_contract(REL)


@pytest.fixture(scope="module")
def v(contract):
    return validator(contract["schema"])


@pytest.fixture()
def valid(contract) -> dict:
    return copy.deepcopy(contract["examples"]["valid"])


def _invalid_cases():
    return load_contract(REL)["examples"]["invalid"]


def test_pins_question_set_v1(contract):
    assert_pin(REL, contract)
    assert contract["schema"]["properties"]["schema_version"]["enum"] == [1]


def test_rows_match_mode_is_optional_and_defaults_to_projection(contract, v, valid):
    """1.1: an optional per-question rows_match, projection or exact; a 1.0 question set
    (no field) is still valid."""
    question = contract["schema"]["properties"]["questions"]["items"]
    assert "rows_match" not in question.get("required", [])
    assert question["properties"]["rows_match"]["enum"] == ["projection", "exact"]
    assert question["properties"]["rows_match"]["default"] == "projection"
    doc = copy.deepcopy(valid)
    for q in doc["questions"]:
        q.pop("rows_match", None)
    assert errors(v, doc) == [], "a question set without rows_match (1.0 shape) is still valid"
    doc["questions"][0]["rows_match"] = "exact"
    assert errors(v, doc) == []
    doc["questions"][0]["rows_match"] = "loose"
    assert errors(v, doc), "an unknown rows_match mode is rejected"


def test_valid_example_validates(v, valid):
    assert errors(v, valid) == []


def test_minimal_set_validates(v):
    assert errors(v, {"schema_version": 1, "scope": "s", "kind": "must_never_break",
                      "questions": [{"id": "q1", "question": "Why?"}]}) == []


@pytest.mark.parametrize("case", _invalid_cases(), ids=lambda c: c["error"])
def test_invalid_examples_fail_with_the_contract_error(v, case):
    assert first_error(v, case["document"]) == case["error"]


# question_set 1.3: a scope may not contain __v and 8 hex characters once - is written as _. qa's own
# cases, beyond the contract's one example, so the rule is judged and not only its message.
SCOPE_VERSION_REASON = "scope: must not contain __v and 8 hex characters"
SCOPES_REFUSED = ["finance__v1a2b3c4d", "finance--v1a2b3c4d", "finance-_v1a2b3c4d", "finance_-v1a2b3c4d",
                  "finance___v1a2b3c4d", "a__vdeadbeef_tail", "x__v00000000"]
SCOPES_KEPT = ["finance_v1a2b3c4d", "finance-v1a2b3c4d", "finance__v1a2b3c", "finance__v1a2b3c4g",
               "finance__x1a2b3c4d", "v1a2b3c4d", "finance__vtail"]


@pytest.mark.parametrize("scope", SCOPES_REFUSED)
def test_scope_with_a_version_suffix_is_refused_by_the_rule(v, valid, scope):
    valid["scope"] = scope
    assert first_error(v, valid) == SCOPE_VERSION_REASON


@pytest.mark.parametrize("scope", SCOPES_KEPT)
def test_scope_without_a_version_suffix_is_kept(v, valid, scope):
    valid["scope"] = scope
    assert errors(v, valid) == []


@needs_engine
@pytest.mark.parametrize("scope", SCOPES_REFUSED + SCOPES_KEPT)
def test_engine_judges_the_scope_version_rule_as_the_schema_does(valid, scope):
    import yaml

    from genie_one_eval.contracts.question_set import QuestionSetError, load_question_set

    valid["scope"] = scope
    raw = yaml.safe_dump(valid, sort_keys=False)
    if scope in SCOPES_KEPT:
        assert load_question_set(raw).question_set.scope == scope
        return
    with pytest.raises(QuestionSetError) as exc:
        load_question_set(raw)
    assert str(exc.value) == SCOPE_VERSION_REASON


@pytest.mark.parametrize(
    "mutate,field",
    [
        (lambda d: d.update(scopes="x"), "scopes"),                                   # unknown top-level key
        (lambda d: d["questions"][0].update(expected_fact=["x"]), "questions[0].expected_fact"),  # typo
        (lambda d: d["questions"][0].update(id="has space"), "questions[0].id"),
        (lambda d: d["questions"][0].update(id="-leading-dash"), "questions[0].id"),
        (lambda d: d.update(scope="Finance"), "scope"),
        (lambda d: d.update(questions=[]), "questions"),
        (lambda d: d["questions"][0].update(question=""), "questions[0].question"),
        (lambda d: d["questions"][0]["expected_sources"].append({"kind": "web", "ref": "x"}),
         "questions[0].expected_sources[2].kind"),
        (lambda d: d["questions"][0]["expected_sources"][0].update(label="x"),
         "questions[0].expected_sources[0].label"),
        (lambda d: d["questions"][0].update(expected_route={"kind": "page", "ref": "x"}),
         "questions[0].expected_route.kind"),
        (lambda d: d["questions"][0].update(order_sensitive="no"), "questions[0].order_sensitive"),
        (lambda d: d.update(schema_version=2), "schema_version"),
        (lambda d: d.pop("kind"), "kind"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_rejects_and_names_the_field(v, valid, mutate, field):
    mutate(valid)
    err = first_error(v, valid)
    assert err is not None and err.split(":", 1)[0] == field, err


def test_ids_travel_in_the_user_agent_marker(contract):
    # The id goes into "q=<question_id>": the pattern keeps out ';', ')' and spaces.
    import re

    pattern = contract["schema"]["properties"]["questions"]["items"]["properties"]["id"]["pattern"]
    for bad in ["q;1", "q)1", "q 1", ""]:
        assert not re.fullmatch(pattern, bad), bad


# --- real modules ----------------------------------------------------------------

def _engine_question_set():
    from genie_one_eval.contracts.question_set import QuestionSet

    return QuestionSet


@needs_engine
def test_engine_accepts_the_valid_example(valid):
    from pydantic import TypeAdapter

    TypeAdapter(_engine_question_set()).validate_python(valid)


@needs_engine
@pytest.mark.parametrize("case", _invalid_cases(), ids=lambda c: c["error"])
def test_engine_rejects_invalid_examples_naming_the_field(case):
    from pydantic import TypeAdapter

    field = case["error"].split(":", 1)[0].rsplit(".", 1)[-1]  # "questions[0].id" -> "id"
    with pytest.raises(Exception) as exc:
        TypeAdapter(_engine_question_set()).validate_python(case["document"])
    assert field in str(exc.value), str(exc.value)


@needs_engine
def test_engine_rejects_unknown_keys(valid):
    from pydantic import TypeAdapter

    valid["questions"][0]["expected_fact"] = ["typo"]
    with pytest.raises(Exception) as exc:
        TypeAdapter(_engine_question_set()).validate_python(valid)
    assert "expected_fact" in str(exc.value)


@needs_engine
def test_engine_rejects_duplicate_ids(valid):
    # "Unique in the set" can't be said in JSON Schema; the engine must enforce it.
    from pydantic import TypeAdapter

    valid["questions"].append(dict(valid["questions"][0]))
    with pytest.raises(Exception):
        TypeAdapter(_engine_question_set()).validate_python(valid)
