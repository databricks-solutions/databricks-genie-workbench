""", the app-backend half of the question-set validator
behind GET /question-sets accepts `rows_match` (package/question_set.yaml 1.1),
so a set the engine runs isn't listed as broken. ai-engineer's request
2026-10-30-ai-engineer-app-backend-rows-match-key.
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_question_sets as question_sets
from backend.tests._g1e_fakes import QS_DIR, contract, g1e  # noqa: F401 - g1e is a fixture


def _set(rows_match: str) -> str:
    return ("schema_version: 1\nscope: finance-revenue\nkind: target\nquestions:\n"
            f"  - id: q1\n    question: Top 5 regions?\n    rows_match: {rows_match}\n")


def test_wi_m1_22_validator_keys_are_the_contract_question_keys():
    schema = contract("package/question_set.yaml")["schema"]
    assert set(question_sets._QUESTION_KEYS) == set(
        schema["properties"]["questions"]["items"]["properties"])
    rows_match = schema["properties"]["questions"]["items"]["properties"]["rows_match"]
    assert set(question_sets._ROWS_MATCH_MODES) == set(rows_match["enum"])


@pytest.mark.parametrize("mode", ["projection", "exact"])
def test_wi_m1_22_rows_match_modes_load(mode):
    import yaml

    question_sets.validate(yaml.safe_load(_set(mode)))


@pytest.mark.parametrize("value", ["fuzzy", "EXACT", "1", "true", "[exact]"])
def test_wi_m1_22_another_rows_match_value_fails_naming_it(value):
    import yaml

    with pytest.raises(question_sets.QuestionSetError) as caught:
        question_sets.validate(yaml.safe_load(_set(value)))
    assert str(caught.value) == "questions[0].rows_match: must be projection or exact"


def test_wi_m1_22_a_set_using_rows_match_is_listed_as_valid(g1e):
    g1e.ws.files_content = {f"{QS_DIR}/finance.yaml": _set("exact").encode(),
                            f"{QS_DIR}/broken.yaml": _set("fuzzy").encode()}

    listed = {s["name"]: s for s in g1e.get("/question-sets").json()}

    assert listed["finance"]["error"] is None and listed["finance"]["question_count"] == 1
    assert listed["broken"]["error"] == "questions[0].rows_match: must be projection or exact"
