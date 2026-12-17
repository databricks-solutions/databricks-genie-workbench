"""Lane LV1 (the lead's sandbox read): a draft question is not checked (benchmark.yaml §1 key_strengths:
draft, "no key: the models' SQL didn't agree, or the item kind has none ... Counts in no Answer accuracy figure").

A keyed corroborated_sql candidate whose two models' SQL disagree is stored draft and qualified (its key checks are
not_run no_key), and its dataset record keeps models[0]'s SQL as reference_sql (GoldenRoute.sql), so grade's rows_match
decides it. Prepare writes each benchmark question with its stored item's level (run_keys.with_stored_item; uc 1.64
expectations_json.key_strength), so the one answer rule reads that level: a draft question's answer check is none, on
every reader (the backend's figures, its scorecard, the engine's report). Synthetic data only.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.rules.answer import FACTS_MATCH, NOT_CHECKED, ROWS_MATCH, answer_check, answer_status, answer_verdict
from genie_one_eval.run_keys import with_stored_item

SQL = "SELECT region, SUM(amount) AS amount FROM main.sales.orders GROUP BY region"


def _item(key_strength: str):
    return SimpleNamespace(golden_route=None, key_strength=key_strength, provenance=None, qualification=None,
                           pattern_id="orders.amount:by_region", holdout=False, review="auto_qualified",
                           item_kind="keyed", turns=None, expect="answer", correction=None)


def test_lv1_prepare_writes_a_benchmark_questions_level_on_its_expectations():
    asked = with_stored_item(Question(id="g-0123456789abcdef", question="Amount by region?", reference_sql=SQL),
                             _item("draft"))
    expectations = asked.expectations()
    assert expectations["key_strength"] == "draft" and expectations["reference_sql"] == SQL


@pytest.mark.parametrize("strength", ["draft"])
def test_lv1_a_question_with_no_key_is_not_checked_whatever_sql_it_carries(strength):
    expectations = {"reference_sql": SQL, "expected_facts": ["North 12"], "key_strength": strength}
    assert answer_check(expectations) is None
    assert answer_status(expectations, trusted=True) == NOT_CHECKED
    rows = [{"check_id": ROWS_MATCH, "outcome": "pass", "reason": None}]
    assert answer_verdict(answer_check(expectations), rows, trusted=True) is None


@pytest.mark.parametrize("strength", ["certified", "defined", "inferred", "governed", "trusted", "corroborated",
                                      "routing"])
def test_lv1_a_keyed_level_keeps_its_check(strength):
    assert answer_check({"reference_sql": SQL, "key_strength": strength}) == ROWS_MATCH


def test_lv1_a_curated_question_has_no_level_and_is_unchanged():
    assert answer_check({"reference_sql": SQL}) == ROWS_MATCH
    assert answer_check({"expected_facts": ["North 12"]}) == FACTS_MATCH
