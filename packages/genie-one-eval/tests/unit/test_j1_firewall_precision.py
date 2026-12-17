"""JR-1 P2-1 (recommendation 1.11, gate.precision): the gate's number rules, tightened both ways. A label ("Step 1") and a
bare year ("2024") over-refused; a rounded value ("about 3.9M" against 3912345) passed. Each rule has a case each way.

Synthetic questions and results only.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import firewall
from genie_one_eval.recommend.corpus import build_corpus, rounded_forms
from decimal import Decimal

RUN = "00000000-0000-4000-8000-0000000000c1"
T0 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)


def corpus(results=(), facts=()):
    """The run's corpus over one question with ``facts`` and one result whose cells are ``results``."""
    q = Question(id="q-1", question="A question about the figures?", expected_facts=list(facts))
    rows = [[v] for v in results]
    result = [QueryResult(item_id="i1", columns=[Column(name="v")], row_count=len(rows), rows_sample=rows,
                          rows_hash="h")] if rows else []
    obs = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                      polls=1, final_answer="", result=result)
    return build_corpus([q], [obs], {})


def refused(text, c, identifiers=()):
    return firewall.gate(text, c, lever="comment", owner_role="source_owner", identifiers=identifiers)


# (a) labels: a small number after a label word is a label, never a value

@pytest.mark.parametrize("text", ["Step 1: filter the orders.", "See row 3 for the detail.", "Item #2 is clear.",
                                  "Section 2 explains it."], ids=["step", "row", "hash", "section"])
def test_j1_p2_1_a_small_label_is_not_refused_for_a_corpus_value(text):
    assert refused(text, corpus(results=[1, 2, 3])) is None


def test_j1_p2_1_a_big_number_after_a_label_word_is_still_a_value():
    assert refused("Step 3912345 applies.", corpus(results=[3912345])) == firewall.CORPUS_NUMBER


def test_j1_p2_1_a_small_number_not_after_a_label_is_still_refused():
    assert refused("The count was 12.", corpus(results=[12])) == firewall.CORPUS_NUMBER


# (b) years: a bare year is a corpus value only as an expected fact's own value

def test_j1_p2_1_a_year_a_result_holds_does_not_refuse_a_label():
    assert refused("The 2024 policy applies.", corpus(results=[2024])) is None


def test_j1_p2_1_a_year_that_is_an_expected_facts_value_is_refused():
    assert refused("The 2024 policy applies.", corpus(facts=["Revenue in 2024 was 12"])) == firewall.CORPUS_NUMBER


def test_j1_p2_1_a_year_with_a_comma_is_a_number_not_a_year():
    assert refused("Sales were 2,024.", corpus(results=[2024])) == firewall.CORPUS_NUMBER


# (c) rounded values: a magnitude word reads the full value, and a corpus number rounds to 2 or 3 significant figures

@pytest.mark.parametrize("text", ["about 3.9M.", "about 3.9 million.", "about 3.91M.", "about 3,900,000."],
                         ids=["two_figures_m", "two_figures_million", "three_figures", "plain_rounded"])
def test_j1_p2_1_a_rounded_value_of_a_corpus_number_is_refused(text):
    assert refused(text, corpus(results=[3912345])) == firewall.CORPUS_NUMBER


def test_j1_p2_1_a_value_that_is_not_the_rounding_passes():
    assert refused("about 3.5M.", corpus(results=[3912345])) is None
    assert refused("about 1,250.", corpus(results=[1234])) is None  # 1234 rounds to 1200 and 1230, not 1250


def test_j1_p2_1_a_rounded_small_value_is_refused_at_a_thousand():
    assert refused("about 1,200 rows.", corpus(results=[1234])) == firewall.CORPUS_NUMBER


def test_j1_p2_1_a_number_below_a_thousand_has_no_rounded_forms():
    assert rounded_forms(Decimal(412)) == frozenset()
    assert Decimal("3900000") in rounded_forms(Decimal("3912345"))


# the list rule, and the identifiers, both as before

def test_j1_p2_1_a_list_is_read_as_its_own_numbers():
    assert refused("Values 1,2,3 are listed.", corpus(results=[2])) == firewall.CORPUS_NUMBER


def test_j1_p2_1_an_identifier_holding_digits_is_never_read_as_a_number():
    assert refused("Use main.sales.t2024 here.", corpus(results=[2024]), identifiers=("main.sales.t2024",)) is None
