"""Wave C fix 6 (yield investigation cause 7): the key_value_in_question gate refused a top-N question's own limit when a
key cell held the same number ("the top 5 regions" over a key with a 5). The route's own LIMIT is an allowed literal,
as its filter values are. A number that is only a component of the route's date is still not exempt (review r1 P1-2,
test_wi_m3g_06_r1_*): the period part of this fix is not made."""

from __future__ import annotations

import json

import pytest

from genie_one_eval.generate import phrase as ph

from .test_wi_m3g_06_phrase import key, route

TOP_SQL = ("SELECT `region`, MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`demo`.`mv_revenue` "
           "WHERE `fiscal_quarter` IN ('2026-Q2') GROUP BY `region` ORDER BY `net_revenue` DESC LIMIT 5")
ROWS = [["Zephyria", "2026-Q2", 98765.43], ["Borealis", "2026-Q2", 5.0]]  # a key cell equal to the route's limit


def _gate(question: str, sql: str):
    return ph.gate_question(json.dumps({"question": question}), route(sql=sql),
                            key=key(rows_sample=[list(x) for x in ROWS], row_count=len(ROWS)), history=())


def test_wc6_the_routes_own_limit_is_not_a_key_value():
    question = "What are the top 5 regions by net revenue in 2026-Q2?"  # 5 is a key cell and the route's LIMIT
    assert _gate(question, TOP_SQL) == question


def test_wc6_a_number_the_route_does_not_limit_is_still_a_key_value():
    # control: no LIMIT in the route, so the same 5 is a key value and the gate refuses it
    with pytest.raises(ph.PhraseError) as e:
        _gate("What are the top 5 regions by net revenue in 2026-Q2?", TOP_SQL.replace(" LIMIT 5", ""))
    assert e.value.args[0] == "key_value_in_question"


def test_wc6_a_limit_exempts_only_its_own_number():
    # a key number that the limit doesn't state is still refused, beside the limit
    with pytest.raises(ph.PhraseError) as e:
        _gate("What are the top 5 regions over 98765.43 in revenue?", TOP_SQL)
    assert e.value.args[0] == "key_value_in_question"
