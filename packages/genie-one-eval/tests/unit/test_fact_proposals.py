"""Facts proposed from a Right answer (diagnosis plan §9 Phase 1, the root cause behind Task 5).

Deterministic, no model call: sentences of the answer's own prose that facts_match can check (contracts/checkable.py),
headline first, then explicit comparisons. Never a value the text doesn't state, never a table row, nothing from a
refusal, an offer or a self-correcting answer, at most four. The user confirms each; nothing is saved here.
"""

from __future__ import annotations

import pytest
from genie_one_eval.contracts.checkable import NUMBER, QUOTED, checkable_fact
from genie_one_eval.contracts.fact_proposals import MAX_PROPOSALS, propose_facts

NET_SALES = """## Q3 2026 net sales: $12,651,988, up 7.8% on last year

Net sales for last quarter (calendar Q3 2026, July–September) were **$12,651,988**. Over the same dates last year \
they were $11,736,571, so this is **+7.8%**.

| cy_net_sales | py_net_sales | pct_chg_net_sales |
|---|---|---|
| 12,651,988.22 | 11,736,571.150000125 | 0.077996977 |

**What this covers:** 7-Eleven MDP merchandise net sales for US reporting stores, same-store only.

**Things to check:**
- **Another definition may apply:** the workspace has several other "Net Sales" definitions. If you meant one of \
those, tell me which and I'll pull it.
- **Wider scope:** I can also run it for all stores (not just same-store), Canada, or Private Brand only."""


def _numbers(text):
    return {m.group(0).strip() for m in NUMBER.finditer(QUOTED.sub(" ", text))}


def test_the_net_sales_answer_proposes_the_headline_and_the_comparison():
    facts = propose_facts(NET_SALES)
    assert 2 <= len(facts) <= MAX_PROPOSALS
    assert "$12,651,988" in facts[0] and "Q3 2026" in facts[0]
    assert any("$11,736,571" in f and "7.8%" in f for f in facts)
    assert all(checkable_fact(f) for f in facts)


def test_no_value_is_proposed_that_the_answers_prose_does_not_state():
    facts = propose_facts(NET_SALES)
    prose = NET_SALES.replace("**", "")
    for fact in facts:
        assert fact in prose or fact.replace("**", "") in prose
    assert not any("12,651,988.22" in f or "0.077996977" in f for f in facts)  # table cells only


def test_offers_and_suggestions_are_never_proposed():
    facts = propose_facts(NET_SALES)
    assert not any("tell me which" in f or "I can also" in f for f in facts)


@pytest.mark.parametrize("answer", [
    "I can't share sales figures for that region.",
    "I couldn't find reopened tickets for June.",
    "Net sales grew strongly last quarter compared with the year before.",
    "",
    "Northeast net sales were $4.5M. Correction: they were $4.2M.",
    "Net sales were $4.2M — sorry, I mean $4.4M.",
])
def test_a_refusal_a_number_free_or_a_self_correcting_answer_proposes_nothing(answer):
    assert propose_facts(answer) == []


def test_a_quoted_exact_value_is_proposed():
    facts = propose_facts('The top region last quarter was "Northeast". Its share was 31%.')
    assert facts[0] == 'The top region last quarter was "Northeast".'
    assert "31%" in facts[1]


def test_at_most_four_and_each_adds_a_new_value():
    answer = " ".join(f"Store {n} sold {n * 100} units in March." for n in range(1, 9))
    facts = propose_facts(answer)
    assert len(facts) == MAX_PROPOSALS
    seen = [_numbers(f) for f in facts]
    assert all(seen[i] - set().union(*seen[:i]) for i in range(1, len(seen)))
