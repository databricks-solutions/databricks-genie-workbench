""": the inventory's Facts cell holds the figures the answer's own text states, never digits
pulled from its source links' targets, an asset's ID or a word. Synthetic answers only."""

from __future__ import annotations

from backend.services import genie_one_eval_inventory as inventory
from backend.tests.test_wi_ux2_21_inventory import _view


def _facts(answer: str) -> list[str]:
    (fact,) = [line for line in inventory.observed_lines(_view(final_answer=answer)) if line.kind == "fact"]
    return fact.values


def test_q26g_facts_skip_the_numbers_inside_source_links_and_ids():
    answer = ("Data covers 2015 to 2025: 11 years [1](#source-8202378-46-58) and total yield was 5.7 "
              "([query](https://workspace.example.com/one/chat/threads/00000000000000000000000000000025?o=1234567890123456)). "
              "See g-3aeb9fe8f1173c01 and table t_920.")
    assert _facts(answer) == ["2015", "2025", "11", "5.7"]


def test_q26g_facts_keep_signed_and_grouped_figures_and_name_each_once():
    assert _facts("Revenue fell -3% to 5,686,950, then -3% again.") == ["-3%", "5,686,950"]
