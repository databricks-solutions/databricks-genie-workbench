"""Answer-key levels in the scorecard.

A scorecard's headline counts certified and defined, and inferred is its own figure. (Judge calibration
pairs use certified and defined items too; that half is the Judge's, slice 2 row 2.4, and isn't built here.)
The headline set is what the plant runner breaks (backend/tests/plants_wi_m3g_34_scorecard.py).
One level map: a stored strength reads through it (package/benchmark.yaml 1.19 key_strengths[].level), never
re-graded, so the old words and the levels both read the same way.
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    RUN_A,
    contract,
    g1e,
)
from backend.tests._g1e_scorecard_rig import TABLES, item_row, seed_run

URL = f"/runs/{RUN_A}/scorecard/by-level"


def test_wi_m3g_34_the_level_map_is_package_benchmark_yaml_s_levels():
    benchmark = contract("package/benchmark.yaml")
    strengths = benchmark["key_strengths"]
# benchmark.yaml names the two that aren't levels in §1b's not_levels; the contract's enum spells the first
    # handoff_check.
    not_levels = {"hand_off_check": "handoff_check", "not_scored": "not_scored"}
    for strength in strengths:
        expected = strength["level"] or not_levels[benchmark["not_levels"][strength["id"]]]
        assert scorecard.LEVEL_OF_STRENGTH[strength["id"]] == expected, strength["id"]
    assert set(scorecard.LEVEL_OF_STRENGTH) == {s["id"] for s in strengths}


@pytest.mark.parametrize("strength, level", [
    ("governed", "certified"), ("trusted", "certified"), ("certified", "certified"),
    ("defined", "defined"), ("corroborated", "inferred"), ("inferred", "inferred"),
    ("routing", "handoff_check"), ("draft", "not_scored"),
])
def test_wi_m3g_34_old_words_and_levels_read_through_the_one_map(strength, level):
    assert scorecard.LEVEL_OF_STRENGTH[strength] == level


def test_wi_m3g_34_3_the_headline_counts_certified_and_defined_and_inferred_is_its_own_figure(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-0", "certified"), item_row("d-0", "defined"), item_row("d-1", "governed"),
             item_row("i-0", "corroborated"), item_row("i-1", "inferred")]
    answers = {"c-0": "pass", "d-0": "pass", "d-1": "fail", "i-0": "pass", "i-1": "pass"}
    seed_run(g1e.warehouse, items, answers)

    response = g1e.get(URL)
    assert response.status_code == 200, response.text
    body = response.json()

    headline = body["headline"]
    assert headline["levels"] == ["certified", "defined"]
    assert (headline["evaluable"], headline["value"]) == (3, pytest.approx(2 / 3))
    inferred = next(r for r in body["by_level"] if r["level"] == "inferred")
    assert (inferred["evaluable"], inferred["value"]) == (2, 1.0)


def test_wi_m3g_34_3_a_draft_question_passing_is_in_no_figure(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified"), item_row("n-0", "draft")],
             {"c-0": "pass", "n-0": "pass"})

    body = g1e.get(URL).json()

    assert (body["headline"]["evaluable"], body["headline"]["total"]) == (1, 1)
    not_scored = next(r for r in body["by_level"] if r["level"] == "not_scored")
    assert (not_scored["evaluable"], not_scored["total"]) == (0, 1)


def test_wi_m3g_34_a_stored_strength_off_the_contract_is_502_without_its_text(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"})
    g1e.warehouse.db.execute("UPDATE benchmark_items SET key_strength = 'bogus-strength'")

    response = g1e.get(URL)

    assert response.status_code == 502
    assert "bogus-strength" not in response.text
