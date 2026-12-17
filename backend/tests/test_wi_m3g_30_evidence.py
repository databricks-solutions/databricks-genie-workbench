"""Enough evidence to score, and the scorecard's interval.

Each level shows its scored count and a 95% Wilson interval beside its accuracy. a
headline over fewer than evidence.min_headline scored Certified-or-Defined questions is indicative. a
held-out slice under evidence.min_held_out is too few, never a percentage. (contaminated): a question
prepare recorded in runs.config_json.contaminated is in no level, the headline or the held-out slice; the count and the
distinct asset refs are sent, and a malformed record refuses.
The floors are package/benchmark.yaml 1.27 evidence, the one home; the mirror below is held equal to it.
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    RUN_A,
    contract,
    g1e,
)
from backend.tests._g1e_scorecard_rig import TABLES, iid, item_row, seed_run

URL = f"/runs/{RUN_A}/scorecard/by-level"


def _level(rows, name):
    [row] = [r for r in rows if r["level"] == name]
    return row


@pytest.mark.parametrize("passed, evaluable, low, high", [
    (0, 10, 0.0, 0.2775),
    (10, 10, 0.7225, 1.0),
    (5, 10, 0.2366, 0.7634),
    (8, 10, 0.4902, 0.9433),
    (1, 1, 0.2065, 1.0),
    (0, 1, 0.0, 0.7935),
])
def test_wi_m3g_30_1_the_wilson_95_interval_hand_checked_cases(passed, evaluable, low, high):
    interval = scorecard.wilson_interval(passed, evaluable)
    assert interval.low == pytest.approx(low, abs=5e-4)
    assert interval.high == pytest.approx(high, abs=5e-4)


def test_wi_m3g_30_1_no_scored_question_has_no_interval():
    assert scorecard.wilson_interval(0, 0) is None


def test_wi_m3g_30_1_the_interval_is_the_one_the_contract_names():
    evidence = contract("package/benchmark.yaml")["evidence"]
    assert evidence["interval"] == {"method": "wilson", "confidence": 0.95}


def test_wi_m3g_30_1_each_level_carries_its_interval_beside_its_accuracy(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "certified") for i in range(10)]
    answers = {f"c-{i}": "pass" for i in range(8)} | {"c-8": "fail", "c-9": "fail"}
    seed_run(g1e.warehouse, items, answers)

    body = g1e.get(URL).json()

    certified = _level(body["by_level"], "certified")
    assert (certified["value"], certified["evaluable"]) == (0.8, 10)
    assert certified["interval"] == pytest.approx({"low": 0.4902, "high": 0.9433}, abs=5e-4)
    assert _level(body["by_level"], "defined")["interval"] is None  # nothing scored: no interval


def test_wi_m3g_30_2_indicative_below_twenty_scored_headline_questions(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "certified") for i in range(19)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(19)})

    headline = g1e.get(URL).json()["headline"]

    assert (headline["evaluable"], headline["indicative"]) == (19, True)


def test_wi_m3g_30_2_not_indicative_at_twenty_scored_headline_questions(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "defined") for i in range(20)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(20)})

    headline = g1e.get(URL).json()["headline"]

    assert (headline["evaluable"], headline["indicative"]) == (20, False)


def test_wi_m3g_30_2_unscored_questions_do_not_count_toward_the_floor(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "certified") for i in range(25)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(19)})

    headline = g1e.get(URL).json()["headline"]

    assert (headline["total"], headline["evaluable"], headline["indicative"]) == (25, 19, True)


@pytest.mark.parametrize("held, too_few", [(4, True), (5, False)])
def test_wi_m3g_30_3_held_out_under_five_is_too_few_and_never_a_percentage(g1e, held, too_few):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-0", "certified")] + [item_row(f"h-{i}", "certified", holdout=True) for i in range(held)]
    seed_run(g1e.warehouse, items, {f"h-{i}": "pass" for i in range(held)} | {"c-0": "pass"})

    body = g1e.get(URL).json()

    assert body["held_out"]["too_few"] is too_few


def _contaminated(*records):
    return {"contaminated": [{"question_id": iid(q), "asset_ref": ref} for q, ref in records]}


def test_wi_m3g_30_4_a_contaminated_question_is_scored_in_no_figure(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "certified") for i in range(20)] + [item_row("h-0", "certified", holdout=True)]
    answers = {f"c-{i}": "pass" for i in range(19)} | {"c-19": "fail", "h-0": "fail"}
    seed_run(g1e.warehouse, items, answers, config=_contaminated(("c-19", "main.s.t"), ("h-0", "main.s.u")))

    body = g1e.get(URL).json()

    certified = _level(body["by_level"], "certified")
    assert (certified["value"], certified["evaluable"], certified["total"]) == (1.0, 19, 19)
    assert (body["headline"]["evaluable"], body["headline"]["total"]) == (19, 19)
    assert all(r["evaluable"] == 0 for r in body["held_out"]["by_level"])
    assert body["held_out"]["too_few"] is True


def test_wi_m3g_30_4_contaminated_reports_its_count_and_its_distinct_sorted_asset_refs(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row(f"c-{i}", "certified") for i in range(4)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(4)},
             config=_contaminated(("c-0", "main.s.zeta"), ("c-1", "main.s.alpha"), ("c-2", "main.s.alpha")))

    assert g1e.get(URL).json()["contaminated"] == {"count": 3, "asset_refs": ["main.s.alpha", "main.s.zeta"]}


@pytest.mark.parametrize("record", [
    {"question_id": "c-0"},  # no asset_ref
    {"question_id": "c-0", "asset_ref": ""},
    {"question_id": 7, "asset_ref": "main.s.t"},
    "c-0",
])
def test_wi_m3g_30_4_a_malformed_contaminated_record_refuses_and_never_reads_as_none(g1e, record):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"}, config={"contaminated": [record]})

    response = g1e.get(URL)

    assert response.status_code == 502  # the scorecard's read refuses; no figure is sent
    assert "by_level" not in response.text and "contaminated" not in response.text


def test_wi_m3g_30_4_a_run_with_no_contaminated_record_sends_zero_and_no_assets(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"})

    assert g1e.get(URL).json()["contaminated"] == {"count": 0, "asset_refs": []}


def test_wi_m3g_30_floors_are_the_benchmark_yaml_evidence():
    evidence = contract("package/benchmark.yaml")["evidence"]
    assert scorecard.MIN_HEADLINE == evidence["min_headline"] == 20
    assert scorecard.MIN_HELD_OUT == evidence["min_held_out"] == 5
    assert scorecard.CONFIDENCE == evidence["interval"]["confidence"] == 0.95
