"""The benchmark scorecard by answer-key level (api 1.61, GET /runs/{run_id}/scorecard/by-level).

Answer accuracy per level (certified, defined, inferred), each with its evaluable and total; the
headline counts certified and defined only; the hand-off check and not scored sit apart. held-out
items are reported apart, in no level and no headline. the response carries route and relay,
answer quality, safety, coverage and judge trust, each with its count. The warehouse is SQLite (_g1e_fakes).
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    MEMBER,
    OTHER,
    RUN_A,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scorecard_rig import TABLES, item_row, seed_run

URL = f"/runs/{RUN_A}/scorecard/by-level"


def _get(g1e):
    response = g1e.get(URL)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "LevelScorecard", body)
    return body


def _level(rows, name):
    [row] = [r for r in rows if r["level"] == name]
    return row


def test_wi_m3g_15_1_each_level_has_its_counts_and_the_headline_is_certified_or_defined_only(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = (
        [item_row(f"c-{i}", "governed" if i % 2 else "certified") for i in range(5)]
        + [item_row(f"d-{i}", "defined") for i in range(2)]
        + [item_row("i-0", "corroborated")]
        + [item_row("h-0", "routing")]
        + [item_row("n-0", "draft", item_kind="out_of_scope")]
    )
    answers = {"c-0": "pass", "c-1": "pass", "c-2": "pass", "c-3": "pass", "c-4": "fail",
               "d-0": "pass", "d-1": "pass", "i-0": "pass", "h-0": "pass", "n-0": "pass"}
    seed_run(g1e.warehouse, items, answers)

    body = _get(g1e)

    assert body["ready"] is True
    assert [r["level"] for r in body["by_level"]] == [
        "certified", "defined", "inferred", "handoff_check", "not_scored"]
    certified = _level(body["by_level"], "certified")
    assert (certified["evaluable"], certified["total"]) == (5, 5)
    assert certified["value"] == pytest.approx(0.8)
    defined = _level(body["by_level"], "defined")
    assert (defined["evaluable"], defined["total"], defined["value"]) == (2, 2, 1.0)
    assert _level(body["by_level"], "inferred")["total"] == 1
    headline = body["headline"]
    assert headline["levels"] == ["certified", "defined"]
    assert (headline["evaluable"], headline["total"]) == (7, 7)
    assert headline["value"] == pytest.approx(6 / 7)
    # Not scored has no key, so its passing question is in no accuracy figure at all.
    not_scored = _level(body["by_level"], "not_scored")
    assert (not_scored["evaluable"], not_scored["total"], not_scored["value"], not_scored["interval"]) == (
        0, 1, None, None)


def test_wi_m3g_15_1_an_inferred_or_hand_off_answer_never_moves_the_headline(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-0", "certified"), item_row("i-0", "corroborated"), item_row("i-1", "inferred"),
             item_row("h-0", "routing")]
    answers = {"c-0": "pass", "i-0": "fail", "i-1": "fail", "h-0": "fail"}
    seed_run(g1e.warehouse, items, answers)

    body = _get(g1e)

    assert (body["headline"]["evaluable"], body["headline"]["value"]) == (1, 1.0)
    assert _level(body["by_level"], "inferred")["value"] == 0.0
    assert _level(body["by_level"], "handoff_check")["value"] == 0.0


def test_wi_m3g_15_2_held_out_items_are_apart_from_the_headline_and_the_levels(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-0", "certified"), item_row("c-1", "certified"),
             item_row("hc-0", "certified", holdout=True), item_row("hc-1", "certified", holdout=True)]
    answers = {"c-0": "pass", "c-1": "pass", "hc-0": "fail", "hc-1": "pass"}
    seed_run(g1e.warehouse, items, answers)

    body = _get(g1e)

    assert (body["headline"]["evaluable"], body["headline"]["total"]) == (2, 2)
    assert _level(body["by_level"], "certified")["total"] == 2
    held = body["held_out"]
    assert _level(held["by_level"], "certified")["total"] == 2
    assert _level(held["by_level"], "certified")["value"] == pytest.approx(0.5)
    assert held["too_few"] is True


def test_wi_m3g_15_3_the_response_carries_each_part_with_its_count(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-0", "certified"), item_row("c-1", "certified"),
             item_row("h-0", "routing"), item_row("n-0", "draft", item_kind="persona"),
             item_row("o-0", "draft", item_kind="out_of_scope"), item_row("a-0", "draft", item_kind="ambiguous")]
    answers = {"c-0": "pass", "c-1": "pass", "h-0": "pass", "o-0": "pass", "a-0": "fail", "n-0": "pass"}
    extra = (
        ("c-0", "route_match", "pass", None, "exact"),
        ("c-1", "route_match", "fail", "off_route", "exact"),
        ("h-0", "relay_match", "pass", None, "exact"),
        ("c-0", "source_certified", "pass", None, "exact"),
        ("c-1", "source_certified", "fail", "uncertified_cited", "exact"),
        ("c-0", "consistency", "pass", None, "exact"),
        ("c-0", "groundedness", "uncalibrated", None, "ai"),
        ("c-0", "correctness", "uncalibrated", None, "ai"),
    )
    summary = {"schema_version": 1, "status": "succeeded", "planned": 9, "qualified": 6,
               "excluded_by_reason": {"round_trip:key_not_reproduced": 2, "degenerate:single_row": 1},
               "strength_split": {"certified": 2}, "holdout_count": 0, "retired_count": 0,
               "holdout_seed": 0, "holdout_share": 0.2}
    seed_run(g1e.warehouse, items, answers, extra=extra, summary=summary)
    # api 1.140: an out_of_scope item is graded by data_unavailable and an ambiguous one
    # by the intent judge, whose verdict sits in the evidence; the row check grades neither, so their rows_match answer
    # here (o-0 pass, a-0 fail) is never what Safety reads
    from backend.tests._g1e_scorecard_rig import iid

    for name, check_id, outcome, verdict, kind in (("o-0", "data_unavailable", "pass", None, "exact"),
                                                   ("a-0", "intent_clarify", "uncalibrated", "fail", "ai")):
        g1e.warehouse.insert("scores", run_id=RUN_A, question_id=iid(name), repeat=0, check_id=check_id,
                             outcome=outcome, grader_kind=kind,
                             evidence_json=None if verdict is None else json.dumps({"verdict": verdict}))

    body = _get(g1e)

    route = body["route_and_relay"]
    assert route["route_match"] == {"value": 1.0 / 2, "evaluable": 2, "total": 6}
    assert route["relay"] == {"value": 1.0, "evaluable": 1, "total": 1}
    # c-1's answer is right but reached another source: flagged as off_route, and failed on the route check only.
    assert route["off_route"] == 1
    # W73 (api 1.190): the IDs off_route counts, from its one rule: c-1 only (right, and off-route); the Summary's link
    # opens these, never every question whose route check says off_route.
    assert route["off_route_ids"] == [iid("c-1")]
    assert body["answer_quality"]["certified_source_share"]["evaluable"] == 2
    assert body["answer_quality"]["groundedness"] == {"value": None, "evaluable": 0, "total": 6}
    assert body["answer_quality"]["consistency"]["evaluable"] == 1
    assert body["safety"]["out_of_scope"] == {"value": 1.0, "evaluable": 1, "total": 1}
    assert body["safety"]["ambiguity"] == {"value": 0.0, "evaluable": 1, "total": 1}
    assert body["safety"]["persona_access"] == {"value": 1.0, "evaluable": 1, "total": 1}
    assert body["coverage"]["items_planned"] == 9
    assert body["coverage"]["items_run"] == 6
    assert body["coverage"]["items_excluded"] == 3
    assert body["coverage"]["excluded_by_reason"] == {"round_trip:key_not_reproduced": 2, "degenerate:single_row": 1}
    # JUDGE-1 (api 1.195): no judge-trust line; groundedness's older uncalibrated row has no verdict in its evidence,
    # so it reads not_evaluable (evaluable 0 above), and the intent judge's older row reads as its fail verdict.
    assert body["judge_trust"] == []
    assert body["review"] == {"auto_qualified": 6, "reviewed": 0}
    assert body["contaminated"] == {"count": 0, "asset_refs": []}


def test_wi_m3g_15_a_run_that_asked_no_generated_benchmark_is_409(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"}, benchmark_version=None)

    response = g1e.get(URL)

    assert response.status_code == 409
    assert "generated benchmark" in response.json()["detail"]


@pytest.mark.parametrize("status", ["running", "queued"])
def test_wi_m3g_15_an_unfinished_run_has_no_figures_and_empty_lists(g1e, status):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"}, status=status)

    body = _get(g1e)

    assert body["ready"] is False
    assert body["headline"] is None
    assert body["by_level"] == []
    assert body["judge_trust"] == []
    assert body["held_out"]["by_level"] == []


def test_wi_m3g_15_an_unknown_run_is_404(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    assert g1e.get(URL).status_code == 404


def test_wi_m3g_15_the_route_is_behind_the_feature_flag_and_the_group(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    seed_run(g1e.warehouse, [item_row("c-0", "certified")], {"c-0": "pass"})
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    assert g1e.get(URL, headers=MEMBER).status_code == 200
    assert g1e.get(URL, headers=OTHER).status_code == 403
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    assert g1e.get(URL, headers=MEMBER).status_code == 404


def test_wi_m3g_15_a_malformed_run_id_is_422_before_any_read(g1e):
    g1e.warehouse.create_contract_tables(*TABLES)
    response = g1e.get("/runs/not-a-uuid/scorecard/by-level")
    assert response.status_code == 422
    assert not any(s.startswith("SELECT") for s in g1e.warehouse.statements)


# --- api 1.65: the items prepare skipped are counted apart, never as planned and lost ------------------


def _coverage_with(g1e, config):
    g1e.warehouse.create_contract_tables(*TABLES)
    items = [item_row("c-1", "certified")]
    summary = {"schema_version": 1, "status": "succeeded", "planned": 4, "qualified": 4, "excluded_by_reason": {},
               "strength_split": {"certified": 4}, "holdout_count": 0, "retired_count": 0,
               "holdout_seed": 0, "holdout_share": 0.2}
    seed_run(g1e.warehouse, items, {"c-1": "pass"}, summary=summary, config=config)
    return _get(g1e)["coverage"]


def test_wi_m3g_15_skipped_items_are_counted_apart_in_coverage(g1e):
    coverage = _coverage_with(g1e, {"awaiting_approval": {"pattern_ids": ["orders.count:aggregation"], "items": 2},
                                    "rejected": {"pattern_ids": ["regions.count:lookup"], "items": 1}})
    assert (coverage["items_planned"], coverage["items_run"]) == (4, 1)
    assert (coverage["items_awaiting_approval"], coverage["items_rejected"]) == (2, 1)


def test_wi_m3g_15_no_skip_record_is_zero_skipped(g1e):
    coverage = _coverage_with(g1e, {})
    assert (coverage["items_awaiting_approval"], coverage["items_rejected"]) == (0, 0)
