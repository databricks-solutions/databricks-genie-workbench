"""The Scope check's decisions D4, accepted and the mock approved
("The Scope check mock approved"). Scope 1.32.

- decision 1: a define-measures action's after-share is the forecast's own figure, computed by
  ``generate.scope.forecast_share`` over the same cells with the raised cells' strength set, never a second formula.
- decision 2: adding assets carries no dry-run figure: the gap comes from the thresholds.
- decision 3: the exact count of questions forecast Inferred (``forecast.inferred_questions``).
- decision 4: "Not asked yet" counts questions, one per planned cell, in ``forecast.not_built``.

Fakes only; the fixtures are synthetic names.
"""

from __future__ import annotations

import pytest
from genie_one_eval.contracts import scope as contract
from genie_one_eval.generate import scope as gscope
from genie_one_eval.generate import scope_check as sc

MV, T, AGENT = "main.demo.example_metric_view", "main.demo.example_table_01", "01f0abcdef"
ACTION_KEYS = {"action", "owner_role", "asset_ref", "grant", "questions", "raises_to", "strong_share_after"}


def asset(ref, kind="metric_view", status="ok", cert="certified"):
    return {"ref": ref, "kind": kind, "status": status, "certification": {"status": cert, "source": None}}


def cells(n, strength, ref, route_type, target=1):
    return [{"asset_ref": ref, "route_type": route_type, "forecast_strength": strength, "target_count": target}
            for _ in range(n)]


def resolution():
    return {"assets": [asset(MV), asset(T, kind="table", cert="none"), asset(AGENT, kind="genie_agent", cert="none")]}


def mixed_plan(table_strength="corroborated"):
    """4 certified metric-view questions (target 1), 3 table questions of target 2 on T (inferred), 4 hand-off cells."""
    return (cells(4, "governed", MV, "metric_view")
            + cells(3, table_strength, T, "table_sql", target=2)
            + cells(4, "routing", AGENT, "agent_handoff"))


def reason(check, code):
    return next((r for r in check["reasons"] if r["code"] == code), None)


# --- decision 1: the define-measures after-share is the forecast's own figure -----------------------
def test_wi_ux2_25_d4_1_the_define_measures_after_share_is_the_forecast_share_of_the_raised_plan():
    check = sc.scope_check(resolution(), mixed_plan())
    action = reason(check, "low_strong_share")["actions"][0]
    assert action["action"] == "add_measure_definition" and action["asset_ref"] == T
    # 4 certified of 14 target now; the table's 6 inferred targets read Defined once measured: 10 of 14.
    assert action["strong_share_after"] == pytest.approx(10 / 14)
    # The same figure the forecast gives for the plan with those cells defined: one function, no second formula.
    defined_plan = mixed_plan(table_strength="defined")
    assert action["strong_share_after"] == gscope.forecast_share(defined_plan)["value"]


def test_wi_ux2_25_d4_1_a_second_formula_on_question_counts_would_not_match_the_forecast():
    """Plant target: cells counted instead of their targets (3 questions, not 6 targets) gives (4 + 3) / 14."""
    action = reason(sc.scope_check(resolution(), mixed_plan()), "low_strong_share")["actions"][0]
    assert action["strong_share_after"] != pytest.approx((4 + 3) / 14)


def test_wi_ux2_25_d4_1_widen_and_request_access_have_no_after_share():
    check = sc.scope_check(resolution(), mixed_plan())
    widen = reason(check, "few_questions")["actions"]
    assert widen and all(a["strong_share_after"] is None for a in widen)


# --- decision 2: add-assets carries no dry-run figure -------------------------------------------------
def test_wi_ux2_25_d4_2_adding_assets_carries_the_shortfall_source_only_never_a_dry_run():
    check = sc.scope_check(resolution(), mixed_plan())
    widen = reason(check, "few_questions")["actions"][0]
    assert widen["action"] == "widen_scope" and widen["questions"] is None and widen["raises_to"] is None
    assert set(widen) == ACTION_KEYS  # no field that names what adding assets would reach
    assert check["forecast"]["questions"] == 11 and check["thresholds"]["questions"] == 25  # the gap is read from these


# --- decision 3: exact numbers -----------------------------------------------------------------------
def test_wi_ux2_25_d4_3_the_inferred_count_is_the_exact_number_of_questions_forecast_inferred():
    plan = cells(20, "corroborated", T, "table_sql") + cells(4, "governed", MV, "metric_view")
    forecast = sc.scope_check(resolution(), plan)["forecast"]
    assert forecast["questions"] == 24 and forecast["inferred_questions"] == 20


def test_wi_ux2_25_d4_3_no_plan_has_no_inferred_count_rather_than_zero():
    forecast = sc.scope_check(resolution(), None)["forecast"]
    assert forecast["inferred_questions"] is None


# --- decision 4: Not asked yet counts questions, not cells ---------------------------------------------
def test_wi_ux2_25_d4_4_not_asked_yet_counts_one_question_per_planned_cell_of_a_kind_not_built():
    plan = cells(25, "governed", MV, "metric_view") + cells(6, "draft", MV, "persona")
    check = sc.scope_check(resolution(), plan)
    assert check["forecast"]["not_built"] == 6
    assert reason(check, "kinds_not_built")["number"] == 6


def test_wi_ux2_25_d4_4_one_cell_with_a_target_of_three_is_one_question_not_asked_yet():
    plan = cells(25, "governed", MV, "metric_view") + cells(1, "draft", MV, "persona", target=3)
    assert sc.scope_check(resolution(), plan)["forecast"]["not_built"] == 1


def test_wi_ux2_25_d4_4_a_plan_with_every_kind_built_reads_not_asked_yet_as_zero():
    forecast = sc.scope_check(resolution(), cells(25, "governed", MV, "metric_view"))["forecast"]
    assert forecast["not_built"] == 0


# --- the contract's own model reads the output (scope 1.32) ------------------------------------------------------------
def test_wi_ux2_25_d4_the_check_validates_against_the_scope_1_32_contract():
    check = sc.scope_check(resolution(), mixed_plan())
    contract.ScopeCheck.model_validate(check)
