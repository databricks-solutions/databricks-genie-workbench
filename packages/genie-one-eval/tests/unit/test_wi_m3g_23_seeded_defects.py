"""Seeded-defect checks, offline (STAGE-0).

Each seed in ``seeded_defects.py`` replays Genie One's answers through ``targets/fake.py`` and reads a
metadata reader that holds the fault, then runs the real grade, diagnose and recommend modules. Synthetic
data only: no workspace, no MLflow, no model call.
"""

from __future__ import annotations

import sys
from dataclasses import replace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import seeded_defects as sd  # noqa: E402
from genie_one_eval.attribution.rules import NO_MISS, NotPlaced  # noqa: E402

IDS = [case.id for case in sd.CASES]


# --- 23.1: the catalog covers every category, and each seed names what it must ----------------------


def test_wi_m3g_23_1_every_m2_category_has_a_seed():
    assert sd.missing_seed_categories(sd.contract_categories()) == []


def test_wi_m3g_23_1_a_category_without_a_seed_fails():
    categories = [*sd.contract_categories(), {"id": "brand_new_category", "since": "M2"}]
    assert sd.missing_seed_categories(categories) == ["brand_new_category"]


def test_wi_m3g_23_1_each_seed_names_its_check_category_owner_asset_lever_and_tier():
    contract = sd.contract()
    tiers = {c["id"]: c["tier"] for c in contract["check_ids"] if "<" not in c["id"]}
    categories = {c["id"]: c for c in contract["categories"]}
    for case in sd.CASES:
        assert case.check_id in tiers, f"{case.id}: check {case.check_id} is not a contract check"
        assert case.tier == tiers[case.check_id], f"{case.id}: tier {case.tier} is not the check's tier"
        assert case.category in categories, f"{case.id}: category {case.category} is not a contract category"
        assert case.owner_role == categories[case.category]["owner_role"], f"{case.id}: owner role"
        kind, _, ref = case.asset.partition(":")
        assert kind in contract["ref_kinds"] and ref, f"{case.id}: asset {case.asset!r} is not <kind>:<ref>"
        assert case.lever in sd.LEVERS, f"{case.id}: lever {case.lever} is not a recommendation lever"
        assert case.fault.strip(), f"{case.id}: no fault written"


def test_wi_m3g_23_1_deferred_categories_are_named_milestone_three_categories():
    contract_ids = {c["id"]: c for c in sd.contract_categories()}
    for category_id, why in sd.DEFERRED.items():
        assert category_id in contract_ids, f"{category_id} is deferred but not a contract category"
        assert contract_ids[category_id]["since"] == "M3", f"{category_id} is deferred but is not an M3 category"
        assert why.strip(), f"{category_id}: a deferral needs its reason"


# --- 23.2: a replayed seeded answer gets the catalog's diagnosis and lever, through the real modules -


def test_wrong_quarter_seed_supplies_the_reference_right_control():
    case = next(c for c in sd.CASES if c.id == "wrong_query_in_agent")
    assert "quarter = 'Q3'" in case.question.reference_sql
    assert "quarter = 'Q2'" in case.wrong.sql
    run = sd.run_case(case, faulted=True, answer="wrong")
    picks = [s.evidence.get("pick") for s in run.scores
             if s.check_id == "reference_wrong" and s.repeat == 1]
    assert picks == ["reference_right"]


def test_replay_includes_actual_outputs_even_for_a_right_answer():
    case = next(c for c in sd.CASES if c.id == "hidden_from_identity")
    run = sd.run_case(case, faulted=True, answer="right")
    assert sd.shown_outcome(case, run) == "not_triggered"
    assert [o.question_id for o in run.observations] == [case.question.id]
    assert run.diagnoses == (run.diagnosis,) and run.unplaced == {}
    assert [(r.lever, r.expected_effect.question_ids) for r in run.proposals] == [("access", [case.question.id])]
    assert not run.errors and not run.refusals
    clean = sd.run_case(case, faulted=False, answer="right")
    assert clean.unplaced == {case.question.id: NO_MISS} and not clean.proposals


@pytest.mark.parametrize("case", sd.CASES, ids=IDS)
def test_wi_m3g_23_2_seeded_answers_get_the_catalog_diagnosis_and_lever(case):
    run = sd.run_case(case, faulted=True, answer="wrong")
    assert not run.answer_right and not run.errors and not run.refusals
    repeat = 0 if case.check_id == "persona_outcome" else 1
    assert [(s.question_id, s.outcome) for s in run.scores if s.check_id == case.check_id and s.repeat == repeat] == [
        (case.question.id, "fail")]
    assert isinstance(run.diagnosis, sd.Diagnosis), f"{case.id}: no diagnosis placed ({run.diagnosis!r})"
    assert run.diagnosis.category == case.category, f"{case.id}: category {run.diagnosis.category}"
    assert run.diagnosis.owner_role == case.owner_role, f"{case.id}: owner {run.diagnosis.owner_role}"
    assert run.diagnosis.asset_ref == case.asset, f"{case.id}: asset {run.diagnosis.asset_ref}"
    if case.id in sd.seeded_contract()["review_only"]:
        assert run.lever is None and not run.proposals
    else:
        assert run.lever == case.lever, f"{case.id}: lever {run.lever}"
        proposal, = run.proposals
        assert proposal.target_ref == case.asset
        assert proposal.expected_effect.question_ids == proposal.evidence.question_ids == [case.question.id]
        if case.check_id == "persona_outcome":
            role, = [s for s in run.scores if s.check_id == case.check_id]
            assert (role.persona, role.reason, role.evidence["unreadable"]) == ("restricted", "access_leak", [sd.OUTSIDE_TABLE])
            assert proposal.action == "revoke_access" and proposal.owner_role == "source_owner"
            assert run.observations[0].run_as in proposal.proposed_content
    assert sd.shown_outcome(case, run) == "caught"


@pytest.mark.parametrize("key", sd.seeded_contract()["review_only"])
def test_wi_m3g_23_review_only_needs_the_real_failure_right_owner_and_no_artifact(key):
    case = next(c for c in sd.CASES if c.id == key)
    run = sd.run_case(case, faulted=True, answer="wrong")
    other = sd.run_case(sd._STALE, faulted=True, answer="wrong")
    assert sd.shown_outcome(case, run) == "caught"
    assert sd.shown_outcome(case, replace(run, diagnosis=NotPlaced(NO_MISS))) == "missed"
    failed, = [s for s in run.scores if s.check_id == case.check_id and s.repeat == 1]
    rest = [s for s in run.scores if s is not failed]
    for change in ({"question_id": "other"}, {"repeat": 0}, {"outcome": "pass"}, {"persona": "another"},
                   {"run_id": "other"}, {"reason": "another_reason"}, {"evidence": {}}, {"grader_kind": "ai"},
                   {"turn": 1}, {"trace_id": "another"}):
        crossed = replace(run, scores=[*rest, failed.model_copy(update=change)])
        assert sd.shown_outcome(case, crossed) != "caught"
    for change in ({"owner_role": "platform_admin"}, {"category": "stale_context"}, {"asset_ref": None}):
        wrong = run.diagnosis.model_copy(update=change)
        assert sd.shown_outcome(case, replace(run, diagnosis=wrong, diagnoses=(wrong,))) == "misattributed"
    clean = sd.run_case(case, faulted=False, answer="right")
    for change in ({"proposals": other.proposals}, {"lever": case.lever}, {"errors": ("build failed",)},
                   {"refusals": (failed,)}, {"observations": clean.observations}, {"scores": rest},
                   {"scores": [*run.scores, failed]}):
        assert sd.shown_outcome(case, replace(run, **change)) != "caught"


def test_wi_m3g_23_1_the_offline_catalog_is_the_contract_s_seed_by_seed():
    """Package/seeded_defects.yaml is the catalog; the offline runner's cases agree with it field by field,
    and its deferred categories are the contract's."""
    seeds = {s["id"]: s for s in sd.seeded_contract()["seeds"]}
    assert set(sd.seeded_contract()["review_only"]) == {
        "unsupported_claim", "unsupported_claim_text", "conflicting_definitions"}
    assert set(seeds) == {c.id for c in sd.CASES}
    for case in sd.CASES:
        seed = seeds[case.id]
        assert (seed["category"], seed["check_id"], seed["owner_role"], seed["lever"], seed["tier"]) == (
            case.category, case.check_id, case.owner_role, case.lever, case.tier), case.id
        assert seed["asset_kind"] == case.asset.partition(":")[0], case.id
    assert set(sd.seeded_contract()["deferred"]) == set(sd.DEFERRED)


def test_wi_m3g_23_2_the_deprecated_seed_is_caught_by_its_tag_and_by_nothing_else():
    """Lane Q12 (AC-WI-M3G-24.2's deprecated-cited seed, offline): the deprecation tag decides it. The same wrong
    answer on the untagged fixture fails no deprecated_cited and isn't the deprecated asset's stale context."""
    case = next(c for c in sd.CASES if c.check_id == "deprecated_cited")
    faulted = sd.run_case(case, faulted=True, answer="wrong")
    assert [s.outcome for s in faulted.scores if s.check_id == "deprecated_cited" and s.repeat == 1] == ["fail"]
    untagged = sd.run_case(case, faulted=False, answer="wrong")
    assert [s.outcome for s in untagged.scores if s.check_id == "deprecated_cited" and s.repeat == 1] == ["pass"]
    assert sd.shown_outcome(case, untagged) != "caught"


# --- 23.3: the clean fixture gets no seeded category ------------------------------------------------


def test_wi_m3g_23_3_the_clean_fixture_gets_no_seeded_category():
    seeded = sd.seeded_categories()
    placed = {}
    for case in sd.CASES:
        run = sd.run_case(case, faulted=False, answer="right")
        if isinstance(run.diagnosis, sd.Diagnosis):
            placed[case.id] = run.diagnosis.category
    hits = {case_id: cat for case_id, cat in placed.items() if cat in seeded}
    assert hits == {}, f"the clean fixture got seeded categories: {hits}"


# --- 23.4: a right replayed answer is not_triggered, never caught or missed ------------------------


@pytest.mark.parametrize("case", sd.CASES, ids=IDS)
def test_wi_m3g_23_4_a_right_replayed_answer_is_not_triggered(case):
    run = sd.run_case(case, faulted=True, answer="right")
    assert run.answer_right, f"{case.id}: the replayed right answer doesn't pass its answer checks"
    assert sd.outcome(case, run) == "not_triggered"


@pytest.mark.parametrize(
    ("answer_right", "diagnosis", "expected"),
    [
        (True, NotPlaced(NO_MISS), "not_triggered"),
        (True, "caught", "not_triggered"),
        (False, NotPlaced(NO_MISS), "missed"),
        (False, "caught", "caught"),
        (False, "other", "misattributed"),
    ],
)
def test_wi_m3g_23_4_outcome_rule_never_counts_a_right_answer(answer_right, diagnosis, expected):
    case = sd.CASES[0]
    if diagnosis == "caught":
        diagnosis = sd.expected_diagnosis(case)
    elif diagnosis == "other":
        diagnosis = sd.expected_diagnosis(case).model_copy(update={"category": "unsupported_claim"})
    run = sd.Run(case=case, faulted=True, answer="right" if answer_right else "wrong", scores=[],
                 diagnosis=diagnosis, lever=case.lever if diagnosis != NotPlaced(NO_MISS) else None,
                 answer_right=answer_right)
    assert sd.outcome(case, run) == expected


@pytest.mark.parametrize("case", [c for c in sd.CASES if c.tier == "ai"], ids=lambda c: c.id)
def test_wi_m3g_23_4_an_ai_tier_miss_is_report_only_until_calibrated(case):
    run = sd.run_case(case, faulted=True, answer="wrong")
    assert sd.shown_outcome(case, run) == "caught", f"{case.id}: the AI seed's miss isn't shown as caught"
    assert sd.outcome(case, run) == "report_only"
    assert sd.outcome(case, run, calibrated=True) == "caught"


# --- 23.5: the plant runner -------------------------------------------------------------------------


def test_wi_m3g_23_5_every_plant_names_a_wi_m3g_23_test_that_exists():
    import plants_wi_m3g_23 as plants

    assert len(plants.PLANTS) >= 10
    for plant in plants.PLANTS:
        file, _, node = plant.test.partition("::")
        name = node.split("[")[0]
        assert "wi_m3g_23" in name, f"{plant.name}: {plant.test} isn't a wi_m3g_23 test"
        assert f"def {name}(" in (sd.PKG / file).read_text(), f"{plant.name}: {name} isn't defined in {file}"
