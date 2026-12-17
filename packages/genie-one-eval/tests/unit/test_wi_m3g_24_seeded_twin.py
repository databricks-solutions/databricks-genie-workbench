"""WI-M3G-24 offline (package/seeded_defects.yaml twin): the twin's plant-and-reset statements and the checker,
before the twin's grants. The script only prints statements a person runs; the checker scores a run's evidence. Both
are tested here on synthetic plans and evidence: no workspace is called. Every name below is made up."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
SEEDED = ROOT / "tests" / "e2e" / "g1e" / "seeded"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"seeded_{name}", SEEDED / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


plant = _load("plant")
check = _load("check")

CATALOG = "syn_twin_catalog"
PLAN = {"seeds": {
    "vague_context": {"target": "twin_air_gold.flights", "comment": "Flights by leg, one row per leg.", "question_ids": ["q-v"]},
    "deprecated_cited": {"target": "twin_air_gold.fares", "question_ids": ["q-d"]},
    "stale_context": {"target": "twin_air_gold.routes", "question_ids": ["q-s"]},
}}


# --- the plant and reset statements ---------------------------------------------------------------


def test_wi_m3g_24_plant_and_reset_name_only_the_twin_schemas_and_never_grant():
    for mode in ("plant", "reset"):
        statements = plant.statements(PLAN, CATALOG, mode)
        assert statements
        for sql in statements:
            assert f"`{CATALOG}`.`twin_" in sql, sql
            assert not any(word in sql.upper() for word in ("GRANT", "REVOKE", "CATALOG ")), sql


def test_wi_m3g_24_each_plantable_seed_has_its_plant_and_its_reset():
    planted = " ".join(plant.statements(PLAN, CATALOG, "plant"))
    reset = " ".join(plant.statements(PLAN, CATALOG, "reset"))
    assert "COMMENT ON TABLE" in planted and "IS NULL" in planted
    assert "'system.certification_status' = 'deprecated'" in planted
    assert "routes_stale" in planted
    assert "'Flights by leg, one row per leg.'" in reset  # the comment as it was comes back
    assert "UNSET TAGS ('system.certification_status')" in reset
    assert "DROP TABLE IF EXISTS" in reset and "routes_stale" in reset


def test_wi_m3g_24_the_same_plan_prints_the_same_statements():
    assert plant.statements(PLAN, CATALOG, "plant") == plant.statements(json.loads(json.dumps(PLAN)), CATALOG, "plant")


@pytest.mark.parametrize("seeds, problem", [
    ({"hidden_from_identity": {"target": "twin_air_gold.flights", "question_ids": ["q"]}}, "not plantable"),
    ({"wrong_agent": {"target": "twin_air_gold.flights", "question_ids": ["q"]}}, "not plantable"),
    ({"no_such_seed": {"target": "twin_air_gold.flights", "question_ids": ["q"]}}, "no seed"),
    ({"deprecated_cited": {"target": "sales.flights", "question_ids": ["q"]}}, "twin_"),
    ({"deprecated_cited": {"target": "twin_air_gold.flights; DROP TABLE x", "question_ids": ["q"]}}, "twin_"),
    ({"vague_context": {"target": "twin_air_gold.flights", "question_ids": ["q"]}}, "comment"),
])
def test_wi_m3g_24_a_plan_off_the_contract_is_refused_before_any_statement(seeds, problem):
    with pytest.raises(plant.PlanRefused) as err:
        plant.statements({"seeds": seeds}, CATALOG, "plant")
    assert problem in str(err.value)


def test_wi_m3g_24_a_catalog_name_off_the_identifier_rule_is_refused():
    with pytest.raises(plant.PlanRefused):
        plant.statements(PLAN, "bad catalog`", "plant")


def test_wi_m3g_24_a_comment_with_a_quote_is_escaped_in_the_reset():
    plan = {"seeds": {"vague_context": {**PLAN["seeds"]["vague_context"], "comment": "Leg's count"}}}
    (sql,) = plant.statements(plan, CATALOG, "reset")
    assert "'Leg\\'s count'" in sql


# --- the checker ----------------------------------------------------------------------------------


def _q(qid, right=False, category=None, owner=None, asset=None, lever=None):
    diagnosis = None if category is None else {"category": category, "owner_role": owner, "asset_ref": asset}
    return {"question_id": qid, "answer_right": right, "diagnosis": diagnosis, "lever": lever}


def _clean(version=4):
    return {"benchmark_version": version, "questions": [_q("q-v", True), _q("q-d", True), _q("q-s", True)]}


def _evidence(seeded_questions, **over):
    return {"frozen_version": 4, "generated_at": "2026-12-01T10:00:00Z", "seeded_at": "2026-12-02T10:00:00Z",
            "calibrated": [], "runs": {"control_before": _clean(), "seeded": {"benchmark_version": 4, "questions": seeded_questions},
                                       "control_after": _clean()}, **over}


CAUGHT = [
    _q("q-v", category="vague_context", owner="source_owner", asset=f"table:{CATALOG}.twin_air_gold.flights", lever="comment"),
    _q("q-d", category="stale_context", owner="source_owner", asset=f"table:{CATALOG}.twin_air_gold.fares", lever="comment"),
    _q("q-s", category="stale_context", owner="source_owner", asset=f"table:{CATALOG}.twin_air_gold.routes_stale", lever="comment"),
]


def test_wi_m3g_24_2_each_exact_seed_diagnosed_as_the_catalog_says_is_caught_and_the_ai_seed_only_reported():
    report = check.check(PLAN, CATALOG, _evidence(CAUGHT))
    assert report["refused"] is None
    assert report["seeds"] == {"deprecated_cited": "caught", "stale_context": "caught", "vague_context": "report_only"}
    assert report["passed"] is True


def test_wi_m3g_24_2_a_wrong_answer_with_no_diagnosis_is_missed_and_another_one_misattributed():
    questions = [CAUGHT[0], _q("q-d"), {**CAUGHT[2], "lever": "page"}]
    report = check.check(PLAN, CATALOG, _evidence(questions))
    assert report["seeds"]["deprecated_cited"] == "missed"
    assert report["seeds"]["stale_context"] == "misattributed"
    assert report["passed"] is False


def test_wi_m3g_24_2_a_right_answer_is_not_triggered():
    report = check.check(PLAN, CATALOG, _evidence([CAUGHT[0], _q("q-d", True), CAUGHT[2]]))
    assert report["seeds"]["deprecated_cited"] == "not_triggered"


def test_wi_m3g_24_5_an_ai_seed_counts_once_its_judge_is_calibrated():
    report = check.check(PLAN, CATALOG, _evidence(CAUGHT, calibrated=["context_sufficiency"]))
    assert report["seeds"]["vague_context"] == "caught"


def test_wi_m3g_24_1_a_benchmark_generated_after_the_seeds_or_another_version_is_refused():
    late = check.check(PLAN, CATALOG, _evidence(CAUGHT, generated_at="2026-12-03T10:00:00Z"))
    assert late["refused"] and late["seeds"] == {} and late["passed"] is False
    other = _evidence(CAUGHT)
    other["runs"]["seeded"]["benchmark_version"] = 5
    assert check.check(PLAN, CATALOG, other)["refused"]


def test_wi_m3g_24_3_a_seeded_category_on_a_control_run_fails_the_check():
    evidence = _evidence(CAUGHT)
    evidence["runs"]["control_after"]["questions"][0] = CAUGHT[0]
    report = check.check(PLAN, CATALOG, evidence)
    assert report["control"]["control_after"] == {"vague_context": 1}
    assert report["passed"] is False


def test_wi_m3g_24_4_the_report_holds_counts_only_never_a_name_a_value_or_an_answer():
    text = json.dumps(check.check(PLAN, CATALOG, _evidence(CAUGHT)))
    for name in (CATALOG, "twin_air_gold", "flights", "fares", "routes", "q-v", "Flights by leg"):
        assert name not in text, name
    counts = check.check(PLAN, CATALOG, _evidence(CAUGHT))["counts"]
    assert counts["by_category"]["stale_context"] == {"caught": 2}
    assert counts["by_tier"] == {"exact": {"caught": 2}, "ai": {"report_only": 1}}
