"""A recorded change is not every future proposal with the same category and target."""

import json

import pytest

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_m2_fixtures import insert_recommendation
from backend.tests.test_wi_ux2_19_api import (  # noqa: F401
    NOW,
    R1,
    R2,
    R3,
    V1,
    _applied,
    _retest_run,
    _state,
    _verification,
    day,
    fix,
    fx,
    g1e,
    run_row,
    target_run,
    ux,
)


@pytest.mark.parametrize("change", ["none", "baseline", "application", "member", "pin", "version", "origin_hidden",
                                    "before_hidden", "retest_hidden", "actual_version", "missing_version", "marked_origin"])
def test_alternate_baseline_preserves_only_the_authorized_exact_answer_impact(fx, change):  # noqa: F811
    from backend.services import genie_one_eval_redaction as redaction

    target_run(fx.warehouse, R1, finished=day(1))
    target_run(fx.warehouse, R2, finished=day(2))
    key = fix(fx.warehouse, R1, question_ids=("q1",))
    receipt = fx.post(f"/recommendations/{key}/applied", json={"before_run_id": R2}).json()["applied"]
    questions = ["q2" if change == "member" else "q1"]
    record = {"schema_version": 1, "recommendation_ids": [key], "question_ids": questions,
              "fixes": [{"recommendation_id": key, "question_ids": questions,
                         "before_run_id": R1 if change == "baseline" else R2,
                         "applied_at": day(2) if change == "application" else receipt["applied_at"]}],
              "target_version": "different" if change == "version" else V1, "must_never_break_ref": None}
    actual = {"actual_version": "other", "missing_version": None}.get(change, V1)
    run_row(fx.warehouse, R3, started=NOW, finished=NOW, version=actual, config={"schema_version": 1, "retest": record})
    _verification(fx, key, verified_at=NOW, retest=R3)
    fx.warehouse.db.execute("UPDATE verifications SET before_run_id = ?", (R2,))
    if change == "pin":
        fx.warehouse.db.execute("UPDATE fix_applications SET proposal_hash = ?", ("0" * 64,))
    if change == "marked_origin":
        fx.warehouse.db.execute("UPDATE runs SET publication_required_version=1 WHERE run_id=?", (R1,))
    hidden = {"origin_hidden": R1, "before_hidden": R2, "retest_hidden": R3}.get(change)
    fx.monkeypatch.setattr(redaction, "_owner_view", lambda _, run, viewer: (run != hidden, False))
    current = fx.get(f"/runs/{R2}/recommendations").json()
    assert not current.get("compared_fixes") and not current["groups"]
    response = fx.get(f"/runs/{R2}/recommendations?verification_run_id={R3}")
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["run_id"] == R2 and not data["groups"]
    if change != "none":
        assert not data.get("compared_fixes") and key not in response.text
        return
    compared, = data["compared_fixes"]
    assert compared["run_id"] == R1 and compared["recommendation_id"] == key
    assert compared["applied"] == receipt and compared["fix_state"] == "verified"
    assert compared["verification"]["before_run_id"] == R2
    assert compared["verification"]["retest_run_id"] == R3
    assert not (compared["verification"]["detail"] or {}).get("direct")


@pytest.mark.parametrize("change", ["baseline", "actual", "requested", "unrecorded", "empty", "missing_target"])
def test_wi_ux2_19_version_disagreement_is_not_a_verdict_even_on_the_originating_run(fx, change):  # noqa: F811
    target_run(fx.warehouse, R1, finished=day(1), version="another" if change == "baseline" else V1)
    key = fix(fx.warehouse, R1, question_ids=("q1",))
    _applied(fx, key)
    _retest_run(fx, R2, key, started=NOW)
    _verification(fx, key, verified_at=NOW)
    if change in ("actual", "unrecorded", "empty"):
        version = {"actual": "another", "unrecorded": None, "empty": " "}[change]
        fx.warehouse.db.execute("UPDATE runs SET question_set_version=? WHERE run_id=?", (version, R2))
    elif change in ("requested", "missing_target"):
        config = json.loads(store.run_row(load_settings(), R2)["config_json"])
        if change == "requested":
            config["retest"]["target_version"] = "another"
        else:
            del config["retest"]["target_version"]
        fx.warehouse.db.execute("UPDATE runs SET config_json=? WHERE run_id=?", (json.dumps(config), R2))
    for query in ("", f"?verification_run_id={R2}"):
        response = fx.get(f"/runs/{R1}/recommendations{query}")
        assert response.status_code == 200
        card = response.json()["groups"][0]["levers"][0]["recommendations"][0]
        assert card["fix_state"] == "applied" and card["verification"] is None
        assert "improved" not in response.text and not response.json().get("compared_fixes")
    assert fx.warehouse.rows("verifications")[0]["result"] == "verified"


def test_reopen_the_first_retest_after_reapplication_and_a_different_result(fx):  # noqa: F811
    target_run(fx.warehouse, R1, finished=day(1))
    key = fix(fx.warehouse)
    original = _applied(fx, key)
    _retest_run(fx, R2, key, started=NOW)
    _verification(fx, key, verified_at=NOW, retest=R2, result="regressed")
    first, = fx.warehouse.rows("fix_applications")
    fx.warehouse.insert("fix_applications", **{**first, "applied_at": "2099-01-15T00:00:00+00:00"})
    _retest_run(fx, R3, key, started="2099-02-01T00:00:00+00:00")
    _verification(fx, key, verified_at="2099-03-01T00:00:00+00:00", retest=R3)
    assert _state(fx, key)["fix_state"] == "verified"
    response = fx.get(f"/runs/{R1}/recommendations?verification_run_id={R2}")
    assert response.status_code == 200
    first = response.json()["groups"][0]["levers"][0]["recommendations"][0]
    assert first["fix_state"] == "regressed"
    assert first["applied"] == original
    assert first["verification"]["retest_run_id"] == R2


@pytest.mark.parametrize("change", ["member", "claim", "wording"])
def test_regraded_proposal_does_not_inherit_the_old_application(fx, change):  # noqa: F811
    target_run(fx.warehouse, R1, finished=day(1))
    link = {"question_id": "q1", "repeat": 1, "check_id": "rows_match", "grader_ref": "rows_match@1",
            "expectation_hash": "b" * 64, "evidence_hash": "c" * 64}
    prediction = {"schema_version": 1, "kind": "agent_calculation", "binding": "a" * 64, "links": [link]}
    effect = {"schema_version": 1, "question_ids": ["q1"], "prediction": prediction}
    key = insert_recommendation(fx.warehouse, R1, lever="auto_optimize_seeds", action="seed_benchmark",
                                category="wrong_query_in_agent", target_ref="agent:sales", owner_role="agent_author",
                                owner_ref="team", question_ids=["q1"], expected_effect_json=json.dumps(effect))
    _applied(fx, key)
    _retest_run(fx, R2, key, started=NOW)
    _verification(fx, key, verified_at=NOW, retest=R2)
    row = store.recommendation(load_settings(), key)
    old = results.recommendation_model(row, None)
    if change == "member":
        link["question_id"] = "q2"
        effect["question_ids"] = ["q2"]
        row["evidence_json"] = json.dumps({**json.loads(row["evidence_json"]), "question_ids": ["q2"]})
    elif change == "claim":
        link["expectation_hash"] = "e" * 64
    else:
        row["proposed_content"] += " Revised."
    new = results.recommendation_model({**row, "expected_effect_json": json.dumps(effect)}, None)
    assert old.recommendation_id == new.recommendation_id
    original, replacement = results.with_fix_state(load_settings(), [old, new])
    assert original.fix_state == "verified"
    assert replacement.fix_state == "proposed" and replacement.applied is None and replacement.verification is None
    assert "proposal_hash" not in original.model_dump_json()
