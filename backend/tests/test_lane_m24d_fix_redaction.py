"""(the pre-walk review's P1 1.3): Mark applied and Retest read a fix through the view's one
redaction, as the recommendations list and the artifact do. A caller who doesn't own the run can't mark a redacted
question's fix applied or start its retest. 's rig (test_wi_m3_22_5_view_redaction): q1
cites an asset the viewer can't read, q2 one they can. Synthetic only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_redaction as redaction
from backend.tests._g1e_fakes import ADMIN, MEMBER, RUN_A, g1e  # noqa: F401
from backend.tests.test_wi_m3_22_5_view_redaction import (
    SECRET,
    complete_fix_observations,
    redaction_rec,
    rig,  # noqa: F401
)

FIX_TEXT = "ALTER TABLE syn_secret_fix COMMENT 'the redacted fix'"


@pytest.fixture(autouse=True)
def _both_repeats(rig):  # noqa: F811
    complete_fix_observations(rig)


def _secret_fix(rig) -> str:  # noqa: F811
    from backend.tests._g1e_m2_fixtures import insert_recommendation

    return insert_recommendation(rig.warehouse, RUN_A, lever="comment", action="extend_comment",
                                 target_ref=f"table:{SECRET}", category="vague_context", owner_role="source_owner",
                                 owner_ref="owners", question_ids=["q1"], content=FIX_TEXT)


def test_m24d_mark_applied_refuses_before_recording_a_hidden_fix(rig):  # noqa: F811
    rec = _secret_fix(rig)
    response = rig.post(f"/recommendations/{rec}/applied", headers=MEMBER)
    assert response.status_code == 403, response.text
    assert FIX_TEXT not in response.text and SECRET not in response.text
    assert response.json()["detail"] == redaction.WITHHELD_ARTIFACT
    assert not rig.warehouse.rows("fix_applications")


@pytest.mark.parametrize("action", ["applied", "retest"])
@pytest.mark.parametrize("missing", ["detail", "member"])
def test_unproven_visibility_cannot_change_a_fix(rig, monkeypatch, action, missing):  # noqa: F811
    from backend.services import genie_one_eval_results as results

    rec = redaction_rec(rig, ["q2", "unknown"] if missing == "member" else ["q2"])
    if missing == "detail":
        monkeypatch.setattr(results, "run_detail", lambda *_: None)
    response = rig.post(f"/recommendations/{rec}/{action}", headers=MEMBER)
    assert response.status_code == 403, response.text
    assert response.json()["detail"] == redaction.WITHHELD_ARTIFACT
    assert not rig.warehouse.rows("fix_applications")


def test_m24d_mark_applied_shows_a_readable_questions_fix_whole(rig):  # noqa: F811
    rec = redaction_rec(rig, ["q2"])
    response = rig.post(f"/recommendations/{rec}/applied", headers=MEMBER)
    assert response.status_code == 200, response.text
    assert response.json()["proposed_content"] != redaction.WITHHELD_ARTIFACT


def test_m24d_a_redacted_questions_fix_cant_be_retested_by_a_caller_who_doesnt_own_it(rig):  # noqa: F811
    rec = _secret_fix(rig)
    for path, body in ((f"/recommendations/{rec}/retest", None), ("/recommendations/retest", {"recommendation_ids": [rec]})):
        response = rig.post(path, headers=MEMBER, **({} if body is None else {"json": body}))
        assert response.status_code == 403, response.text
        assert response.json()["detail"] == redaction.WITHHELD_ARTIFACT
        assert FIX_TEXT not in response.text


@pytest.mark.parametrize("surface", ["artifact", "applied", "retest", "batch", "list", "question"])
def test_wi_m3_22_5_question_without_observations_cannot_authorize_a_fix(rig, surface):  # noqa: F811
    rec = _secret_fix(rig)
    with rig.warehouse.db as db:
        db.execute("DELETE FROM observations WHERE question_id = 'q1'")
    assert any(q["question_id"] == "q1" for q in rig.warehouse.rows("questions"))
    if surface == "list":
        response = rig.get(f"/runs/{RUN_A}/recommendations", headers=MEMBER)
        assert response.status_code == 200
        assert rec in response.text and redaction.WITHHELD_ARTIFACT in response.text
    elif surface == "question":
        response = rig.get(f"/runs/{RUN_A}/questions/q1", headers=MEMBER)
        assert response.status_code == 200 and response.json()["recommendation_ids"] == []
    else:
        if surface == "artifact":
            response = rig.get(f"/recommendations/{rec}/artifact", headers=MEMBER)
        elif surface == "batch":
            response = rig.post("/recommendations/retest", json={"recommendation_ids": [rec]}, headers=MEMBER)
        else:
            response = rig.post(f"/recommendations/{rec}/{surface}", headers=MEMBER)
        assert response.status_code == 403
        assert response.json()["detail"] == redaction.WITHHELD_ARTIFACT
    assert not rig.warehouse.rows("fix_applications")
    assert FIX_TEXT not in response.text and SECRET not in response.text


def test_wi_m3_22_5_owner_can_still_read_and_record_legacy_fix_without_observations(rig):  # noqa: F811
    rec = _secret_fix(rig)
    with rig.warehouse.db as db:
        db.execute("DELETE FROM observations WHERE question_id = 'q1'")
    assert rig.get(f"/recommendations/{rec}/artifact", headers=ADMIN).text == FIX_TEXT
    assert rig.get(f"/runs/{RUN_A}/questions/q1", headers=ADMIN).json()["recommendation_ids"] == [rec]
    assert rig.post(f"/recommendations/{rec}/applied", headers=ADMIN).json()["proposed_content"] == FIX_TEXT
    assert rig.checks == []


@pytest.mark.parametrize("change", ["partial", "duplicate", "missing", "null", "malformed", "invalid_ref", "empty"])
def test_wi_m3_22_5_empty_citations_are_not_unavailable_citations(rig, change):  # noqa: F811
    rec = redaction_rec(rig, ["q2"])
    with rig.warehouse.db as db:
        if change == "partial":
            db.execute("DELETE FROM observations WHERE question_id = 'q2' AND repeat = 2")
        elif change == "duplicate":
            db.execute("UPDATE observations SET repeat = 1 WHERE question_id = 'q2'")
        else:
            citations = {"missing": {}, "null": {"citations": None}, "malformed": {"citations": [{}]},
                         "invalid_ref": {"citations": [{"kind": "agent", "ref": None}]}, "empty": {"citations": []}}
            doc = {"run_id": RUN_A, "question_id": "q2", "repeat": 2, "status": "completed", **citations[change]}
            db.execute("UPDATE observations SET observation = ? WHERE question_id = 'q2' AND repeat = 2",
                       (json.dumps(doc),))
    response = rig.get(f"/recommendations/{rec}/artifact", headers=MEMBER)
    assert response.status_code == (200 if change == "empty" else 403)
    question = rig.get(f"/runs/{RUN_A}/questions/q2", headers=MEMBER)
    assert question.json()["recommendation_ids"] == ([rec] if change == "empty" else [])


def test_wi_m3_22_5_question_links_require_visibility_of_every_member(rig):  # noqa: F811
    hidden = _secret_fix(rig)
    shared = redaction_rec(rig, ["q1", "q2"])
    readable = redaction_rec(rig, ["q2"])
    path = f"/runs/{RUN_A}/questions"
    assert rig.get(f"{path}/q2", headers=MEMBER).json()["recommendation_ids"] == [readable]
    assert rig.get(f"{path}/q1", headers=MEMBER).json()["recommendation_ids"] == []
    assert rig.get(f"{path}/q1", headers=ADMIN).json()["recommendation_ids"] == sorted([hidden, shared])


@pytest.mark.parametrize("crossed", ["question", "run", "repeat", "persona", "turn", "missing"])
def test_crossed_observation_never_proves_fix_visibility(rig, crossed):  # noqa: F811
    rec = _secret_fix(rig)
    with rig.warehouse.db as db:
        for row in rig.warehouse.rows("observations"):
            if row["question_id"] != "q2":
                continue
            # Even two complete, readable documents must belong to the rows that contain them.
            doc = json.loads(row["observation"]) | {"question_id": "q1"}
            doc.update({"question": {"question_id": "q2"}, "run": {"run_id": "other"},
                        "repeat": {"repeat": 3 - row["repeat"]}, "persona": {"persona": "sales"},
                        "turn": {"turn": 1}, "missing": {"question_id": None}}[crossed])
            db.execute("UPDATE observations SET observation = ? WHERE question_id = 'q1' AND repeat = ?",
                       (json.dumps(doc), row["repeat"]))
    assert rig.get(f"/recommendations/{rec}/artifact", headers=MEMBER).status_code == 403
    assert rig.get(f"/runs/{RUN_A}/questions/q1", headers=MEMBER).json()["recommendation_ids"] == []
    assert rig.post(f"/recommendations/{rec}/applied", headers=MEMBER).status_code == 403
    assert not rig.warehouse.rows("fix_applications")


def test_only_a_complete_readable_group_links_from_either_question(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(redaction, "viewer_can_read", lambda *_: True)
    shared = redaction_rec(rig, ["q1", "q2"])
    path = f"/runs/{RUN_A}/questions/"
    assert rig.get(f"/recommendations/{shared}/artifact", headers=MEMBER).status_code == 200
    for member in ("q1", "q2"):
        body = rig.get(path + member, headers=MEMBER).json()
        assert shared in body["recommendation_ids"]
        assert len(body["repeats"]) == 2
    rig.warehouse.db.execute("DELETE FROM observations WHERE question_id = 'q2' AND repeat = 2")
    assert shared not in rig.get(path + "q1", headers=MEMBER).json()["recommendation_ids"]


@pytest.mark.parametrize("persona", ["base", "sales", "only_sales"])
@pytest.mark.parametrize("change", ["none", "id", "document", "row", "missing", "ambiguous", "other_group"])
def test_wi_m3_22_5_fixes_follow_the_recorded_asking_group(rig, monkeypatch, persona, change):  # noqa: F811
    """A complete, readable repeat from another group proves nothing, even on a shared fix."""
    monkeypatch.setattr(redaction, "viewer_can_read", lambda *_: True)
    groups = [{"group_name": "General", "group_id": "101", "source": "chosen"},
              {"group_name": "Sales", "group_id": "102", "source": "persona"}]
    config = {"schema_version": 1, "eval_principal": "101", "eval_principal_name": "General",
              "asking_groups": groups, "persona_access": {"sales": {"role_group": "Sales"}}}
    only_sales = persona == "only_sales"
    if only_sales:
        persona = "sales"
        config.update(eval_principal="102", eval_principal_name="Sales", asking_groups=groups[1:])
    if change == "ambiguous":
        config["asking_groups"].append({**groups[int(persona == "sales")], "group_id": "103"})
    db = rig.warehouse.db
    db.execute("UPDATE runs SET eval_identity='group', config_json=? WHERE run_id=?", (json.dumps(config), RUN_A))
    db.execute("UPDATE questions SET persona=? WHERE question_id='q2'", (persona,))
    if only_sales:
        db.execute("UPDATE questions SET persona=? WHERE question_id='q1'", (persona,))
    for row in rig.warehouse.rows("observations"):
        qid, n = row["question_id"], row["repeat"]
        asker = persona if qid == "q2" or only_sales else "base"
        index = int(asker == "sales")
        name = groups[index]["group_name"]
        doc = json.loads(row["observation"]) | {"persona": asker, "identity": groups[index]["group_id"], "run_as": name}
        if qid == "q2" and n == 2:
            other = groups[1 - index]
            if change in ("id", "other_group"):
                doc["identity"] = other["group_id"]
            if change in ("document", "other_group"):
                doc["run_as"] = other["group_name"]
            if change == "row":
                name = other["group_name"]
            if change == "missing":
                del doc["identity"]
        db.execute("UPDATE observations SET observation=?, persona=?, run_as=? WHERE question_id=? AND repeat=?",
                   (json.dumps(doc), asker, name, qid, n))
    shared = redaction_rec(rig, ["q1", "q2"])
    single = redaction_rec(rig, ["q2"])
    for viewer in (MEMBER, ADMIN):
        listing = rig.get(f"/runs/{RUN_A}/recommendations", headers=viewer)
        assert listing.status_code == 200 and "group_pins" not in listing.text
        assert (shared in listing.text) == (change == "none")
        for qid in ("q1", "q2"):
            detail = rig.get(f"/runs/{RUN_A}/questions/{qid}", headers=viewer)
            assert detail.status_code == 200 and "group_pins" not in detail.text
            assert (shared in detail.json()["recommendation_ids"]) == (change == "none")
        prefix = f"/recommendations/{single}"
        artifact = rig.get(prefix + "/artifact", headers=viewer)
        applied = rig.post(prefix + "/applied", headers=viewer)
        if change == "none":
            assert artifact.status_code == applied.status_code == 200
            continue
        assert artifact.status_code == applied.status_code == 403
        assert rig.post(prefix + "/retest", headers=viewer).status_code == 403
        assert rig.post("/recommendations/retest", json={"recommendation_ids": [shared, single]},
                        headers=viewer).status_code == 403
        assert not rig.warehouse.rows("fix_applications") and not rig.ws.run_now_calls
