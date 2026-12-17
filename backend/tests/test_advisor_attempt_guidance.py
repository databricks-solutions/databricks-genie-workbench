"""Explain this answer pins an attempt, even when the published findings grade the question."""

import json
from uuid import uuid4

import pytest

from backend.services.genie_one_eval_chat.review_context import build_review_context
from backend.services.genie_one_eval_chat.review_reply import verify_advisor_reply
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401
from backend.tests.test_advisor_verification_and_models import (
    _flight_q1_detail,
    _flight_recommendations,
    _flight_run_detail,
)
from backend.tests.test_g1e_task3_review_read_model import (
    AGENT_CITED,
    CORRECTNESS,
    GROUNDEDNESS,
    TABLE_CITED_OK,
    _commit_warehouse_publication,
    _insert_obs,
    _insert_run,
    _obs_doc,
    _score,
)
from backend.tests.test_review_durable_reservations import PREFIX, _parse_sse
from backend.tests.test_review_runtime import TURN, VIEWER, wired  # noqa: F401


@pytest.fixture
def flight_turn(wired):  # noqa: F811
    wh = wired.wh
    wired.allowed.add(VIEWER["X-Forwarded-Email"])
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    config = {"schema_version": 1, "eval_principal": "eval-id", "eval_principal_name": "base-group"}
    wh.db.execute("UPDATE runs SET eval_identity='group', config_json=?", (json.dumps(config),))
    for qid, expectations in (
        ("q01", {"expected_answer": "71 operated flights", "expected_facts": ["71"],
                 "expected_sources": [{"kind": "agent", "ref": AGENT_CITED["ref"]}]}),
        ("q02", {}),
    ):
        wh.insert("questions", run_id=RUN_A, question_id=qid, kind="target", persona="base",
                  question=f"How many flights operated in week {qid[-1]}? PRIVATE_PROMPT",
                  expectations_json=json.dumps(expectations))
        obs = _obs_doc(RUN_A, qid, 1, persona="base", final_answer="PRIVATE_OBS 71 of 100 operated.",
                       citations=[TABLE_CITED_OK] if qid == "q01" else [])
        _insert_obs(wh, RUN_A, qid, 1, obs | {"run_as": "base-group"}, run_as="base-group")
    for repeat in (0, 1):
        wh.insert("scores", **_score("q01", "facts_match", "not_evaluable", reason="values_found", repeat=repeat))
        wh.insert("scores", **_score("q01", "citation_match", "fail", reason="expected_source_not_cited", repeat=repeat))
        for qid, check, rule in (("q01", "correctness", CORRECTNESS), ("q02", "groundedness", GROUNDEDNESS)):
            score = _score(qid, check, "fail", repeat=repeat, evidence={
                "schema_version": 1, "verdict": "fail", "prompt": rule.ref, "prompt_hash": rule.sha256,
            })
            wh.insert("scores", **(score | {"grader_kind": "ai", "grader_ref": rule.ref}))
    return wired, {
        "run_id": RUN_A, "publication_id": _commit_warehouse_publication(wh),
        "benchmark_id": None, "benchmark_version": None, "asker": "base",
        "focus_repeat_num": 1, "focus_turn_num": None, "focus_recommendation_id": None,
        "focus_retest_run_id": None, "turn_id": str(uuid4()), "session_id": None,
    }


@pytest.mark.parametrize("qid, codes, subject, destination", [
    ("q01", ["check_answer_difference", "compare_sources"], "source", "sources"),
    ("q02", ["add_expectation", "verify_claims"], "expected answer", "ground_truth"),
])
@pytest.mark.parametrize("intent, message, marker", [
    ("suggest_question_wording", "How would you ask this?", "Suggested wording"),
    ("ask_clarification", "What should I clarify?", "Clarifying question:"),
    ("explain_question_finding", "Why did this answer receive this check result?", "Question-level findings:"),
])
def test_ui_explain_this_answer_guidance(flight_turn, qid, codes, subject, destination, intent, message, marker):
    rig, body = flight_turn
    shown = rig.client.get(f"/api/genie-one-eval/runs/{RUN_A}/questions/{qid}", headers=VIEWER).json()
    assert [(r["code"], r["repeat"], r["turn"]) for r in shown["review_findings"]] == [
        (code, None, None) for code in codes
    ]
    rig.reply = {"intent": intent, "evidence_refs": [f"ev:question:{qid}"]}
    body.update(focus_question_id=qid, message=message)
    response = rig.client.post(TURN, headers=VIEWER, json=body)
    assert response.status_code == 200, response.text
    events = dict(_parse_sse(response.text))
    answer = events["message"]
    assert answer["verified"] and not answer["guide_citations"]
    text = answer["content"]
    assert subject in text.split(marker)[1]
    assert "answer verdict failed" not in text and "answer verdict passed" not in text
    findings = text.split("Question-level findings:")[1].split("What to check:")[0]
    assert "attempt 1" not in findings
    if qid == "q01":
        assert "difference from the saved expectation" in findings and "citation check failed" in findings
    else:
        assert "no saved expected answer" in findings and "supporting-claims" in findings
    [link] = answer["ui_elements"]
    assert (link["kind"], link["question_id"], link["repeat_num"], link["turn_num"]) == (destination, qid, 1, None)

    [request] = rig.sends
    packet = json.loads(json.loads(request.content)["input"][0]["content"][0]["text"])["evidence_packet"]
    selected = packet["focused_question"]
    assert not packet["review_items"] and not selected["review_reasons"] and selected["answer_verdict"] is None
    assert [(r["code"], r["repeat"], r["turn"]) for r in selected["question_level_reasons"]] == [
        (code, None, None) for code in codes
    ]
    session = rig.client.get(f"{PREFIX}/review/sessions/{events['session']['session_id']}", headers=VIEWER)
    assert session.json()["messages"][-1] == answer
    for hidden in ("PRIVATE_", "71 operated flights", "flights_schedule", "q02" if qid == "q01" else "q01"):
        assert hidden not in json.dumps(packet) and hidden not in response.text and hidden not in session.text


@pytest.mark.parametrize("extra", [
    {"next": "ground_truth"}, {"suggested_wording": "PRIVATE_ADVICE"}, {"evidence_refs": ["ev:question:q02"]},
])
def test_selected_question_does_not_authorize_other_advice_or_destinations(flight_turn, extra):
    rig, body = flight_turn
    rig.reply = {"intent": "suggest_question_wording", "evidence_refs": ["ev:question:q01"]} | extra
    body.update(focus_question_id="q01", message="How would you ask this?")
    response = rig.client.post(TURN, headers=VIEWER, json=body)
    answer = dict(_parse_sse(response.text))["message"]
    assert not answer["verified"] and "PRIVATE_ADVICE" not in response.text
    [link] = answer["ui_elements"]
    assert (link["label"], link["question_id"], link["repeat_num"]) == ("View evidence", "q01", 1)


@pytest.mark.parametrize("scope", ["both", "other_attempts_only"])
def test_only_selected_attempt_and_unscoped_question_findings_can_explain_it(scope):
    summary = _flight_run_detail().model_dump()
    summary["run"].update(repeats=2, eval_principal="flight-group")
    summary["questions"] = [{"question_id": "q_flight_y1"}, {"question_id": "q_flight_y2"}]
    detail = _flight_q1_detail().model_dump()
    detail["turns"] = [{"turn": 2, "repeats": [{"repeat": 2, "status": "completed"}]}]
    reason = {"asker_ref": "base", "direction": "investigate"}
    detail["review_findings"] = [
        dict(reason, code="check_definition", repeat=1, turn=2),
        dict(reason, code="check_calculation", repeat=2, turn=1),
        dict(reason, code="review_failed_check", turn=1),
    ]
    if scope == "both":
        detail["review_findings"].extend([
            dict(reason, code="verify_claims", repeat=2, turn=2),
            dict(reason, code="compare_sources"),
        ])
    packet = build_review_context(
        run_id=detail["run_id"], publication_id=detail["publication"]["publication_id"], asker="base",
        focus_question_id=detail["question_id"], focus_repeat_num=2, focus_turn_num=2, focus_recommendation_id=None,
        read_run_summary=lambda _: summary, read_recommendations_with_review=lambda _: _flight_recommendations(),
        read_question_detail=lambda *_: detail, guide_manifest=None,
    )
    focus = packet.prompt_payload["focused_question"]
    assert focus["answer_verdict"] is None
    assert all(code not in json.dumps(focus) for code in ("check_definition", "check_calculation", "review_failed_check"))
    reply = verify_advisor_reply(
        raw_text=json.dumps({"intent": "explain_question_finding", "evidence_refs": [focus["handle"]]}),
        turn_id="selected", packet=packet, retrieved_guide_ids=[],
    )
    if scope == "other_attempts_only":
        assert not reply.verified and "missing_question_finding" in reply.failure_reasons
        return
    assert reply.verified
    attempt, question = reply.message["content"].split("Question-level findings:")
    assert "supporting-claims" in attempt and "(attempt 2) (turn 2)" in attempt
    assert "citation check failed" in question and "(attempt 2)" not in question
    [link] = reply.message["ui_elements"]
    assert (link["kind"], link["repeat_num"], link["turn_num"]) == ("sources", 2, 2)
