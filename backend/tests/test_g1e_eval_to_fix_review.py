"""Existing warehouse records → question detail → the same review guidance in Chat."""

import json
from datetime import timedelta

import pytest
from genie_one_eval.rules.proposal import pair_hash, proposal_hash
from genie_one_eval.scorers.prompts import REFERENCE_WRONG

from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_chat import tools
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import (  # noqa: F401
    RUN_A,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import (
    insert_questions,
    insert_recommendation,
    insert_run,
    insert_score,
)
from backend.tests.test_cv2_turn_sources_and_errors import AGENT_CITED, _score
from backend.tests.test_fx3_verdict_detail import T0, _detail, _row


@pytest.mark.parametrize("pick,second,expected", [
    ("genie_one_correct", {}, "review_expectation"), ("both_right", {}, "clarify_question"),
    ("reference_right", {}, "investigate_answer"), (None, {}, "investigate_answer"),
    ("genie_one_correct", {"trace_id": "trace-1"}, "investigate_answer"),
    ("both_right", {"trace_id": "trace-1"}, "investigate_answer"),
    ("both_right", {"trace_status": "failed"}, "investigate_answer"),
    ("both_right", {"trace_status": None}, "investigate_answer"),
    ("both_right", {"trace_id": " "}, "investigate_answer"),
    ("both_right", {"status": "failed"}, "investigate_answer"),
    ("both_right", {"question_id": "other"}, "investigate_answer"),
    ("both_right", {"repeat": 1}, "investigate_answer"),
    ("both_right", {"turn": 1}, "investigate_answer"),
    ("both_right", {"persona": "other"}, "investigate_answer"),
])
def test_review_on_reloaded_checks_and_denied_view(g1e, monkeypatch, pick, second, expected):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    insert_questions(wh, RUN_A, ["q"])
    insert_score(wh, RUN_A, "q", "rows_match", "fail", reason="rows_differ")
    for repeat in (1, 2):
        doc = {"schema_version": 1, "run_id": RUN_A, "question_id": "q", "repeat": repeat, "status": "completed",
               "final_answer": "Net sales were $4.2M.", "citations": [AGENT_CITED],
               "trace_id": f"trace-{repeat}", "trace_status": "ok"}
        if repeat == 2:
            doc.update(second)
        wh.insert("observations", run_id=RUN_A, question_id="q", repeat=repeat, status="completed",
                  latency_ms=100, observation=json.dumps(doc), created_at="2026-12-11T10:00:00+00:00", persona="base")
        wh.insert("scores", **_score("q", "rows_match", "fail", repeat=repeat, reason="rows_differ"))
        if pick or repeat == 1:
            score = _score("q", "reference_wrong", "pass", repeat=repeat, evidence={
                "schema_version": 1, "pick": pick or "both_right", "prompt": REFERENCE_WRONG.ref,
                "prompt_hash": REFERENCE_WRONG.sha256,
                "rows_match": "rows_differ",
            })
            wh.insert("scores", **(score | {"grader_kind": "ai", "grader_ref": REFERENCE_WRONG.ref,
                                            "trace_id": doc["trace_id"]}))
    settings = load_settings()
    detail = results.question_detail(settings, RUN_A, "q")
    assert detail.review_step == expected
    assert detail.answer_outcome == "fail" and detail.recommendation_ids == []
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", json.loads(detail.model_dump_json()))
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (True, True))
    assert tools._question_detail(RUN_A, "q")["review_step"] == expected
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, False))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: False)
    hidden = redaction.Redactor(settings, RUN_A, None).question_detail(detail)
    assert hidden.redaction and "review_step" not in hidden.model_dump()
    assert "review_step" not in tools._question_detail(RUN_A, "q")


@pytest.mark.parametrize("changes", [
    {"action": "fix_reference"}, {"action": "new_unrecognized_action"},
    {"expected_effect_json": '{"schema_version":true,"question_ids":["q"]}'},
    {"expected_effect_json": '{"schema_version":1,"question_ids":["other"]}'},
    {"expected_effect_json": '{"schema_version":1,"question_ids":["q"],"review_only":true}'},
    {"expected_effect_json": '{"schema_version":2,"question_ids":["q"]}'},
    {"evidence_json": '{"schema_version":1,"category":"vague_context","items":[],"question_ids":[]}'},
    {"evidence_json": '{"schema_version":1,"category":"vague_context","items":[],"question_ids":["other"]}'},
])
def test_unrecognized_action_or_crossed_members_do_not_get_an_artifact_or_link(g1e, changes):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    insert_questions(wh, RUN_A, ["q", "other"])
    params = {"lever": "page", "action": "create_page", "category": "vague_context", "target_ref": "page:guide",
                  "owner_role": "curator", "owner_ref": "team", "question_ids": ["q"]}
    key = insert_recommendation(wh, RUN_A, **(params | changes))
    with pytest.raises(results.RowError):
        results.recommendation_artifact_with_questions(load_settings(), key)
    with pytest.raises(results.RowError):
        results.question_detail(load_settings(), RUN_A, "q")


def test_only_the_precommitted_check_name_reaches_the_authorized_reader(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    link = {"question_id": "q", "repeat": 1, "check_id": "rows_match", "grader_ref": "rows_match@1",
                "expectation_hash": "b" * 64, "evidence_hash": "c" * 64}
    prediction = {"schema_version": 1, "kind": "agent_calculation", "binding": "a" * 64, "links": [link]}
    effect = {"schema_version": 1, "question_ids": ["q"], "prediction": prediction}
    insert_recommendation(wh, RUN_A, lever="auto_optimize_seeds", action="seed_benchmark",
                          category="wrong_query_in_agent", target_ref="agent:sales",
                          owner_role="agent_author", owner_ref="team", question_ids=["q"],
                          expected_effect_json=json.dumps(effect))
    row, = wh.rows("recommendations")
    rec = results.recommendation_model(row, None)
    assert rec.expected_effect == {"schema_version": 1, "question_ids": ["q"], "check": "agent_calculation"}
    assert "evidence_hash" not in rec.model_dump_json()
    for bad in ([link | {"question_id": "other"}], [link, link], [link | {"check_id": "other"}]):
        changed = effect | {"prediction": prediction | {"links": bad}}
        with pytest.raises(results.RowError):
            results.recommendation_model(row | {"expected_effect_json": json.dumps(changed)}, None)
    citation = link | {"check_id": "citation_match", "requirement_hash": "e" * 64}
    incompatible = prediction | {"kind": "required_citation", "links": [citation]}
    with pytest.raises(results.RowError):
        results.recommendation_model(row | {"expected_effect_json": json.dumps(effect | {"prediction": incompatible})}, None)

    # The same authorized read feeds the run screen and Chat. RT-1 can be positive even
    # when the specific problem remains. A different baseline must drop only that proof.
    direct = {"schema_version": 1, "kind": "agent_calculation", "recovered": 0, "still_missing": 1,
              "excluded": 0, "reason": None}
    key = rec.recommendation_id
    applied = {"applied_at": T0 - timedelta(days=2), "applied_by": "sales", "before_run_id": RUN_A,
               "proposal_hash": proposal_hash(row)}
    proof = pair_hash(applied["proposal_hash"], applied["applied_at"], RUN_A, "r-retest", direct)
    pair = _row(json.dumps(_detail(direct=direct, pair_hash=proof))) | {
        "recommendation_id": key, "before_run_id": RUN_A, "retest_started_at": T0 - timedelta(days=1),
        "before_version": "v1", "actual_version": "v1",
    }
    for before in [RUN_A, "different"]:
        # An alternate comparison still has to start from the baseline the person chose.
        reads = ({key: applied | {"before_run_id": before}}, {key: pair | {"before_run_id": before}}, {})
        card, = results.with_fix_state(load_settings(), [rec], reads)
        assert card.fix_state == "verified"
        message = tools._fix(card, {})
        assert message["answer_impact"]["result"] == "verified"
        assert message.get("direct_check") == (direct if before == RUN_A else None)
        assert "evidence_hash" not in str(message)
        assert proof not in str(message)
    for conflict in ({"before_run_id": "different"}, {"before_version": None}, {"actual_version": "v2"}):
        card, = results.with_fix_state(load_settings(), [rec], ({key: applied}, {key: pair | conflict}, {}))
        assert card.fix_state == "applied" and card.verification is None
        assert not tools._fix(card, {}).get("answer_impact")
    for changed in [pair | {"retest_run_id": "substitute"}, pair | {"detail_json": json.dumps(_detail(direct=direct))}]:
        card, = results.with_fix_state(load_settings(), [rec], ({key: applied}, {key: changed}, {}))
        assert card.fix_state == "verified" and card.verification.detail.direct is None
