"""(the pre-walk review's P0 2.1; api 1.144): QuestionResult and QuestionDetail carry ``answer_outcome``, the
question's one answer verdict by rules/answer.py, so a question graded by expected facts or by the Correctness judge
alone (a Chat question saved Right) reads right or wrong as the headline counts it, never not evaluable. The list and
the detail read the same rows. The rig is test_g1e_saved_grade's. Synthetic data only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import MEMBER, RUN_A, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import rig  # noqa: F401 - rig is a fixture
from backend.tests.test_g1e_saved_grade import _run, saved  # noqa: F401 - saved is a fixture


def _outcomes(rig) -> dict[str, object]:
    detail = rig.get(f"/runs/{RUN_A}", headers=MEMBER)
    assert detail.status_code == 200, detail.text
    validate_against(contract("api/openapi.yaml"), "RunDetail", detail.json())
    return {q["question_id"]: q["answer_outcome"] for q in detail.json()["questions"]}


def _detail(rig, qid: str):
    one = rig.get(f"/runs/{RUN_A}/questions/{qid}", headers=MEMBER)
    assert one.status_code == 200, one.text
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", one.json())
    return one.json()["answer_outcome"]


def test_m24d_a_chat_question_saved_right_and_a_facts_question_read_their_verdict_never_not_evaluable(rig, saved):
    # q-right: a Chat question saved Right (expected answer, the Correctness judge alone); q-wrong: expected facts,
    # values found, so the judge decides; q-plain: an expected answer the judge fails.
    _run(rig, verdicts={"q-right": "pass", "q-wrong": "pass", "q-plain": "fail"})
    assert _outcomes(rig) == {"q-right": "pass", "q-wrong": "pass", "q-plain": "fail"}
    assert [_detail(rig, q) for q in ("q-right", "q-wrong", "q-plain")] == ["pass", "pass", "fail"]


def test_m24d_a_facts_match_fail_is_wrong(rig, saved):
    _run(rig, verdicts={"q-wrong": "fail"})
    assert _outcomes(rig) == {"q-wrong": "fail"}
    assert _detail(rig, "q-wrong") == "fail"


def test_m24d_a_question_with_nothing_to_check_has_no_answer_outcome(rig, saved):
    _run(rig, verdicts={"q-right": "pass"})
    rig.warehouse.insert("questions", run_id=RUN_A, question_id="q-none", kind="target", question="Question q-none?",
                         expectations_json=json.dumps({"schema_version": 1}))
    assert _outcomes(rig)["q-none"] is None
    assert _detail(rig, "q-none") is None
