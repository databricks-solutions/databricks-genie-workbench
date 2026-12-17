"""Task 5 regressions: Option B ground-truth capture & narrowing accidental requirements.

Verifies offline with FakeGrader (zero live LLM/workspace calls):
1. Saving vA with both expected_facts and expected_answer (operated count + incidental history)
   preserves Option B: correctness() sends BOTH expected_facts and expected_response to the grader.
2. Narrowing to vB by explicitly clearing expected_answer (None) while keeping concise expected_facts
   produces a clean MLflow record with NO stale expected_response, and correctness() sends ONLY
   expected_facts to FakeGrader.
3. Reopening vA never leaks vB's requirements (version isolation).
4. Qualitative expected answers (definitions without numbers/quotes) kept in expected_answer
   remain gradeable via expected_response.
5. Generated items with SQL keys, holdouts, and P/rules/answer.py policy remain untouched.
"""

from __future__ import annotations

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import ExpectedSource, ExpectedTool, Question
from genie_one_eval.rules.answer import answer_check
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.facts import correctness, facts_match
from genie_one_eval.datasets import mlflow_uc

RUN_A = "11111111-1111-4111-8111-111111111111"
RUN_B = "22222222-2222-4222-8222-222222222222"
AT = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)


def _obs(run_id: str, answer: str, qid: str = "q-flight-y1") -> Observation:
    return Observation(
        run_id=run_id,
        question_id=qid,
        repeat=1,
        identity="app",
        status="completed",
        asked_at=AT,
        polls=2,
        final_answer=answer,
        result=[],
    )


def _round_trip_question(q: Question, *, graded_by: str | None = None) -> tuple[dict, Question]:
    record = mlflow_uc.authored_record(q, origin="chat", graded_by=graded_by)
    fields = mlflow_uc.record_fields(record)
    reloaded = Question(
        id=fields["question_id"],
        question=fields["question"],
        expected_answer=fields["expected_answer"],
        expected_facts=list(fields["expected_facts"] or []),
        expected_sources=[ExpectedSource(**s) for s in fields["expected_sources"] or []],
        expected_tools=[ExpectedTool(**t) for t in fields["expected_tools"]] if fields.get("expected_tools") else None,
    )
    return record, reloaded


def test_va_keeps_prose_and_vb_carries_no_stale_expected_response_into_grader() -> None:
    """Save vA (operated count + incidental history) then vB (facts only, expected_answer=None).

    FakeGrader captures the exact fields sent to Correctness on each version.
    """
    prose_with_incidental = (
        "604 flights were operated in Year 1. "
        "Note: carrier code history changed in 2019 and terminal B reopened in March."
    )
    sources = [ExpectedSource(kind="table_or_metric_view", ref="main.flights.operations", name="operations")]
    tools = [ExpectedTool(kind="tool", name="flight_ops")]

    # vA: kept Right answer + concise fact (Option B sends both to Correctness)
    q_va = Question(
        id="q-flight-y1",
        question="How many flights were operated in Year 1?",
        expected_answer=prose_with_incidental,
        expected_facts=["604 flights operated"],
        expected_sources=sources,
        expected_tools=tools,
    )
    rec_va, loaded_va = _round_trip_question(q_va, graded_by="author@example.com")

    # vB: author chose "Use only these facts" -> explicit expected_answer=None, sources/tools retained
    q_vb = Question(
        id="q-flight-y1",
        question="How many flights were operated in Year 1?",
        expected_answer=None,
        expected_facts=["604 flights operated"],
        expected_sources=sources,
        expected_tools=tools,
    )
    rec_vb, loaded_vb = _round_trip_question(q_vb, graded_by=None)

    # Record-level assertions: vA preserves prose & graded_by; vB omits expected_response & graded_by
    assert rec_va["expectations"][mlflow_uc.EXPECTED_RESPONSE] == prose_with_incidental
    assert rec_va["expectations"]["expected_facts"] == ["604 flights operated"]
    assert rec_va["tags"].get("graded_by") == "author@example.com"

    assert mlflow_uc.EXPECTED_RESPONSE not in rec_vb["expectations"]
    assert rec_vb["expectations"]["expected_facts"] == ["604 flights operated"]
    assert "graded_by" not in rec_vb["tags"]
    assert loaded_vb.expected_sources == sources
    assert loaded_vb.expected_tools == tools

    # FakeGrader capture on vA vs vB for a concise answer without the incidental history
    concise_answer = "There were 604 flights operated in Year 1."

    grader_a = FakeGrader(answer=lambda _p, fields: Verdict(
        passed=("2019" in fields["answer"]) if "expected_response" in fields else True,
        rationale="checks expected_response when present",
    ))
    scores_a = correctness(loaded_va, [_obs(RUN_A, concise_answer)], SlotContext(run_id=RUN_A, llm_endpoint="ep", grader=grader_a))
    assert len(grader_a.calls) == 1
    _, fields_a, _ = grader_a.calls[0]
    assert fields_a["expected_facts"] == ["604 flights operated"]
    assert fields_a["expected_response"] == prose_with_incidental
    assert scores_a[0].outcome == "fail"

    grader_b = FakeGrader(answer=lambda _p, fields: Verdict(
        passed=("expected_response" not in fields and "604" in fields["answer"]),
        rationale="facts only",
    ))
    scores_b = correctness(loaded_vb, [_obs(RUN_B, concise_answer)], SlotContext(run_id=RUN_B, llm_endpoint="ep", grader=grader_b))
    assert len(grader_b.calls) == 1
    _, fields_b, _ = grader_b.calls[0]
    assert fields_b["expected_facts"] == ["604 flights operated"]
    assert "expected_response" not in fields_b
    assert scores_b[0].outcome == "pass"

    # Reopening vA never shows vB's requirements
    reloaded_va_fields = mlflow_uc.record_fields(rec_va)
    assert reloaded_va_fields["expected_answer"] == prose_with_incidental
    assert reloaded_va_fields["expected_facts"] == ["604 flights operated"]


def test_qualitative_expected_answer_stays_gradeable_without_facts() -> None:
    """Definitions without numbers/quoted values stay in expected_answer and grade via expected_response."""
    definition = "A completed flight is one that departed the origin gate and arrived at the scheduled destination."
    q = Question(
        id="q-def",
        question="How is a completed flight defined?",
        expected_answer=definition,
        expected_facts=[],
    )
    _, loaded = _round_trip_question(q)

    # Exact facts_match abstains cleanly; Correctness still evaluates expected_response
    fm = facts_match(loaded, [_obs(RUN_A, definition, qid="q-def")], SlotContext(run_id=RUN_A, llm_endpoint="ep", grader=FakeGrader()))
    assert fm[0].outcome == "not_evaluable"
    assert fm[0].reason == "no_expected_facts"

    grader = FakeGrader(answer=lambda _p, fields: Verdict(True, "matches definition"))
    scores = correctness(loaded, [_obs(RUN_A, definition, qid="q-def")], SlotContext(run_id=RUN_A, llm_endpoint="ep", grader=grader))
    assert len(grader.calls) == 1
    _, fields, _ = grader.calls[0]
    assert "expected_facts" not in fields
    assert fields["expected_response"] == definition
    assert scores[0].outcome == "pass"


def test_answer_check_policy_remains_unchanged_for_option_b() -> None:
    """M9-1 guard: P/rules/answer.py keeps its existing facts/expected_answer/SQL policy."""
    assert answer_check({"expected_facts": ["604 flights operated"], "expected_answer": "604 flights operated"}) == "facts_match"
    assert answer_check({"expected_facts": ["604 flights operated"], "expected_answer": None}) == "facts_match"
    assert answer_check({"expected_facts": [], "expected_answer": "qualitative definition"}) == "correctness"
    assert answer_check({"expected_facts": [], "expected_answer": None}) is None
