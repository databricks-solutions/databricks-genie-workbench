"""One Chat-written question, end to end through grade and the answer rule: the verdict the person expects.

The case (a dev walk, 2026-12-22): "How many flights did Southwest operate in 2024?" was graded Right in Chat, so its
reference answer is Genie One's answer, with its side notes (the AirTran note, the 99.2 percent share), and its one
fact is the count. Both tries of a later run said 1,407,647, and the run marked them Wrong:
- the Correctness judge required every statement of the reference answer, side notes included;
- the tries answered from the agent's metric view without reaching the agent, and that was no route verdict;
- one try bolded "in 2024", so the two tries' headline values differed.

The rules these cases hold (the human, 2026-12-22):
- one holistic judge: every expected fact strictly, and the same meaning as the reference answer, side context and
  layout aside (the judge's own behaviour is the labelled set's, tests/fixtures/correctness_labelled.yaml; here the
  fake grader plays the judge);
- the route is a requirement: an answer that doesn't reach the expected Genie Agent is wrong, whatever it says;
- two tries that give the same answer are consistent.

Names, refs and hosts are synthetic: the answers are the dev walk's, re-labelled.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.observation import Citation, Observation, PathEvent
from genie_one_eval.contracts.question_set import ExpectedRoute, Question
from genie_one_eval.rules.answer import answer_check, answer_verdict
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta

RUN = "00000000-0000-4000-8000-0000000000f1"
QID = "q1"
T0 = datetime(2026, 12, 22, 15, 50, tzinfo=UTC)
HOST = "https://workspace.example.com"
AGENT = "0123456789abcdef0123456789abcdef"
MV = "main.flights.flight_operations"
QUESTION = "How many flights did Southwest operate in 2024?"
FACT = "Southwest operated 1,407,647 flights in 2024"
REFERENCE = (
    "## Southwest operated 1,407,647 flights in 2024\n\n"
    "Southwest had **1,407,647 operated flights** in 2024. That's 1,419,419 scheduled flights minus 11,772 "
    "cancellations, so about 99.2% of the schedule was flown.\n\n"
    "- **How \"Southwest\" is counted:** The numbers cover the whole Southwest carrier group. AirTran stopped flying "
    "in 2014, so all 2024 flights were Southwest-branded (WN), and the group total and the Southwest-only total are "
    "the same.\n"
    "- **Scope:** These are US domestic flights only, from the federal (Bureau of Transportation Statistics) on-time "
    "records."
)
TRY_1 = (
    "## Southwest flights in 2024\n\nSouthwest Airlines (WN) operated **1,407,647 flights** in 2024.\n\n"
    "| Carrier | scheduled_flights | operated_flights | cancelled_flights |\n| --- | --- | --- | --- |\n"
    "| Southwest Airlines | 1419419 | 1407647 | 11772 |\n\n"
    "- **Scheduled flights:** 1,419,419. This counts every flight on the schedule, including the ones that were "
    "cancelled.\n- **Cancelled flights:** 11,772, so about 99.2% of scheduled flights actually flew.\n"
    "- The data covers US domestic flights only, from the US Bureau of Transportation Statistics (BTS) on-time data."
)
TRY_2 = (
    "## Southwest flights in 2024\n\nSouthwest Airlines Co. **operated 1,407,647 flights in 2024**. That's out of "
    "1,419,419 scheduled flights; the other 11,772 were cancelled."
)
WRONG_NUMBER = "## Southwest flights in 2024\n\nSouthwest Airlines operated **1,419,419 flights** in 2024."


def _cite(kind: str, ref: str) -> Citation:
    return Citation(kind=kind, ref=ref, label=ref, url=f"{HOST}/x/{ref}")


def _path(*events: tuple[str, str]) -> list[PathEvent]:
    return [PathEvent(seq=i, kind=k, ref=r, label=r, at=None) for i, (k, r) in enumerate(events, start=1)]


def _obs(repeat: int, answer: str, *, through_agent: bool) -> Observation:
    """A completed try: through the agent (a hand-off and its citation), or straight from the agent's metric view."""
    if through_agent:
        citations = [_cite("agent", AGENT)]
        path = _path(("handoff", f"agent:{AGENT}"), ("citation", f"agent:{AGENT}"))
    else:
        citations = [_cite("query_result", "2ffc12"), _cite("table_or_metric_view", MV)]
        path = _path(("citation", "query_result:2ffc12"), ("citation", f"table_or_metric_view:{MV}"))
    return Observation(run_id=RUN, question_id=QID, repeat=repeat, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer=answer, citations=citations, path=path)


def _question() -> Question:
    """The Chat question as kept: the fact, the reference answer, and the agent the kept answer went through."""
    return Question(id=QID, question=QUESTION, expected_facts=[FACT], expected_answer=REFERENCE,
                    expected_route=ExpectedRoute(kind="agent", ref=AGENT))


def _ctx(judge_says: bool = True) -> tuple[SlotContext, FakeGrader]:
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(judge_says, "fake"))
    reader = FakeMetadataReader(tables={MV: TableMeta(MV, "metric_view", "Flight operations KPIs")})
    return SlotContext(run_id=RUN, llm_endpoint="databricks-claude-sonnet-4-5", grader=grader, metadata=reader), grader


def _graded(observations: list[Observation], judge_says: bool = True):
    q = _question()
    ctx, grader = _ctx(judge_says)
    rows = grade_question(q, observations, None, ctx)
    combined = [r.model_dump() for r in rows if r.repeat == 0]
    expectations = {"expected_facts": q.expected_facts, "expected_answer": q.expected_answer}
    return answer_verdict(answer_check(expectations), combined, trusted=True), {r["check_id"]: r for r in combined}, grader


def _judged(grader: FakeGrader) -> list[dict]:
    return [fields for ref, fields, _ in grader.calls if ref.startswith("correctness@")]


def test_the_judge_gets_the_fact_and_the_reference_answer_to_judge_together():
    _, _, grader = _graded([_obs(1, TRY_1, through_agent=True)])
    (fields,) = _judged(grader)
    assert fields["expected_facts"] == [FACT]
    assert fields["expected_response"] == REFERENCE


def test_through_the_agent_with_fewer_side_notes_is_right_when_the_judge_finds_the_same_meaning():
    verdict, _, _ = _graded([_obs(1, TRY_1, through_agent=True), _obs(2, TRY_2, through_agent=True)])
    assert verdict == "pass"


def test_a_different_count_is_wrong_without_asking_the_judge():
    verdict, rows, grader = _graded([_obs(1, WRONG_NUMBER, through_agent=True)])
    assert verdict == "fail"
    assert (rows["facts_match"]["outcome"], rows["facts_match"]["reason"]) == ("fail", "expected_value_missing")
    assert _judged(grader) == []


def test_the_judge_finding_a_different_meaning_makes_it_wrong():
    verdict, _, _ = _graded([_obs(1, TRY_1, through_agent=True)], judge_says=False)
    assert verdict == "fail"


@pytest.mark.xfail(strict=True, reason="phase 2: the route is a verdict requirement")
def test_answering_from_the_agents_metric_view_without_the_agent_is_wrong_route_differs():
    verdict, rows, _ = _graded([_obs(1, TRY_1, through_agent=False), _obs(2, TRY_2, through_agent=False)])
    assert (rows["route_match"]["outcome"], rows["route_match"]["reason"]) == ("fail", "route_differs")
    assert verdict == "fail"


@pytest.mark.xfail(strict=True, reason="phase 6: the question's own numbers aren't headline values")
def test_two_tries_with_the_same_count_are_consistent_though_one_bolds_the_year():
    _, rows, _ = _graded([_obs(1, TRY_1, through_agent=True), _obs(2, TRY_2, through_agent=True)])
    assert rows["consistency"]["outcome"] == "pass", rows["consistency"]
