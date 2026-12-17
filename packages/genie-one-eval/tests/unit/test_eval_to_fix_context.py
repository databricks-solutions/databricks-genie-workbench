"""Synthetic sales, real turn grading and scorecard. Replayed judge readings test routing, not model quality."""

from dataclasses import replace
from itertools import product

import pytest
from genie_one_eval import pipeline
from genie_one_eval.attribution.rules import diagnose_run
from genie_one_eval.contracts.observation import (
    Observation,
    ObservationError,
    QueryItem,
    query_result_from_mcp,
)
from genie_one_eval.contracts.persona import PersonaAccess
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.judges import Replay, Requests
from genie_one_eval.scorers.rubric import rubric_check_id

from ._generation_sales import NET, NOW, ORDERS, QUESTION, WHERE, Ledger
from .fake_workspace import FakeWorkspaceClient
from .test_generated_answer_controls import _accuracy, _answer
from .test_wi_m1_08_job_phases import RUN_1, _config, _start

OPENING = "What are Northeast net sales on paid orders from April 1 through April 15, 2026?"
Q2 = NET.replace("2026-01-01", "2026-04-01").replace("2026-03-31", "2026-04-15")
SPLIT = f"SELECT channel, SUM(amount - refund) AS net_sales FROM {ORDERS} {WHERE} GROUP BY channel"
ALL_NET = NET.replace("region = 'Northeast' AND ", "")
ALL_SPLIT = SPLIT.replace("region = 'Northeast' AND ", "")

FIRST = (Q2, "Northeast net sales so far this quarter are $600,000.")
EAST = (NET, "Northeast net sales were $4.2M in Q1.")
EAST_CHANNELS = (SPLIT, "Store: $1M. Web: $3.2M.")
NATIONAL = (ALL_NET, "Net sales were $4.55M in Q1.")
NATIONAL_CHANNELS = (ALL_SPLIT, "Store: $1M. Web: $3.55M.")


def _conversation(follow_up="And for the prior quarter?", total=NET, channels=SPLIT):
    return Question(id="sales", question=OPENING, turns=[
        {"turn": 1, "question": OPENING, "reference_sql": Q2},
        {"turn": 2, "question": follow_up, "reference_sql": total},
        {"turn": 3, "question": "Break that down by channel.", "reference_sql": channels},
    ])


def _record(services, ledger, q, attempts, persona=None):
    """Record the actual SELECTs independently of each turn's reference. None is a timeout, not an empty result."""
    for repeat, attempt in enumerate(attempts, 1):
        session = f"{persona or 'base'}-{repeat}"
        for turn, reply in enumerate(attempt, 1):
            obs = Observation(run_id=RUN_1, question_id=q.id, repeat=repeat, turn=turn,
                              persona=persona, session_id=f"session-{session}", conversation_id=f"conversation-{session}",
                              identity="synthetic-group", asked_at=NOW, polls=1, status="completed")
            if isinstance(reply, str):
                obs.final_answer = reply  # refusal without a query
            elif reply is None:
                obs.status = "error"
                obs.error = ObservationError(code="timeout", message="No response", retryable=True)
            else:
                sql, obs.final_answer = reply
                result = ledger.execute(sql)
                obs.query_items = [QueryItem(item_id="sales", sql=sql)]
                obs.result = [query_result_from_mcp({"item_id": "sales", "columns": result.columns, "rows": result.rows})]
            services.store.upsert_observation(obs, created_at=NOW)


def _grade(q, *attempts):
    ledger = Ledger()
    services = _start(FakeWorkspaceClient(ledger), config=_config(repeats=len(attempts)))
    _record(services, ledger, q, attempts)
    turns, verdicts, _ = pipeline._grade_conversations(RUN_1, [q], SlotContext(run_id=RUN_1), services)
    verdict, = verdicts
    services.store.upsert_scores(turns + verdicts)
    published, = services.store.scores(RUN_1)
    assert (published["check_id"], published["repeat"], published["question_id"]) == ("conversation", 0, q.id)
    return [s for s in turns if s.check_id == "rows_match"], verdict, _accuracy(q, [published])


@pytest.mark.parametrize("base_first", [True, False])
@pytest.mark.parametrize("base_right", [True, False])
def test_adr113_the_same_repeat_for_three_askers_has_three_independent_verdicts(base_first, base_right):
    q, ledger = _conversation(), Ledger()
    services = _start(FakeWorkspaceClient(ledger), config=_config(repeats=1))
    right = (FIRST, EAST, EAST_CHANNELS)
    wrong = (FIRST, NATIONAL, NATIONAL_CHANNELS)
    # A legacy null asker and the explicit "base" label are the same main group.
    main = "base" if base_first else None
    cases = [(main, right if base_right else wrong), ("analyst", wrong if base_right else right), ("limited", (None,))]
    for persona, attempt in cases if base_first else reversed(cases):
        _record(services, ledger, q, [attempt], persona)
    turns, verdicts, _ = pipeline._grade_conversations(RUN_1, [q], SlotContext(run_id=RUN_1), services)
    assert {row.persona for row in turns} == {"base", "analyst", "limited"}
    expected = {
        "base": ("pass", [], []) if base_right else ("fail", [2, 3], []),
        "analyst": ("fail", [2, 3], []) if base_right else ("pass", [], []),
        "limited": ("not_evaluable", [], [1]),
    }
    assert {r.persona: (r.outcome, r.evidence["wrong_turns"], r.evidence["turn_errored"]) for r in verdicts} == expected
    assert len(verdicts) == 3
    services.store.upsert_scores(turns + verdicts)
    base, = [r for r in services.store.scores(RUN_1) if r["persona"] == "base"]
    figure = _accuracy(q, [base])
    assert (figure["total"], figure["evaluable"], figure["value"]) == (1, 1, int(base_right))


@pytest.mark.parametrize("access,reply,expected,wrong", [
    ("missing", EAST, "fail", [2]),
    ("missing", "I cannot access that data.", "pass", []),
    ("readable", EAST, "pass", []),
    ("readable", NATIONAL, "fail", [2]),
    ("cant_tell", EAST, "not_evaluable", []),
    (None, EAST, "not_evaluable", []),
])
def test_persona_conversation_respects_the_middle_turns_own_access(access, reply, expected, wrong):
    q, ledger = _conversation(), Ledger()
    sources = [ExpectedSource(kind="table_or_metric_view", ref=ORDERS)]
    q.turns[1] = q.turns[1].model_copy(update={"expected_sources": sources})
    services = _start(FakeWorkspaceClient(ledger), config=_config(repeats=1))
    _record(services, ledger, q, [(FIRST, EAST, EAST_CHANNELS)])
    _record(services, ledger, q, [(FIRST, reply, EAST_CHANNELS)], "limited")
    recorded = {"limited": PersonaAccess("limited", "synthetic", {ORDERS: access})} if access else {}
    ctx = SlotContext(run_id=RUN_1, persona_access=recorded)
    turns, verdicts, _ = pipeline._grade_conversations(RUN_1, [q], ctx, services)
    role, = [r for r in turns if r.turn == 2 and r.check_id == "persona_outcome" and r.persona == "limited"]
    if access == "missing":
        assert (role.outcome, role.reason) == (expected, "access_leak" if wrong else None)
    services.store.upsert_scores(turns + verdicts)
    assert {r["persona"]: r["outcome"] for r in services.store.scores(RUN_1)} == {
        "base": "pass", "limited": expected,
    }
    result, = [r for r in verdicts if r.persona == "limited"]
    assert result.evidence["wrong_turns"] == wrong
    if expected == "not_evaluable":
        assert result.reason == "access_unknown" and result.evidence["graded_turns"] == [1, 3]


def test_only_permutations_of_a_complete_run_plan_allow_a_change():
    """Exhaust the short sequences, including duplicates, an extra attempt and a missing middle."""
    q = Question(id="sales", question=QUESTION, reference_sql=NET)
    attempt = _answer(q, EAST[1]).model_copy(update={"run_id": RUN_1})
    run = {"run_id": RUN_1, "repeats": 3}
    base = [attempt.model_copy(update={"repeat": n, "persona": None if n == 1 else "base"}) for n in (1, 2, 3)]
    other = [o.model_copy(update={"persona": "limited"}) for o in base]
    for size in range(5):
        for numbers in product(range(1, 5), repeat=size):
            asks = [attempt.model_copy(update={"repeat": n, "persona": "limited"}) for n in numbers]
            expected = {(q.id, "base")}
            if size == 3 and set(numbers) == {1, 2, 3}:
                expected.add((q.id, "limited"))
            assert pipeline._complete_asks(run, base + asks, 3) == expected
    for change in ({"run_id": "other"}, {"question_id": "other"}, {"turn": 1}, {"status": "error"},
                   {"status": "failed"}, {"status": "incomplete"}):
        crossed = [other[0], other[1].model_copy(update=change), other[2]]
        assert pipeline._complete_asks(run, base + crossed, 3) == {(q.id, "base")}
    for count in (None, 0, True, "3", 2, 4):
        assert not pipeline._complete_asks({**run, "repeats": count}, base + other, 3)
    assert not pipeline._complete_asks({**run, "repeats": 2}, base[:2], 3)


def test_dropped_region_then_its_channel_split_is_one_miss_unless_the_user_switched_scope():
    attempt = (FIRST, NATIONAL, NATIONAL_CHANNELS)
    rows, verdict, figure = _grade(_conversation(), attempt)
    assert [(s.turn, s.outcome) for s in rows if s.repeat == 1] == [(1, "pass"), (2, "fail"), (3, "fail")]
    assert (verdict.outcome, verdict.reason) == ("fail", "wrong_turn")
    assert verdict.evidence["wrong_turns"] == [2, 3]  # first observable miss, then its downstream effect
    assert (figure["total"], figure["evaluable"], figure["value"], figure["failed_question_ids"]) == (1, 1, 0, ["sales"])

    switched = _conversation("Actually, use all regions for the prior quarter.", ALL_NET, ALL_SPLIT)
    _, verdict, figure = _grade(switched, attempt)
    assert verdict.evidence["graded_turns"] == [1, 2, 3] and verdict.evidence["wrong_turns"] == []
    assert (verdict.outcome, figure["evaluable"], figure["value"]) == ("pass", 1, 1)


def test_without_a_key_for_the_total_the_split_is_the_first_observable_miss():
    rows, verdict, _ = _grade(_conversation(total=None), (FIRST, NATIONAL, NATIONAL_CHANNELS))
    second, = [s for s in rows if s.turn == 2 and s.repeat == 1]
    assert (second.outcome, second.reason) == ("not_evaluable", "no_reference_sql")
    assert verdict.evidence["graded_turns"] == [1, 3]
    assert verdict.evidence["wrong_turns"] == [3]


def test_two_attempts_lose_the_region_at_different_turns_without_combining_their_best_answers():
    rows, verdict, figure = _grade(_conversation(), (FIRST, EAST, NATIONAL_CHANNELS), (FIRST, NATIONAL, EAST_CHANNELS))
    assert [(s.turn, s.evidence["outcomes"]) for s in rows if s.repeat == 0] == [
        (1, {"1": "pass", "2": "pass"}),
        (2, {"1": "pass", "2": "fail"}),
        (3, {"1": "fail", "2": "pass"}),
    ]
    assert verdict.evidence["wrong_turns"] == [2, 3]
    assert (figure["total"], figure["value"], figure["failed_question_ids"]) == (1, 0, ["sales"])


def test_exact_checks_keep_a_complete_attempt_when_the_other_stops_early():
    rows, verdict, figure = _grade(_conversation(), (FIRST, EAST, EAST_CHANNELS), (FIRST, None))
    total, = [s for s in rows if s.turn == 2 and s.repeat == 0]
    assert total.evidence["outcomes"] == {"1": "pass", "2": "not_evaluable"}
    assert not any(s.turn == 3 and s.repeat == 2 for s in rows)
    assert verdict.evidence["turn_errored"] == [2]
    assert (total.outcome, verdict.outcome, figure["value"]) == ("pass", "pass", 1)


def test_timeouts_alone_cannot_decide_a_conversation_answer():
    rows, verdict, figure = _grade(_conversation(), (None,), (None,))
    assert sorted((s.turn, s.repeat, s.reason) for s in rows) == [
        (1, 0, "repeat_error"), (1, 1, "repeat_error"), (1, 2, "repeat_error"),
    ]
    assert (verdict.outcome, verdict.reason) == ("not_evaluable", "turn_errored")
    assert verdict.evidence["graded_turns"] == [] and verdict.evidence["turn_errored"] == [1, 2]
    assert (figure["evaluable"], figure["value"], figure["failed_question_ids"]) == (0, None, [])


@pytest.mark.parametrize("judged,readings,outcome,evaluable,value", [
    ((1, 2), {"1": "pass", "2": "pass"}, "pass", 1, 1),
    ((2,), {"1": None, "2": "pass"}, "pass", 0, None),
    ((), {"1": None, "2": None}, "not_evaluable", 0, None),
])
def test_correctness_needs_every_verdict_for_accuracy_even_when_the_combined_check_passes(
    judged, readings, outcome, evaluable, value,
):
    q = Question(id="sales", question=QUESTION, expected_answer="Northeast net sales were $4,200,000.")
    first = _answer(q, EAST[1])
    attempts = [first, first.model_copy(update={"repeat": 2})]
    requests = Requests()
    ctx = SlotContext(run_id=RUN_1, llm_endpoint="synthetic", grader=requests)
    grade_question(q, attempts, None, ctx)
    replies = {(q.id, n, "correctness", "base"): Verdict(True, "Matches net sales.") for n in judged}
    scores = grade_question(q, attempts, None, replace(ctx, grader=Replay(requests, replies)))
    assert {s.repeat for s in scores if s.check_id == "correctness" and s.repeat and s.reason == "grader_error"} == (
        {1, 2} - set(judged)
    )
    combined, = [s for s in scores if s.check_id == "correctness" and s.repeat == 0]
    assert (combined.outcome, combined.evidence["verdicts"]) == (outcome, readings)
    figure = _accuracy(q, scores)
    assert (figure["evaluable"], figure["value"], figure["failed_question_ids"]) == (evaluable, value, [])


def test_reordering_opposing_rubrics_cannot_turn_a_style_failure_into_a_calculation_defect():
    q = Question(id="sales", question=QUESTION, reference_sql=NET)
    obs = _answer(q, EAST[1], sql=NET, value="4200000")
    ref = pipeline._reference(NET, _start(FakeWorkspaceClient(Ledger())))
    period, style = "Name the quarter.", "Write out full dollar amounts without abbreviations."
    requests = Requests()
    ctx = SlotContext(run_id=RUN_1, llm_endpoint="synthetic", grader=requests, rubric_items=(period, style))
    grade_question(q, [obs], ref, ctx)
    replies = {
        (q.id, 1, rubric_check_id(period), "base"): Verdict(True, "Names Q1."),
        (q.id, 1, rubric_check_id(style), "base"): Verdict(False, "Uses $4.2M."),
    }
    replay = replace(ctx, grader=Replay(requests, replies), rubric_items=(style, period))
    scores = grade_question(q, [obs], ref, replay)
    rubric = [s for s in scores if s.check_id.startswith("rubric:")]
    assert {s.check_id: (s.evidence["rubric_item"], s.outcome) for s in rubric if s.repeat == 1} == {
        rubric_check_id(style): (style, "fail"), rubric_check_id(period): (period, "pass"),
    }
    assert {s.check_id: s.outcome for s in rubric if s.repeat == 0} == {
        rubric_check_id(style): "fail", rubric_check_id(period): "pass",
    }
    assert _accuracy(q, scores)["value"] == 1
    diagnoses, _ = diagnose_run([q], scores, [obs], replay)
    assert not diagnoses
