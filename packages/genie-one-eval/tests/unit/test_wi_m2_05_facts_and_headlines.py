"""The facts check and the headline value extractor.

The exact facts check fails an answer that misses an expected value (a number, or a string in
double quotes) and is otherwise not evaluable, so Correctness decides. It never passes.

Synthetic data only. The Correctness grader runs on FakeGrader; no model is called.
"""

import ast
import inspect
from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import answer_check
from genie_one_eval.scorers import facts as facts_module
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import HeadlineValue, headline_values
from genie_one_eval.scorers.facts import correctness, expected_values, facts_match, missing_values
from genie_one_eval.scorers.prompts import CORRECTNESS

RUN = "22222222-3333-4444-8555-666666666666"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
FAIL = ("fail", "expected_value_missing")
VALUES_FOUND = ("not_evaluable", "values_found")
NO_VALUES = ("not_evaluable", "no_expected_values")


def _obs(answer, repeat=1, status="completed", results=(), qid="q1"):
    return Observation(run_id=RUN, question_id=qid, repeat=repeat, identity="app", status=status, asked_at=AT,
                       polls=3, final_answer=answer, result=list(results))


def _q(facts=None, qid="q1"):
    return Question(id=qid, question="What was net revenue last quarter?", expected_facts=facts or [])


def _ctx(grader=None):
    return SlotContext(run_id=RUN, llm_endpoint="databricks-x", grader=grader or FakeGrader())


def _cell(value, type_text="DECIMAL(18,2)"):
    return QueryResult(item_id="i1", columns=[Column(name="v", type_text=type_text)], row_count=1,
                       rows_sample=[[value]], rows_hash="h")


def _verdict(facts, answer):
    (s,) = facts_match(_q(facts if isinstance(facts, list) else [facts]), [_obs(answer)], _ctx())
    return s.outcome, s.reason


def _repeat0(rows):
    return [{"run_id": s.run_id, "question_id": s.question_id, "repeat": s.repeat, "check_id": s.check_id,
             "outcome": s.outcome, "reason": s.reason, "grader_kind": s.grader_kind, "evidence": s.evidence or {}}
            for s in rows if s.repeat == 0]


def _checks_of(rows, question_ids=None):
    """Each question's answer check follows the one rule. This file's questions are facts-only unless a test passes
    its own map; their one answer check is facts_match."""
    ids = question_ids if question_ids is not None else sorted({s.question_id for s in rows})
    return {q: answer_check({"expected_facts": ["the answer states the expected value"]}) for q in ids}


def _accuracy(rows, question_ids=None, checks=None, trusted=False):
    """Answer accuracy of these rows. ``trusted``: the run's Correctness judge is calibrated; whether trusted or not,
    the accuracy reading is the same."""
    return next(m for m in compute_measures(_repeat0(rows), question_ids=question_ids, diagnoses=[],
                                            answer_checks=_checks_of(rows, question_ids) if checks is None else checks,
                                            judge_trusted=trusted)
                if m["id"] == "answer_accuracy")


# --- AC-WI-M2-05.1: a missing value fails; every value found is not evaluable; never pass -----


@pytest.mark.parametrize(
    "fact, answer, missing",
    [
        ("net revenue last quarter was about 3.9 million", "Net revenue was **$4.1M**.", ["3.9 million"]),
        ("revenue grew 12%", "Revenue grew by 12 points.", ["12%"]),  # a percentage matches only a percentage
        ("revenue grew 12%", "Revenue was $12M.", ["12%"]),
        ('"SFO" was the busiest airport', "LAX was the busiest airport.", ["SFO"]),
        ("net revenue was 3.9 million euros at €3.9M", "Net revenue was $3.9M.", ["3.9 million euros", "€3.9M"]),  # another currency
        ('the "Revenue (current)" page defines it', "See the Revenue page.", ["Revenue (current)"]),
    ],
)
def test_wi_m2_05_a_missing_value_fails_with_the_missing_values_as_evidence(fact, answer, missing):
    present = "the year was 2026"
    (s,) = facts_match(_q([present, fact]), [_obs(answer + " In 2026.")], _ctx())
    assert (s.outcome, s.reason, s.grader_kind) == (*FAIL, "exact")
    assert s.evidence == {"missing_values": missing, "facts": [fact]}


@pytest.mark.parametrize(
    "fact, answer, verdict",
    [
        ("the net loss was -$3.9M", "The net loss was -$3.9M.", VALUES_FOUND),
        ("the net loss was -$3.9M", "The net loss was $-3,900,000.", VALUES_FOUND),
        ("the net loss was -$3.9M", "The net loss was $3.9M.", FAIL),
        ("net revenue was $3.9M", "Net revenue was -$3.9M.", FAIL),
        ("net revenue was $3.9M", "Net revenue was −$3.9M.", FAIL),  # a Unicode minus sign
        ("margin moved -2.5%", "Margin moved -2.5% in Q3.", VALUES_FOUND),
        ("margin moved -2.5%", "Margin moved 2.5% in Q3.", FAIL),
    ],
)
def test_wi_m2_05_a_sign_before_or_after_the_currency_is_part_of_the_value(fact, answer, verdict):
    assert _verdict(fact, answer) == verdict


def test_wi_m2_05_a_hyphen_between_numbers_is_not_a_minus_sign():
    from decimal import Decimal

    from genie_one_eval.scorers.exact import parse_numbers

    assert [n.value for n in parse_numbers("fiscal 2025-2026, a -4 swing")] == [Decimal(2025), Decimal(2026), Decimal(-4)]
    assert headline_values("**2025-2026**") == [HeadlineValue("2025", ""), HeadlineValue("2026", "")]
    assert parse_numbers("Q3 and mv2") == []  # a digit inside a word is part of a code


def test_wi_m2_05_values_are_numbers_and_double_quoted_strings_only():
    numbers, strings = expected_values('Q3 revenue at SFO was $3.9M per the "Revenue (current)" page')
    assert [n.text for n in numbers] == ["$3.9M"] and strings == ["Revenue (current)"]  # codes aren't values
    assert expected_values("the 'Top 10' list") == (expected_values("the Top 10 list")[0], [])  # single quotes aren't
    assert expected_values("“EMEA” led")[1] == ["EMEA"]  # curly double quotes are
    assert missing_values('the "Top 10" page defines it', "See the Top 10 page.") == []  # a quoted number is its string's
    assert missing_values('the "Top 10" page defines it', "See the Top 20 page.") == ["Top 10"]


def test_wi_m2_05_a_quoted_string_is_found_anywhere_with_case_ignored():
    assert missing_values('"net of refunds" applies', "Revenue is NET OF REFUNDS.") == []
    assert missing_values('"ARR" grew', "Carriage fees rose.") == []  # found, so it abstains: never a pass
    assert _verdict('"ARR" grew', "Carriage fees rose.") == VALUES_FOUND


# Correct answers: every value found, so the exact tier abstains and Correctness decides.
CORRECT = [
    ("net revenue last quarter was about 3.9 million", "Net revenue last quarter was **$3.9M**."),
    ("net revenue last quarter was about 3.9 million", "It came to $3,912,345 in 2026-Q3."),
    ("revenue grew 12%", "Revenue rose by **12%** year over year."),
    ('the "Revenue (current)" page defines it', "See the Revenue (current) page."),
    ("Q3 revenue was 3,900,000", "In Q3 it was 3900000."),
    ("revenue was $3.9M and costs $1.2M", "Revenue was $3.9M and costs were $1.2M."),
    ("Q3 revenue was $3.9M", "Q3 revenue was $3.9M; Q4 revenue was $1.2M."),
    ("East revenue was $3.9M and West revenue was $1.2M", "East: $9M. East revenue was $3.9M and West revenue was $1.2M."),
    (["the year was 2026", "revenue was $3.9M and costs $1.2M"], "In 2026 revenue was $3.9M and costs were $1.2M."),
    ("the net loss was -$3.9M", "The net loss was -$3.9M."),
]

# Every counterexample review rounds 1 to 4 found against an exact pass, with the round. Each holds
# every expected value, so each is values_found: none can pass.
COUNTEREXAMPLES = [
    ("r1 #1", "revenue was $3.9M and costs $1.2M", "Revenue was $1.2M and costs $3.9M."),
    ("r1 #1", "revenue was $3.9M and costs $1.2M", "Costs were $3.9M and revenue $1.2M."),
    ("r2 #1", "East revenue was $3.9M and West revenue was $1.2M", "West revenue was $3.9M and East revenue was $1.2M."),
    ("r2 #1", "Q3 revenue was $3.9M and Q4 revenue was $4.1M", "Q4 revenue was $3.9M and Q3 revenue was $4.1M."),
    ("r2 #2", ["the year was 2026", "revenue was $3.9M and costs $1.2M"], "In 2026 revenue was $1.2M and costs $3.9M."),
    ("r3 #1", "Q3 revenue was $3.9M", "Q3 revenue was $1.2M; Q4 revenue was $3.9M."),
    ("r3 #1", "East revenue was $3.9M and West revenue was $1.2M", "East: $9M. Revenue was $3.9M in the West and $1.2M in the East."),
    ("r4 #1", "East revenue was $3.9M", "West revenue was $3.9M and East revenue was $1.2M."),
    ("r4 #1", ["East revenue was $3.9M", "West revenue was $1.2M"], "West revenue was $3.9M and East revenue was $1.2M."),
    ("r4 #2", "Q3 revenue was $3.9M", "Q3 revenue was not $3.9M."),
    ("r4 #2", "East revenue was $3.9M and West revenue was $1.2M",
     "East revenue was $3.9M and West revenue was $1.2M. Correction: East was $1.2M and West $3.9M."),
]


@pytest.mark.parametrize("facts, answer", CORRECT)
def test_wi_m2_05_a_correct_answer_is_values_found_never_a_pass(facts, answer):
    assert _verdict(facts, answer) == VALUES_FOUND


@pytest.mark.parametrize("round_, facts, answer", COUNTEREXAMPLES, ids=[f"{r}-{i}" for i, (r, _, _) in enumerate(COUNTEREXAMPLES)])
def test_wi_m2_05_every_review_counterexample_is_values_found_never_a_pass(round_, facts, answer):
    assert _verdict(facts, answer) == VALUES_FOUND


@pytest.mark.parametrize(
    "facts, answer",
    [
        ("Q3 revenue was $3.9M", "Q3 revenue was $4.1M."),  # the figure is missing
        ("revenue was $3.9M and costs $1.2M", "Revenue was $3.9M."),
        ("Q3 revenue was $3.9M", "Third-quarter revenue was $4.1M."),
        (["the year was 2026", "revenue was $3.9M and costs $1.2M"], "In 2025 revenue was $1.2M and costs $3.9M."),
    ],
)
def test_wi_m2_05_a_counterexample_missing_a_value_fails(facts, answer):
    assert _verdict(facts, answer) == FAIL


def test_wi_m2_05_no_answer_of_any_kind_passes_the_exact_check():
    # Behaviour: whatever the facts and the answer, the outcome is fail or not evaluable. Even the
    # fact's own text, the most literal answer there is, only abstains.
    facts = sorted({f for f, _ in CORRECT if isinstance(f, str)} | {f for _, f, _ in COUNTEREXAMPLES if isinstance(f, str)})
    answers = [a for _, a in CORRECT] + [a for _, _, a in COUNTEREXAMPLES] + facts + ["", None, "No data."]
    outcomes = {_verdict(f, a)[0] for f in facts for a in answers}
    assert outcomes <= {"fail", "not_evaluable"} and "pass" not in outcomes
    assert {_verdict(f, f) for f in facts} == {VALUES_FOUND}


def test_wi_m2_05_no_path_of_facts_py_writes_pass():
    # Every path, by construction: no "pass" anywhere in the module, and every
    # outcome facts.py writes itself is fail or not_evaluable. Correctness's verdicts come from
    # scorers/ai.py, which writes the judge's pass or fail, or not_evaluable (JUDGE-1).
    tree = ast.parse(inspect.getsource(facts_module))
    strings = {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    assert "pass" not in strings
    outcomes = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Score":
            (kw,) = [k for k in node.keywords if k.arg == "outcome"]
            if isinstance(kw.value, ast.Constant):
                outcomes.add(kw.value.value)
            else:  # the facts check's own row takes the outcome facts_verdict returned
                assert isinstance(kw.value, ast.Name) and kw.value.id == "outcome"
        if isinstance(node, ast.FunctionDef) and node.name == "facts_verdict":
            for ret in (n for n in ast.walk(node) if isinstance(n, ast.Return)):
                outcomes.add(ret.value.elts[0].value)
    assert outcomes == {"fail", "not_evaluable"}


# --- AC-WI-M2-05.5: no facts, and no values -------------------------------------------------


def test_wi_m2_05_no_expected_facts_and_no_expected_values_are_not_evaluable():
    assert _verdict([], "Revenue was **$3.9M**.") == ("not_evaluable", "no_expected_facts")
    assert expected_values("revenue is net of refunds") == ([], [])
    assert _verdict("revenue is net of refunds", "Revenue excludes refunds.") == NO_VALUES  # wording never fails it
    assert _verdict("SNA to SFO had the highest load factor", "SNA to LAX had it.") == NO_VALUES  # codes aren't values
    # One fact with a value makes the question's values the ones to look for.
    assert _verdict(["revenue is net of refunds", "revenue was $3.9M"], "Revenue was $3.9M.") == VALUES_FOUND


def test_wi_m2_05_no_expected_facts_and_no_headlines_is_not_an_error():
    (c,) = correctness(_q(), [_obs("x")], _ctx())
    assert (c.outcome, c.reason) == ("not_evaluable", "no_expected_facts")
    assert headline_values("Revenue was about four million.") == []
    assert headline_values(None) == [] and headline_values("") == []


def test_wi_m2_05_an_errored_repeat_is_repeat_error_for_both():
    obs = _obs(None, status="error")
    grader = FakeGrader()
    assert [s.reason for s in facts_match(_q(["revenue grew 12%"]), [obs], _ctx(grader))] == ["repeat_error"]
    assert [s.reason for s in correctness(_q(["revenue grew 12%"]), [obs], _ctx(grader))] == ["repeat_error"]
    assert grader.calls == []


# --- AC-WI-M2-05.6: value matching ------------------------------------------------------------


@pytest.mark.parametrize(
    "answer, found",
    [
        ("Revenue was $3.9M.", True),  # a number with no unit matches any currency
        ("Revenue was 3,900,000.", True),  # separators removed, scale multiplied out
        ("Revenue was 3.92 million.", True),  # rounds to 3.9 at the fact's precision (Proposed)
        ("Revenue was 3900 thousand.", True),
        ("Revenue was 4.1 million.", False),
        ("Revenue was 3.9%.", False),  # a percentage isn't a plain number
    ],
)
def test_wi_m2_05_an_expected_number_is_found_by_value_scale_and_precision(answer, found):
    """G-JDG-07: facts matching."""
    assert (missing_values("revenue was 3.9 million", answer) == []) is found


def test_wi_m2_05_an_expected_percentage_needs_a_percent_sign():
    assert missing_values("revenue grew 12%", "Revenue grew 12% in Q3.") == []
    assert missing_values("revenue grew 12%", "Revenue grew 12 in Q3.") == ["12%"]


# Review of c1d5b9ce, P1 #1: a value written another way is found, so the check abstains, never
# expected_value_missing; a genuinely different value still fails.
@pytest.mark.parametrize(
    "fact, answer",
    [
        # trailing currency, magnitude words in any case, spacing
        ("net revenue was $3.9M", "Net revenue was 3.9M $."),
        ("net revenue was $3.9M", "Net revenue was $3.9 Million."),
        ("net revenue was $3.9M", "Net revenue was $  3.9M."),
        ("net revenue was $3.9M", "Net revenue was $3.9 MILLION."),
        ("net revenue was $3.9M", "Net revenue was $3.9mn."),
        ("net revenue was $3.9M", "Net revenue was 3.9 million dollars."),
        ("net revenue was $3.9M", "Net revenue was USD 3.9M."),
        ("net revenue was $3.9M", "Net revenue was US$3.9M."),
        ("net revenue was $3.9M", "Net revenue was 3.9M USD."),
        ("net revenue was $3.9M", "Net revenue was $3,900,000."),
        ("net revenue was €3.9M", "Net revenue was 3.9 million euros."),
        ("net revenue was 1.2 billion", "It was 1.2bn."),
        ("net revenue was 1.2 billion", "It was 1.2 B."),
        ("net revenue was 1.2 billion", "It was 1.2 Billion."),
        ("net revenue was 1.2 billion", "It was 1,200 million."),
        ("there were 3.9 thousand orders", "There were 3.9k orders."),
        ("there were 3.9 thousand orders", "There were 3.9 K orders."),
        ("there were 3.9 thousand orders", "There were 3,900 orders."),
        # leading-dot decimals and percent spelled out
        ("the margin was 0.5%", "The margin was .5%."),
        ("the margin was 0.5%", "The margin was 0.5 %."),
        ("the margin was 0.5%", "The margin was 0.5 percent."),
        ("the margin was 0.5%", "The margin was 0.5 per cent."),
        ("the margin was -0.5%", "The margin was -.5%."),
        # a value at a sentence end, or before a comma
        ("net revenue was $3.9M", "Net revenue: $3.9M."),
        ("net revenue was $3.9M", "It was $3.9M, up 12%."),
    ],
)
def test_wi_m2_05_a_value_written_another_way_is_found(fact, answer):
    assert missing_values(fact, answer) == []
    assert _verdict(fact, answer) == VALUES_FOUND


@pytest.mark.parametrize(
    "fact, answer",
    [
        ("net revenue was $3.9M", "Net revenue was 4.1M $."),
        ("net revenue was $3.9M", "Net revenue was $4.1 Million."),
        ("net revenue was $3.9M", "Net revenue was 3.9 million euros."),  # another currency
        ("net revenue was $3.9M", "Net revenue was 3.9M £."),
        ("net revenue was $3.9M", "Net revenue was $3.9 thousand."),  # another scale
        ("net revenue was $3.9M", "Net revenue was 3.9%."),
        ("net revenue was 1.2 billion", "It was 1.2 million."),
        ("the margin was 0.5%", "The margin was .6%."),
        ("the margin was 0.5%", "The margin was 0.5."),  # no percent
        ("the margin was 0.5%", "The margin was -.5%."),  # the sign
    ],
)
def test_wi_m2_05_a_genuinely_different_value_still_fails(fact, answer):
    assert _verdict(fact, answer) == FAIL


def test_wi_m2_05_a_trailing_currency_symbol_never_takes_the_next_numbers():
    from genie_one_eval.scorers.exact import parse_numbers

    numbers = parse_numbers("Costs were 3.9M $ and revenue $5M; 12 dollars, not 12 meters.")
    assert [(str(n.value), n.unit) for n in numbers] == [("3.9E+6", "$"), ("5E+6", "$"), ("12", "$"), ("12", "")]
    # A symbol right before another number is that number's, never the previous one's.
    numbers = parse_numbers("Revenue 3.9M $1.2M, then 4 $.5M.")
    assert [(str(n.value), n.unit) for n in numbers] == [("3.9E+6", ""), ("1.2E+6", "$"), ("4", ""), ("5E+5", "$")]
    assert _verdict("revenue was 3.9M and costs $1.2M", "Revenue 3.9M $1.2M.") == VALUES_FOUND
    assert _verdict("revenue was $3.9M", "Revenue 3.9M $1.2M.") == FAIL  # the $ belongs to 1.2M


# --- AC-WI-M2-05.2: Correctness runs only after values_found or no_expected_values -----------


def test_wi_m2_05_correctness_runs_only_where_the_facts_check_found_every_value_or_named_none():
    facts = ["revenue was $3.9M and costs $1.2M", "the year was 2026"]
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(False, "the figures are swapped"))
    observations = [_obs("In 2026 revenue was $1.2M and costs $3.9M.", 1), _obs("Revenue was $3.9M.", 2),
                    _obs(None, 3, status="error")]
    exact = facts_match(_q(facts), observations, _ctx(grader))
    assert [(s.outcome, s.reason) for s in exact] == [VALUES_FOUND, FAIL, ("not_evaluable", "repeat_error")]
    ai = correctness(_q(facts), observations, _ctx(grader))
    assert [(s.repeat, s.outcome, s.reason, s.grader_kind, s.grader_ref) for s in ai] == [
        (1, "fail", None, "ai", CORRECTNESS.ref),  # after values_found; JUDGE-1: the verdict is the outcome
        (2, "not_evaluable", "expected_value_missing", "ai", CORRECTNESS.ref),  # never after a fail
        (3, "not_evaluable", "repeat_error", "ai", CORRECTNESS.ref),
    ]
    assert ai[0].evidence["verdict"] == "fail"
    assert [fields["expected_facts"] for _, fields, _ in grader.calls] == [facts]  # one call, with every fact


def test_wi_m2_05_a_fact_that_names_no_value_runs_correctness_and_its_verdict_counts():
    fact = "revenue is net of refunds"
    answer = "Revenue excludes refunds."
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "says the same in other words"))
    (exact,) = facts_match(_q([fact]), [_obs(answer)], _ctx(grader))
    assert (exact.outcome, exact.reason) == NO_VALUES
    (ai,) = correctness(_q([fact]), [_obs(answer)], _ctx(grader))
    assert (ai.outcome, ai.reason, ai.grader_kind, ai.evidence["verdict"]) == ("pass", None, "ai", "pass")
    ((ref, fields, _),) = grader.calls
    assert ref == CORRECTNESS.ref and fields == {"question": _q().question, "answer": answer, "expected_facts": [fact]}


def test_wi_m2_05_a_missing_value_fails_and_makes_no_grader_call():
    fact = "net revenue last quarter was about 3.9 million"
    answer = "Net revenue last quarter came in just under four million dollars."  # in words: the value is missing
    grader = FakeGrader()
    (exact,) = facts_match(_q([fact]), [_obs(answer)], _ctx(grader))
    assert (exact.outcome, exact.reason) == FAIL and exact.evidence["missing_values"] == ["3.9 million"]
    (ai,) = correctness(_q([fact]), [_obs(answer)], _ctx(grader))
    assert (ai.outcome, ai.reason) == ("not_evaluable", "expected_value_missing") and grader.calls == []


# --- AC-WI-M2-05.7: the scorecard ------------------------------------------------------------


def _placed(rows):
    """The diagnoses F-038 will write for these rows: a question whose combined
    facts_match fails is placed at step 5 (Unsupported claim). Fix confidence counts
    misses from diagnoses rows (diagnosis.yaml 1.3), so a facts fail is a miss once it's placed."""
    failed = sorted({s.question_id for s in rows if s.repeat == 0 and s.check_id == "facts_match" and s.outcome == "fail"})
    return [Diagnosis(run_id=RUN, question_id=q, step=5, category="unsupported_claim", owner_role="source_owner",
                      asset_ref=None, reason="An expected value is missing.", confidence="exact", provisional=True,
                      inconsistent=False, secondary=[]) for q in failed]


def _fix_confidence(rows, question_ids=None):
    return next(m for m in compute_measures(_repeat0(rows), question_ids=question_ids, diagnoses=_placed(rows),
                                            answer_checks=_checks_of(rows, question_ids), judge_trusted=False)
                if m["id"] == "fix_confidence")


def test_wi_m2_05_the_scorecard_counts_neither_facts_only_question_in_accuracy_and_the_miss_stays_a_miss():
    # CD2f: a question without reference SQL is graded by its confirmed facts, so facts_match
    # is its answer check. Question A: facts_match values_found, which abstains (not a verdict, so A is not decided).
    # Question B: facts_match expected_value_missing, a wrong answer that counts. B's fail also makes it a miss.
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "fake"))
    a = grade_question(_q(["revenue was $3.9M"], "qa"), [_obs("Revenue was $3.9M.", r, qid="qa") for r in (1, 2)], None, _ctx(grader))
    b = grade_question(_q(["revenue was $3.9M"], "qb"), [_obs("Revenue was $4.1M.", r, qid="qb") for r in (1, 2)], None, _ctx(grader))
    by = {(s.question_id, s.check_id): s for s in a + b if s.repeat == 0}
    assert (by[("qa", "rows_match")].outcome, by[("qb", "rows_match")].outcome) == ("not_evaluable", "not_evaluable")
    assert (by[("qa", "facts_match")].reason, by[("qb", "facts_match")].reason) == ("values_found", "expected_value_missing")
    assert by[("qa", "correctness")].outcome == "pass"  # JUDGE-1: the judge's verdict is the outcome
    # Lane B8 (amends CD2g): calibrated or not, qa's values_found hands it to the judge (pass, FakeGrader says
    # yes) and qb's facts fail is wrong: human ground truth decides.
    for trusted in (False, True):
        accuracy = _accuracy(a + b, ["qa", "qb"], trusted=trusted)
        assert (accuracy["status"], accuracy["value"], accuracy["evaluable"], accuracy["total"]) == ("computed", 0.5, 2, 2)
        assert accuracy["failed_question_ids"] == ["qb"]
    fix = _fix_confidence(a + b, ["qa", "qb"])
    assert (fix["evaluable"], fix["failed_question_ids"]) == (1, ["qb"])  # B is a miss, A isn't


def test_wi_m2_05_with_a_reference_query_accuracy_is_decided_by_rows_match_alone():
    from genie_one_eval.contracts.observation import QueryItem
    from genie_one_eval.scorers.exact import ReferenceResult

    ref = ReferenceResult(columns=[{"name": "v", "type_text": "DECIMAL(18,2)"}], rows=[["3900000.00"]])
    q = Question(id="q1", question="x", reference_sql="SELECT 1", expected_facts=["revenue was $3.9M"])
    right_rows_wrong_text = [
        _obs("Revenue was $4.1M.", r, results=[_cell("3900000.00")]).model_copy(
            update={"query_items": [QueryItem(item_id="i1", sql="SELECT v FROM t")]})
        for r in (1, 2)
    ]
    rows = grade_question(q, right_rows_wrong_text, ref, _ctx())
    by = {(s.check_id, s.repeat): s for s in rows}
    assert (by[("rows_match", 0)].outcome, by[("facts_match", 0)].outcome) == ("pass", "fail")
    # CD2f: this question has reference SQL, so its one answer check is rows_match; the facts fail is not counted twice.
    accuracy = _accuracy(rows, checks={"q1": answer_check({"reference_sql": "SELECT 1", "expected_facts": ["x"]})})
    assert (accuracy["evaluable"], accuracy["value"]) == (1, 1.0)  # rows_match decides; the facts fail doesn't count
    assert _fix_confidence(rows)["failed_question_ids"] == ["q1"]  # but the question is a miss


@pytest.mark.parametrize("ai_says", [True, False])
@pytest.mark.parametrize("facts, answer", [CORRECT[0], CORRECT[5]] + [(f, a) for _, f, a in COUNTEREXAMPLES])
def test_wi_m2_05_a_facts_only_question_with_every_value_found_is_decided_by_the_judge(facts, answer, ai_says):
    # Through combining repeats and the scorecard: every value found hands the verdict to Correctness. Lane B8:
    # its verdict counts with no calibration gate (the facts are human ground truth).
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(ai_says, "fake"))
    q = _q(facts if isinstance(facts, list) else [facts])
    rows = grade_question(q, [_obs(answer, r) for r in (1, 2)], None, _ctx(grader))
    by = {(s.check_id, s.repeat): s for s in rows}
    assert (by[("facts_match", 0)].outcome, by[("facts_match", 0)].reason) == VALUES_FOUND
    # JUDGE-1: the judge's verdict is the outcome
    assert by[("correctness", 0)].outcome == ("pass" if ai_says else "fail") and len(grader.calls) == 2
    accuracy = _accuracy(rows)
    assert (accuracy["status"], accuracy["value"], accuracy["evaluable"]) == ("computed", 1.0 if ai_says else 0.0, 1)


def test_wi_m2_05_one_failing_repeat_fails_the_question():
    rows = grade_question(_q(["Q3 revenue was $3.9M"]), [_obs("Q3 revenue was $3.9M.", 1), _obs("Q3 revenue was $4.1M.", 2)],
                          None, _ctx())
    by = {(s.check_id, s.repeat): s for s in rows}
    assert (by[("facts_match", 0)].outcome, by[("facts_match", 0)].reason) == FAIL  # decided by the evaluable repeat
    assert _fix_confidence(rows)["failed_question_ids"] == ["q1"]  # a miss
    # CD2f: facts-only, so the facts check is the answer check: the one evaluable repeat's fail is a wrong answer.
    for trusted in (True, False):  # Calibrated or not
        assert (_accuracy(rows, trusted=trusted)["evaluable"], _accuracy(rows, trusted=trusted)["failed_question_ids"]) == (1, ["q1"])


# --- AC-WI-M2-05.3 and .4: headline values ------------------------------------------------


def test_wi_m2_05_bold_segments_give_normalized_headline_values_plus_a_single_cell():
    answer = "Net revenue was **$3.9M**, up **12%**. Detail: 3,900,000 orders (not bold)."
    values = headline_values(answer, [_cell("3900000.00")])
    assert values == [HeadlineValue("3900000", "$"), HeadlineValue("12", "%"), HeadlineValue("3900000", "")]
    assert [str(v) for v in values] == ["$3900000", "12%", "3900000"]


def test_wi_m2_05_a_text_single_cell_is_a_text_headline_and_multi_cell_results_are_not():
    multi = QueryResult(item_id="i2", columns=[Column(name="a"), Column(name="b")], row_count=1,
                        rows_sample=[["x", "y"]], rows_hash="h")
    assert headline_values(None, [_cell(" SNA-SFO ", "STRING"), multi]) == [HeadlineValue("SNA-SFO", "text")]


@pytest.mark.parametrize(
    "a, b, equal",
    [
        ("**3,900,000**", "**3900000**", True),
        ("**$3.9M**", "**$3,900,000**", True),
        ("**3.9 million**", "**3900000**", True),
        ("**$3.9M**", "**3.9%**", False),
        ("**$3.9M**", "**3.9M**", False),  # currency is a unit
        ("**-$3.9M**", "**$3.9M**", False),  # a negative headline isn't the positive one
        ("**-$3.9M**", "**$-3,900,000**", True),
        ("**−12%**", "**-12%**", True),
        ("**12%**", "**12**", False),
        ("**1.50**", "**1.5**", True),
    ],
)
def test_wi_m2_05_headline_values_compare_by_value_and_unit(a, b, equal):
    assert (headline_values(a) == headline_values(b)) is equal
