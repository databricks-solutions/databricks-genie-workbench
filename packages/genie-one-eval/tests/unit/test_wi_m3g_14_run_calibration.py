"""WI-M3G-14 (uc 1.34 calibrations): grade's calibration step. Each AI judge's kappa is read from one graded run
over its Certified-or-Defined pairs plus planted wrong answers, and the row is written per run, so a later run whose
kappa drops is uncalibrated again (AC-WI-M3G-14.1 to 14.4).

Synthetic data only. The planted judge is a fake: no test calls a model."""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.calibration import BELOW_BAR, CALIBRATED, FEWER_PAIRS, UNCALIBRATED
from genie_one_eval.scorers.calibrate_run import calibrate_run
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine

RUN = "77777777-5555-4555-8555-777777777777"
SCOPE = "finance-revenue"
AT = datetime(2026, 11, 22, 9, 0, tzinfo=timezone.utc)


def _q(n: int, key: str = "certified") -> Question:
    return Question(id=f"g-{n:04d}", question=f"What was net revenue in case {n}?", expected_facts=["net revenue"],
                    key_strength=key)


def _case(n: int, key: str = "certified", answer_value: int | None = None):
    """One question: its key (value 1000 + n), its observation (repeat 1) and its correctness verdict's score
    (repeat 1). ``answer_value`` is what the answer and its result state; the default matches the key."""
    value = 1000 + n
    shown = value if answer_value is None else answer_value
    question = _q(n, key)
    ref = ReferenceResult(columns=[{"name": "net", "type_text": "DECIMAL(12,2)"}], rows=[[value]])
    obs = Observation(
        run_id=RUN, question_id=question.id, repeat=1, identity="app", status="completed", asked_at=AT, polls=1,
        final_answer=f"Net revenue was {shown}.",
        result=[QueryResult(item_id="i1", columns=[Column(name="net")], row_count=1, rows_sample=[[shown]],
                            rows_hash="h")])
    return question, ref, obs


def _score(question_id: str, judge_pass: bool) -> Score:
    return Score(run_id=RUN, question_id=question_id, repeat=1, check_id="correctness", outcome="uncalibrated",
                 grader_kind="ai", evidence={"verdict": "pass" if judge_pass else "fail"})


def _run(cases, judge_pass_of, planted_yes: bool):
    """Calibrate one run. ``judge_pass_of(n)`` is the judge's pass on question n; the planted judge says
    ``planted_yes`` to every planted wrong answer. Returns (the calibration row, the planted answers asked)."""
    questions = [c[0] for c in cases]
    references = {c[0].id: c[1] for c in cases}
    observations = [c[2] for c in cases]
    scores = [_score(q.id, judge_pass_of(i)) for i, (q, _, _) in enumerate(cases, start=1)]
    asked: list[tuple[str, str]] = []

    def judge_planted(wrong, fields):
        asked.append((wrong.item_id, fields["answer"]))
        return planted_yes

    rows = calibrate_run(run_id=RUN, scope_id=SCOPE, scope_version=3, questions=questions, references=references,
                         observations=observations, scores=scores, judge_planted=judge_planted, now=AT)
    [row] = rows
    return row, asked


def test_wi_m3g_14_1_a_judge_agreeing_with_the_value_check_on_items_and_planted_answers_is_calibrated():
    cases = [_case(n) for n in range(1, 16)]
    row, asked = _run(cases, lambda n: True, planted_yes=False)
    assert (row["judge"], row["scope_id"], row["scope_version"]) == ("correctness", SCOPE, 3)
    assert (row["status"], row["reason"], row["pairs"], row["planted"]) == (CALIBRATED, None, 30, 15)
    assert row["kappa"] == 1.0 and row["computed_at"] == AT
    assert len(asked) == 15 and all(answer.startswith("The answer is ") for _, answer in asked)


def test_wi_m3g_14_1_only_certified_or_defined_pairs_count_inferred_ones_do_not():
    cases = [_case(n, "certified") for n in range(1, 16)] + [_case(n, "inferred") for n in range(16, 31)]
    row, _ = _run(cases, lambda n: True, planted_yes=False)
    assert (row["pairs"], row["planted"]) == (30, 15)


def test_wi_m3g_14_key_facts_a_generated_items_planted_answer_is_judged_against_its_keys_facts():
    """benchmark 1.35 key_facts: a generated item carries no facts of its own; grade gives it its key's, so the
    planted wrong answer is asked with those facts, and the pairs are counted as calibration says (each answer's
    verdict against the value check, plus each planted answer; Inferred ones never)."""
    from genie_one_eval.scorers.facts import with_key_facts

    cases = []
    for n in range(1, 16):
        question, ref, obs = _case(n)
        generated = question.model_copy(update={"expected_facts": []})
        cases.append((with_key_facts(generated, ref), ref, obs))
    inferred = _case(16, "inferred")
    cases.append((with_key_facts(inferred[0].model_copy(update={"expected_facts": []}), inferred[1]), *inferred[1:]))
    assert [q.expected_facts for q, _, _ in cases] == [[str(1000 + n)] for n in range(1, 16)] + [[]]
    asked: list[dict] = []

    def judge_planted(wrong, fields):
        asked.append(fields)
        return False

    [row] = calibrate_run(run_id=RUN, scope_id=SCOPE, scope_version=3, questions=[c[0] for c in cases],
                          references={c[0].id: c[1] for c in cases}, observations=[c[2] for c in cases],
                          scores=[_score(c[0].id, True) for c in cases], judge_planted=judge_planted, now=AT)
    assert (row["status"], row["pairs"], row["planted"], row["kappa"]) == (CALIBRATED, 30, 15, 1.0)
    assert [f["expected_facts"] for f in asked] == [[str(1000 + n)] for n in range(1, 16)]


def test_wi_m3g_14_2_a_judge_saying_yes_to_every_planted_wrong_answer_fails_the_bar():
    cases = [_case(n) for n in range(1, 16)]
    row, _ = _run(cases, lambda n: True, planted_yes=True)
    assert (row["status"], row["reason"], row["kappa"]) == (UNCALIBRATED, BELOW_BAR, 0.0)


def test_wi_m3g_14_1_under_thirty_pairs_is_never_calibrated_even_at_perfect_agreement():
    cases = [_case(n) for n in range(1, 4)]  # 3 items + 3 planted = 6 pairs
    row, _ = _run(cases, lambda n: True, planted_yes=False)
    assert row["pairs"] == 6 and row["kappa"] == 1.0
    assert (row["status"], row["reason"]) == (UNCALIBRATED, FEWER_PAIRS)


def test_wi_m3g_14_3_a_later_run_whose_kappa_drops_below_the_bar_is_uncalibrated_on_its_own_row():
    cases = [_case(n) for n in range(1, 16)]
    earlier, _ = _run(cases, lambda n: True, planted_yes=False)
    later, _ = _run(cases, lambda n: n <= 10, planted_yes=False)  # 5 items the judge fails, the value check passes
    assert earlier["status"] == CALIBRATED
    assert later["kappa"] < 0.7 and (later["status"], later["reason"]) == (UNCALIBRATED, BELOW_BAR)


def test_wi_m3g_14_4_a_store_regrade_overwrites_the_runs_calibration_row():
    engine = FakeSqlEngine()
    store = Store(engine, "main", "genie_one_eval")
    store.ensure_tables()
    cases = [_case(n) for n in range(1, 16)]
    first, _ = _run(cases, lambda n: True, planted_yes=False)
    store.upsert_calibrations([first])  # uc 1.34: upserted by (run_id, judge), never deleted
    second, _ = _run(cases, lambda n: True, planted_yes=True)
    store.upsert_calibrations([second])
    rows = [r for r in engine.table("calibrations").rows if r["run_id"] == RUN]
    assert len(rows) == 1 and rows[0]["status"] == UNCALIBRATED


def test_wi_m3g_14_a_calibration_that_fails_writes_the_judge_uncalibrated_calibration_failed():
    # benchmark 1.33: so an earlier reading of the run never stands, and nothing is deleted.
    from genie_one_eval.scorers.calibrate_run import failed_rows

    engine = FakeSqlEngine()
    store = Store(engine, "main", "genie_one_eval")
    store.ensure_tables()
    cases = [_case(n) for n in range(1, 16)]
    first, _ = _run(cases, lambda n: True, planted_yes=False)
    store.upsert_calibrations([first])
    store.upsert_calibrations(failed_rows(run_id=RUN, scope_id=first["scope_id"], scope_version=first["scope_version"],
                                          now=first["computed_at"]))
    [row] = [r for r in engine.table("calibrations").rows if r["run_id"] == RUN]
    assert (row["status"], row["reason"], int(row["pairs"]), row["kappa"]) == (UNCALIBRATED, "calibration_failed", 0, None)
