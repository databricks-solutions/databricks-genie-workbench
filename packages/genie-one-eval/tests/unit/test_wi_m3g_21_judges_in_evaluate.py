"""F-128 (mlflow_conventions 1.9 ``judges.grade``): the AI checks are judged inside ``mlflow.genai.evaluate``
on each repeat's verified trace, and the rows written are the cascade's second pass over the judges' answers.

On MLflow's local store (``local_mlflow``) with the WI-M2-24 run: 3 questions x 2 repeats, q03's second trace
failed. That run's evidence stops every AI check before its grader (no metadata reader, no expected facts), so the
three AI slots here always ask, through the real ``ai_score``; the cascade, Requests, evaluate and Replay are the
package's. The judge is a fake with ``scorers.ai.Judge``'s shape, reading its prompts from a fake registry; no model
is called."""

from __future__ import annotations

from dataclasses import replace

import mlflow
import mlflow.genai
import pytest

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.scorers import BUILT, active_slots, grade_question
from genie_one_eval.scorers.ai import FakeGrader, GraderError, Verdict, ai_score
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.feedback import feedback_rows
from genie_one_eval.scorers.judges import NO_TRACE, Replay, Requests, _digest, verdicts
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY, CORRECTNESS, GROUNDEDNESS, REFERENCE_WRONG
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.scorers.run import EVALUATE_ERROR

from .test_wi_m2_23_trace_builder import RUN_ID, local_mlflow  # noqa: F401 (the fixture)
from .test_wi_m2_24_evaluate import LLM, Run, _reference, feedbacks_on, parity_problems

FAILED_TRACE = ("q03", 2)
JUDGED = (CONTEXT_SUFFICIENCY, GROUNDEDNESS, CORRECTNESS)


def _asks(prompt):
    def run(question, observations, ctx):
        return [ai_score(o, prompt.id, prompt, {"question": question.question, "repeat": o.repeat}, ctx)
                for o in sorted(observations, key=lambda o: o.repeat)]
    return run


SLOTS = active_slots({**BUILT, **{p.id: _asks(p) for p in JUDGED}})


class FakeJudge:
    """``scorers.ai.Judge``'s shape: ``ask(prompt, fields, run_id) -> (Verdict, Registered)``. ``fail(prompt)`` gives
    the GraderError to raise, or None."""

    def __init__(self, fail=lambda prompt: None):
        self.model = LLM
        self.prompts = fake_registry()
        self.fail = fail
        self.asked: list[tuple[str, dict]] = []

    def prepare(self, pins):  # Judge.prepare's shape: each pin's registry outcome, resolved before evaluate
        for pin in pins:
            self.prompts.resolve(pin)

    def ask(self, prompt, fields, *, run_id):
        assert run_id == RUN_ID
        self.asked.append((prompt.ref, fields))
        error = self.fail(prompt)
        if error is not None:
            raise error
        return answer(prompt, fields), self.prompts.resolve(prompt)


def answer(prompt, fields) -> Verdict:
    """A verdict that depends on what the judge was sent, so an answer given for another repeat's or question's
    fields shows up in its row and its Feedback."""
    seed = int(_digest({"prompt": prompt.ref, **fields}), 16)
    pick = prompt.choices[seed % len(prompt.choices)] if prompt.choices else None
    return Verdict(seed % 2 == 0, f"judged {prompt.id} on {seed % 10_000:04d}", pick=pick)


def _said(verdict: Verdict) -> str:
    return verdict.pick or ("pass" if verdict.passed else "fail")


class TwoPass:
    """The grade phase's two passes (pipeline._grade): ``Requests`` first, then ``Replay`` over the answers."""

    def __init__(self, run: Run):
        self.run, self.requests, self.ctxs = run, Requests(), []
        self.first: list = []
        for q in run.questions:
            obs = [o for o in run.observations if o.question_id == q.id]
            ctx = SlotContext(run_id=RUN_ID, llm_endpoint=LLM, grader=self.requests,
                              references={q.id: _reference(obs[0])})
            self.ctxs.append((q, obs, ctx))
            self.first += grade_question(q, obs, _reference(obs[0]), ctx, SLOTS)
        self.answered: list[dict] = []

    def regrade(self, answers):
        self.answered.append(answers)
        out = []
        for q, obs, ctx in self.ctxs:
            out += grade_question(q, obs, _reference(obs[0]), replace(ctx, grader=Replay(self.requests, answers)),
                                  SLOTS)
        return out

    def evaluate(self, judge, **kw):
        return self.run.evaluate(scores=self.first, requests=self.requests, judge=judge, regrade=self.regrade, **kw)


@pytest.fixture
def two(local_mlflow):  # noqa: F811
    return TwoPass(Run(local_mlflow))


def _ai(rows):
    return [r for r in rows if r.grader_kind == "ai" and r.repeat >= 1]


def _traced_keys(run) -> set[tuple[str, int]]:
    return {(o.question_id, o.repeat) for o in run.observations if o.trace_status == "ok"}


def test_wi_m3g_21_the_first_pass_records_each_ai_check_and_judges_none(two):
    asked = [r for r in _ai(two.first) if (r.question_id, r.repeat, r.check_id, "base") in two.requests.asked]
    assert len(asked) == len(two.requests.asked) == 3 * len(two.run.observations)
    assert all((r.outcome, r.reason) == ("not_evaluable", NO_TRACE) for r in asked)
    assert {k[2] for k in two.requests.asked} == {p.id for p in JUDGED}


def test_wi_m3g_21_each_ai_check_is_judged_on_its_verified_trace_and_its_row_carries_the_verdict(two):
    """G-JDG-11, with three judges: each verdict is exactly one row, with its trace, its outcome the verdict
    (JUDGE-1)."""
    judge = FakeJudge()
    out = two.evaluate(judge)
    traced = _traced_keys(two.run)
    # One judge call per request on a verified trace; none for the repeat whose trace failed.
    expected = sorted((k[2], k) for k in two.requests.asked if k[:2] in traced)
    assert sorted(ref.split("@")[0] for ref, _ in judge.asked) == [check for check, _ in expected]
    for key, asked in two.requests.asked.items():
        [row] = [r for r in out.scores if (r.question_id, r.repeat, r.check_id, "base") == key]
        if key[:2] in traced:
            assert row.outcome in ("pass", "fail") and row.reason is None, key
            assert row.outcome == row.evidence["verdict"], key
            assert row.trace_id == two.run.trace_of(*key[:2]), key
            assert row.evidence["prompt_uri"] == f"prompts:/cat.sch.{asked.prompt.id}/1"
        else:
            assert (row.outcome, row.reason, row.trace_id) == ("not_evaluable", NO_TRACE, None), key
    traces = [o.trace_id for o in two.run.observations]
    assert parity_problems(out.scores, feedbacks_on(traces), two.run.trace_of) == []
    missing = [r for r in feedback_rows(out.scores) if (r.question_id, r.repeat) == FAILED_TRACE]
    assert out.errors == [f"grade.feedback_missing: {len(missing)}"]  # only the failed trace's rows


def test_wi_m3g_21_each_judge_call_is_sent_its_own_requests_fields_and_its_verdict_lands_on_that_row(two):
    """Review r1 P1-1: per (question, repeat, check), the fields the judge got are the ones that request recorded,
    and the Delta row and its Feedback carry the verdict for exactly those fields."""
    judge = FakeJudge()
    out = two.evaluate(judge)
    traced = _traced_keys(two.run)
    mine = {key: asked for key, asked in two.requests.asked.items() if key[:2] in traced}
    assert sorted((ref, _digest(fields)) for ref, fields in judge.asked) == sorted(
        (asked.prompt.ref, asked.digest) for asked in mine.values())
    said = set()
    for key, asked in mine.items():
        expected = answer(asked.prompt, asked.fields)
        [row] = [r for r in out.scores if (r.question_id, r.repeat, r.check_id, "base") == key]
        assert (row.outcome, row.reason) == (_said(expected), None), key
        assert (row.evidence["verdict"], row.evidence["rationale"]) == (_said(expected), expected.rationale), key
        [fb] = [f for f in feedbacks_on([row.trace_id]) if f.name == key[2]]
        assert (fb.metadata[conventions.VERDICT], fb.rationale) == (_said(expected), expected.rationale), key
        said.add(_said(expected))
    assert said == {"pass", "fail"}  # the fixture mixes verdicts, so a swapped answer can't hide


def test_wi_m3g_21_the_rows_equal_a_one_pass_grade_with_the_same_answers(two):
    """Parity: judging inside evaluate changes where the verdict comes from, not what the cascade makes of it."""
    out = two.evaluate(FakeJudge())
    grader = FakeGrader(answer=answer)
    for q, obs, ctx in two.ctxs:
        if q.id == FAILED_TRACE[0]:
            continue  # its failed trace has no verdict, so its rows differ by design
        direct = grade_question(q, obs, _reference(obs[0]), replace(ctx, grader=grader), SLOTS)
        mine = [r for r in out.scores if r.question_id == q.id]
        assert [r.model_dump(exclude={"trace_id", "evidence"}) for r in mine] == [
            r.model_dump(exclude={"trace_id", "evidence"}) for r in direct]
        assert [r.evidence.get("verdict") for r in mine] == [r.evidence.get("verdict") for r in direct]


def test_wi_m3g_21_a_judged_feedback_holds_the_verdict_and_the_registry_version(two):
    out = two.evaluate(FakeJudge())
    judged = [r for r in _ai(out.scores) if r.outcome in ("pass", "fail")]
    assert len(judged) == 3 * len(_traced_keys(two.run))
    for row in judged:
        [fb] = [f for f in feedbacks_on([row.trace_id]) if f.name == row.check_id]
        assert (fb.value, fb.source.source_type) == (row.outcome, "LLM_JUDGE")  # JUDGE-1: the value is the verdict
        meta = fb.metadata
        asked = two.requests.asked[(row.question_id, row.repeat, row.check_id, "base")]
        prompt = asked.prompt
        assert meta[conventions.VERDICT] == _said(answer(prompt, asked.fields))
        assert meta[conventions.PROMPT_URI] == f"prompts:/cat.sch.{prompt.id}/1"
        assert (meta[conventions.PROMPT], meta[conventions.GRADER_MODEL]) == (prompt.ref, LLM)


@pytest.mark.parametrize("error, reason", [
    (GraderError.because("prompt_registry_unavailable", "prompt_registry_unavailable"), "prompt_registry_unavailable"),
    (GraderError("ValueError: the judge failed"), "grader_error"),
])
def test_wi_m3g_21_a_judge_that_fails_leaves_its_check_not_evaluable_and_the_rest_judged(two, error, reason):
    out = two.evaluate(FakeJudge(fail=lambda prompt: error if prompt.id == GROUNDEDNESS.id else None))
    traced = _traced_keys(two.run)
    failed = [r for r in _ai(out.scores) if r.check_id == GROUNDEDNESS.id and (r.question_id, r.repeat) in traced]
    assert len(failed) == len(traced)
    assert all((r.outcome, r.reason, r.trace_id) == ("not_evaluable", reason, None) for r in failed)
    others = [r for r in _ai(out.scores) if r.check_id == CORRECTNESS.id and (r.question_id, r.repeat) in traced]
    assert len(others) == len(traced) and all(r.outcome in ("pass", "fail") and r.trace_id for r in others)
    assert not any(e.startswith(EVALUATE_ERROR) for e in out.errors)  # one judge failing isn't evaluate's


def test_wi_m3g_21_evaluate_failing_judges_nothing_and_keeps_the_exact_rows(two, monkeypatch):
    def broken(**kwargs):
        raise RuntimeError("evaluate broke")

    monkeypatch.setattr(mlflow.genai, "evaluate", broken)
    judge = FakeJudge()
    out = two.evaluate(judge)
    assert judge.asked == [] and out.errors == [f"{EVALUATE_ERROR}: RuntimeError"]
    asked = [r for r in out.scores if (r.question_id, r.repeat, r.check_id, "base") in two.requests.asked]
    assert len(asked) == len(two.requests.asked) and all((r.outcome, r.reason) == ("not_evaluable", "grader_error") for r in asked)
    exact = [r.model_dump() for r in out.scores if r.grader_kind != "ai"]
    assert exact == [r.model_dump() for r in two.first if r.grader_kind != "ai"]
    assert all(r.trace_id is None for r in out.scores)


def test_wi_m3g_21_with_no_mlflow_run_the_ai_checks_stay_no_trace(two):
    out = two.evaluate(FakeJudge(), mlflow_run_id=None)
    assert out.scores == two.first and two.answered == []


# --- verdicts and Replay, without MLflow ------------------------------------------------------------------------

KEY = ("q01", 1, GROUNDEDNESS.id, "base")  # A request is keyed by its asker too


def _requests() -> Requests:
    requests = Requests()
    with pytest.raises(GraderError):
        requests.grade(GROUNDEDNESS, {"answer": "a"}, run_id=RUN_ID, at=("q01", 1, "base"))
    return requests


def _landed(*values, meta=None):
    return {("t1", GROUNDEDNESS.id): [{"feedback": {"value": v}, "metadata": meta or {conventions.VERDICT: "pass"},
                                       "rationale": "r"} for v in values]}


@pytest.mark.parametrize("landed, traced, judged, reason", [
    (_landed("uncalibrated"), {}, {"t1"}, NO_TRACE),  # the repeat has no trace
    (_landed("uncalibrated"), {("q01", "1", "base"): "t1"}, set(), NO_TRACE),  # its trace wasn't judged
    (_landed(), {("q01", "1", "base"): "t1"}, {"t1"}, "grader_error"),  # nothing landed
    (_landed("uncalibrated", "uncalibrated"), {("q01", "1", "base"): "t1"}, {"t1"}, "grader_error"),  # two landed
    (_landed(None), {("q01", "1", "base"): "t1"}, {"t1"}, "grader_error"),  # a scorer error: no value
    (_landed("uncalibrated", meta={conventions.VERDICT: "maybe"}), {("q01", "1", "base"): "t1"}, {"t1"}, "grader_error"),
])
def test_wi_m3g_21_a_request_without_one_usable_verdict_gets_its_reason(landed, traced, judged, reason):
    got = verdicts(_requests(), landed, traced, judged)[KEY]
    assert isinstance(got, GraderError) and got.reason == reason


def test_wi_m3g_21_a_failed_judges_cause_wins_over_what_landed():
    requests = _requests()
    requests.fail(KEY, "prompt_mismatch")
    got = verdicts(requests, _landed("uncalibrated"), {("q01", "1", "base"): "t1"}, {"t1"})[KEY]
    assert isinstance(got, GraderError) and got.reason == "prompt_mismatch"


def test_wi_m3g_21_a_pick_judges_landed_answer_is_its_pick_and_off_its_choices_is_none():
    requests = Requests()
    with pytest.raises(GraderError):
        requests.grade(REFERENCE_WRONG, {"answer": "a"}, run_id=RUN_ID, at=("q01", 1, "base"))
    key, traced = ("q01", 1, REFERENCE_WRONG.id, "base"), {("q01", "1", "base"): "t1"}

    def landed(pick):
        return {("t1", REFERENCE_WRONG.id): [{"feedback": {"value": "uncalibrated"}, "rationale": "r",
                                              "metadata": {conventions.VERDICT: pick}}]}

    got = verdicts(requests, landed(REFERENCE_WRONG.choices[-1]), traced, {"t1"})[key]
    assert (got.passed, got.pick) == (False, REFERENCE_WRONG.choices[-1])
    for off in ("pass", "maybe", None):
        got = verdicts(requests, landed(off), traced, {"t1"})[key]
        assert isinstance(got, GraderError) and got.reason == "grader_error", off


def test_wi_m3g_21_one_landed_verdict_is_read_back():
    meta = {conventions.VERDICT: "fail", conventions.PROMPT_URI: "prompts:/cat.sch.groundedness/1"}
    got = verdicts(_requests(), _landed("uncalibrated", meta=meta), {("q01", "1", "base"): "t1"}, {"t1"})[KEY]
    assert (got.passed, got.rationale, got.uri) == (False, "r", "prompts:/cat.sch.groundedness/1")


@pytest.mark.parametrize("prompt, fields, at", [
    (GROUNDEDNESS, {"answer": "b"}, ("q01", 1, "base")),  # other fields
    (CORRECTNESS, {"answer": "a"}, ("q01", 1, "base")),  # a request the first pass didn't make
    (GROUNDEDNESS, {"answer": "a"}, ("q01", 2, "base")),  # another repeat
    (GROUNDEDNESS, {"answer": "a"}, ("q01", 1, "analyst")),  # another asker's repeat
])
def test_wi_m3g_21_the_replay_never_answers_a_request_the_first_pass_didnt_make(prompt, fields, at):
    replay = Replay(_requests(), {KEY: Verdict(True, "r")})
    with pytest.raises(GraderError) as caught:
        replay.grade(prompt, fields, run_id=RUN_ID, at=at)
    assert caught.value.reason == "grader_error"
    assert replay.grade(GROUNDEDNESS, {"answer": "a"}, run_id=RUN_ID, at=("q01", 1, "base")).passed is True


# --- review r1 P2-2: grade's MLflow boundary failing before evaluate -----------------------------------------------

class _Store:
    def __init__(self):
        self.run, self.upserted = {"config_json": "{}"}, []

    def get_run(self, run_id):
        return self.run

    def update_run(self, run_id, **kw):
        self.run.update(kw)

    def upsert_scores(self, rows):
        self.upserted.append(list(rows))


@pytest.mark.parametrize("step", ["grade.resync", "grade.evaluate"])
def test_wi_m3g_21_a_boundary_failure_before_evaluate_leaves_every_asked_check_grader_error(two, monkeypatch, step):
    """Not ``no_trace``: the repeat may well have its trace; the judging failed, as evaluate's own failure says."""
    import json
    from types import SimpleNamespace

    import genie_one_eval.pipeline as pipeline
    import genie_one_eval.scorers.run as run_mod

    def broken(*a, **k):
        raise RuntimeError("MLflow down")

    monkeypatch.setattr(pipeline, "_synced", broken if step == "grade.resync" else lambda *a, **k: {})
    monkeypatch.setattr(run_mod, "evaluate_run", broken)
    s = SimpleNamespace(store=_Store(), judge=FakeJudge())
    out = pipeline._mlflow_after_scores(RUN_ID, SimpleNamespace(llm_endpoint=LLM), [], {}, two.first,
                                        SimpleNamespace(experiment_id="1", model_id=None), s,
                                        requests=two.requests, regrade=two.regrade)
    asked = [r for r in out if (r.question_id, r.repeat, r.check_id, "base") in two.requests.asked]
    assert len(asked) == len(two.requests.asked)
    assert all((r.outcome, r.reason, r.trace_id) == ("not_evaluable", "grader_error", None) for r in asked)
    assert [r.model_dump() for r in out if r.grader_kind != "ai"] == [
        r.model_dump() for r in two.first if r.grader_kind != "ai"]
    assert s.store.upserted == [out]  # Delta holds what's returned
    assert json.loads(s.store.run["config_json"])["mlflow_errors"] == [f"{step}: RuntimeError"]
