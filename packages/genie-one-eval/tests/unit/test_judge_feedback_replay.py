"""Only the Feedback the judge produced for this request may decide a reference disagreement."""

from types import SimpleNamespace

import pandas as pd
import pytest
from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.scorers import run
from genie_one_eval.scorers.ai import GraderError, Judge
from genie_one_eval.scorers.judges import Replay, Requests, judge_feedback, verdicts
from genie_one_eval.scorers.prompts import REFERENCE_WRONG
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.scorers.reference_wrong import judge, key_adjudication

from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401
from .test_wi_m2_24_evaluate import Run
from .test_wi_m3g_13_rubric_and_key_adjudication import RUN, _ctx, _obs, _q
from .test_wi_m3g_21_judges_in_evaluate import FakeJudge, TwoPass

QUESTION = _q("certified")
EVAL = "this-evaluation"


def _attempt(persona="base", repeat=1):
    trace = f"tr-{persona}-{repeat}"
    return _obs("4100000.00", repeat=repeat, answer=f"answer {persona} {repeat}").model_copy(
        update={"persona": persona, "trace_id": trace})


def _produce(requests, obs, pick="reference_right", *, off=False):
    first = judge(QUESTION, obs, _ctx(requests))
    assert (first.outcome, first.reason) == ("not_evaluable", "no_trace")

    def build(*args, **kwargs):
        return lambda inputs: SimpleNamespace(value=pick, rationale="synthetic", error=None)

    gateway = Judge(None, "synthetic", fake_registry(fail=off), build=build)
    key = (QUESTION.id, obs.repeat, REFERENCE_WRONG.id, obs.persona)
    feedback = judge_feedback(requests, key, gateway, run_id=RUN, evaluation_id=EVAL)
    feedback.trace_id = obs.trace_id  # assigned by MLflow when it logs the judge's Feedback
    return feedback


def _result(*entries):
    return SimpleNamespace(result_df=pd.DataFrame({"assessments": [list(entries)]}))


def _replay(requests, observations, landed):
    traced = {(QUESTION.id, str(o.repeat), o.persona): o.trace_id for o in observations}
    answers = verdicts(requests, landed, traced, set(traced.values()))
    return Replay(requests, answers)


def _unavailable(replay, obs):
    score = judge(QUESTION, obs, _ctx(replay))
    assert (score.outcome, score.reason) == ("not_evaluable", "grader_error")
    assert "pick" not in score.evidence and key_adjudication(score, QUESTION) is None


@pytest.mark.parametrize("pick", [
    "genie_one_correct", "reference_wrong", "reference_right", "both_right", "neither", "none_of_these",
])
@pytest.mark.parametrize("off", [False, True])
def test_each_exact_pick_survives_replay_with_the_registry_on_or_off(pick, off):
    requests, obs = Requests(), _attempt()
    feedback = _produce(requests, obs, pick, off=off)
    assert feedback.metadata[c.PROMPT_REGISTRY] == ("off" if off else "registered")
    landed = run.landed_feedback(_result(feedback.to_dictionary()), EVAL)
    score = judge(QUESTION, obs, _ctx(_replay(requests, [obs], landed)))
    assert score.evidence["pick"] == pick
    assert score.outcome == feedback.value == ("fail" if pick == "reference_wrong" else "pass")
    assert (key_adjudication(score, QUESTION) is not None) == (pick == "reference_wrong")
    assert score.evidence.get("prompt_uri") == (None if off else "prompts:/cat.sch.reference_wrong/1")


@pytest.mark.parametrize("field, replacement", [
    ("value", "fail"), (c.VERDICT, "reference_wrong"), (c.VERDICT, "both_right"),  # another pass
    (c.VERDICT, "unknown"), (c.CHECK_ID, "correctness"), (c.PROMPT, "reference_wrong@1"),
    (c.PROMPT_HASH, "0" * 64), (c.SCORER_VERSION, "0"), (c.PROMPT_URI, "prompts:/cat.sch.reference_wrong/9"),
    (c.PROMPT_REGISTRY, "off"), (c.GRADER_MODEL, "other"), (c.EVALUATION_ID, "old"),
    ("source_id", "other@1"), ("rationale", "other answer"),
])
def test_a_changed_judge_feedback_cannot_decide_a_key(field, replacement):
    requests, obs = Requests(), _attempt()
    entry = _produce(requests, obs).to_dictionary()
    target = {"value": entry["feedback"], "source_id": entry["source"], "rationale": entry}.get(field, entry["metadata"])
    assert target[field] != replacement
    target[field] = replacement
    _unavailable(_replay(requests, [obs], run.landed_feedback(_result(entry), EVAL)), obs)


@pytest.mark.parametrize("other", [_attempt("analyst"), _attempt(repeat=2)], ids=["persona", "repeat"])
def test_reordering_is_safe_but_crossing_same_outcome_answers_or_fields_is_not(other):
    requests, obs = Requests(), _attempt()
    a = _produce(requests, obs, "reference_right").to_dictionary()
    b = _produce(requests, other, "neither").to_dictionary()
    assert a["feedback"]["value"] == b["feedback"]["value"] == "pass"
    replay = _replay(requests, [obs, other], run.landed_feedback(_result(b, a), EVAL))
    assert [judge(QUESTION, o, _ctx(replay)).evidence["pick"] for o in (obs, other)] == ["reference_right", "neither"]
    _unavailable(replay, obs.model_copy(update={"final_answer": other.final_answer}))

    a["trace_id"], b["trace_id"] = b["trace_id"], a["trace_id"]
    crossed = _replay(requests, [obs, other], run.landed_feedback(_result(a, b), EVAL))
    _unavailable(crossed, obs)
    _unavailable(crossed, other)


def test_identical_judge_outputs_have_no_durable_request_digest():
    """Protocol boundary: the trace is the only stored link, not a second copy of the request."""
    requests = Requests()
    a = _produce(requests, _attempt())
    b = _produce(requests, _attempt("analyst"))
    assert a.trace_id != b.trace_id and len({r.digest for r in requests.asked.values()}) == 2
    assert (a.name, a.value, a.rationale, a.source, a.metadata) == (b.name, b.value, b.rationale, b.source, b.metadata)


def test_a_second_dispatch_of_the_same_request_cannot_replace_the_first_result():
    requests, obs = Requests(), _attempt()
    entry = _produce(requests, obs).to_dictionary()
    key, = requests.asked
    with pytest.raises(GraderError):
        judge_feedback(requests, key, None, run_id=RUN, evaluation_id=EVAL)  # must stop before asking
    _unavailable(_replay(requests, [obs], run.landed_feedback(_result(entry), EVAL)), obs)


def test_a_changed_first_pass_input_never_reaches_the_judge():
    requests, obs = Requests(), _attempt()
    judge(QUESTION, obs, _ctx(requests))
    [(key, asked)] = requests.asked.items()
    asked.fields["answer"] = _attempt("analyst").final_answer
    gateway = Judge(None, "synthetic", fake_registry(), build=lambda *a, **k: pytest.fail("sent changed fields"))
    with pytest.raises(GraderError) as exc:
        judge_feedback(requests, key, gateway, run_id=RUN, evaluation_id=EVAL)
    assert exc.value.reason == requests.failed[key] == "grader_error"


def test_replay_cannot_borrow_the_same_attempt_from_another_run():
    requests, obs = Requests(), _attempt()
    entry = _produce(requests, obs).to_dictionary()
    replay = _replay(requests, [obs], run.landed_feedback(_result(entry), EVAL))
    [(key, asked)] = requests.asked.items()
    with pytest.raises(GraderError):
        replay.grade(asked.prompt, asked.fields, run_id="other", at=(key[0], key[1], key[3]))


def test_a_request_that_never_ran_cannot_take_a_neighbors_current_feedback():
    requests, obs = Requests(), _attempt()
    judge(QUESTION, obs, _ctx(requests))
    entry = _produce(requests, _attempt("analyst"), "reference_wrong").to_dictionary()
    entry["trace_id"] = obs.trace_id
    _unavailable(_replay(requests, [obs], run.landed_feedback(_result(entry), EVAL)), obs)


def test_an_unissued_pick_on_the_current_evaluation_cannot_claim_to_be_legacy():
    requests, obs = Requests(), _attempt()
    judge(QUESTION, obs, _ctx(requests))
    entry = _produce(Requests(), obs, "reference_wrong").to_dictionary()
    entry["feedback"]["value"] = "uncalibrated"
    _unavailable(_replay(requests, [obs], run.landed_feedback(_result(entry), EVAL)), obs)


def test_two_first_pass_requests_with_the_same_key_but_different_evidence_are_not_one_answer():
    requests, obs = Requests(), _attempt()
    judge(QUESTION, obs, _ctx(requests))
    [(key, first)] = requests.asked.items()
    different = obs.model_copy(update={"final_answer": "A different answer"})
    judge(QUESTION, different, _ctx(requests))
    assert requests.asked[key] == first
    gateway = Judge(None, "synthetic", fake_registry(), build=lambda *a, **k: pytest.fail("ambiguous request"))
    with pytest.raises(GraderError):
        judge_feedback(requests, key, gateway, run_id=RUN, evaluation_id=EVAL)
    for observation in (obs, different):
        _unavailable(_replay(requests, [observation], {}), observation)


def test_an_extra_scorer_error_cannot_hide_beside_a_valued_feedback():
    requests, obs = Requests(), _attempt()
    entry = _produce(requests, obs).to_dictionary()
    frame = _result(entry, {**entry, "feedback": {"error": "unavailable"}})
    _unavailable(_replay(requests, [obs], run.landed_feedback(frame, EVAL)), obs)


@pytest.mark.parametrize("case", ["mirror", "opposite", "same_binary", "duplicate", "old", "crossed"])
def test_result_and_stored_feedback_must_agree_on_the_current_decision(monkeypatch, case):
    requests, obs = Requests(), _attempt()
    frame = _produce(requests, obs)
    pick = {"opposite": "reference_wrong", "same_binary": "both_right"}.get(case, "reference_right")
    stored = _produce(Requests(), obs, pick)
    if case == "old":
        stored.metadata[c.EVALUATION_ID] = "previous"
        stored.metadata[c.VERDICT] = "neither"
    if case == "crossed":
        stored.trace_id = "another-trace"
    assessments = [stored, stored] if case == "duplicate" else [stored]
    trace = SimpleNamespace(info=SimpleNamespace(assessments=assessments))
    monkeypatch.setattr(run, "load_traces", lambda ids: {obs.trace_id: trace})
    result = _result(frame.to_dictionary())
    if case == "crossed":
        with pytest.raises(run.ParityError):
            run.landed_feedback(result, EVAL, trace_ids=[obs.trace_id])
        return
    replay = _replay(requests, [obs], run.landed_feedback(result, EVAL, trace_ids=[obs.trace_id]))
    if case in ("mirror", "old"):
        assert judge(QUESTION, obs, _ctx(replay)).evidence["pick"] == "reference_right"
    else:
        _unavailable(replay, obs)


def test_stored_fallback_never_relabels_another_traces_feedback(monkeypatch):
    requests, obs = Requests(), _attempt()
    feedback = _produce(requests, obs)
    feedback.trace_id = _attempt("analyst").trace_id
    trace = SimpleNamespace(info=SimpleNamespace(assessments=[feedback]))
    monkeypatch.setattr(run, "load_traces", lambda ids: {obs.trace_id: trace})
    with pytest.raises(run.ParityError):
        run.landed_feedback(_result(), EVAL, trace_ids=[obs.trace_id])


@pytest.mark.parametrize("count", [0, 1, 2])
@pytest.mark.parametrize("stored", [False, True], ids=["frame", "stored"])
def test_exactly_one_feedback_is_required_in_either_read_path(monkeypatch, count, stored):
    requests, obs = Requests(), _attempt()
    feedback = _produce(requests, obs, "reference_wrong")
    trace = SimpleNamespace(info=SimpleNamespace(assessments=[feedback] * count))
    monkeypatch.setattr(run, "load_traces", lambda ids: {obs.trace_id: trace})
    frame = _result() if stored else _result(*[feedback.to_dictionary()] * count)
    landed = run.landed_feedback(frame, EVAL, trace_ids=[obs.trace_id] if stored else [])
    replay = _replay(requests, [obs], landed)
    if count == 1:
        assert judge(QUESTION, obs, _ctx(replay)).evidence["pick"] == "reference_wrong"
    else:
        _unavailable(replay, obs)


def test_tampered_current_feedback_fails_parity_and_keeps_exact_scores(local_mlflow, monkeypatch):  # noqa: F811
    two = TwoPass(Run(local_mlflow))
    real = run.landed_feedback

    def stale_pin(*args, **kwargs):
        landed = real(*args, **kwargs)
        entry = next(a for entries in landed.values() for a in entries if c.VERDICT in a["metadata"])
        entry["metadata"][c.PROMPT_HASH] = "0" * 64
        return landed

    monkeypatch.setattr(run, "landed_feedback", stale_pin)
    result = two.evaluate(FakeJudge())
    assert result.errors == ["grade.evaluate: ParityError"]
    assert all(s.trace_id is None for s in result.scores)
    assert [s for s in result.scores if s.grader_kind == "exact"] == [s for s in two.first if s.grader_kind == "exact"]
    assert all(isinstance(answer, GraderError) for answer in two.answered[-1].values())
