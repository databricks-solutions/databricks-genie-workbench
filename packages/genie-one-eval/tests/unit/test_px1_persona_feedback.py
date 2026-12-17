"""PX1 (persona runs, Feedback): each persona's repeat is its own trace (contract trace.one_per, persona in the key), so its
rows get their own Feedback and nothing is counted missing.

The sandbox run (two persona groups beside the base, 18 questions, 2 repeats) counted grade.feedback_missing: 1728, which is
16 mapped checks x 2 repeats x 18 questions x 3 askers: every row, base included. The grader keyed a repeat by
(question_id, repeat) alone, so the three askers' traces of one repeat collided, were left out of the trace map, and
evaluate never ran over them. Everything here runs against MLflow's local store, no judge model."""

from __future__ import annotations

import mlflow

from genie_one_eval.contracts.mlflow_conventions import TagKey
from genie_one_eval.scorers import feedback as fb
from genie_one_eval.scorers import grade_by_persona
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.run import evaluate_run, open_run
from genie_one_eval.tracing.build import TraceRun, record_trace

from .helpers import evaluation_dataset
from .test_wi_m2_23_trace_builder import RUN_ID, fixture_obs, local_mlflow  # noqa: F401 (the fixture)
from .test_wi_m2_24_evaluate import LLM, _question, _reference

ASKERS = ("base", "analyst")


def _persona_run(experiment_id: str):
    """One question, two repeats, asked as the base and as the analyst persona: each observation has its own trace."""
    model_id = mlflow.create_external_model(name="g1e-airline-px1", experiment_id=experiment_id).model_id
    mlflow_run_id = open_run(experiment_id, "airline", RUN_ID, {TagKey.RUN_ID: RUN_ID},
                             dataset=evaluation_dataset(experiment_id))
    question = _question(fixture_obs("q01", repeat=1), [])
    trace_run = TraceRun(RUN_ID, "airline", "target", experiment_id, model_id)
    observations = [record_trace(fixture_obs("q01", repeat=r).model_copy(update={"persona": who}), question, trace_run)
                    for who in ASKERS for r in (1, 2)]
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, f"fake {prompt.id}",
                                                              pick=(prompt.choices or (None,))[0]))
    ctx = SlotContext(run_id=RUN_ID, llm_endpoint=LLM, grader=grader,
                      references={question.id: _reference(observations[0])})
    scores = grade_by_persona(question, observations, _reference(observations[0]), ctx)
    return question, observations, scores, mlflow_run_id, model_id


def test_px1_each_persona_repeat_gets_its_own_feedback_and_none_is_counted_missing(local_mlflow):  # noqa: F811
    question, observations, scores, mlflow_run_id, model_id = _persona_run(local_mlflow)
    assert {o.trace_status for o in observations} == {"ok"}
    out = evaluate_run(mlflow_run_id=mlflow_run_id, experiment_id=local_mlflow, model_id=model_id,
                       questions=[question], observations=observations, scores=scores, llm_endpoint=LLM)

    assert not [e for e in out.errors if e.startswith("grade.feedback_missing")], out.errors
    trace_of = {(o.persona, o.repeat): o.trace_id for o in observations}
    mapped = fb.feedback_rows(scores)
    assert mapped and {r.persona for r in mapped} == set(ASKERS)
    by_key = {(r.persona, r.repeat, r.check_id): r for r in out.scores}
    for r in mapped:
        assert by_key[(r.persona, r.repeat, r.check_id)].trace_id == trace_of[(r.persona, r.repeat)], (
            f"{r.persona}/{r.repeat}/{r.check_id} isn't linked to its own persona's trace")


def test_px1_a_persona_trace_carries_its_persona_tag(local_mlflow):  # noqa: F811
    question, observations, _, _, _ = _persona_run(local_mlflow)
    for o in observations:
        assert mlflow.get_trace(o.trace_id).info.tags["g1e.persona"] == o.persona
