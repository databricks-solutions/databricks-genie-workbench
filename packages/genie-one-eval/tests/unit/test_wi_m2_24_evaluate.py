"""Grading runs mlflow.genai.evaluate over the recorded traces, and the Feedback
equals the Delta scores (AC-WI-M2-24.1 to .5).

Everything runs against MLflow's local store under a tmp dir (``local_mlflow``), with code
scorers only: no judge model is called (the AI rows come from a FakeGrader in the cascade).
The mapping under test (scorers/feedback.py): each per-repeat row gets one Feedback on its
repeat's trace; repeat-0 rows and rows a later tier deferred to an earlier tier get none.
"""

from __future__ import annotations

from pathlib import Path

import mlflow
import mlflow.genai
import pytest
from mlflow.entities import Feedback

from genie_one_eval.contracts.mlflow_conventions import TagKey
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers import feedback as fb
from genie_one_eval.scorers import run as run_mod
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.feedback import cascade_scorers, deferred, feedback_for, feedback_rows
from genie_one_eval.scorers.prompts import PICK_PROMPTS, PROMPTS
from genie_one_eval.scorers.run import Evaluation, evaluate_run, expectations_for, open_run
from genie_one_eval.targets.fake import FakeGenieOneTarget
from genie_one_eval.tracing.build import TraceRun, record_trace

from .helpers import evaluation_dataset
from .test_wi_m1_09_layering import ENGINE_SRC
from .test_wi_m2_23_trace_builder import RUN_ID, fixture_obs, local_mlflow  # noqa: F401 (the fixture)

OUTCOMES = {"pass", "fail", "not_evaluable", "uncalibrated"}
LLM = "databricks-claude-sonnet-4"
PROMPT_BY_REF = {p.ref: p for p in (*PROMPTS, *PICK_PROMPTS)}


def _question(obs: Observation, facts: list[str]) -> Question:
    sql = obs.query_items[0].sql if obs.query_items else None
    return Question(id=obs.question_id, question=f"What does {obs.question_id} ask?", expected_facts=facts,
                    reference_sql=sql, persona="analyst")


def _reference(obs: Observation) -> ReferenceResult | None:
    if not obs.result:
        return None
    r = obs.result[0]
    return ReferenceResult(columns=[c.model_dump() for c in r.columns], rows=r.rows_sample)


class Run:
    """One run: 2 questions x 2 repeats with traces, and one repeat whose trace failed."""

    def __init__(self, experiment_id: str):
        self.experiment_id = experiment_id
        self.model_id = mlflow.create_external_model(name="g1e-airline", experiment_id=experiment_id).model_id
        self.mlflow_run_id = open_run(experiment_id, "airline", RUN_ID, {TagKey.RUN_ID: RUN_ID},
                                      dataset=evaluation_dataset(experiment_id))
        names = ["q01", "q02", "q03"]
        self.observations: list[Observation] = []
        self.questions: list[Question] = []
        for i, name in enumerate(names):
            repeats = [fixture_obs(name, repeat=r) for r in (1, 2)]
            # q01's fact is missing from the answer: facts_match fails and correctness defers.
            facts = ['The count is "zzz-not-in-any-answer"'] if i == 0 else []
            q = _question(repeats[0], facts)
            self.questions.append(q)
            run = TraceRun(RUN_ID, "airline", "target", experiment_id, self.model_id)
            for obs in repeats:
                if name == "q03" and obs.repeat == 2:  # the build failed, and the retry too
                    self.observations.append(obs.model_copy(update={"trace_status": "failed"}))
                else:
                    self.observations.append(record_trace(obs, q, run))
        assert all(o.trace_status == "ok" for o in self.observations if (o.question_id, o.repeat) != ("q03", 2))
        grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, f"fake {prompt.id}", pick=(prompt.choices or (None,))[0]))
        self.scores: list[Score] = []
        for q in self.questions:
            obs = [o for o in self.observations if o.question_id == q.id]
            ctx = SlotContext(run_id=RUN_ID, llm_endpoint=LLM, grader=grader, references={q.id: _reference(obs[0])})
            self.scores += grade_question(q, obs, _reference(obs[0]), ctx)

    def evaluate(self, **kw) -> Evaluation:
        args = dict(mlflow_run_id=self.mlflow_run_id, experiment_id=self.experiment_id, model_id=self.model_id,
                    questions=self.questions, observations=self.observations, scores=self.scores, llm_endpoint=LLM)
        return evaluate_run(**(args | kw))

    def trace_of(self, question_id: str, repeat: int) -> str | None:
        return next(o.trace_id for o in self.observations if (o.question_id, o.repeat) == (question_id, repeat))


@pytest.fixture
def run(local_mlflow):  # noqa: F811
    return Run(local_mlflow)


def feedbacks_on(trace_ids, evaluation_runs: set[str] | None = None) -> list[Feedback]:
    out = []
    for tid in {t for t in trace_ids if t}:
        for a in mlflow.get_trace(tid).info.assessments:
            if isinstance(a, Feedback) and (evaluation_runs is None or a.metadata.get(fb.EVALUATION_KEY) in evaluation_runs):
                out.append(a)
    return out


def parity_problems(rows: list[Score], feedbacks: list[Feedback], trace_of) -> list[str]:
    """AC-WI-M2-24.4, both directions, over the mapping: each mapped row has exactly one Feedback
    on its repeat's trace with its outcome, and carries that trace_id; each Feedback has exactly
    one mapped row; an unmapped row carries no trace_id and has no Feedback."""
    problems = []
    mapped = feedback_rows(rows)
    mapped_ids = {id(r) for r in mapped}
    for r in rows:
        tid = trace_of(r.question_id, r.repeat) if r.repeat >= 1 else None
        mine = [f for f in feedbacks if (f.trace_id, f.name) == (tid, r.check_id)] if tid else []
        if id(r) in mapped_ids and tid is None:  # its trace is missing: counted, never linked
            if r.trace_id is not None:
                problems.append(f"row {r.question_id}/{r.repeat}/{r.check_id}: linked with no trace")
        elif id(r) in mapped_ids:
            if len(mine) != 1 or mine[0].value != r.outcome or r.trace_id != tid:
                problems.append(f"row {r.question_id}/{r.repeat}/{r.check_id}: {len(mine)} Feedback, trace {r.trace_id}")
        elif r.trace_id is not None or mine:
            problems.append(f"unmapped row {r.question_id}/{r.repeat}/{r.check_id} has a trace or a Feedback")
    for f in feedbacks:
        owners = [r for r in mapped if r.check_id == f.name and trace_of(r.question_id, r.repeat) == f.trace_id]
        if len(owners) != 1:
            problems.append(f"Feedback {f.trace_id}/{f.name}: {len(owners)} rows")
    return problems


def _same_delta(out: list[Score], scores: list[Score]) -> bool:
    return [s.model_dump(exclude={"trace_id"}) for s in out] == [s.model_dump(exclude={"trace_id"}) for s in scores]


# --- AC-WI-M2-24.1: evaluate once, over the traces, no predict_fn ------------------------


def test_wi_m2_24_evaluate_is_called_once_with_traces_expectations_scorers_and_model(run, monkeypatch):
    calls = []
    real = mlflow.genai.evaluate

    def recording(*args, **kwargs):
        calls.append((args, kwargs))
        return real(*args, **kwargs)

    monkeypatch.setattr(mlflow.genai, "evaluate", recording)
    target = FakeGenieOneTarget({})
    out = run.evaluate()
    assert target.calls == [] and target.probes == 0  # grading asks nothing
    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args == () and set(kwargs) == {"data", "scorers", "model_id"}  # no predict_fn
    assert kwargs["model_id"] == run.model_id
    data = kwargs["data"]
    assert list(data.columns) == ["trace", "expectations"]
    traced = sorted((o.question_id, o.repeat) for o in run.observations if o.trace_status == "ok")
    assert sorted((t.info.tags["g1e.question_id"], int(t.info.tags["g1e.repeat"])) for t in data["trace"]) == traced
    by_id = {q.id: q for q in run.questions}
    for t, exp in zip(data["trace"], data["expectations"]):
        assert exp == expectations_for(by_id[t.info.tags["g1e.question_id"]])
    assert [s.name for s in kwargs["scorers"]] == fb.check_ids(run.scores)
    assert out.errors == ["grade.feedback_missing: " + str(len([r for r in feedback_rows(run.scores)
                                                                  if (r.question_id, r.repeat) == ("q03", 2)]))]


def test_wi_m2_24_the_scorers_follow_the_cascade_order(run):
    names = fb.check_ids(run.scores)
    assert names[:2] == ["rows_match", "citation_match"]
    assert names == [c for c in fb.CHECK_ORDER if c in names]
    planted = [*run.scores, run.scores[0].model_copy(update={"check_id": "zz_new_check", "grader_ref": "exact.zz@1"})]
    assert fb.check_ids(planted)[-1] == "zz_new_check"  # a check the order doesn't know goes last


# --- AC-WI-M2-24.2: a later tier returns no verdict where an earlier tier decided --------


def _row(check_id, outcome, reason=None, repeat=1, kind="exact", ref=None, question_id="q01") -> Score:
    return Score(run_id=RUN_ID, question_id=question_id, repeat=repeat, check_id=check_id, outcome=outcome, reason=reason,
                 grader_kind=kind, grader_ref=ref or f"exact.{check_id}@1")


DECIDED = [
    _row("facts_match", "fail", "expected_value_missing"),
    _row("correctness", "not_evaluable", "expected_value_missing", kind="ai", ref="correctness@1"),
    _row("rows_match", "pass"),
    _row("reference_wrong", "not_evaluable", "rows_matched", kind="ai", ref="reference_wrong@2"),
]


class _Trace:
    def __init__(self, question_id="q01", repeat="1", run_id=RUN_ID):
        self.info = type("Info", (), {"tags": {"g1e.run_id": run_id, "g1e.question_id": question_id, "g1e.repeat": repeat}})()


def test_wi_m2_24_a_later_tier_returns_no_verdict_where_an_earlier_tier_decided():
    assert [deferred(r, DECIDED) for r in DECIDED] == [False, True, False, True]
    scorers = {s.name: s for s in cascade_scorers(DECIDED, run_id=RUN_ID, evaluation_id="e")}
    assert set(scorers) == {"facts_match", "rows_match"}  # the deferred checks have no mapped row at all
    with_other = [*DECIDED, _row("correctness", "pass", kind="ai", ref="correctness@1", repeat=2)]
    scorers = {s.name: s for s in cascade_scorers(with_other, run_id=RUN_ID, evaluation_id="e")}
    assert scorers["correctness"].run(trace=_Trace(repeat="1")) is None  # deferred on repeat 1: no verdict
    assert scorers["correctness"].run(trace=_Trace(repeat="2")).value == "pass"  # JUDGE-1: the verdict
    assert scorers["rows_match"].run(trace=_Trace(repeat="1")).value == "pass"


@pytest.mark.parametrize(
    "rows",
    [
        [_row("facts_match", "not_evaluable", "values_found"),  # the earlier tier didn't decide
         _row("correctness", "not_evaluable", "expected_value_missing", kind="ai", ref="correctness@1")],
        [_row("facts_match", "fail", "expected_value_missing"),
         _row("correctness", "not_evaluable", "repeat_error", kind="ai", ref="correctness@1")],  # another reason
        [_row("facts_match", "fail", "expected_value_missing"), _row("facts_match", "fail", "expected_value_missing"),
         _row("correctness", "not_evaluable", "expected_value_missing", kind="ai", ref="correctness@1")],  # two earlier rows
        [_row("facts_match", "fail", "expected_value_missing", repeat=2),  # another repeat's decision
         _row("correctness", "not_evaluable", "expected_value_missing", kind="ai", ref="correctness@1")],
        [_row("rows_match", "fail"), _row("reference_wrong", "not_evaluable", "rows_matched", kind="ai", ref="reference_wrong@2")],
        [_row("reference_wrong", "not_evaluable", "rows_matched", kind="ai", ref="reference_wrong@2")],  # no earlier row
        [_row("rows_match", "pass"), _row("groundedness", "not_evaluable", "rows_matched", kind="ai", ref="groundedness@1")],
    ],
)
def test_wi_m2_24_only_the_listed_decision_defers(rows):
    assert not deferred(rows[-1], rows)
    assert rows[-1] in feedback_rows(rows)


def test_wi_m2_24_deferred_rows_get_no_feedback_on_the_trace(run):
    out = run.evaluate()
    deferred_rows = [r for r in out.scores if r.repeat >= 1 and deferred(r, out.scores)]
    assert {r.check_id for r in deferred_rows} == {"correctness", "reference_wrong"}  # both rules are exercised
    for r in deferred_rows:
        tid = run.trace_of(r.question_id, r.repeat)
        assert r.trace_id is None
        if tid:
            assert [f for f in feedbacks_on([tid]) if f.name == r.check_id] == []


# --- AC-WI-M2-24.3: what every Feedback carries ---------------------------------------


def test_wi_m2_24_every_feedback_carries_its_fields(run):
    run.evaluate()
    found = feedbacks_on(o.trace_id for o in run.observations)
    assert {f.source.source_type for f in found} == {"CODE", "LLM_JUDGE"}  # both kinds are exercised
    for f in found:
        # Every key we write is the conventions' g1e. one (package/mlflow_conventions.yaml
        # assessments.feedback); MLflow adds its own (mlflow.assessment.sourceRunId) when logging.
        ours = {k for k in f.metadata if not k.startswith("mlflow.")}
        assert ours and all(k.startswith("g1e.") for k in ours), sorted(f.metadata)
        assert f.name == f.metadata["g1e.check_id"] and f.value in OUTCOMES and f.rationale, f.name
        assert f.metadata["g1e.scorer_version"] == f.source.source_id.rsplit("@", 1)[1]
        assert "g1e.reason" in f.metadata and (f.value != "pass" or f.metadata["g1e.reason"] is None)
        if f.source.source_type == "LLM_JUDGE":
            prompt = PROMPT_BY_REF[f.source.source_id]
            assert (f.metadata.get("g1e.prompt"), f.metadata.get("g1e.prompt_hash")) == (prompt.ref, prompt.sha256)
            assert f.metadata.get("g1e.grader_model") == LLM
        else:
            assert not {"g1e.prompt", "g1e.prompt_hash", "g1e.grader_model"} & set(f.metadata)


@pytest.mark.parametrize(
    "row, expected",
    [
        (_row("rows_match", "pass"), {"name": "rows_match", "value": "pass", "source": "CODE",
                                      "metadata": {"g1e.check_id": "rows_match", "g1e.scorer_version": "1",
                                                   "g1e.reason": None}}),
        (_row("rows_match", "fail", "rows_differ"), {"name": "rows_match", "value": "fail", "source": "CODE",
                                                     "metadata": {"g1e.check_id": "rows_match", "g1e.scorer_version": "1",
                                                                  "g1e.reason": "rows_differ"}}),
        (_row("definition_agreement", "not_evaluable", "quick_verdict_m3", kind="decision",
              ref="decision.definition_agreement@1").model_copy(update={"probability": 0.25}),
         {"name": "definition_agreement", "value": "not_evaluable", "source": "CODE",
          "metadata": {"g1e.check_id": "definition_agreement", "g1e.scorer_version": "1", "g1e.reason": "quick_verdict_m3",
                       "g1e.probability": "0.25"}}),
        (_row("groundedness", "pass", kind="ai", ref="groundedness@1").model_copy(
            update={"evidence": {"rationale": "the answer cites it"}}),
         {"name": "groundedness", "value": "pass", "source": "LLM_JUDGE", "rationale": "the answer cites it",
          "metadata": {"g1e.check_id": "groundedness", "g1e.scorer_version": "1", "g1e.reason": None,
                       "g1e.prompt": "groundedness@1", "g1e.prompt_hash": PROMPT_BY_REF["groundedness@1"].sha256,
                       "g1e.grader_model": "a-grader"}}),
        (_row("reference_wrong", "not_evaluable", "grader_error", kind="ai", ref="reference_wrong@2"),
         {"name": "reference_wrong", "value": "not_evaluable", "source": "LLM_JUDGE",
          "rationale": "reference_wrong not_evaluable: grader_error",
          "metadata": {"g1e.check_id": "reference_wrong", "g1e.scorer_version": "2", "g1e.reason": "grader_error",
                       "g1e.prompt": "reference_wrong@2", "g1e.prompt_hash": PROMPT_BY_REF["reference_wrong@2"].sha256,
                       "g1e.grader_model": "a-grader"}}),
    ],
)
def test_wi_m2_24_feedback_for_each_kind_of_row(row, expected):
    f = feedback_for(row, "e1", "a-grader")
    meta = {k: v for k, v in f.metadata.items() if k != fb.EVALUATION_KEY}
    assert (f.name, f.value, f.source.source_type, f.source.source_id, meta) == (
        expected["name"], expected["value"], expected["source"], row.grader_ref, expected["metadata"])
    assert f.rationale == expected.get("rationale", f.rationale) and f.rationale
    assert f.metadata[fb.EVALUATION_KEY] == "e1"


@pytest.mark.parametrize(
    "row",
    [
        _row("rows_match", "pass", ref="exact.rows_match"),  # no version
        _row("rows_match", "pass").model_copy(update={"grader_ref": None}),
        _row("groundedness", "uncalibrated", kind="ai", ref="groundedness@9"),  # no such prompt version
        _row("rows_match", "pass", kind="human"),  # no Feedback source
    ],
)
def test_wi_m2_24_a_row_without_its_version_or_prompt_gets_no_guessed_feedback(row):
    with pytest.raises(fb.FeedbackError):
        feedback_for(row, "e")


# --- AC-WI-M2-24.4: parity, both directions -----------------------------------------------


def test_wi_m2_24_each_feedback_has_one_row_and_each_row_one_feedback(run):
    out = run.evaluate()
    found = feedbacks_on(o.trace_id for o in run.observations)
    assert parity_problems(out.scores, found, run.trace_of) == []
    traced_rows = [r for r in feedback_rows(out.scores) if run.trace_of(r.question_id, r.repeat)]
    assert traced_rows and all(r.trace_id == run.trace_of(r.question_id, r.repeat) for r in traced_rows)
    assert len(found) == len(traced_rows)
    assert all(r.trace_id is None for r in out.scores if r.repeat == 0)  # repeat 0 maps to no trace


def test_wi_m2_24_the_parity_check_fails_when_one_side_is_written_alone(run):
    out = run.evaluate()
    found = feedbacks_on(o.trace_id for o in run.observations)
    assert parity_problems(out.scores, found, run.trace_of) == []
    assert parity_problems(out.scores, found[1:], run.trace_of)  # a row with no Feedback
    unmapped = next(i for i, r in enumerate(out.scores) if r.repeat == 0)
    extra = [*out.scores]
    extra[unmapped] = extra[unmapped].model_copy(update={"trace_id": run.trace_of("q01", 1)})
    assert parity_problems(extra, found, run.trace_of)  # a trace_id written with no Feedback
    flipped = [*found]
    flipped[0] = Feedback(name=found[0].name, value="fail" if found[0].value != "fail" else "pass", trace_id=found[0].trace_id)
    assert parity_problems(out.scores, flipped, run.trace_of)  # another outcome
    assert parity_problems(out.scores, [*found, found[0]], run.trace_of)  # a row with two Feedback


def test_wi_m2_24_a_feedback_no_row_maps_to_fails_the_whole_call(run, monkeypatch):
    # A scorer that writes a Feedback for a deferred row: the result can't be trusted for any row.
    monkeypatch.setattr(fb, "feedback_rows", lambda scores: [s for s in scores if s.repeat >= 1])
    out = run.evaluate()
    assert out.errors == ["grade.evaluate: ParityError"]
    assert _same_delta(out.scores, run.scores) and all(r.trace_id is None for r in out.scores)


def test_wi_m2_24_a_scorer_that_drops_a_row_counts_it_missing(run, monkeypatch):
    real = fb.feedback_for

    def dropping(row, evaluation_id, grader_model=None):
        if (row.question_id, row.repeat, row.check_id) == ("q01", 1, "rows_match"):
            raise fb.FeedbackError("planted")
        return real(row, evaluation_id, grader_model)

    monkeypatch.setattr(fb, "feedback_for", dropping)
    out = run.evaluate()
    dropped = next(r for r in out.scores if (r.question_id, r.repeat, r.check_id) == ("q01", 1, "rows_match"))
    assert dropped.trace_id is None
    missing_q03 = len([r for r in feedback_rows(run.scores) if (r.question_id, r.repeat) == ("q03", 2)])
    assert out.errors == [f"grade.feedback_missing: {missing_q03 + 1}"]


def test_wi_m2_24_a_second_evaluate_on_the_same_traces_matches_only_its_own_feedback(run):
    first = run.evaluate()
    second = run.evaluate()
    assert second.errors == first.errors and [r.trace_id for r in second.scores] == [r.trace_id for r in first.scores]


# --- AC-WI-M2-24.5: evaluate failing, a trace missing ------------------------------------


def _tags(run_id: str) -> dict:
    return mlflow.get_run(run_id).data.tags


def test_wi_m2_24_evaluate_failing_leaves_the_delta_rows_and_names_the_error(run, monkeypatch):
    def boom(**kwargs):
        raise RuntimeError("the evaluate harness failed")

    monkeypatch.setattr(mlflow.genai, "evaluate", boom)
    out = run.evaluate()
    assert out.errors == ["grade.evaluate: RuntimeError"]
    assert _same_delta(out.scores, run.scores) and all(r.trace_id is None for r in out.scores)
    tags = _tags(run.mlflow_run_id)
    assert tags.get("g1e.grader_model") == LLM
    assert tags.get("g1e.scorer_versions") == run_mod.json.dumps(run_mod.scorer_versions(run.scores), sort_keys=True)
    assert run_mod.scorer_versions(run.scores)["rows_match"] == "1"
    # g1e.prompts: each grader prompt the run's rows used, prompt_id -> <prompt_id>@<version>
    assert "g1e.prompts" in tags, sorted(tags)
    prompts = run_mod.json.loads(tags["g1e.prompts"])
    used = {r.grader_ref for r in feedback_rows(run.scores) if r.grader_kind == "ai"}
    assert prompts and set(prompts.values()) == used and all(v.startswith(f"{k}@") for k, v in prompts.items())


def test_wi_m2_24_a_trace_missing_after_the_retry_is_recorded_missing(run):
    out = run.evaluate()
    lost = [r for r in out.scores if (r.question_id, r.repeat) == ("q03", 2)]
    mapped_lost = [r for r in feedback_rows(out.scores) if (r.question_id, r.repeat) == ("q03", 2)]
    assert lost and all(r.trace_id is None for r in lost)
    assert out.errors == [f"grade.feedback_missing: {len(mapped_lost)}"]
    assert _same_delta(out.scores, run.scores)  # the scorecard reads the same Delta rows


def test_wi_m2_24_a_trace_id_on_a_failed_status_is_never_linked(run):
    # Only trace_status ok vouches for a trace_id: a stale ID beside "failed" is not this repeat's trace.
    observations = [o.model_copy(update={"trace_status": "failed"}) if (o.question_id, o.repeat) == ("q02", 1) else o
                    for o in run.observations]
    assert next(o for o in observations if (o.question_id, o.repeat) == ("q02", 1)).trace_id
    out = run.evaluate(observations=observations)
    assert all(r.trace_id is None for r in out.scores if (r.question_id, r.repeat) == ("q02", 1))
    n = len([r for r in feedback_rows(run.scores) if (r.question_id, r.repeat) in {("q02", 1), ("q03", 2)}])
    assert out.errors == [f"grade.feedback_missing: {n}"]


def test_wi_m2_24_a_trace_id_that_doesnt_resolve_is_missing(run):
    # One unresolvable ID per repeat (the same ID on two repeats is a ParityError of its own).
    observations = [o.model_copy(update={"trace_id": f"tr-0000000000000000000000000000000{o.repeat}"})
                    if o.question_id == "q02" else o for o in run.observations]
    out = run.evaluate(observations=observations)
    assert all(r.trace_id is None for r in out.scores if r.question_id == "q02")
    n = len([r for r in feedback_rows(run.scores) if r.question_id == "q02" or (r.question_id, r.repeat) == ("q03", 2)])
    assert out.errors == [f"grade.feedback_missing: {n}"]


@pytest.mark.parametrize("missing", [{"mlflow_run_id": None}, {"experiment_id": None}, {"mlflow_run_id": ""}])
def test_wi_m2_24_no_mlflow_run_means_no_mlflow_call(run, monkeypatch, missing):
    calls = []
    for name in ("start_run", "set_experiment", "set_tags"):
        monkeypatch.setattr(mlflow, name, lambda *a, _n=name, **k: calls.append(_n))
    monkeypatch.setattr(mlflow.genai, "evaluate", lambda **k: calls.append("evaluate"))
    out = run.evaluate(**missing)
    assert (out.scores, out.errors, calls) == (run.scores, [], [])


# --- trace review r1 #2: a trace's own identity tags must be the repeat that names it ----------


def _swapped(run, a: tuple[str, int], b: tuple[str, int]) -> list[Observation]:
    ta, tb = run.trace_of(*a), run.trace_of(*b)
    out = []
    for o in run.observations:
        key = (o.question_id, o.repeat)
        out.append(o.model_copy(update={"trace_id": tb}) if key == a else
                   o.model_copy(update={"trace_id": ta}) if key == b else o)
    return out


def test_wi_m2_24_two_repeats_with_swapped_traces_fail_the_call(run):
    """The reviewer's case: repeats 1 and 2 of one question, same outcomes, trace IDs swapped."""
    out = run.evaluate(observations=_swapped(run, ("q01", 1), ("q01", 2)))
    assert out.errors == ["grade.evaluate: ParityError"] and all(r.trace_id is None for r in out.scores)


def test_wi_m2_24_traces_swapped_across_questions_fail_the_call(run):
    out = run.evaluate(observations=_swapped(run, ("q01", 1), ("q02", 1)))
    assert out.errors == ["grade.evaluate: ParityError"]


def test_wi_m2_24_one_trace_named_by_two_repeats_fails_the_call(run):
    shared = run.trace_of("q01", 1)
    obs = [o.model_copy(update={"trace_id": shared}) if (o.question_id, o.repeat) == ("q01", 2) else o
           for o in run.observations]
    out = run.evaluate(observations=obs)
    assert out.errors == ["grade.evaluate: ParityError"] and all(r.trace_id is None for r in out.scores)


class _Tagged:
    """A loaded trace as _check_identity reads it: its identity tags only (the asker's persona too)."""

    def __init__(self, run_id, question_id, repeat, persona="base"):
        self.info = type("Info", (), {"tags": {"g1e.run_id": run_id, "g1e.question_id": question_id, "g1e.repeat": repeat,
                                               "g1e.persona": persona}})()


@pytest.mark.parametrize("traced,traces", [
    ({("q1", "1", "base"): "t1"}, {"t1": _Tagged(RUN_ID, "q2", "1")}),  # only the question differs
    ({("q1", "1", "base"): "t1"}, {"t1": _Tagged(RUN_ID, "q1", "2")}),  # only the repeat differs
    ({("q1", "1", "base"): "t1"}, {"t1": _Tagged("other-run", "q1", "1")}),  # only the run differs
    ({("q1", "1", "base"): "t1"}, {"t1": _Tagged(RUN_ID, "q1", "1", "analyst")}),  # only the persona differs
    ({("q1", "1", "base"): "t1"}, {"t1": type("T", (), {"info": type("I", (), {"tags": {}})()})()}),  # no tags
    ({("q1", "1", "base"): "t1", ("q1", "2", "base"): "t1"}, {"t1": _Tagged(RUN_ID, "q1", "2")}),  # one trace, two repeats
    ({("q1", "1", "base"): "t1"}, {"t1": _Tagged(RUN_ID, "q1", "1"), "t9": _Tagged(RUN_ID, "q9", "1")}),  # one nobody named
])
def test_wi_m2_24_the_identity_check_refuses_each_mismatch(traced, traces):
    with pytest.raises(run_mod.ParityError):
        run_mod._check_identity(traced, traces, RUN_ID)


def test_wi_m2_24_the_identity_check_admits_matching_traces():
    traced = {("q1", "1", "base"): "t1", ("q1", "2", "base"): "t2"}
    run_mod._check_identity(traced, {"t1": _Tagged(RUN_ID, "q1", "1"), "t2": _Tagged(RUN_ID, "q1", "2")}, RUN_ID)


def test_wi_m2_24_the_traces_as_built_pass_the_identity_check(run):
    out = run.evaluate()
    assert "grade.evaluate: ParityError" not in out.errors
    assert any(r.trace_id for r in out.scores)


def test_wi_m2_24_rows_from_two_runs_fail_closed(run):
    other = [*run.scores, run.scores[0].model_copy(update={"run_id": "another-run"})]
    out = run.evaluate(scores=other)
    assert out.errors == ["grade.evaluate: ParityError"] and all(r.trace_id is None for r in out.scores)


def test_wi_m2_24_two_rows_for_one_check_on_one_repeat_are_both_missing(run):
    first = next(r for r in run.scores if (r.question_id, r.repeat, r.check_id) == ("q02", 1, "rows_match"))
    out = run.evaluate(scores=[*run.scores, first])
    dupes = [r for r in out.scores if (r.question_id, r.repeat, r.check_id) == ("q02", 1, "rows_match")]
    assert len(dupes) == 2 and all(r.trace_id is None for r in dupes)


def test_wi_m2_24_the_grade_task_names_the_evaluate_step():
    text = (ENGINE_SRC / "jobs" / "run_grade.py").read_text()
    assert "mlflow.genai.evaluate over the recorded traces" in text
