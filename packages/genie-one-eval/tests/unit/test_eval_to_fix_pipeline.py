"""T1 through the local MLflow store, the job phases and the published report. No model or workspace."""

import json
from types import SimpleNamespace

import mlflow
import mlflow.genai
import pytest
from genie_one_eval import pipeline
from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.datasets.mlflow_uc import authored_record, record
from genie_one_eval.report.markdown import BENCHMARK_ACCURACY_LABEL, REPORT_FILE
from genie_one_eval.rules.answer import checks_of, expectations_of
from genie_one_eval.scorers.ai import FakeGrader, Judge, Verdict
from genie_one_eval.scorers.prompts import CORRECTNESS, REFERENCE_WRONG
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.store.sql import SqlResult
from genie_one_eval.targets.fake import FakeGenieOneTarget

from . import seeded_defects as sd
from . import test_generated_ground_truth_journey as sales
from . import test_wi_m3g_11_benchmark_prepare as bench
from ._generation_sales import NET, QUESTION
from ._run_config import run_config
from .test_adr_112_authored_prepare import AUTHORED
from .test_eval_to_fix import CASES, TARGETS, playback
from .test_s005_wiring import _link_experiment
from .test_wi_m1_08_job_phases import (
    QS_PATH,
    RUN_1,
    _config,
    _question_set,
    _start,
    _workspace,
)
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401
from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401


def _report(workspace, store):
    assert store.get_run(RUN_1)["status"] == "succeeded"
    assert not any(r["check_id"] == "recommendation" for r in store.scores(RUN_1))
    return workspace.fake_files.files[store.volume_path("raw", RUN_1, REPORT_FILE)].decode()


@pytest.mark.parametrize("origin,check,accepted", [
    ("curated", "facts_match", True), ("csv", "facts_match", True), ("chat", "correctness", False),
])
def test_each_human_expectation_reaches_its_own_report(fake_mlflow, monkeypatch, origin, check, accepted):  # noqa: F811
    """Same reply, different inputs. A saved Chat answer can disagree without identifying a SQL defect."""
    f, w = fake_mlflow(), _workspace()
    monkeypatch.setattr(pipeline, "_trace_run", lambda *_: None)  # the local-store test below covers trace replay
    q = Question(id="sales", question=QUESTION, expected_facts=["Net sales were $4,200,000."] if accepted else [],
                 expected_answer=None if accepted else "Net sales were $4,500,000.")
    if origin == "curated":
        w.fake_files.files[QS_PATH] = _question_set(questions=[q.model_dump(exclude_defaults=True)])
        ref = QS_PATH
    else:
        ref = AUTHORED
        f.create_dataset(name=ref, experiment_id="100").merge_records([authored_record(q, origin=origin)])
        f.experiments[f"{FOLDER}/finance_checks"] = "100"
    config = run_config(question_set_ref=ref, experiment_folder=FOLDER, repeats=1, llm_endpoint="synthetic")
    services = _start(w, config=config)
    services.judge = services.drafter = services.session_judge = services.prompts = services.system_tables = None
    services.target.ask = sales._reply("4200000", NET)
    grader = FakeGrader(answer=lambda p, fields: Verdict(p != CORRECTNESS or accepted, "Synthetic reading."))
    context = pipeline.SlotContext
    monkeypatch.setattr(pipeline, "SlotContext", lambda **kw: context(**{**kw, "grader": grader}))
    for phase in ("prepare", "ask", "grade", "publish"):
        pipeline.run_phase(phase, RUN_1, config, services)
    store = services.store
    pinned, = store.questions(RUN_1)
    assert checks_of([pinned]) == {q.id: check} and not expectations_of(pinned).get("reference_sql")
    packet, = [fields for name, fields, _ in grader.calls if name == CORRECTNESS.ref]
    assert packet.get("expected_response") == q.expected_answer and packet.get("expected_facts", []) == q.expected_facts
    figure = sales._accuracy(store, RUN_1)
    assert (figure["evaluable"], figure["total"], figure["value"]) == (1, 1, int(accepted))
    assert not store.diagnoses(RUN_1) and not store.recommendations(RUN_1)
    report = _report(w, store)
    assert f"| Answer accuracy | {100 if accepted else 0}% | 1 of 1 evaluable |" in report
    assert ("`sales`: failed; no rule placed it" in report) == (not accepted)


def test_a_routing_key_without_a_fresh_result_cannot_support_a_calculation_fix(fake_mlflow, monkeypatch):  # noqa: F811
    f, w = fake_mlflow(), _workspace()
    monkeypatch.setattr(pipeline, "_trace_run", lambda *_: None)
    rows = [bench._item(bench.Q13, key_strength="routing")]
    bench._seed(f, bench.BENCH, rows)
    services, config = bench._run(w, bench.BENCH, rows)
    services.metadata = bench.DemoContexts(agents={bench.AGENT_ID: "Flight summary by carrier."})
    for phase in ("prepare", "ask", "grade", "publish"):
        pipeline.run_phase(phase, RUN_1, config, services)
    store = services.store
    q, = pipeline._graded_questions(RUN_1, services)
    assert (q.id, q.key_strength, q.reference_sql) == (bench.Q13, "routing", None)
    scores = sales._scores(store, RUN_1, 1)
    assert scores["relay_match"]["outcome"] == "not_evaluable"
    assert scores["reference_wrong"]["reason"] == "routing_key"
    assert not store.recommendations(RUN_1) and not store.diagnoses(RUN_1)
    assert sales._accuracy(store, RUN_1)["value"] is None
    assert f"| {BENCHMARK_ACCURACY_LABEL} | No evaluable questions | 0 of 1 evaluable |" in _report(w, store)


def test_same_binary_grade_opposite_pick_replaces_the_actual_suggestion_and_report(local_mlflow):  # noqa: F811
    trial = playback(CASES["refunds_omitted_in_agent"]["given"], None)
    q = trial.question
    w = _workspace()
    w.fake_files.files[QS_PATH] = _question_set(questions=[q.model_dump(exclude_defaults=True)])
    w.engine.register_query(q.reference_sql, SqlResult(trial.reference.columns, trial.reference.rows))
    config = _config(repeats=1, llm_endpoint="synthetic")
    services = _start(w, config=config)
    store = services.store
    services.target = FakeGenieOneTarget({q.id: sd._fixture(trial, trial.wrong)})
    services.metadata = sd._reader(trial.faulted)
    pipeline.run_phase("prepare", RUN_1, config, services)
    dataset = mlflow.genai.create_dataset(name="g1e_quarterly_sales", experiment_id=local_mlflow)
    _link_experiment(local_mlflow, store, dataset.merge_records([record(q, "target")]))
    pipeline.run_phase("ask", RUN_1, config, services)
    original, = store.observations(RUN_1)
    services.conversations = sd._AgentConversations(sd.AGENT, trial.wrong, q.question, original.asked_at)
    decisions = []

    def build(client, model, prompt, text, *, run_id):
        assert run_id == RUN_1
        value = "yes"
        if prompt == REFERENCE_WRONG:
            value = choice
            decisions.append(value)
        return lambda inputs: SimpleNamespace(value=value, error=None, rationale="Synthetic decision")

    services.judge = Judge(None, config.llm_endpoint, fake_registry(), build=build)
    # Re-grade the same ask. A previous evaluation's Feedback, diagnosis or export must not carry over.
    for choice in ("reference_right", "genie_one_correct"):
        pipeline.run_phase("grade", RUN_1, config, services)
        pipeline.run_phase("publish", RUN_1, config, services)
        observation, = store.observations(RUN_1)
        assert observation.handoff.agent_id == sd.AGENT and observation.trace_status == "ok"
        scores = {(s["repeat"], s["check_id"]): s for s in store.scores(RUN_1)}
        opinion = scores[1, "reference_wrong"]
        assert observation.trace_id == opinion["trace_id"] == scores[1, "rows_match"]["trace_id"]
        assert json.loads(opinion["evidence_json"])["pick"] == choice
        assert opinion["outcome"] == scores[0, "reference_wrong"]["outcome"] == "pass"
        assert scores[1, "rows_match"]["outcome"] == scores[0, "rows_match"]["outcome"] == "fail"
        assessments = mlflow.get_trace(observation.trace_id).info.assessments
        assert any(a.name == "reference_wrong" and a.metadata[c.VERDICT] == choice for a in assessments)
        report = _report(w, store)
        assert "| Answer accuracy | 0% | 1 of 1 evaluable |" in report
        assert q.reference_sql not in report
        if choice == "reference_right":
            diagnosis, = store.diagnoses(RUN_1)
            assert diagnosis.category == "wrong_query_in_agent" and not diagnosis.secondary
            proposal, = store.recommendations(RUN_1)
            assert (proposal.target_ref, proposal.owner_role, proposal.evidence.question_ids) == (
                TARGETS["sales"], "agent_author", [q.id])
            assert diagnosis.reason in report
        else:
            assert not store.diagnoses(RUN_1) and not store.recommendations(RUN_1)
            assert f"`{q.id}`: failed; no rule placed it" in report
    assert decisions == ["reference_right", "genie_one_correct"]
