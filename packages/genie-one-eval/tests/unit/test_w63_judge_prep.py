"""W63 root cause (S1e): a judge that looks up its prompt inside evaluate's scorer threads takes MLflow's import locks there, while
MLflow's scorer telemetry imports on the same threads; ~15 threads deadlock on the module locks. The fix resolves the judge's
prompts and warms MLflow's own lazy imports on the main thread before evaluate, and bounds each judge call in this process."""

from __future__ import annotations

import subprocess
import sys
import threading
import time
from contextlib import nullcontext
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import ai as ai_mod
from genie_one_eval.scorers import run as run_mod
from genie_one_eval.scorers.ai import Judge
from genie_one_eval.scorers.judges import GraderError, Requests
from genie_one_eval.scorers.prompts import CORRECTNESS
from genie_one_eval.scorers.prompts.registry import PromptRegistry, Stored, _tags


class _RegistryBackend:
    """A registry that records which thread asked it for a prompt. Its one version is the pin's own text, tagged as written."""

    def __init__(self, pin):
        self.pin = pin
        self.threads: list[str] = []

    def versions(self, name):
        self.threads.append(threading.current_thread().name)
        return [Stored(version=1, template=self.pin.text, tags=_tags(self.pin))]

    def add(self, name, template, tags):
        return 1

    def load(self, name, version):
        return Stored(version=1, template=self.pin.text, tags=_tags(self.pin))


# A judge's answer as MLflow's Feedback carries it (judge_verdict reads value, rationale and error); the fake once lacked
# error, so the scorer thread's ask raised unseen (a PytestUnhandledThreadExceptionWarning, pending P1-13c).
_FEEDBACK = SimpleNamespace(value="yes", rationale="synthetic", error=None)


def _judge(build=None):
    backend = _RegistryBackend(CORRECTNESS)
    prompts = PromptRegistry("c", "s", backend=backend)
    judge = Judge(SimpleNamespace(), "endpoint", prompts,
                  build=build or (lambda *a, **k: (lambda inputs: _FEEDBACK)))
    return judge, backend


def test_w63_the_prompt_is_resolved_on_the_main_thread_before_a_scorer_thread_asks():
    judge, backend = _judge()
    judge.prepare([CORRECTNESS])  # the step evaluate_run runs before mlflow.genai.evaluate
    asked: list = []
    worker = threading.Thread(target=lambda: asked.append(judge.ask(CORRECTNESS, {"question": "q"}, run_id="r")),
                              name="scorer-thread")
    worker.start()
    worker.join(10)
    assert backend.threads == [threading.current_thread().name], backend.threads  # one lookup, on the main thread
    assert len(asked) == 1 and asked[0][0].passed is True  # the scorer thread's ask answered (Verdict, Registered)


def test_w63_evaluate_run_prepares_the_judge_and_warms_imports_before_mlflow_evaluate_is_called(monkeypatch):
    order: list[str] = []
    judge, _ = _judge()
    real_prepare = judge.prepare
    judge.prepare = lambda pins: (order.append("prepare"), real_prepare(pins))[1]
    requests = Requests()
    requests.asked[("q0", 1, "correctness", "base")] = SimpleNamespace(prompt=CORRECTNESS, fields={}, digest="d")
    monkeypatch.setattr(run_mod, "warm_for_evaluate", lambda: order.append("warm"))
    # one traced observation, so evaluate_run reaches mlflow.genai.evaluate
    tid = "tr-synthetic"
    tags = {conventions.RUN_ID: "run", conventions.QUESTION_ID: "q0", conventions.REPEAT: "1", conventions.PERSONA: "base"}
    trace = SimpleNamespace(info=SimpleNamespace(trace_id=tid, tags=tags, experiment_id="1"),
                            data=SimpleNamespace(spans=[]))
    monkeypatch.setattr(run_mod, "load_traces", lambda ids: {tid: trace})
    monkeypatch.setattr(run_mod, "in_sync", lambda *a, **k: True)
    monkeypatch.setattr(run_mod, "cascade_scorers", lambda *a, **k: [SimpleNamespace(name="rows_match")])
    monkeypatch.setattr(run_mod.emit, "set_run_tags", lambda *a, **k: None)
    import mlflow
    import mlflow.genai

    monkeypatch.setattr(mlflow, "set_experiment", lambda *a, **k: None)
    monkeypatch.setattr(mlflow, "start_run", lambda *a, **k: nullcontext())

    def fake_evaluate(**kwargs):
        order.append("evaluate")
        return SimpleNamespace(result_df=None)

    monkeypatch.setattr(mlflow.genai, "evaluate", fake_evaluate)
    observation = SimpleNamespace(run_id="run", question_id="q0", repeat=1, trace_id=tid, trace_status="ok", persona="base")
    question = Question(id="q0", question="How many?", persona="base")
    run_mod.evaluate_run(mlflow_run_id="run", experiment_id="1", model_id=None, questions=[question],
                         observations=[observation], scores=[], llm_endpoint="e", requests=requests, judge=judge,
                         regrade=lambda answers: [])  # evaluate_run contains its own errors; the order of the calls is the test
    assert "evaluate" in order, order
    assert order.index("prepare") < order.index("evaluate") and order.index("warm") < order.index("evaluate"), order


def test_w63_the_warm_up_imports_databricks_sdk_in_a_fresh_interpreter():
    # MLflow's own warm-up (mlflow.telemetry.client, _DATABRICKS_SDK_WARM_UP_MODULES; mlflow.genai.evaluation.harness,
    # _warmup_databricks_sdk): the SDK is imported on the main thread before evaluate's workers start.
    code = ("import sys; from genie_one_eval.scorers.run import warm_for_evaluate; "
            "warm_for_evaluate(); sys.exit(0 if 'databricks.sdk' in sys.modules and 'mlflow.genai.scorers.job' in sys.modules else 3)")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=False)
    assert result.returncode == 0, result.stderr[-400:]


def test_w63_a_judge_call_that_never_returns_is_abandoned_within_its_bound(monkeypatch):
    release = threading.Event()

    def hung_judge(inputs):  # the model call that never returns
        release.wait(30)
        return SimpleNamespace(value=True)

    monkeypatch.setattr(ai_mod, "JUDGE_CALL_BUDGET_S", 0.5)
    judge, _ = _judge(build=lambda *a, **k: hung_judge)
    started = time.time()
    try:
        with pytest.raises(GraderError):
            judge.ask(CORRECTNESS, {"question": "q"}, run_id="r")
    finally:
        release.set()
    assert time.time() - started < 10, "the call was not bounded in this process"
