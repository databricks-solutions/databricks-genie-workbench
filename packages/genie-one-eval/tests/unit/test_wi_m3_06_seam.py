"""WI-M3-06 model calls and the route allowlist: the simulator's user model and per-turn goal
check call the model only through the package's one route function (scorers/ai.py's ``_route_completion``), and the
simulate package holds no client, no completion call shape and no MLflow import. Synthetic data only.
"""

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

import genie_one_eval
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import ModelCalls, SimulationCallError, SimulationCompleter
from genie_one_eval.scorers.prompts import GOAL_CHECK_V1, SIMULATED_USER_V1
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.simulate import Scenario, SeamGoalCheck, SeamUserModel, SessionSpec, run_session

from .wi_m3_06_fakes import (  # noqa: F401 -- _fake_session_traces is an autouse fixture
    IDENTITY, NOW, PERSONA, RUN, ConversationTarget, FakeJudge, RecordingStore, _fake_session_traces, analyst_route,
)

SIMULATE_DIR = Path(genie_one_eval.__file__).parent / "simulate"
ENDPOINT = "llm-endpoint-synthetic"
SCENARIO = Scenario(question_id="q-analyst-1", persona=PERSONA, goal="Learn how revenue moved",
                    opening="How did revenue move?", max_turns=3)
# the model shapes no simulate module may hold: a client, a completion, a serving or gateway URL, a route name
SHAPES = ("chat.completions", "serving-endpoints", "/ai-gateway/", "OpenAI(", "serving_endpoints.query(", "/invocations",
          "resolve_chat", "llm_route", "httpx", "requests.")
# the engine modules a simulate module may import: the ask path, the one seam, the contracts and the trace emitter
ALLOWED_IMPORTS = {
    "genie_one_eval.ask", "genie_one_eval.persona_ask", "genie_one_eval.scorers.ai", "genie_one_eval.scorers.prompts",
    "genie_one_eval.contracts", "genie_one_eval.contracts.observation", "genie_one_eval.contracts.mlflow_conventions",
    "genie_one_eval.contracts.score", "genie_one_eval.tracing.emit", "genie_one_eval.tracing.session",
    "genie_one_eval.simulate",
}


def _reply(text: str):
    return SimpleNamespace(choices=[SimpleNamespace(finish_reason="stop",
                                                    message=SimpleNamespace(content=text, refusal=None))])


def _route(replies, seen):
    def fake_route(w, endpoint, messages, *, run_id, read, sleep, calls, kind, final=(), judge=None, scope=None,
                   prompt=None):
        seen.append({"endpoint": endpoint, "kind": kind, "prompt": prompt.ref if prompt else None,
                     "system": messages[0]["content"]})
        calls.sent(kind)
        calls.used(kind, None)
        return read(_reply(replies(kind)))
    return fake_route


def test_wi_m3_06_6_the_user_model_and_the_goal_check_call_the_model_only_through_the_one_route_function(monkeypatch):
    seen = []
    monkeypatch.setattr(ai, "_route_completion",
                        _route(lambda kind: "What about the north region?" if kind == "simulate_user" else "no", seen))
    calls = ModelCalls()
    user = SeamUserModel(SimulationCompleter(object(), ENDPOINT, fake_registry(), kind="simulate_user", calls=calls,
                                             run_id=RUN))
    goal = SeamGoalCheck(SimulationCompleter(object(), ENDPOINT, fake_registry(), kind="simulate_goal", calls=calls,
                                             run_id=RUN))
    result = run_session(SessionSpec(SCENARIO, analyst_route(ConversationTarget()), 1), run_id=RUN, identity=IDENTITY,
                         store=RecordingStore(), now=NOW, user_model=user, goal_check=goal, judge=FakeJudge())
    turns = SCENARIO.max_turns
    assert result.ended == "max_turns"  # the goal check said no each turn, so the script ran to its maximum
    # after each turn the goal is checked; before each turn after the first the user model writes the message
    assert [s["kind"] for s in seen] == ["simulate_goal"] + ["simulate_user", "simulate_goal"] * (turns - 1)
    assert {s["endpoint"] for s in seen} == {ENDPOINT}  # the endpoint the run names, never a URL
    assert {s["prompt"] for s in seen if s["kind"] == "simulate_user"} == {SIMULATED_USER_V1.ref}
    assert {s["prompt"] for s in seen if s["kind"] == "simulate_goal"} == {GOAL_CHECK_V1.ref}
    assert seen[1]["system"] == SIMULATED_USER_V1.text  # the registered text is the system message
    assert calls.take() == {"simulate_user": turns - 1, "simulate_goal": turns}  # every call counted under its kind
    assert [o.final_answer for o in result.turns][1].endswith("What about the north region?")  # the user model's turn


def test_wi_m3_06_6_the_goal_check_reads_a_yes_as_reached_and_anything_else_as_not(monkeypatch):
    replies = iter(["Yes, the goal is met.", "no", "maybe"])
    monkeypatch.setattr(ai, "_route_completion", _route(lambda kind: next(replies), []))
    goal = SeamGoalCheck(SimulationCompleter(object(), ENDPOINT, fake_registry(), kind="simulate_goal",
                                             calls=ModelCalls(), run_id=RUN))
    history = [{"role": "user", "content": "q"}, {"role": "assistant", "content": "a"}]
    assert goal.reached(SCENARIO, history, run_id=RUN) is True
    assert goal.reached(SCENARIO, history, run_id=RUN) is False
    assert goal.reached(SCENARIO, history, run_id=RUN) is False


def test_wi_m3_06_6_a_simulate_call_that_fails_is_a_code_never_its_text(monkeypatch):
    def failing(*args, **kwargs):
        raise RuntimeError("upstream said something private")

    monkeypatch.setattr(ai, "_route_completion", failing)
    completer = SimulationCompleter(object(), ENDPOINT, fake_registry(), kind="simulate_user", calls=ModelCalls(),
                                    run_id=RUN)
    with pytest.raises(SimulationCallError) as failed:
        completer(SIMULATED_USER_V1, {"goal": "g"})
    assert failed.value.args[0] in ai.SIMULATE_CALL_ERRORS
    assert "private" not in str(failed.value)


def test_wi_m3_06_6_a_simulate_completer_takes_only_the_simulate_kinds():
    with pytest.raises(ValueError):
        SimulationCompleter(object(), ENDPOINT, fake_registry(), kind="ai", calls=ModelCalls(), run_id=RUN)
    with pytest.raises(ValueError):
        SimulationCompleter(object(), " ", fake_registry(), kind="simulate_user", calls=ModelCalls(), run_id=RUN)


def test_wi_m3_06_6_the_simulate_package_holds_no_model_client_no_call_shape_and_no_mlflow_import():
    assert SIMULATE_DIR.is_dir(), "the simulate package exists"
    files = sorted(SIMULATE_DIR.glob("*.py"))
    assert files, "the simulate package has modules"
    shapes = [(f.name, s) for f in files for s in SHAPES if s in f.read_text()]
    assert shapes == [], f"model call shapes outside the seam: {shapes}"

    def allowed(name: str) -> bool:
        return any(name == a or name.startswith(a + ".") for a in ALLOWED_IMPORTS)

    bad = []
    for f in files:
        for node in ast.walk(ast.parse(f.read_text())):
            if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                # ``from pkg import mod`` names pkg.mod too, so the module and each imported name are candidates
                candidates = [node.module, *(f"{node.module}.{a.name}" for a in node.names)]
            elif isinstance(node, ast.Import):
                candidates = [a.name for a in node.names]
            else:
                continue
            if any(c.startswith("mlflow") for c in candidates):
                bad.append((f.name, candidates[0]))
            elif any(c.startswith("genie_one_eval") for c in candidates) and not any(allowed(c) for c in candidates):
                bad.append((f.name, candidates[0]))
    assert bad == [], f"imports outside the route allowlist: {bad}"
