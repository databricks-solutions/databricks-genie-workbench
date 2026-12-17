"""The session judges' texts are MLflow's own. This guard reads the pinned MLflow's
source files (judges/prompts/knowledge_retention.py and conversation_completeness.py) and fails if the text there
changes, or if the copy in scorers/prompts drifts from it: a change is re-copied on purpose. The copy's hash is
the prompt registry's own pin (g1e_sha256), so no hash is repeated here. It also pins the access the judges use:
make_judge takes the route's base URL and headers, and a session judge is built by the route function. Synthetic data
only.
"""

import ast
import importlib.util
import inspect
from typing import Literal

import pytest

from genie_one_eval.scorers.prompts import CONVERSATION_COMPLETENESS_TEXT, KNOWLEDGE_RETENTION_TEXT


def _mlflow_source_constant(module: str, name: str) -> str:
    """The string literal bound to ``name`` in MLflow's own source file for ``module``, read from the file (not
    imported)."""
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin, f"{module}: not found in the pinned MLflow"
    with open(spec.origin, encoding="utf-8") as source:
        tree = ast.parse(source.read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            assert isinstance(node.value, ast.Constant) and isinstance(node.value.value, str), name
            return node.value.value
    raise AssertionError(f"{module}: no {name} in the pinned MLflow's source")


def test_wi_m3_06_mlflow_pins_knowledge_retention_copy_is_mlflows_source_text():
    source = _mlflow_source_constant("mlflow.genai.judges.prompts.knowledge_retention", "KNOWLEDGE_RETENTION_PROMPT")
    assert KNOWLEDGE_RETENTION_TEXT == source, "MLflow's knowledge_retention.py text changed: re-copy it on purpose"


def test_wi_m3_06_mlflow_pins_conversation_completeness_copy_is_mlflows_source_text():
    source = _mlflow_source_constant("mlflow.genai.judges.prompts.conversation_completeness",
                                     "CONVERSATION_COMPLETENESS_PROMPT")
    assert CONVERSATION_COMPLETENESS_TEXT == source, "MLflow's conversation_completeness.py text changed: re-copy it"


def test_wi_m3_06_mlflow_pins_conversation_completeness_public_instructions_still_carry_the_text():
    from mlflow.genai.scorers import ConversationCompleteness

    assert ConversationCompleteness().instructions == CONVERSATION_COMPLETENESS_TEXT


def test_wi_m3_06_mlflow_pins_knowledge_retention_has_no_public_instructions():
    # Why the copy is read from MLflow's source file: KnowledgeRetention's instructions raise, since its judge is
    # composed inside the scorer. If MLflow starts exposing them, the copy can be read from there instead.
    from mlflow.genai.scorers import KnowledgeRetention

    with pytest.raises(NotImplementedError):
        _ = KnowledgeRetention().instructions


def test_wi_m3_06_mlflow_pins_make_judge_takes_the_route_and_the_judge_texts_pass_it_unchanged():
    # The route's access: make_judge takes base_url and extra_headers (the gateway route); the copied texts are
    # accepted as they are, with {{ conversation }} the reserved variable.
    from mlflow.genai.judges import make_judge

    assert {"base_url", "extra_headers"} <= set(inspect.signature(make_judge).parameters)
    for text in (KNOWLEDGE_RETENTION_TEXT, CONVERSATION_COMPLETENESS_TEXT):
        make_judge(name="pin_check", instructions=text, model="openai:/pin-check-model",
                   base_url="https://example.invalid/v1", extra_headers={"x": "y"},
                   feedback_value_type=Literal["yes", "no"])


def test_wi_m3_06_mlflow_pins_the_session_judge_is_built_by_the_route_function_with_the_pinned_text(monkeypatch):
    """A session judge is built on the route (scorers/ai.py _route_completion, with judge=(prompt, text)), never off it.
    On the classic route the route refuses the judge, and the session judge's check is not evaluable with that reason."""
    from genie_one_eval.scorers import ai
    from genie_one_eval.scorers.prompts import KNOWLEDGE_RETENTION_V1
    from genie_one_eval.scorers.prompts.registry import fake_registry

    seen = {}

    def classic_route(w, endpoint, messages, *, run_id, read, sleep, calls, kind, final=(), judge=None, scope=None,
                      prompt=None):
        seen["judge"], seen["endpoint"] = judge, endpoint
        raise ai._ClientUnavailable(ai.JUDGE_NEEDS_GATEWAY)

    monkeypatch.setattr(ai, "_route_completion", classic_route)
    judge = ai.SessionJudge(object(), "llm-endpoint-pin", fake_registry())
    with pytest.raises(ai.GraderError) as refused:
        judge.ask(KNOWLEDGE_RETENTION_V1, [], run_id="pin-run")
    assert refused.value.reason == ai.JUDGE_NEEDS_GATEWAY
    assert seen["endpoint"] == "llm-endpoint-pin"
    assert seen["judge"] is not None and seen["judge"][0] == KNOWLEDGE_RETENTION_V1
    assert seen["judge"][1] == KNOWLEDGE_RETENTION_TEXT  # the pinned text, not a copy made elsewhere


def test_wi_m3_06_mlflow_pins_a_session_judge_reads_the_judges_answer_on_the_sessions_traces(monkeypatch):
    """The judge built on the route is called with ``session=`` (make_judge's conversation input) and its yes or no is
    the verdict; an answer off its choices is a GraderError."""
    from types import SimpleNamespace

    from genie_one_eval.scorers import ai
    from genie_one_eval.scorers.prompts import CONVERSATION_COMPLETENESS_V1
    from genie_one_eval.scorers.prompts.registry import fake_registry

    given = []
    answers = iter(["yes", "no", "maybe"])

    def built(*args, **kwargs):
        def judge(**inputs):
            given.append(inputs)
            return SimpleNamespace(value=next(answers), rationale="r", error=None)
        return judge

    judge = ai.SessionJudge(object(), "llm-endpoint-pin", fake_registry(), build=built)
    traces = [SimpleNamespace(trace_id="t-1"), SimpleNamespace(trace_id="t-2")]
    assert judge.ask(CONVERSATION_COMPLETENESS_V1, traces, run_id="pin-run").passed is True
    assert judge.ask(CONVERSATION_COMPLETENESS_V1, traces, run_id="pin-run").passed is False
    with pytest.raises(ai.GraderError):
        judge.ask(CONVERSATION_COMPLETENESS_V1, traces, run_id="pin-run")
    assert [list(g) for g in given] == [["session"]] * 3
    assert [t.trace_id for t in given[0]["session"]] == ["t-1", "t-2"]
