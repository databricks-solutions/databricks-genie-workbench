"""package/benchmark.yaml 1.18 and mlflow_conventions 1.19: a hand-off
item records where its question came from, and the fallback's reason as a class."""

from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts import mlflow_conventions as c

PKG = Path(__file__).resolve().parents[4] / "contracts" / "package"
AGENT = {"agent_id": "a" * 32, "conversation_id": "c", "message_id": "m"}


def doc(name: str) -> dict:
    return load_yaml(PKG / name)


def test_versions_and_the_agent_object_mirror_the_contract():
    benchmark = doc("benchmark.yaml")
    def at_least(v: str, floor: str) -> bool:  # a floor, so a later bump never edits this test
        return tuple(map(int, v.split("."))) >= tuple(map(int, floor.split(".")))

    assert at_least(benchmark["version"], "1.36") and at_least(doc("mlflow_conventions.yaml")["version"], "1.29")
    agent = benchmark["schemas"]["GoldenRoute"]["properties"]["agent"]
    assert agent["required"] == ["agent_id", "conversation_id", "message_id", "question_source", "question_fallback"]
    assert tuple(agent["properties"]["question_source"]["enum"]) == bm.QUESTION_SOURCES
    assert agent["properties"]["question_fallback"]["pattern"] == bm.QUESTION_FALLBACK_PATTERN
    assert "handoff_question" in c.PROMPT_IDS


@pytest.mark.parametrize("source, fallback", [
    ("agent_sample", None), ("agent_benchmark", None), ("model_written", "no_agent_questions"),
    ("model_written", "read_error:PermissionDenied"),
])
def test_a_source_and_its_fallback_parse(source, fallback):
    ask = bm.AgentAsk.model_validate({**AGENT, "question_source": source, "question_fallback": fallback})
    assert (ask.question_source, ask.question_fallback) == (source, fallback)


@pytest.mark.parametrize("source, fallback", [
    ("agent_sample", "no_agent_questions"),  # the agent's own question has no fallback
    ("agent_benchmark", "read_error:PermissionDenied"),
    ("model_written", None),  # a model-written question always says why
    ("model_written", "read_error:"),
    ("model_written", "read_error:Permission denied for user x"),  # a class, never the error's text
    ("model_written", "permission_denied"),
    ("history", None),
])
def test_a_source_off_its_rules_is_refused(source, fallback):
    with pytest.raises(ValueError):
        bm.AgentAsk.model_validate({**AGENT, "question_source": source, "question_fallback": fallback})


def test_the_source_is_required():
    with pytest.raises(ValueError):
        bm.AgentAsk.model_validate(AGENT)


def test_routing_item_is_a_check_reason():
    assert "routing_item" in bm.CHECK_REASONS
