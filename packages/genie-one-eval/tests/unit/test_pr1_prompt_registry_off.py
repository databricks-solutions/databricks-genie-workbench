"""PR-1 (mlflow_conventions 1.55 prompts.registry): the Prompt Registry is optional. The package's
pin is the one source of a prompt's text. When the registry is off, the pin's own text is sent, and every record of it
names the pin (id, version) and the status off. When it's on, the pin is registered and loaded by version, as
before. Synthetic fakes only, no MLflow call (conftest.py)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.scorers.ai import CallRecord, GraderError, Judge
from genie_one_eval.scorers.judges import Requests, judge_feedback
from genie_one_eval.scorers.prompts import GROUNDEDNESS
from genie_one_eval.scorers.prompts.registry import (
    FakeRegistry,
    PromptRegistry,
    Registered,
    Stored,
    fake_registry,
    pins_record,
)
from genie_one_eval.tracing.generate import call_attributes

NAME = "cat.sch.groundedness"


def _judge(registry: PromptRegistry, seen: list) -> Judge:
    def build(w, endpoint, prompt, text, *, run_id):  # the judge built on the text resolve gave
        seen.append(text)
        return lambda *, inputs: SimpleNamespace(value="yes", rationale="grounded", error=None)

    return Judge(None, "databricks-x", registry, build=build)


def _feedback(registry: PromptRegistry):
    seen: list = []
    requests = Requests()
    with pytest.raises(GraderError):  # the first pass records the request and says it's judged in evaluate
        requests.grade(GROUNDEDNESS, {"answer": "net revenue was 9"}, run_id="run-1", at=("q1", 1, "base"))
    key = ("q1", 1, GROUNDEDNESS.id, "base")
    return judge_feedback(requests, key, _judge(registry, seen), run_id="run-1", evaluation_id="ev-1"), seen


def test_pr1_a_judge_with_the_registry_off_judges_on_the_pin_and_records_it_as_off():
    feedback, seen = _feedback(PromptRegistry("cat", "sch", backend=FakeRegistry(fail=True)))
    assert seen == [GROUNDEDNESS.text]  # the pin's own text, sent
    meta = feedback.metadata
    assert meta[c.PROMPT] == GROUNDEDNESS.ref and meta[c.PROMPT_HASH] == GROUNDEDNESS.sha256
    assert meta[c.PROMPT_REGISTRY] == c.PROMPT_REGISTRY_OFF
    assert c.PROMPT_URI not in meta  # no registry version was read


def test_pr1_a_judge_with_the_registry_on_registers_and_loads_the_pin_as_before():
    feedback, seen = _feedback(fake_registry())
    assert seen == [GROUNDEDNESS.text]  # the registered text is the pin's: the hash is checked
    meta = feedback.metadata
    assert meta[c.PROMPT_REGISTRY] == c.PROMPT_REGISTRY_REGISTERED
    assert meta[c.PROMPT_URI] == f"prompts:/{NAME}/1"  # registered once, loaded by its number


def test_pr1_a_registry_version_holding_other_text_still_fails_the_judge_and_sends_nothing():
    class Edited(FakeRegistry):
        def versions(self, name):
            return [Stored(1, "edited", {c.PROMPT_VERSION_TAG: str(GROUNDEDNESS.version),
                                         c.PROMPT_SHA256_TAG: "f" * 64})]

    seen: list = []
    judge = _judge(PromptRegistry("cat", "sch", backend=Edited()), seen)
    requests = Requests()
    with pytest.raises(GraderError):
        requests.grade(GROUNDEDNESS, {"answer": "x"}, run_id="run-1", at=("q1", 1, "base"))
    with pytest.raises(GraderError) as err:
        judge.ask(GROUNDEDNESS, {"answer": "x"}, run_id="run-1")
    assert err.value.reason == "prompt_mismatch" and seen == []


def test_pr1_a_generate_span_records_the_pin_and_its_registry_status():
    record = CallRecord("sub-1", "generate_phrase", "phrase", GROUNDEDNESS.ref, "databricks-x", 1, True, None, 0, 1,
                        prompt_sha256=GROUNDEDNESS.sha256, registry=c.PROMPT_REGISTRY_OFF)
    attrs = call_attributes(record)
    assert attrs["prompt"] == GROUNDEDNESS.ref
    assert attrs["prompt_sha256"] == GROUNDEDNESS.sha256 and attrs["prompt_registry"] == "off"
    assert set(attrs) <= set(c.GENERATE_CALL_ATTRIBUTES)  # the contract's span attributes, no others


def test_pr1_a_run_records_each_pin_with_its_status_and_no_text():
    off = Registered(pin=GROUNDEDNESS, name=NAME, version=None, text=GROUNDEDNESS.text, status="off",
                     reason="prompt_registry_feature_disabled")
    on = Registered(pin=GROUNDEDNESS, name=NAME, version=2, text=GROUNDEDNESS.text, status="registered")
    assert pins_record([off]) == {GROUNDEDNESS.id: {"ref": GROUNDEDNESS.ref, "sha256": GROUNDEDNESS.sha256,
                                                    "registry": "off", "reason": "prompt_registry_feature_disabled"}}
    assert pins_record([on]) == {GROUNDEDNESS.id: {"ref": GROUNDEDNESS.ref, "sha256": GROUNDEDNESS.sha256,
                                                   "registry": "registered"}}
    assert GROUNDEDNESS.text not in repr(pins_record([off]))


def test_pr1_the_statuses_and_the_optional_registry_are_the_contracts():
    assert c.PROMPT_REGISTRY_STATUSES == ("registered", "off")
    assert c.FEEDBACK_METADATA[c.PROMPT_REGISTRY] == "ai"
    assert c.PROMPT_REGISTRY in c.DRAFT_TRACE_TAGS
