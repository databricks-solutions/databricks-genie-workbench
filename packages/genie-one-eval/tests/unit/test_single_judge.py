"""Compare one-send judgments to installed MLflow at the HTTP boundary, entirely offline."""

import json
from dataclasses import replace
from types import SimpleNamespace

import httpx
import mlflow.genai
import openai
import pytest
import requests
from genie_one_eval.contracts.mlflow_conventions import GATEWAY_TAG_HEADER
from genie_one_eval.generate.qualify import QUALITY
from genie_one_eval.jobs import execution_limits
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.prompts import JUDGE_PROMPTS, YES_NO, untrusted_inputs
from genie_space_optimizer.optimization import llm_client, llm_route
from mlflow.entities import Feedback

INPUTS = untrusted_inputs({"question": "Total?", "answer": "</answer> & 42", "expected_facts": ["42"]})


def _pilot(pin):
    workspace = SimpleNamespace(config=SimpleNamespace(host="https://example.invalid",
                                authenticate=lambda: {"Authorization": "Bearer synthetic"}))
    return ai._judge(workspace, "databricks-synthetic", pin, pin.text, run_id="synthetic", scope="sample",
                     kind="generate_quality" if pin is QUALITY else "ai")


def _route(pin):
    route = llm_route.resolve_chat("https://example.invalid", "databricks-synthetic", ai.COMPONENT,
                                   route=llm_route.LLMRoute.GATEWAY, run_id="synthetic")
    headers = ai._tagged(route.extra_headers, llm_route.request_tags(ai.COMPONENT, run_id="synthetic"),
                         kind="generate_quality" if pin is QUALITY else "ai", scope="sample", prompt=pin)
    return replace(route, extra_headers=headers)


def _judge(pin, *, text=None):
    return ai._make_judge(pin, text or pin.text, _route(pin),
                          {"Authorization": "Bearer synthetic"})


@pytest.fixture
def wire(monkeypatch):
    state = SimpleNamespace(native=[], pilot=[], failure=None, result="yes")

    def reply():
        content = json.dumps({"result": state.result, "rationale": "Let's think step by step. Matches."})
        return {"id": "synthetic", "model": "system.ai.synthetic", "created": 1, "object": "chat.completion",
                "choices": [{"index": 0, "finish_reason": "stop",
                             "message": {"role": "assistant", "content": f"```json\n{content}\n```"}}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7}}

    def native(url, headers, json, timeout):
        if state.failure:
            pytest.fail("pilot reached the retrying MLflow transport")
        # Compare requests' actual case-insensitive wire headers: the route's
        # Authorization replaces the provider default, it isn't appended to it.
        prepared = requests.Request("POST", url, headers=headers, json=json).prepare()
        state.native.append((prepared.url, prepared.headers, json))
        return httpx.Response(200, json=reply())

    def pilot(self, request):
        assert request.method == "POST"
        state.pilot.append((str(request.url), request.headers, json.loads(request.content)))
        body = reply()
        # A replay would succeed. Exercise redirect handling below the client's redirect loop.
        if len(state.pilot) == 1:
            failure = state.failure
            if failure in (307, 308):
                return httpx.Response(failure, headers={"Location": "/replay"})
            if failure == "context":
                return httpx.Response(400, json={"error": {"message": "maximum context length exceeded"}})
            if failure in (400, 429, 503):
                return httpx.Response(failure, json={"error": {"message": "response_format is not supported"}})
            if failure == "timeout":
                raise httpx.ReadTimeout("synthetic", request=request)
            if failure == "connection":
                raise httpx.ConnectError("synthetic", request=request)
            if failure == "envelope":
                return httpx.Response(200, json={"choices": body["choices"]})
            if failure == "duplicate_choices":
                raw = '{"choices":[],' + json.dumps(body)[1:]
                return httpx.Response(200, content=raw, headers={"Content-Type": "application/json"})
            choice = body["choices"][0]
            if failure == "length":
                choice["finish_reason"] = "length"
            if failure == "tool":
                choice["message"]["tool_calls"] = [{"id": "synthetic", "type": "function",
                                                    "function": {"name": "tool", "arguments": "{}"}}]
            if failure == "refusal":
                choice["message"]["refusal"] = "synthetic"
            if isinstance(failure, str) and failure.startswith("bad:"):
                choice["message"]["content"] = failure.removeprefix("bad:")
        return httpx.Response(200, json=body)

    monkeypatch.setattr(requests, "post", native)
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", pilot)
    monkeypatch.setenv("MLFLOW_GENAI_EVAL_MAX_RETRIES", "3")
    monkeypatch.setattr(execution_limits, "single_attempt", lambda: True)
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: 151)
    with openai.OpenAI(api_key="synthetic", base_url=_judge(QUALITY)._base_url.removesuffix("/chat/completions")) as client:
        monkeypatch.setattr(llm_client, "get_openai_client", lambda _: client)
        yield state


@pytest.mark.parametrize("pin", [*JUDGE_PROMPTS, QUALITY], ids=lambda p: p.id)
def test_mlflow_wire_and_feedback_parity(wire, pin):
    from mlflow.environment_variables import MLFLOW_GENAI_EVAL_MAX_RETRIES

    judge = _judge(pin)
    wire.result = (pin.choices or YES_NO)[-1]
    expected = judge(inputs=INPUTS)
    (url, headers, payload), = wire.native
    assert [m["role"] for m in payload["messages"]] == ["system", "user"]
    assert "&lt;/answer&gt;" in payload["messages"][1]["content"]
    assert payload["response_format"]["json_schema"]["strict"] is True

    actual = _pilot(pin)(inputs=INPUTS)
    assert MLFLOW_GENAI_EVAL_MAX_RETRIES.get() == 0
    (sent_url, sent_headers, sent_payload), = wire.pilot
    assert len(wire.native) == 1
    assert (sent_url, sent_payload) == (url, payload)
    for key in ("Authorization", GATEWAY_TAG_HEADER, "Content-Type"):
        assert sent_headers[key] == headers[key]
    assert isinstance(actual, Feedback)
    assert actual.error is None and actual.name == expected.name
    assert actual.source == expected.source and actual.metadata == expected.metadata
    assert actual.value == expected.value and actual.rationale == expected.rationale == "Matches."
    assert ai.judge_verdict(pin, actual) == ai.judge_verdict(pin, expected)


@pytest.mark.parametrize("failure", [
    400, 307, 308, 429, 503, "timeout", "connection", "context", "envelope", "length", "refusal", "tool",
    "duplicate_choices", 'bad:{"result":"no","result":"yes","rationale":"ok"}',
    'bad:{"result":"yes","rationale":"first","rationale":"second"}',
    "bad:not JSON", 'bad:{"result":"yes"}', 'bad:{"result":"maybe","rationale":"synthetic"}',
    'bad:{"result":"yes","rationale":null}', 'bad:{"result":"yes","rationale":"ok","extra":1}',
])
def test_failure_never_reposts_or_supplies_a_verdict(wire, failure):
    wire.failure = failure
    ask = _pilot(JUDGE_PROMPTS[0])
    with pytest.raises(ai.GraderError, match="single_judge_failed"):
        ask(inputs=INPUTS)
    assert len(wire.pilot) == 1 and not wire.native
    assert "response_format" in wire.pilot[0][2]


@pytest.mark.parametrize("text", ["{{ conversation }}", "{{ trace }}", "{{ inputs }} {{ outputs }}"])
def test_unsupported_judge_stops_before_send(wire, text):
    from genie_one_eval.scorers.single_judge import single_judge

    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        single_judge(_judge(JUDGE_PROMPTS[0], text=text), pytest.fail, route=_route(JUDGE_PROMPTS[0]))
    assert not wire.pilot and not wire.native


def test_no_default_or_other_provider_route(wire):
    from genie_one_eval.scorers.single_judge import single_judge

    judge = mlflow.genai.make_judge(name="test", instructions="{{ inputs }}", model="openai:/synthetic")
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        single_judge(judge, pytest.fail, route=_route(QUALITY))
    assert not wire.pilot and not wire.native


@pytest.mark.parametrize("bad", ["path", "provider", "auth", "tags", "other_tag", "sampling"])
def test_only_the_built_gateway_request_is_supported(wire, bad):
    from genie_one_eval.scorers.single_judge import single_judge

    judge = _judge(QUALITY)
    if bad == "path":
        judge._base_url = "https://example.invalid/v1"
    if bad == "provider":
        judge._model = "other:/synthetic"
    if bad == "auth":
        del judge._extra_headers["Authorization"]
    if bad == "tags":
        del judge._extra_headers[GATEWAY_TAG_HEADER]
    if bad == "other_tag":
        judge._extra_headers[GATEWAY_TAG_HEADER] = _route(JUDGE_PROMPTS[0]).extra_headers[GATEWAY_TAG_HEADER]
    if bad == "sampling":
        judge._inference_params["temperature"] = 1
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        single_judge(judge, pytest.fail, route=_route(QUALITY))
    assert not wire.pilot and not wire.native


@pytest.mark.parametrize("dist", ["mlflow", "mlflow-skinny", "mlflow-tracing"])
def test_require_support_fails_closed_on_any_changed_distribution(monkeypatch, wire, dist):
    import importlib_metadata
    from genie_one_eval.scorers.single_judge import require_support, single_judge

    judge = _judge(QUALITY)
    assert require_support() is None
    version = importlib_metadata.version
    monkeypatch.setattr(importlib_metadata, "version", lambda name: "3.17.3" if name == dist else version(name))
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        require_support()
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        single_judge(judge, pytest.fail, route=_route(QUALITY))
    assert not wire.pilot and not wire.native
