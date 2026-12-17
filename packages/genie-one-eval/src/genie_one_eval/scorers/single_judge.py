"""A single-turn MLflow judge with the pilot's one-send transport.

3.17.2 InstructionsJudge._invoke_chat (instructions_judge:668) omits num_retries.
Even with zero retries, gateway_adapter:586-616 can repost without a schema and
adapters/utils:93 follows redirects. Keep the MLflow builders and Feedback reader;
never enter that invocation loop or change its process-wide capability cache.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from urllib.parse import urlsplit

from genie_one_eval.contracts.mlflow_conventions import MLFLOW_VERSION
from genie_one_eval.jobs.execution_limits import ExecutionStopped
from genie_one_eval.rules.publication_proofs import unique_fields
from genie_one_eval.scorers import ai

_UNAVAILABLE = "mlflow_single_attempt_unavailable"


def require_support() -> None:
    """Fail before a run if any part of the private MLflow API is off the tested pin."""
    try:
        import importlib_metadata
        from mlflow.genai.judges.adapters.base_adapter import AdapterInvocationInput
        from mlflow.genai.judges.adapters.gateway_adapter import (
            GatewayAdapter,
            InvokeOutput,
            _build_request,
        )
        from mlflow.genai.judges.instructions_judge import (
            InstructionsJudge,  # noqa: F401
        )
        from mlflow.genai.judges.utils.parsing_utils import (
            _strip_markdown_code_blocks,  # noqa: F401
        )

        if MLFLOW_VERSION != "3.17.2" or any(
            importlib_metadata.version(dist) != MLFLOW_VERSION
            for dist in ("mlflow", "mlflow-skinny", "mlflow-tracing")
        ):
            raise ExecutionStopped(_UNAVAILABLE)
        # Exercise both private interfaces without a transport, before any paid request.
        params = AdapterInvocationInput(model_uri="openai:/probe", base_url="https://judge.invalid",
                                        prompt=[], assessment_name="probe", num_retries=0)
        body = _build_request(messages=[], tools=None, response_format=None, include_response_format=True,
                              inference_params=None)
        probe = _Received(InvokeOutput(response='{"result":"no","rationale":"probe"}', request_id="probe",
                                       num_prompt_tokens=None, num_completion_tokens=None))
        if "response_format" not in body or GatewayAdapter._invoke_with_tools(probe, params).feedback.value != "no":
            raise ExecutionStopped(_UNAVAILABLE)
    except Exception:  # noqa: BLE001 - an incompatible private interface must stop the pilot
        raise ExecutionStopped(_UNAVAILABLE) from None


def _request(judge, route):
    from mlflow.genai.judges.adapters.base_adapter import AdapterInvocationInput
    from mlflow.genai.judges.adapters.gateway_adapter import _build_request

    params = AdapterInvocationInput(model_uri=judge.model, prompt=[], assessment_name=judge.name, num_retries=0)
    model = params.model_name
    url = urlsplit(judge._base_url)
    if (judge.kind.value != "instructions" or judge.template_variables != {"inputs"}
            or judge.model_api.value != "default" or params.model_provider != "openai"
            or url.scheme != "https" or not url.hostname or url.username is not None
            or url.query or url.fragment or not ai.matches_judge_route(judge, model, route)
            or judge.inference_params != ai.judge_inference(model)):
        raise ExecutionStopped(_UNAVAILABLE)

    schema = judge._create_response_format_model()
    request = _build_request(
        messages=[], tools=None, response_format=schema, include_response_format=True,
        inference_params=judge.inference_params,
    )
    fields = request["response_format"]["json_schema"]["schema"]["properties"]
    if set(fields) != {"result", "rationale"} or not fields["result"].get("enum"):
        raise ExecutionStopped(_UNAVAILABLE)
    request["model"] = model
    return request, schema, judge._build_system_message(False), params


class _Received:
    """Only a completed response, not a transport: MLflow can never send from here."""

    def __init__(self, output):
        self.output = output

    def _invoke_and_handle_tools(self, **kwargs):
        return self.output


def _feedback(judge, schema, reply, params):
    from mlflow.genai.judges.adapters.gateway_adapter import (
        GatewayAdapter,
        InvokeOutput,
    )
    from mlflow.genai.judges.utils.parsing_utils import _strip_markdown_code_blocks

    # The SDK may return a partial object on malformed JSON. Require the same
    # envelope MLflow's OpenAICompatibleAdapter.model_to_chat consumes.
    if (reply["object"] != "chat.completion" or type(reply["created"]) is not int
            or not isinstance(reply["id"], str) or not isinstance(reply["model"], str)):
        raise ValueError
    choice, = reply["choices"]
    message = choice["message"]
    if (choice["finish_reason"] != "stop" or message["role"] != "assistant"
            or message.get("refusal") or message.get("tool_calls")):
        raise ValueError
    content = message["content"]
    if isinstance(content, list):
        content = "\n".join(block["text"] for block in content if block.get("type") == "text" and block.get("text"))
    # Pydantic's JSON decoder otherwise silently takes the last of two contradictory verdicts.
    fields = json.loads(_strip_markdown_code_blocks(content), object_pairs_hook=unique_fields)
    validated = schema.model_validate(fields, strict=True, extra="forbid")
    usage = reply.get("usage") or {}
    received = _Received(InvokeOutput(
        response=validated.model_dump_json(), request_id=reply["id"],
        num_prompt_tokens=usage.get("prompt_tokens"), num_completion_tokens=usage.get("completion_tokens"),
    ))
    # 3.17.2 gateway_adapter:446-513 builds the actual Feedback, including the
    # sanitized rationale, model source and token metadata. It sees no route or auth.
    feedback = GatewayAdapter._invoke_with_tools(received, params).feedback
    feedback.metadata = {**(feedback.metadata or {}), "guideline": judge.instructions}
    return feedback


def single_judge(judge, send: Callable, *, route) -> Callable:
    """Wrap ai._make_judge's route-bound judge. The caller still fences and counts each ask."""
    require_support()
    try:
        request, schema, system, params = _request(judge, route)
    except Exception:  # noqa: BLE001 - refuse any unsupported MLflow shape without exposing model or header text
        raise ExecutionStopped(_UNAVAILABLE) from None

    def ask(*, inputs):
        try:
            judge._check_required_parameters(inputs, None, None, None, None)
            messages = [{"role": "system", "content": system},
                        {"role": "user", "content": judge._build_user_message(inputs, None, None, None)}]
            reply = send(messages, judge_model=request["model"], response_format=request["response_format"])
            return _feedback(judge, schema, reply, params)
        except ExecutionStopped:
            raise
        except Exception:  # noqa: BLE001 - provider and validation errors can contain the entire upstream response
            raise ai.GraderError("single_judge_failed") from None

    return ask
