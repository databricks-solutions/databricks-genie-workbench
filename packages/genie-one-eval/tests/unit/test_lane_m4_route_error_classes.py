"""Lane M4 (dev, scope slice-2: 28 of 34 cells route_error:other after the generator moved to Opus 5.5; benchmark
1.38): an exclusion names why. Each class that can reach the route's exclusion or qualify's route_error is named
from the explicit allow-list (the lead's Q-08 ruling: no reflection, never the message), and a wrapper names what it
wraps, outer then inner.

Fakes only: the route's own executor double, and the installed OpenAI client over httpx.MockTransport. Synthetic
values; a canary in every message must never reach a name."""

from __future__ import annotations

import json

import httpx
import openai
import pytest
from pydantic import BaseModel, ValidationError

from genie_one_eval.generate import route as rt
from genie_one_eval.generate.phrase import PhraseError
from genie_one_eval.generate.qualify_checks import error_class
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import GenerateCallError, GenerateCompleter, ModelCalls
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.sqlcheck import SqlParseError
from genie_one_eval.store.guard import OutsideSchemaError

from .test_wi_m3g_05_route import Executor, cell, route

CANARY = "SECRET-canary-m4"
REQUEST = httpx.Request("POST", "https://workspace.example.com/serving-endpoints/chat/completions")


def _status(cls, code):
    return cls(CANARY, response=httpx.Response(code, request=REQUEST), body={"message": CANARY})


def _validation_error() -> ValidationError:
    class Shape(BaseModel):
        n: int
    try:
        Shape.model_validate({"n": CANARY})
    except ValidationError as exc:
        return exc
    raise AssertionError("no ValidationError")


def _exhausted(last):
    return ai._Exhausted(last)


def _call_error(code, cause=None):
    err = GenerateCallError(code)
    err.cause = cause
    return err


CASES = [
    (_status(openai.BadRequestError, 400), "BadRequestError"),
    (_status(openai.AuthenticationError, 401), "AuthenticationError"),
    (_status(openai.PermissionDeniedError, 403), "PermissionDeniedError"),
    (_status(openai.NotFoundError, 404), "NotFoundError"),
    (_status(openai.RateLimitError, 429), "RateLimitError"),
    (_status(openai.InternalServerError, 500), "InternalServerError"),
    (_status(openai.APIStatusError, 418), "APIStatusError"),
    (openai.APITimeoutError(request=REQUEST), "APITimeoutError"),
    (openai.APIConnectionError(message=CANARY, request=REQUEST), "APIConnectionError"),
    (ai._ClientUnavailable(CANARY), "ClientUnavailable"),
    (ai._NoText(), "NoText"),
    (_exhausted(_status(openai.BadRequestError, 400)), "Exhausted:BadRequestError"),
    (_exhausted(ai._NoText()), "Exhausted:NoText"),
    (_exhausted(RuntimeError(CANARY)), "Exhausted"),  # an inner class off the list: the outer name alone
    (_call_error("exhausted", _status(openai.RateLimitError, 429)), "Exhausted:RateLimitError"),
    (_call_error("client_unavailable"), "GenerateCallError:client_unavailable"),
    (PhraseError("unparseable_output"), "PhraseError:unparseable_output"),
    (json.JSONDecodeError(CANARY, "{", 0), "JSONDecodeError"),
    (_validation_error(), "ValidationError"),
    (OutsideSchemaError(CANARY), "OutsideSchemaError"),
    (SqlParseError(CANARY), "SqlParseError"),
    (rt.IncompleteResult(), "IncompleteResult"),
    (PermissionError(CANARY), "PermissionError"),
    (KeyError(CANARY), "KeyError"),
    (TypeError(CANARY), "TypeError"),
    (ValueError(CANARY), "ValueError"),
    (RuntimeError(CANARY), "other"),  # still off the list
]


@pytest.mark.parametrize("error, name", CASES, ids=[n for _, n in CASES])
def test_a_class_the_executor_raises_is_named_in_the_routes_exclusion(error, name):
    out, _, _ = route("governed", ex=Executor({"*": error}))
    assert out.excluded == f"route_error:{name}"
    assert CANARY not in out.excluded and out.route is None and out.key is None


@pytest.mark.parametrize("error, name", CASES, ids=[n for _, n in CASES])
def test_qualify_names_the_same_class_as_the_route(error, name):
    assert error_class(error) == name


def test_a_cell_the_phrase_gate_refused_is_excluded_with_the_gates_code():
    out = rt.excluded(cell("governed"), PhraseError("unparseable_output"))
    assert out.excluded == "route_error:PhraseError:unparseable_output"


def test_a_phrase_completer_failure_names_what_the_completer_raised():
    err = PhraseError("completer_error")
    err.cause = _call_error("exhausted", _status(openai.BadRequestError, 400))
    assert error_class(err) == "PhraseError:completer_error:Exhausted:BadRequestError"


@pytest.fixture
def failing_client(monkeypatch):
    """The installed OpenAI client, as Auto-Optimize builds it, over a transport that answers 400 every time."""
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)

    def handle(request):
        return httpx.Response(400, json={"error": {"message": CANARY}})

    real = openai.OpenAI(api_key="synthetic", base_url="https://workspace.example.com/serving-endpoints",
                         http_client=httpx.Client(transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: real)


def test_a_generate_completer_whose_every_attempt_was_refused_names_the_refusal(failing_client):
    from types import SimpleNamespace

    w = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"))
    writer = GenerateCompleter(w, "databricks-claude-opus-4-6", fake_registry(), kind="generate_corroborate",
                               calls=ModelCalls(), run_id="00000000-0000-4000-8000-0000000000a4",
                               sleep=lambda s: None)
    with pytest.raises(GenerateCallError) as err:
        writer(rt.ROUTE_SQL_V3, {})
    assert err.value.args == ("exhausted",)  # the code a caller reads is unchanged
    assert error_class(err.value) == "Exhausted:BadRequestError"
    assert CANARY not in error_class(err.value)
