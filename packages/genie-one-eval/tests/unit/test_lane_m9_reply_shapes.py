"""Lane M9 (item 1: generate on Opus 5.5 qualified 1 of 34; 17 cells route_error:...Exhausted:NoText): a generate
completer reads each reply shape a Databricks chat endpoint answers with, and a reply it can't use names why.

The installed OpenAI client, as Auto-Optimize builds it, over httpx.MockTransport: each body is one candidate shape of
the reply (plain text; content as a list of blocks, a reasoning block first; a reply stopped at its token cap; a
refusal). Synthetic values only; a canary in every reply must never reach a name."""

from __future__ import annotations

from types import SimpleNamespace

import httpx
import openai
import pytest

from genie_one_eval.generate import cross_asset
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.phrase import PhraseError
from genie_one_eval.generate.qualify_checks import error_class
from genie_one_eval.scorers.ai import GenerateCallError, GenerateCompleter, ModelCalls
from genie_one_eval.scorers.prompts.registry import fake_registry

CANARY = "SECRET-canary-m9"
HOST = "https://workspace.example.com"
TEXT = '{"question": "How many orders shipped last week?"}'


def _body(message: dict, finish_reason: str = "stop") -> dict:
    return {"id": "chatcmpl-synthetic", "object": "chat.completion", "created": 0, "model": "synthetic-model",
            "choices": [{"index": 0, "finish_reason": finish_reason, "message": {"role": "assistant", **message}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}


def _blocks(*texts: str, reasoning: bool = True) -> list:
    out = [{"type": "reasoning", "summary": [{"type": "summary_text", "text": CANARY, "signature": "sig"}]}] \
        if reasoning else []
    return out + [{"type": "text", "text": t} for t in texts]


@pytest.fixture
def answering(monkeypatch):
    """Sets the body every request is answered with; returns the requests seen."""
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    state = {"body": None, "seen": 0}

    def handle(request):
        state["seen"] += 1
        return httpx.Response(200, json=state["body"])

    real = openai.OpenAI(api_key="synthetic", base_url=f"{HOST}/serving-endpoints",
                         http_client=httpx.Client(transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: real)
    return state


def _writer():
    w = SimpleNamespace(config=SimpleNamespace(host=HOST))
    return GenerateCompleter(w, "databricks-claude-opus-5-5", fake_registry(), kind="generate_phrase",
                             calls=ModelCalls(), run_id="00000000-0000-4000-8000-0000000000a9", sleep=lambda s: None)


def test_m9_a_plain_text_reply_is_read_as_before(answering):
    answering["body"] = _body({"content": TEXT})
    assert _writer()(rt.ROUTE_SQL_V3, {}) == TEXT


def test_m9_a_reply_of_content_blocks_is_read_as_its_text_blocks_and_never_its_reasoning(answering):
    answering["body"] = _body({"content": _blocks('{"question": ', '"How many orders shipped last week?"}')})
    text = _writer()(rt.ROUTE_SQL_V3, {})
    assert text == TEXT  # the text blocks, joined with no separator, so a JSON split across blocks stays valid
    assert CANARY not in text  # the reasoning summary is never part of the reply


def test_m9_a_reply_of_blocks_with_no_text_is_no_text(answering):
    answering["body"] = _body({"content": _blocks()})
    with pytest.raises(GenerateCallError) as err:
        _writer()(rt.ROUTE_SQL_V3, {})
    assert error_class(err.value) == "Exhausted:NoText"


def test_m9_a_reply_stopped_at_its_token_cap_names_the_cap(answering):
    answering["body"] = _body({"content": TEXT[:10]}, finish_reason="length")
    with pytest.raises(GenerateCallError) as err:
        _writer()(rt.ROUTE_SQL_V3, {})
    assert error_class(err.value) == "Exhausted:Truncated"


def test_m9_a_refused_reply_names_the_refusal_never_its_text(answering):
    answering["body"] = _body({"content": None, "refusal": CANARY})
    with pytest.raises(GenerateCallError) as err:
        _writer()(rt.ROUTE_SQL_V3, {})
    assert error_class(err.value) == "Exhausted:Refused"
    assert CANARY not in error_class(err.value)


def test_m9_an_empty_reply_is_still_no_text(answering):
    answering["body"] = _body({"content": "   "})
    with pytest.raises(GenerateCallError) as err:
        _writer()(rt.ROUTE_SQL_V3, {})
    assert error_class(err.value) == "Exhausted:NoText"


def test_m9_the_drafter_reads_a_reply_of_content_blocks_too():
    from genie_one_eval.scorers import ai

    reply = SimpleNamespace(choices=[SimpleNamespace(
        finish_reason="stop", message=SimpleNamespace(refusal=None, content=_blocks("Add a ", "comment.")))])
    assert ai._draft_reply(reply) == "Add a comment."


def test_m9_a_cross_asset_completer_failure_names_what_the_completer_raised():
    # The 4 plain PhraseError:completer_error: phrase_cross raised the code with no cause, so nothing named it.
    spec = SimpleNamespace(first_measure="m1", second_measure="m2", shared="d", first="a", second="b",
                           filters=(), kind="ratio", attribute=None)

    def failing(prompt, payload):
        err = GenerateCallError("exhausted")
        err.cause = ValueError(CANARY)
        raise err

    with pytest.raises(PhraseError) as err:
        cross_asset.phrase_cross(spec, None, scope_timezone="UTC", complete=failing)
    assert error_class(err.value) == "PhraseError:completer_error:Exhausted:ValueError"
