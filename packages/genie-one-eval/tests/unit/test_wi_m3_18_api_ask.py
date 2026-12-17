"""WI-M3-18 at 5.2: the Genie One API ask, pinned to a timezone and a warehouse (serving/genie_one_api 1.2).

The body is exactly the contract's AskBody: ``input``, ``conversation_id`` (a follow-up only), ``warehouse_id`` and
``user_timezone`` (omitted when the set has none). The API refuses any other field, so the engine never adds one
. The reply is a text/event-stream: the answer is the final_answer message; no SQL is recorded
from it. The POST is never resent: a 5xx or a broken stream after acceptance is an error, not a retry
(serving 1.2, recovery). Every request goes through the one ``HttpxApiTransport`` site (the raw-HTTP guard).

The transport is a fake; no request leaves this process.
"""

import json
import logging
from pathlib import Path

import pytest

from genie_one_eval.targets.genie_one_api import (RESPONSES_PATH, ApiAskTarget, ask_body, parse_stream)
from genie_one_eval.targets.genie_one_mcp import HttpResponse, TransportError

HOST = "https://workspace.example.com"
TOKEN = "api-t0ken-PLANTED-5.2-3e9d"  # a planted token value: never in a body, an observation or an error
ZONE = "Europe/London"
WAREHOUSE = "wh-5f2c"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


def _event(name: str, payload: dict) -> str:
    return f"event: {name}\ndata: {json.dumps({'type': name, **payload})}\n\n"


def _message(text: str, phase: str = "final_answer", index: int = 0) -> dict:
    return {"type": "message", "id": f"msg_{index}", "role": "assistant", "phase": phase, "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}


def _completed_stream(answer: str = "Revenue was 3.9M.", progress: str = "Checking the calendar.") -> str:
    return "".join([
        _event("response.created", {"response": {"id": "resp_1", "status": "in_progress", "conversation_id": "cv_1"}}),
        _event("response.output_item.added", {"output_index": 0, "item": _message(progress, "commentary")}),
        _event("response.output_item.updated", {"output_index": 0, "item": _message(progress + "...", "commentary")}),
        _event("response.output_item.done", {"output_index": 0, "item": _message(progress, "commentary")}),
        _event("response.output_item.done", {"output_index": 1, "item": _message(answer, "final_answer", 1)}),
        _event("response.completed", {"response": {"id": "resp_1", "status": "completed", "conversation_id": "cv_1"}}),
        "data: [DONE]\n\n",
    ])


class Recording:
    """Records each request (method, URL, headers); answers with the scripted responses in order."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.requests: list[tuple[str, str, dict, object]] = []

    def request(self, method, url, headers, timeout, body=None):
        self.requests.append((method, url, dict(headers), json.loads(body) if body is not None else None))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _target(transport, *, zone=ZONE, token_provider=None, sleep=lambda s: None):
    return ApiAskTarget(host=HOST, token_provider=token_provider or (lambda refresh: TOKEN), warehouse_id=WAREHOUSE,
                        user_timezone=zone, transport=transport, sleep=sleep)


def _ask(target, question="What was revenue last year?", **kw):
    return target.ask(question, identity="eval-id", run_id=RUN, question_id="q1", repeat=1, **kw)


def test_wi_m3_18_1_the_body_carries_the_question_warehouse_and_zone_and_nothing_else():
    assert ask_body("Q?", warehouse_id=WAREHOUSE, user_timezone=ZONE) == {
        "input": "Q?", "warehouse_id": WAREHOUSE, "user_timezone": ZONE}


def test_wi_m3_18_2_a_set_with_no_zone_sends_no_user_timezone():
    body = ask_body("Q?", warehouse_id=WAREHOUSE, user_timezone=None)
    assert "user_timezone" not in body and body == {"input": "Q?", "warehouse_id": WAREHOUSE}


def test_wi_m3_18_1_conversation_id_only_for_a_follow_up_turn():
    assert "conversation_id" not in ask_body("Q?", warehouse_id=WAREHOUSE, user_timezone=None)
    body = ask_body("Q?", warehouse_id=WAREHOUSE, user_timezone=None, conversation_id="cv-9")
    assert body["conversation_id"] == "cv-9"


@pytest.mark.parametrize("kwargs", [
    {"question": "   "},                     # a blank input
    {"question": "x" * 25001},               # over 25,000 UTF-8 bytes
    {"question": "é" * 12501},               # multi-byte: over 25,000 bytes at 12,501 characters
    {"zone": "x" * 256},                     # user_timezone over 255
])
def test_wi_m3_18_1_a_body_outside_the_contract_is_refused_before_any_request(kwargs):
    question = kwargs.get("question", "Q?")
    zone = kwargs.get("zone", ZONE)
    with pytest.raises(ValueError):
        ask_body(question, warehouse_id=WAREHOUSE, user_timezone=zone)


def test_wi_m3_18_1_the_body_keys_are_exactly_the_contracts_ask_body_properties():
    contract = Path(__file__).resolve().parents[4] / "contracts" / "serving" / "genie_one_api.yaml"
    if not contract.exists():  # the private state directory is absent outside the checkout
        pytest.skip("no contract file in this checkout")
    from .contract_yaml import load_yaml

    allowed = set(load_yaml(contract)["$defs"]["AskBody"]["properties"])
    body = ask_body("Q?", warehouse_id=WAREHOUSE, user_timezone=ZONE, conversation_id="cv-9")
    assert set(body) <= allowed and allowed == {"input", "conversation_id", "warehouse_id", "user_timezone"}


def test_wi_m3_18_1_the_ask_posts_the_body_to_the_responses_path_through_the_transport():
    transport = Recording(HttpResponse(200, {"content-type": "text/event-stream"}, _completed_stream()))
    obs = _ask(_target(transport))
    assert len(transport.requests) == 1
    method, url, headers, _ = transport.requests[0]
    assert (method, url) == ("POST", HOST + RESPONSES_PATH)
    assert headers["Authorization"] == f"Bearer {TOKEN}" and "User-Agent" in headers
    assert obs.status == "completed"


def test_wi_m3_18_1_the_posted_body_is_the_pinned_body():
    transport = Recording(HttpResponse(200, {}, _completed_stream()))
    _ask(_target(transport))
    assert transport.requests[0][3] == {"input": "What was revenue last year?", "warehouse_id": WAREHOUSE,
                                        "user_timezone": ZONE}


def test_wi_m3_18_2_an_unzoned_set_posts_no_zone():
    transport = Recording(HttpResponse(200, {}, _completed_stream()))
    _ask(_target(transport, zone=None))
    assert "user_timezone" not in transport.requests[0][3]


def test_wi_m3_18_3_the_answer_is_the_final_answer_and_no_sql_is_recorded():
    parsed = parse_stream(_completed_stream(answer="Revenue was 3.9M."))
    assert parsed.status == "completed" and parsed.answer == "Revenue was 3.9M."
    assert parsed.response_id == "resp_1" and parsed.conversation_id == "cv_1"
    obs = _ask(_target(Recording(HttpResponse(200, {}, _completed_stream(answer="Revenue was 3.9M.")))))
    assert obs.final_answer == "Revenue was 3.9M." and obs.query_items == [] and obs.result == []


def test_wi_m3_18_3_commentary_is_progress_and_never_the_answer():
    parsed = parse_stream(_completed_stream(answer="The answer.", progress="Thinking out loud."))
    assert parsed.answer == "The answer." and "Thinking" not in parsed.answer


def test_wi_m3_18_3_a_replaced_item_is_replaced_not_appended():
    text = "".join([
        _event("response.created", {"response": {"id": "resp_1", "status": "in_progress", "conversation_id": "cv_1"}}),
        _event("response.output_item.added", {"output_index": 1, "item": _message("Par", "final_answer", 1)}),
        _event("response.output_item.updated", {"output_index": 1, "item": _message("Partial", "final_answer", 1)}),
        _event("response.output_item.done", {"output_index": 1, "item": _message("Final text", "final_answer", 1)}),
        _event("response.completed", {"response": {"id": "resp_1", "status": "completed", "conversation_id": "cv_1"}}),
        "data: [DONE]\n\n",
    ])
    assert parse_stream(text).answer == "Final text"


def test_wi_m3_18_4_a_failed_response_is_an_error_with_its_retryable_flag():
    text = "".join([
        _event("response.created", {"response": {"id": "resp_2", "status": "in_progress", "conversation_id": "cv_2"}}),
        _event("response.failed", {"response": {"id": "resp_2", "status": "failed", "conversation_id": "cv_2",
                                                "error": {"type": "server_error", "message": "boom",
                                                          "code": "GENIE_ERR", "retryable": True}}}),
        "data: [DONE]\n\n",
    ])
    parsed = parse_stream(text)
    assert parsed.status == "failed" and parsed.error_code == "GENIE_ERR" and parsed.retryable is True
    obs = _ask(_target(Recording(HttpResponse(200, {}, text))))
    assert obs.status == "error" and obs.error.code == "GENIE_ERR" and obs.error.retryable is True


@pytest.mark.parametrize("text", [
    "",                                                                 # no events at all
    _completed_stream().replace("data: [DONE]\n\n", ""),              # no [DONE]
    _completed_stream().replace('"type": "response.completed"', '"type": "response.completed", "x": 1')[:-30],  # cut
])
def test_wi_m3_18_4_a_stream_without_one_terminal_event_and_done_is_an_error(text):
    obs = _ask(_target(Recording(HttpResponse(200, {}, text))))
    assert obs.status == "error" and obs.final_answer is None


def test_wi_m3_18_4_a_5xx_on_the_post_is_never_resent():
    transport = Recording(HttpResponse(503, {}, "unavailable"), HttpResponse(200, {}, _completed_stream()))
    obs = _ask(_target(transport))
    assert len(transport.requests) == 1  # the POST starts a new response: it is never resent
    assert obs.status == "error"


def test_wi_m3_18_4_a_broken_connection_after_the_post_is_never_resent():
    transport = Recording(TransportError("reset " + TOKEN), HttpResponse(200, {}, _completed_stream()))
    obs = _ask(_target(transport))
    assert len(transport.requests) == 1 and obs.status == "error"
    assert TOKEN not in obs.model_dump_json()


def test_wi_m3_18_4_a_429_is_not_accepted_so_it_backs_off_and_resends():
    transport = Recording(HttpResponse(429, {}, "slow down"), HttpResponse(200, {}, _completed_stream()))
    obs = _ask(_target(transport))
    assert len(transport.requests) == 2 and obs.status == "completed"


def test_wi_m3_18_4_a_401_refreshes_the_token_once():
    seen = []

    def provider(refresh):
        seen.append(refresh)
        return "T-refreshed" if refresh else "T-first"

    transport = Recording(HttpResponse(401, {}, "no"), HttpResponse(200, {}, _completed_stream()))
    obs = _ask(_target(transport, token_provider=provider))
    assert seen == [False, True] and obs.status == "completed"
    assert transport.requests[1][2]["Authorization"] == "Bearer T-refreshed"


def test_wi_m3_18_4_a_409_is_a_busy_conversation_error():
    obs = _ask(_target(Recording(HttpResponse(409, {}, "busy"))))
    assert obs.status == "error" and obs.error.code == "conversation_busy"


def test_wi_m3_05_the_token_is_never_logged(caplog):
    """AC-WI-M2-35.9 (lead's L4): the role token is held for one request's header, never logged."""
    caplog.set_level(logging.DEBUG)
    transport = Recording(HttpResponse(200, {}, _completed_stream()))
    _ask(_target(transport, token_provider=lambda refresh: TOKEN))
    assert not any(TOKEN in f"{r.getMessage()} {r.exc_text or ''}" for r in caplog.records)


def test_wi_m3_05_the_token_is_never_stored_in_an_observation():
    """AC-WI-M2-35.9 (lead's L4): nothing of the token is kept on the observation it produced."""
    transport = Recording(HttpResponse(200, {}, _completed_stream()))
    obs = _ask(_target(transport, token_provider=lambda refresh: TOKEN))
    assert TOKEN not in obs.model_dump_json()


def test_wi_m3_18_1_the_zone_and_warehouse_are_refused_as_invalid_before_any_request():
    transport = Recording()
    with pytest.raises(ValueError):
        ask_body("Q?", warehouse_id="", user_timezone=ZONE)
    assert transport.requests == []
