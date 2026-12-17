"""The live Agent mode stream's shape (captured on dev; synthetic text here).

The published API streams a reasoning item at output_index 0 and the assistant message at 1, but its terminal
response.completed output keeps only the message. The parser matched streamed items to terminal items by position,
so every real reply was refused (missing_indexed_output) and the Advisor reported an unconfirmed outcome. A streamed
reasoning item with an ID may be omitted from the terminal output; anything else omitted still refuses the reply.
"""

from __future__ import annotations

import json

import pytest
from genie_one_eval.targets.eval_advisor import EvalAdvisorError, parse_agent_sse_stream

RID, CID = "01f1f990e65811c080f58d7be44691c2", "01f1f990e5f710ba91561a11a6152357"
REASONING = {"type": "reasoning", "id": "pub_msg_preamble_1", "status": "completed",
             "content": [{"type": "reasoning_text", "text": "PRIVATE_REASONING"}], "summary": [],
             "metadata": {"message_id": RID}}
MESSAGE = {"type": "message", "role": "assistant", "id": "pub_msg_1", "status": "completed",
           "content": [{"type": "output_text", "text": "The answer check failed.", "annotations": []}],
           "metadata": {"message_id": RID}}


def _frame(payload):
    return f"event:{payload['type']}\ndata:{json.dumps(payload)}\n\n".encode()


def _stream(streamed, terminal_output):
    frames = [_frame({"type": "response.created", "sequence_number": 0, "response": {
        "id": RID, "status": "in_progress", "output": [], "conversation_id": CID, "object": "response"}})]
    seq = 1
    for index, item in enumerate(streamed):
        for kind in ("response.output_item.added", "response.output_item.done"):
            frames.append(_frame({"type": kind, "output_index": index, "item": item, "sequence_number": seq}))
            seq += 1
    frames.append(_frame({"type": "response.completed", "sequence_number": seq, "response": {
        "id": RID, "status": "completed", "output": terminal_output, "conversation_id": CID, "object": "response"}}))
    return frames


def test_the_live_shape_parses_and_the_reasoning_never_reaches_the_reply():
    result = parse_agent_sse_stream(_stream([REASONING, MESSAGE], [MESSAGE]))
    assert result.final_text == "The answer check failed."
    assert "PRIVATE_REASONING" not in result.final_text


def test_reasoning_kept_in_the_terminal_output_still_parses():
    assert parse_agent_sse_stream(_stream([REASONING, MESSAGE], [REASONING, MESSAGE])).final_text


@pytest.mark.parametrize("streamed,terminal", [
    ([MESSAGE, REASONING], [REASONING]),  # the message itself was dropped
    ([REASONING, MESSAGE], []),
    ([{**REASONING, "id": None}, MESSAGE], [MESSAGE]),  # an unidentified item can't be shown omitted
    ([REASONING, MESSAGE], [{**MESSAGE, "content": [{"type": "output_text", "text": "Different", "annotations": []}]}]),
])
def test_any_other_omission_or_change_still_refuses_the_reply(streamed, terminal):
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(_stream(streamed, terminal))


# Found live: the Agent searches its attached guide volume with a managed function call named
# content_search. Like execute_sql, it is opaque activity: never read, never shown. Other tool names still refuse.
SEARCH = {"type": "function_call", "id": "pub_call_1", "call_id": "pub_call_1", "name": "content_search",
          "arguments": "{}", "status": "completed"}
SEARCH_OUT = {"type": "function_call_output", "id": "pub_call_1_output", "call_id": "pub_call_1",
              "status": "completed", "output": "PRIVATE_GUIDE_TEXT"}


def test_the_agents_guide_search_is_accepted_and_never_reaches_the_reply():
    result = parse_agent_sse_stream(_stream([REASONING, SEARCH, SEARCH_OUT, MESSAGE], [SEARCH, SEARCH_OUT, MESSAGE]))
    assert result.final_text == "The answer check failed."
    assert "PRIVATE_GUIDE_TEXT" not in result.final_text


@pytest.mark.parametrize("name", ["send_email", "create_job", "", "Content_Search"])
def test_any_other_tool_call_still_refuses_the_reply(name):
    call = {**SEARCH, "name": name}
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(_stream([call, SEARCH_OUT, MESSAGE], [call, SEARCH_OUT, MESSAGE]))
