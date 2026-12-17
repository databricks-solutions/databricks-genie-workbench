"""Task 6A.3: Unit tests for EvalAdvisorClient Agent mode SSE parser, OBO-only auth & cancel."""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from genie_one_eval.targets.eval_advisor import (
    EvalAdvisorClient,
    EvalAdvisorConfig,
    EvalAdvisorError,
    parse_agent_sse_stream,
)


def _sse_event(payload: dict[str, Any]) -> bytes:
    return f"event: {payload['type']}\ndata: {json.dumps(payload)}\n\n".encode()


def _completed_stream(
    *,
    conv_id: str = "conv-1",
    resp_id: str = "resp-1",
    text: str = '{"intent":"summarize","summary":"Two questions need review.","evidence_refs":["ev:run:r1"],"guide_refs":[],"next_steps":[]}',
    retrieved_guides: list[str] | None = None,
    retrieval_event: str = "response.output_item.done",
    annotations: list[dict[str, Any]] | None = None,
) -> bytes:
    frames = [
        _sse_event({
            "type": "response.created",
            "sequence_number": 1,
            "response": {"id": resp_id, "conversation_id": conv_id, "status": "in_progress"},
        }),
    ]
    seq = 2
    if retrieved_guides:
        frames.append(
            _sse_event({
                "type": retrieval_event,
                "sequence_number": seq,
                "response_id": resp_id,
                "conversation_id": conv_id,
                "item": {"type": "guide_retrieval", "section_ids": retrieved_guides},
            })
        )
        seq += 1
    frames.append(
        _sse_event({
            "type": "response.completed",
            "sequence_number": seq,
            "response": {
                "id": resp_id,
                "conversation_id": conv_id,
                "status": "completed",
                "output": [
                    {
                        "type": "message",
                        "role": "assistant",
                        "phase": "final_answer",
                        "content": [{"type": "output_text", "text": text, "annotations": annotations}],
                    }
                ],
            },
        })
    )
    frames.append(b"data: [DONE]\n\n")
    return b"".join(frames)


@dataclass
class _FakeStreamResp:
    status_code: int
    chunks: list[bytes]

    def iter_bytes(self):
        return iter(self.chunks)


@dataclass
class _FakeTransport:
    stream_responses: list[_FakeStreamResp] = field(default_factory=list)
    cancel_response: tuple[int, dict[str, Any] | None] = (200, {
        "status": "CANCELLED", "message_id": "resp-1", "conversation_id": "conv-1", "space_id": "agent-advisor-1",
    })
    raise_on_stream: Exception | None = None
    raise_on_cancel: Exception | None = None
    stream_calls: list[dict[str, Any]] = field(default_factory=list)
    cancel_calls: list[dict[str, Any]] = field(default_factory=list)

    def post_stream(self, url, *, headers, body, timeout_s):
        self.stream_calls.append({"url": url, "headers": dict(headers), "body": dict(body)})
        if self.raise_on_stream is not None:
            raise self.raise_on_stream
        return self.stream_responses.pop(0)

    def post_json(self, url, *, headers, body, timeout_s):
        self.cancel_calls.append({"url": url, "headers": dict(headers), "body": body})
        if self.raise_on_cancel is not None:
            raise self.raise_on_cancel
        return self.cancel_response


def test_fragmented_sse_chunks_parse_cleanly_and_capture_ids_and_guides() -> None:
    raw = _completed_stream(retrieved_guides=["cause-to-fix", "verdict-rules"])
    # Split into tiny 7-byte chunks crossing UTF-8 / newline boundaries
    chunks = [raw[i : i + 7] for i in range(0, len(raw), 7)]
    created: list[tuple[str, str]] = []
    res = parse_agent_sse_stream(chunks, on_created=lambda c, r: created.append((c, r)))

    assert res.response_id == "resp-1"
    assert res.conversation_id == "conv-1"
    assert res.retrieved_guide_ids == ("cause-to-fix", "verdict-rules")
    assert created == [("conv-1", "resp-1")]


@pytest.mark.parametrize("annotation", [
    {"section_id": "cause-to-fix"},
    {"type": "not_a_citation", "guide_section_id": "cause-to-fix"},
    {"type": "file_citation", "section_id": "cause-to-fix"},
])
def test_final_annotations_do_not_establish_guide_retrieval(annotation) -> None:
    raw = _completed_stream(text="candidate", annotations=[annotation])
    result = parse_agent_sse_stream([raw])
    assert result.final_text == "candidate"
    assert result.retrieved_guide_ids == ()


@pytest.mark.parametrize("event", ["response.output_item.added", "response.output_item.updated"])
def test_nonterminal_items_do_not_establish_guide_retrieval(event) -> None:
    raw = _completed_stream(retrieved_guides=["cause-to-fix"], retrieval_event=event)
    assert parse_agent_sse_stream([raw]).retrieved_guide_ids == ()


def _events():
    stream = _completed_stream(retrieved_guides=["topic"])
    return [json.loads(line[6:]) for line in stream.splitlines() if line.startswith(b"data: {")]


def _managed_frames():
    created, _, completed = _events()
    created["sequence_number"] = 0
    sql = {"type": "function_call", "name": "execute_sql", "call_id": "q", "arguments": "PRIVATE_QUERY"}
    rows = {"type": "function_call_output", "call_id": "q", "id": "q_output", "output": "PRIVATE_TABLE"}
    message = completed["response"]["output"][0]
    message.pop("phase")
    message["content"][0]["text"] = "candidate"
    completed["response"]["output"] = [sql, rows, message]
    completed["sequence_number"] = 4
    items = [{"type": "response.output_item.done", "sequence_number": i + 1, "output_index": i, "item": item}
             for i, item in enumerate(completed["response"]["output"])]
    return [created, *items, completed]


def test_managed_indexed_activity_does_not_become_evidence():
    result = parse_agent_sse_stream(map(_sse_event, _managed_frames()))
    assert result.final_text == "candidate" and result.retrieved_guide_ids == ()
    assert "PRIVATE" not in repr(result)


@pytest.mark.parametrize("case", [
    "crossed_text", "changed_rows", "unfinished_query", "failed_result", "unfinished_item",
    "second_done", "updated_after_done", "contradictory_error", "extra_refusal",
])
def test_completed_output_must_confirm_the_entire_done_item(case):
    frames = _managed_frames()
    terminal = frames[-1]["response"]
    output = terminal["output"]
    if case == "crossed_text":
        frames[3]["item"] = dict(output[2], content=[{"type": "output_text", "text": "Q1"}])
    elif case == "changed_rows":
        frames[2]["item"] = dict(output[1], output="other")
    elif case == "unfinished_query":
        output[0]["status"] = "in_progress"
    elif case == "failed_result":
        output[1]["status"] = "failed"
    elif case == "unfinished_item":
        frames[3]["item"] = dict(output[2], status="in_progress")
    elif case in ("second_done", "updated_after_done"):
        kind = "done" if case == "second_done" else "updated"
        frames.insert(-1, dict(frames[3], type=f"response.output_item.{kind}", sequence_number=4))
        frames[-1]["sequence_number"] = 5
    elif case == "contradictory_error":
        terminal["error"] = {"message": "PRIVATE"}
    else:
        output[2]["content"].append({"type": "refusal", "refusal": "PRIVATE"})
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(map(_sse_event, frames))


@pytest.mark.parametrize("item", [
    {"type": "elicitation", "elicitation_type": "oauth_login"},
    {"type": "mcp_call", "status": "completed"}, {"type": "unknown"},
    {"type": "function_call", "name": "other", "call_id": "a"},
    {"type": "function_call_output", "call_id": "orphan"},
])
def test_completed_message_never_excuses_an_unexpected_item(item):
    created, _, completed = _events()
    completed["response"]["output"].insert(0, item)
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(map(_sse_event, [created, completed]))


@pytest.mark.parametrize("change", ["index", "boolean", "partial", "changed_call", "absent_item", "wrong_kind"])
def test_indexed_activity_must_resolve_to_the_same_terminal_output(change):
    frames = _managed_frames()
    frame = frames[1]
    if change == "index":
        frame["output_index"] = 5
    elif change == "boolean":
        frame["output_index"] = False
    elif change == "partial":
        frame["response_id"] = "resp-1"
    elif change == "changed_call":
        frame["item"] = dict(frame["item"], call_id="other")
    elif change == "absent_item":
        del frame["item"]
    else:
        frame["item"] = {"type": "reasoning"}
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(map(_sse_event, frames))


def _http_client(handler):
    from genie_one_eval import diagnostics
    from genie_one_eval.targets.eval_advisor import HttpxAdvisorTransport

    @contextmanager
    def job_scope():
        # Unit fixtures load the job's process-wide filter. The app's scoped
        # version is tested separately with these filters disabled.
        assert diagnostics.installed()
        yield

    return EvalAdvisorClient(config=EvalAdvisorConfig("https://example.invalid", "agent", "warehouse"),
                             transport=HttpxAdvisorTransport(job_scope, transport=httpx.MockTransport(handler)))


@pytest.mark.parametrize("case", ["complete", "bad_item", "timeout", "redirect", "wrong_type", "limit"])
def test_http_adapter_streams_before_eof_closes_and_never_reposts(case):
    requests, created, closed = [], [], []

    class Chunks(httpx.SyncByteStream):
        def __iter__(self):
            frames = _managed_frames()
            yield _sse_event(frames[0])
            assert created == [("conv-1", "resp-1")]
            if case == "timeout":
                raise httpx.ReadTimeout("PRIVATE_ERROR")
            if case == "bad_item":
                frames[1]["item"] = {"type": "elicitation"}
            for frame in frames[1:]:
                yield _sse_event(frame)

        def close(self):
            closed.append(True)

    def handle(request):
        requests.append(request)
        headers = {"content-type": "text/html" if case == "wrong_type" else "text/event-stream; charset=utf-8"}
        if case == "redirect":
            headers["location"] = "https://other.invalid/never"
        return httpx.Response(307 if case == "redirect" else 200, headers=headers, stream=Chunks())

    client = _http_client(handle)
    if case == "limit":
        client.max_bytes = 12

    def send():
        return client.send_turn(caller_obo_token="viewer", input_text="why?", on_created=lambda *ids: created.append(ids))

    if case == "complete":
        assert send().final_text == "candidate"
    else:
        with pytest.raises(EvalAdvisorError) as exc:
            send()
        assert "PRIVATE_ERROR" not in str(exc.value)
    assert closed == [True]
    request, = requests
    assert request.method == "POST" and request.headers["authorization"] == "Bearer viewer"
    assert json.loads(request.content) == {
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "why?"}]}],
        "enable_viz": False, "execution_mode": "STANDARD",
    }


@pytest.mark.parametrize("patch, expected", [
    ({}, "cancelled"), ({"status": "COMPLETED"}, "already_finished"), ({"status": "ASKING_AI"}, "cancel_unconfirmed"),
    ({"status": "cancelled"}, "cancel_unconfirmed"), ({"message_id": "other"}, "cancel_unconfirmed"),
    ({"space_id": "other"}, "cancel_unconfirmed"), ({"id": "other"}, "cancel_unconfirmed"),
    ({"conversation_id": "other"}, "cancel_unconfirmed"), ({"message_id": None}, "cancel_unconfirmed"),
])
def test_managed_cancel_requires_current_terminal_identity(patch, expected):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json={
            "space_id": "agent", "message_id": "r", "conversation_id": "c", "status": "CANCELLED",
            "content": "PRIVATE", "attachments": [{"text": {"content": "PRIVATE"}}],
        } | patch)

    outcome = _http_client(handle).cancel_turn(caller_obo_token="viewer", conversation_id="c", response_id="r")
    assert outcome.status == expected and "PRIVATE" not in repr(outcome)
    request, = requests
    assert request.url.path.endswith("/agents/agent/conversations/c/responses/r/cancel") and request.content == b""


@pytest.mark.parametrize("index", [0, 1, 2], ids=["created", "item", "completed"])
@pytest.mark.parametrize("missing", ["sequence_number", "conversation_id", "response_id"])
def test_each_event_must_supply_its_own_binding_and_sequence(index, missing):
    frames = _events()
    event = frames[index]
    if missing == "sequence_number" or index == 1:
        del event[missing]
    else:
        del event["response"]["id" if missing == "response_id" else missing]
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(map(_sse_event, frames), expected_conversation_id="conv-1")


@pytest.mark.parametrize("change", [
    "no_created", "second_created", "early_item", "second_terminal", "late_item", "after_done",
    "wrong_status", "unknown_event", "event_disagrees", "crossed_item", "crossed_terminal",
    "negative_sequence", "partial_last_frame", "duplicate_sequence_field",
])
def test_stream_has_one_ordered_lifecycle_even_across_chunks(change):
    created, item, completed = _events()
    frames = [created, item, completed]
    if change == "no_created":
        frames.pop(0)
    elif change == "second_created":
        frames.insert(1, created)
    elif change == "early_item":
        frames = [item, created, completed]
    elif change == "second_terminal":
        frames.append(completed)
    elif change == "late_item":
        frames.append(item)
    elif change == "wrong_status":
        created["response"]["status"] = "completed"
    elif change == "unknown_event":
        item["type"] = "response.other"
    elif change == "crossed_item":
        item["response_id"] = "foreign"
    elif change == "crossed_terminal":
        completed["conversation_id"] = "foreign"
    chunks = [_sse_event({**frame, "sequence_number": i}) for i, frame in enumerate(frames, 1)]
    if change == "event_disagrees":
        chunks[-1] = chunks[-1].replace(b"event: response.completed", b"event: response.failed")
    elif change == "after_done":
        chunks.extend([b"data: [DONE]\n\n", _sse_event({**completed, "sequence_number": 4})])
    elif change == "negative_sequence":
        chunks[0] = _sse_event({**created, "sequence_number": -1})
    elif change == "partial_last_frame":
        chunks[-1] = chunks[-1].rstrip()
    elif change == "duplicate_sequence_field":
        chunks[-1] = chunks[-1].replace(b"data: {", b'data: {"sequence_number": 2, ')
    bound = []
    with pytest.raises(EvalAdvisorError):
        parse_agent_sse_stream(chunks, on_created=lambda c, r: bound.append((c, r)))
    assert len(bound) <= 1


@pytest.mark.parametrize("field", ["id", "conversation_id"])
def test_crossed_cancel_confirmation_is_not_resolution(field):
    client = EvalAdvisorClient(
        config=EvalAdvisorConfig("https://example.invalid", "agent", "warehouse"),
        transport=_FakeTransport(cancel_response=(200, {"status": "cancelled", field: "foreign"})),
    )
    outcome = client.cancel_turn(caller_obo_token="viewer", conversation_id="conv-1", response_id="resp-1")
    assert not outcome.confirmed and outcome.status == "cancel_unconfirmed"


def test_parser_rejects_non_monotonic_sequence_mismatched_ids_bounds_and_interactive_events() -> None:
    # Non-monotonic sequence_number
    bad_seq = b"".join([
        _sse_event({"type": "response.created", "sequence_number": 2, "response": {"id": "r1", "conversation_id": "c1", "status": "in_progress"}}),
        _sse_event({"type": "response.in_progress", "sequence_number": 2, "response": {"id": "r1", "conversation_id": "c1", "status": "in_progress"}}),
    ])
    with pytest.raises(EvalAdvisorError, match="non_monotonic_sequence_number"):
        parse_agent_sse_stream([bad_seq])

    # Mismatched conversation_id
    bad_conv = _completed_stream(conv_id="conv-other")
    with pytest.raises(EvalAdvisorError, match="mismatched_conversation_id"):
        parse_agent_sse_stream([bad_conv], expected_conversation_id="conv-expected")

    # Byte bound exceeded
    with pytest.raises(EvalAdvisorError, match="stream_byte_limit_exceeded"):
        parse_agent_sse_stream([_completed_stream()], max_bytes=32)

    # Interactive tool / approval / sign-in rejected fail-closed
    for forbidden_type in (
        "response.function_call_arguments.delta",
        "response.mcp_approval_request",
        "response.oauth_consent",
        "response.requires_action",
    ):
        raw = b"".join([
            _sse_event({"type": "response.created", "sequence_number": 1, "response": {"id": "r1", "conversation_id": "c1", "status": "in_progress"}}),
            _sse_event({"type": forbidden_type, "sequence_number": 2}),
        ])
        with pytest.raises(EvalAdvisorError, match="forbidden_interactive_event"):
            parse_agent_sse_stream([raw])

    # Incomplete or failed response rejected
    for term in ("response.incomplete", "response.failed"):
        raw = b"".join([
            _sse_event({"type": "response.created", "sequence_number": 1, "response": {"id": "r1", "conversation_id": "c1", "status": "in_progress"}}),
            _sse_event({"type": term, "sequence_number": 2, "response": {"id": "r1", "conversation_id": "c1", "status": term.split(".")[1]}}),
        ])
        with pytest.raises(EvalAdvisorError):
            parse_agent_sse_stream([raw])


def test_client_enforces_obo_token_single_attempt_no_retry_and_explicit_cancel() -> None:
    cfg = EvalAdvisorConfig(
        workspace_host="https://example.workspace.test",
        agent_id="agent-advisor-1",
        warehouse_id="wh-1",
    )
    transport = _FakeTransport(stream_responses=[_FakeStreamResp(200, [_completed_stream()])])
    client = EvalAdvisorClient(config=cfg, transport=transport)

    # Missing caller OBO token -> refused before any network call (zero SP fallback!)
    with pytest.raises(EvalAdvisorError, match="missing_caller_obo_token"):
        client.send_turn(caller_obo_token="", input_text="hello")
    assert transport.stream_calls == []

    # Valid OBO token -> sends Authorization Bearer caller token to Agent mode path
    res = client.send_turn(caller_obo_token="obo-token-123", input_text="Why no fixes?")
    assert res.response_id == "resp-1"
    assert len(transport.stream_calls) == 1
    assert transport.stream_calls[0]["headers"]["Authorization"] == "Bearer obo-token-123"
    assert transport.stream_calls[0]["url"] == "https://example.workspace.test/api/2.0/genie/agents/agent-advisor-1/responses"

    # Network failure -> ZERO automatic paid retry (called exactly once!)
    failing_transport = _FakeTransport(raise_on_stream=TimeoutError("network blip"))
    failing_client = EvalAdvisorClient(config=cfg, transport=failing_transport)
    with pytest.raises(EvalAdvisorError, match="upstream_transport_error"):
        failing_client.send_turn(caller_obo_token="obo-token-123", input_text="Why no fixes?")
    assert len(failing_transport.stream_calls) == 1

    # Explicit cancel confirmed vs unconfirmed
    cancel_ok = client.cancel_turn(
        caller_obo_token="obo-token-123", conversation_id="conv-1", response_id="resp-1"
    )
    assert cancel_ok.confirmed is True
    assert cancel_ok.status == "cancelled"
    assert transport.cancel_calls[0]["url"].endswith("/conversations/conv-1/responses/resp-1/cancel")

    unconfirmed_client = EvalAdvisorClient(
        config=cfg, transport=_FakeTransport(raise_on_cancel=RuntimeError("timeout"))
    )
    cancel_bad = unconfirmed_client.cancel_turn(
        caller_obo_token="obo-token-123", conversation_id="conv-1", response_id="resp-1"
    )
    assert cancel_bad.confirmed is False
    assert cancel_bad.status == "cancel_unconfirmed"
    assert cancel_bad.detail == "Couldn't confirm it stopped."
