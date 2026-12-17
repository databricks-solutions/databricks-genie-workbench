"""Chat 3: the live ask as the caller, the verdict as an MLflow assessment, and the interactive run's rules.

The live ask is one question asked of Genie One as the user (serving/genie_one_api 1.2): the
answer streams as it lands (replace, never append), each citation is classified once with whether it names a source,
a second ask in a busy conversation is 409 shown in words, and a broken stream is read back with the API's GET, never
by a second POST. The verdict is an MLflow assessment with a human source on the ask's trace, written once per change,
never over the AI score (charter C3r). Interactive runs stay out of baselines and the guard. Contamination is
marked by the question's key, never its text.

Fakes only: no request leaves this process, and no MLflow server is reached.
"""

import json

import pytest

from genie_one_eval import ask as ask_mod
from genie_one_eval.contracts import live
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.rules.citations import names_a_source
from genie_one_eval.targets.genie_one_api import ApiAskTarget, LiveStream, caller_token_provider
from genie_one_eval.targets.genie_one_mcp import HttpResponse, TransportError
from genie_one_eval.tracing import build
from genie_one_eval.tracing import verdict as verdict_mod

HOST = "workspace.example.com"
USER_TOKEN = "user-t0ken-L3-live-7c1e"  # a planted value: never in a body, an observation or an error
WAREHOUSE = "wh-l3"
ZONE = "Europe/London"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
AGENT_ID = "0123456789abcdef0123456789abcdef"


def _message(text: str, phase: str, index: int) -> dict:
    return {"type": "message", "id": f"msg_{index}", "role": "assistant", "phase": phase, "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}


def _event(kind: str, payload: dict) -> str:
    return json.dumps({"type": kind, **payload})


def sse_lines(events: list[str], *, done: bool = True) -> list[str]:
    """The lines an httpx line iterator yields for these data events: ``data:`` lines, a blank line after each."""
    lines: list[str] = []
    for data in events:
        lines += [f"data: {data}", ""]
    if done:
        lines += ["data: [DONE]", ""]
    return lines


def completed_events(answer: str = "Revenue was 3.9M.", progress: str = "Checking the calendar") -> list[str]:
    return [
        _event("response.created", {"response": {"id": "resp_1", "status": "in_progress", "conversation_id": "cv_1"}}),
        _event("response.output_item.added", {"output_index": 0, "item": _message(progress, "commentary", 0)}),
        _event("response.output_item.updated", {"output_index": 0, "item": _message(progress + "...", "commentary", 0)}),
        _event("response.output_item.done", {"output_index": 0, "item": _message(progress + "...", "commentary", 0)}),
        _event("response.output_item.done", {"output_index": 1, "item": _message(answer, "final_answer", 1)}),
        _event("response.completed", {"response": {"id": "resp_1", "status": "completed", "conversation_id": "cv_1"}}),
    ]


class FakeStream:
    """An open streamed response: a status and the lines it yields. ``drop``: the connection resets after the last line."""

    def __init__(self, status: int, lines: list[str], drop: bool = False):
        self.status = status
        self.headers = {}
        self._lines = lines
        self._drop = drop
        self.closed = False

    def lines(self):
        for line in self._lines:
            yield line
        if self._drop:
            raise TransportError("connection reset")

    def close(self):
        self.closed = True


class FakeTransport:
    """Records every request; ``open_stream`` answers the POST, ``request`` the GET (the response read)."""

    def __init__(self, *, posts: list, gets: list | None = None):
        self.posts = list(posts)
        self.gets = list(gets or [])
        self.requests: list[tuple[str, str, dict, object]] = []

    def open_stream(self, method, url, headers, timeout, body=None):
        self.requests.append((method, url, dict(headers), json.loads(body) if body is not None else None))
        answer = self.posts.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def request(self, method, url, headers, timeout, body=None):
        self.requests.append((method, url, dict(headers), None))
        answer = self.gets.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _target(transport, *, token_provider=None, sleep=lambda s: None, zone=ZONE):
    return ApiAskTarget(host=HOST, token_provider=token_provider or caller_token_provider(USER_TOKEN),
                        warehouse_id=WAREHOUSE, user_timezone=zone, transport=transport, sleep=sleep)


def _ask(target, question="What was revenue last year?", **kw) -> LiveStream:
    return target.ask_stream(question, identity="caller-1", run_id=RUN, question_id="ask-1", repeat=1, **kw)


def _drain(stream: LiveStream) -> list[tuple[str, dict]]:
    return list(stream.events())


# --- the stream relay: replace semantics, citations -------------------------------------------------------------------


def test_l3_1_final_answer_and_commentary_are_relayed_as_replacements_never_appended():
    transport = FakeTransport(posts=[FakeStream(200, sse_lines(completed_events()))])
    stream = _ask(_target(transport))
    relayed = _drain(stream)
    commentary = [p["text"] for name, p in relayed if name == "commentary"]
    answers = [p["text"] for name, p in relayed if name == "final_answer"]
    assert commentary == ["Checking the calendar", "Checking the calendar..."]  # the update replaces the added text
    assert answers == ["Revenue was 3.9M."]  # the whole answer, once; never the concatenation of partials
    obs = stream.finish()
    assert obs.status == "completed" and obs.final_answer == "Revenue was 3.9M."


def test_l3_2_a_commentary_message_is_never_the_answer():
    events = [
        _event("response.created", {"response": {"id": "resp_2", "status": "in_progress", "conversation_id": "cv_2"}}),
        _event("response.output_item.done", {"output_index": 0, "item": _message("Still thinking", "commentary", 0)}),
        _event("response.completed", {"response": {"id": "resp_2", "status": "completed", "conversation_id": "cv_2"}}),
    ]
    stream = _ask(_target(FakeTransport(posts=[FakeStream(200, sse_lines(events))])))
    assert [name for name, _ in _drain(stream)] == ["commentary"]
    assert stream.finish().final_answer is None


def test_l3_3_each_citation_is_relayed_once_and_names_a_source_only_for_a_source_kind():
    agent = f"https://{HOST}/genie/rooms/{AGENT_ID}"
    answer = (f"See [Sales agent]({agent}), the [rows](https://{HOST}/one/chat/threads/t1#embed-query_item1), "
              f"again [Sales agent]({agent}).")
    stream = _ask(_target(FakeTransport(posts=[FakeStream(200, sse_lines(completed_events(answer)))])))
    cited = [p for name, p in _drain(stream) if name == "citation"]
    assert [(c["kind"], c["ref"]) for c in cited] == [("agent", AGENT_ID), ("query_result", "item1")]
    by_kind = {c["kind"]: c["names_a_source"] for c in cited}
    assert by_kind == {"agent": True, "query_result": False}  # a query result is Genie One's own step, not a source
    assert all(c["label"] for c in cited) and all("url" in c for c in cited)


def test_l3_4_the_names_a_source_flag_is_the_one_rule_the_citations_module_holds():
    for kind in ("agent", "table_or_metric_view", "page", "web", "snippet"):  # A snippet is a source
        assert names_a_source(kind) is True
    for kind in ("query_result", "conversation", "unknown", "tool_call"):
        assert names_a_source(kind) is False


# --- the ask: 409, recovery, the caller's token -----------------------------------------------------------------------


def test_l3_5_a_second_ask_in_a_busy_conversation_is_409_in_words_and_never_retried():
    transport = FakeTransport(posts=[HttpResponse(409, {}, "")])
    sleeps: list[float] = []
    stream = _ask(_target(transport, sleep=sleeps.append), conversation_id="cv_busy")
    assert _drain(stream) == []  # nothing relayed: the POST was refused
    obs = stream.finish()
    assert obs.status == "error" and obs.error.code == "conversation_busy"
    assert len(transport.requests) == 1 and sleeps == []  # sent once, never resent
    words = ask_mod.error_words("conversation_busy")
    assert "still answering" in words and "Wait" in words and "409" not in words and "token" not in words.lower()


def test_l3_6_a_broken_stream_is_read_back_with_the_get_and_never_reposted():
    running = {"id": "resp_9", "object": "response", "status": "in_progress", "conversation_id": "cv_9", "output": []}
    done = {"id": "resp_9", "object": "response", "status": "completed", "conversation_id": "cv_9", "output": [
        {"type": "message", "role": "assistant", "phase": "final_answer", "content": [
            {"type": "output_text", "text": "Recovered answer.", "annotations": []}]}]}
    head = [_event("response.created", {"response": {"id": "resp_9", "status": "in_progress", "conversation_id": "cv_9"}}),
            completed_events(progress="Looking")[1]]  # created, and one commentary; then the connection drops
    transport = FakeTransport(
        posts=[FakeStream(200, sse_lines(head, done=False), drop=True)],
        gets=[HttpResponse(200, {}, json.dumps(running)), HttpResponse(200, {}, json.dumps(done))])
    sleeps: list[float] = []
    stream = _ask(_target(transport, sleep=sleeps.append))
    _drain(stream)
    obs = stream.finish()
    assert obs.status == "completed" and obs.final_answer == "Recovered answer."
    assert obs.response_id == "resp_9" and obs.conversation_id == "cv_9"
    posts = [r for r in transport.requests if r[0] == "POST"]
    gets = [r for r in transport.requests if r[0] == "GET"]
    assert len(posts) == 1 and len(gets) == 2  # the POST is never resent; the response is polled while in_progress
    assert gets[0][1].endswith("/api/2.0/genie/one/conversations/cv_9/responses/resp_9")
    assert len(sleeps) == 1  # one pause between the two reads


def test_l3_7_closing_the_relay_early_does_not_cancel_and_finish_reads_the_response_back():
    events = completed_events(answer="Still here.")
    transport = FakeTransport(
        posts=[FakeStream(200, sse_lines(events))],
        gets=[HttpResponse(200, {}, json.dumps({"id": "resp_1", "status": "completed", "conversation_id": "cv_1",
                                                  "output": [{"type": "message", "phase": "final_answer", "content": [
                                                      {"type": "output_text", "text": "Still here.", "annotations": []}]}]}))])
    stream = _ask(_target(transport))
    gen = stream.events()
    next(gen)  # the consumer takes one event, then goes away
    gen.close()
    obs = stream.finish()  # the response is read back, not cancelled
    assert obs.status == "completed" and obs.final_answer == "Still here."
    assert [r[0] for r in transport.requests] == ["POST", "GET"]
    assert transport.posts == []  # the one POST was made; nothing else was sent to ask


def test_l3_8_the_caller_token_is_the_bearer_and_a_refresh_is_refused():
    transport = FakeTransport(posts=[FakeStream(200, sse_lines(completed_events()))])
    stream = _ask(_target(transport))
    _drain(stream)
    headers = transport.requests[0][2]
    assert headers["Authorization"] == f"Bearer {USER_TOKEN}"
    provider = caller_token_provider(USER_TOKEN)
    assert provider(False) == USER_TOKEN
    with pytest.raises(RuntimeError):
        provider(True)  # the caller's token can't be refreshed here: the ask fails closed, no other identity is tried


def test_l3_9_an_unusable_caller_token_is_an_error_with_no_request_sent():
    def refusing(refresh):
        raise RuntimeError("no token")

    transport = FakeTransport(posts=[])
    stream = _ask(_target(transport, token_provider=refusing))
    _drain(stream)
    obs = stream.finish()
    assert obs.status == "error" and obs.error.code == "credential_unusable"
    assert transport.requests == []


def test_l3_10_the_pins_ride_on_the_live_body_and_a_follow_up_carries_its_conversation():
    transport = FakeTransport(posts=[FakeStream(200, sse_lines(completed_events())),
                                     FakeStream(200, sse_lines(completed_events()))])
    _drain(_ask(_target(transport)))
    _drain(_ask(_target(transport), conversation_id="cv_1"))
    first, second = (r[3] for r in transport.requests if r[0] == "POST")
    assert first == {"input": "What was revenue last year?", "warehouse_id": WAREHOUSE, "user_timezone": ZONE}
    assert second["conversation_id"] == "cv_1" and "user_timezone" in second


# --- the observation and the trace ------------------------------------------------------------------------------------


class FakeStore:
    def __init__(self):
        self.upserts: list = []

    def upsert_observation(self, obs, created_at=None):
        self.upserts.append(obs)


def _question() -> Question:
    return Question(id="ask-1", question="What was revenue last year?")


def test_l3_11_a_live_observation_is_run_as_the_user_with_the_base_persona():
    transport = FakeTransport(posts=[FakeStream(200, sse_lines(completed_events()))])
    stream = _ask(_target(transport))
    _drain(stream)
    store = FakeStore()
    obs = ask_mod.finish_live(stream, store=store)
    assert obs.run_as == "user" and obs.persona == "base"
    assert store.upserts[-1].run_as == "user"


def test_l3_12_the_package_ask_writes_the_observation_once_and_never_reaches_the_trace_builder():
    """The trace is the caller's to write (BUILD_CALLERS): the package's finish records the observation, once, with no
    trace id; the trace write and its write-back are proven in the backend (test_l3_b23)."""
    transport = FakeTransport(posts=[FakeStream(200, sse_lines(completed_events()))])
    stream = _ask(_target(transport))
    _drain(stream)
    store = FakeStore()
    obs = ask_mod.finish_live(stream, store=store)
    assert obs.trace_id is None and len(store.upserts) == 1 and store.upserts[0].trace_id is None
    assert "build" not in [name for name in vars(ask_mod)]  # the builder isn't even imported by the ask


def test_l3_13_the_trace_carries_the_session_in_its_metadata():
    run = build.TraceRun(run_id=RUN, scope="chat", set_kind="interactive", experiment_id="exp-1", model_id=None,
                         session="sess-1")
    metadata = build.trace_metadata(run)
    assert metadata[build.Key.TRACE_SESSION] == "sess-1"
    assert build.trace_metadata(build.TraceRun(run_id=RUN, scope="chat", set_kind="interactive", experiment_id=None,
                                               model_id=None)).get(build.Key.TRACE_SESSION) is None


# --- the verdict: an MLflow assessment with a human source ------------------------------------------------------------


class FakeAssessment:
    def __init__(self, assessment_id, name, value, source_type, source_id, valid=True):
        self.assessment_id = assessment_id
        self.name = name
        self.value = value
        self.source = type("S", (), {"source_type": source_type, "source_id": source_id})()
        self.valid = valid


class FakeMlflow:
    """get_trace returns the trace's assessments; log_feedback and override_feedback record their calls."""

    def __init__(self, assessments=None):
        self.assessments = list(assessments or [])
        self.calls: list[tuple[str, dict]] = []

    def get_trace(self, trace_id, **kw):
        return type("T", (), {"info": type("I", (), {"assessments": list(self.assessments)})()})()

    def log_feedback(self, **kw):
        self.calls.append(("log_feedback", kw))
        a = FakeAssessment(f"a-{len(self.calls)}", kw["name"], kw["value"], kw["source"].source_type,
                           kw["source"].source_id)
        self.assessments.append(a)
        return a

    def override_feedback(self, **kw):
        self.calls.append(("override_feedback", kw))
        for a in self.assessments:
            if a.assessment_id == kw["assessment_id"]:
                a.valid = False
        new = FakeAssessment(f"a-{len(self.calls)}", "g1e.human_verdict", kw["value"], "HUMAN", "42")
        self.assessments.append(new)
        return new


def test_l3_14_the_verdict_is_a_human_assessment_written_once_and_the_same_verdict_writes_nothing():
    fake = FakeMlflow()
    first = verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id="42", note="looks right",
                                       mlflow_api=fake)
    assert first.recorded is True
    name, kw = fake.calls[0]
    assert name == "log_feedback" and kw["name"] == "g1e.human_verdict" and kw["value"] == "right"
    assert kw["source"].source_type == "HUMAN" and kw["source"].source_id == "42"
    assert kw["rationale"] == "looks right"
    again = verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id="42", mlflow_api=fake)
    assert again.recorded is False and len(fake.calls) == 1


def test_l3_15_a_changed_verdict_overrides_the_earlier_assessment_and_marks_it_invalid():
    fake = FakeMlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id="42", mlflow_api=fake)
    changed = verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id="42", mlflow_api=fake)
    assert changed.recorded is True
    assert [c[0] for c in fake.calls] == ["log_feedback", "override_feedback"]
    assert fake.calls[1][1]["value"] == "wrong" and fake.calls[1][1]["assessment_id"] == "a-1"
    assert [a.valid for a in fake.assessments] == [False, True]


def test_l3_16_the_verdict_never_touches_the_ai_correctness_score():
    ai = FakeAssessment("ai-1", "Correctness", "fail", "LLM_JUDGE", "judge-model")
    fake = FakeMlflow([ai])
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id="42", mlflow_api=fake)
    assert [c[0] for c in fake.calls] == ["log_feedback"]  # no override of the AI score
    assert ai.valid is True and ai.value == "fail"


def test_l3_17_the_source_id_is_a_user_id_and_an_email_is_refused():
    with pytest.raises(ValueError):
        verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id="someone@example.com",
                                   mlflow_api=FakeMlflow())
    with pytest.raises(ValueError):
        verdict_mod.record_verdict(trace_id="tr-1", verdict="maybe", source_id="42", mlflow_api=FakeMlflow())


# --- interactive runs and contamination -------------------------------------------------------------------------------


def test_l3_19_a_question_is_marked_by_its_key_and_a_later_run_as_the_same_user_is_flagged():
    key = live.question_key("What was revenue last year?")
    assert key == live.question_key("  What was revenue last year?  ")
    assert key != live.question_key("What was revenue this year?")
    assert len(key) == 32 and "revenue" not in key
    earlier = [("run-old", {"mode": "interactive", "asked_as_user": [key]}), ("run-other", {"asked_as_user": []})]
    assert live.earlier_mark(key, earlier) == "run-old"
    assert live.earlier_mark(live.question_key("A new question"), earlier) is None


def test_l3_20_the_marks_hold_keys_and_never_the_text():
    config = {"mode": "interactive", "run_as": "user", "asked_as_user": [live.question_key("Secret question text")]}
    assert "Secret question text" not in json.dumps(config)
    assert live.is_interactive(config) is True
    assert live.is_interactive({"mode": "official"}) is False and live.is_interactive(None) is False


def test_l3_21_the_engine_reader_keeps_a_chat_session_run_out_of_its_run_rows():
    from genie_one_eval.store.reader import _figure_runs

    rows = [
        {"run_id": "official", "config_json": '{"user_timezone": "unset"}'},
        {"run_id": "session", "config_json": json.dumps({"mode": "interactive", "run_as": "user"})},
        {"run_id": "no-config", "config_json": None},
        {"run_id": "unreadable", "config_json": "{not json"},
    ]
    assert [r["run_id"] for r in _figure_runs(rows)] == ["official", "no-config", "unreadable"]
