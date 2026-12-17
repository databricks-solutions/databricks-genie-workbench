"""Chat 3: the live ask's backend service and routes, against fakes (no Databricks, no network).

- The routes sit behind the eval gate, before the body is read (AccessBeforeBodyRoute), like every eval route.
- The ask runs as the caller: the forwarded user token is the only credential; without it the ask is refused and the
  app's service principal is never asked for one (charter C2r).
- A busy conversation is an error event in words; the run's config records mode interactive, run_as user, and
  the asker's id; the contamination check flags a question first asked as this user in an earlier run.
- The verdict is the asker's only: anyone else, or an unknown ref, gets 404 before any MLflow call (Chat 3).
- Interactive runs are left out of baselines and the guard, in SQL (uc 1.43).
"""

import json
from datetime import datetime, timezone

import pytest
from fastapi.routing import APIRoute

from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_access import AccessBeforeBodyRoute, require_eval_access
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts import live as live_contract
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.targets.genie_one_api import ApiAskTarget
from genie_one_eval.targets.genie_one_mcp import HttpResponse, TransportError

HOST = "workspace.example.com"
USER_TOKEN = "user-t0ken-L3-backend-4f7a"  # a planted value
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


class _Stream:
    def __init__(self, status, lines, drop=False):
        self.status, self.headers, self._lines, self._drop = status, {}, lines, drop

    def lines(self):
        yield from self._lines
        if self._drop:
            raise TransportError("connection reset")

    def close(self):
        return None


class _Transport:
    """Answers the POST with the scripted stream (or an HttpResponse), and the GET with the scripted reads."""

    def __init__(self, posts, gets=()):
        self.posts, self.gets, self.requests = list(posts), list(gets), []

    def open_stream(self, method, url, headers, timeout, body=None):
        self.requests.append((method, json.loads(body) if body else None))
        return self.posts.pop(0)

    def request(self, method, url, headers, timeout, body=None):
        self.requests.append((method, None))
        return self.gets.pop(0)


def _sse(*events: dict) -> list[str]:
    lines: list[str] = []
    for event in events:
        lines += [f"data: {json.dumps(event)}", ""]
    return lines + ["data: [DONE]", ""]


def _created(resp: str = "resp_b", conv: str = "cv_b") -> dict:
    return {"type": "response.created", "response": {"id": resp, "status": "in_progress", "conversation_id": conv}}


def _answer_done(text: str) -> dict:
    item = {"type": "message", "role": "assistant", "phase": "final_answer",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}
    return {"type": "response.output_item.done", "output_index": 0, "item": item}


def _completed(resp: str = "resp_b", conv: str = "cv_b") -> dict:
    return {"type": "response.completed", "response": {"id": resp, "status": "completed", "conversation_id": conv}}


class _Store:
    def __init__(self):
        self.upserts = []
        self.configs = []
        self.questions = []  # (run_id, kind, question text) the ask's end writes

    def upsert_observation(self, obs, created_at=None):
        self.upserts.append(obs)

    def upsert_questions(self, run_id, kind, questions):
        self.questions += [(run_id, kind, q.question) for q in questions]


def _deps(transport, store, *, earlier=(), trace=None, config=None, trace_step=None):
    from genie_one_eval.targets.genie_one_api import ApiAskTarget, caller_token_provider

    state = {"config": config or {"mode": "interactive", "run_as": "user", "asked_by": "123", "asked_as_user": []}}

    def set_config(run_id, cfg):
        state["config"] = cfg
        store.configs.append(cfg)

    return live.AskDeps(
        principal="123", store=store,
        target=ApiAskTarget(host=HOST, token_provider=caller_token_provider(USER_TOKEN), warehouse_id="wh-1",
                            user_timezone=None, transport=transport, sleep=lambda s: None),
        run_config_of=lambda run_id: state["config"], create_run=lambda cfg, draft_id=None: RUN,
        set_run_config=set_config, earlier_runs=lambda: list(earlier),
        trace_run=lambda run_id: trace, now=lambda: _NOW, trace=trace_step)


_NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh-1")


def _obs(status: str, *, code: str | None = None, answer: str | None = None) -> Observation:
    from datetime import datetime, timezone

    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    error = ObservationError(code=code, message="x", retryable=False) if code else None
    return Observation(run_id="r1", question_id="q1", repeat=1, identity="caller", status=status, error=error,
                       asked_at=now, completed_at=now if status == "completed" else None, error_at=now if code else None,
                       polls=1, final_answer=answer, run_as="user", persona="base")


def test_l3_b1_the_live_and_verdict_routes_sit_behind_the_eval_gate_with_the_before_body_route_class():
    by_path = {r.path: r for r in router_module.router.routes if isinstance(r, APIRoute)}
    live_route = by_path["/api/genie-one-eval/ask/live"]
    # api 1.92: the verdict path has a GET (the read-back) as well as the POST; each route is checked by its method.
    verdict_routes = [r for r in router_module.router.routes if isinstance(r, APIRoute)
                      and r.path == "/api/genie-one-eval/ask/{ref}/verdict"]
    verdict_route = next(r for r in verdict_routes if "POST" in r.methods)
    assert "POST" in live_route.methods and "POST" in verdict_route.methods
    assert isinstance(live_route, AccessBeforeBodyRoute) and all(isinstance(r, AccessBeforeBodyRoute) for r in verdict_routes)
    assert any(d.dependency is require_eval_access for d in router_module.router.dependencies)


def test_l3_b2_a_missing_forwarded_token_is_refused_and_the_service_principal_is_not_asked(monkeypatch):
    from backend.services import auth

    def no_sp(*a, **kw):
        raise AssertionError("the service principal was asked for a credential")

    monkeypatch.setattr(auth, "get_service_principal_client", no_sp)
    monkeypatch.setattr(auth, "_get_default_client", no_sp)
    for token in (None, ""):
        with pytest.raises(live.LiveAskUnauthorized):
            live.require_user_token(token)


def test_l3_b3_the_ask_target_uses_only_the_callers_token_and_refuses_a_refresh(monkeypatch):
    from backend.services import auth

    monkeypatch.setattr(live, "get_databricks_host", lambda: HOST)
    monkeypatch.setattr(auth, "get_service_principal_client", lambda *a, **kw: pytest.fail("SP used"))
    target = live.user_target(_settings(), USER_TOKEN, zone="Europe/London")
    assert isinstance(target, ApiAskTarget)
    assert target.token_provider(False) == USER_TOKEN
    with pytest.raises(RuntimeError):
        target.token_provider(True)
    assert target.warehouse_id == "wh-1" and target.user_timezone == "Europe/London"


def test_l3_b4_a_busy_conversation_is_an_error_event_in_words_and_the_answer_is_a_done_event():
    name, payload = live.final_event(_obs("error", code="conversation_busy"))
    assert name == "error" and payload["code"] == "conversation_busy"
    assert "still answering" in payload["message"]
    assert "Traceback" not in payload["message"] and "token" not in payload["message"].lower()
    name, payload = live.final_event(_obs("completed", answer="Revenue was 3.9M."))
    assert name == "done" and payload["status"] == "completed"
    assert "Revenue" not in json.dumps(payload)  # the answer streamed already; done carries only the refs


def test_l3_b5_the_run_config_records_an_interactive_run_as_the_user_and_no_question_text():
    config = live.run_config(asked_by="123", session_id="s-1", zone="Europe/London")
    assert config["mode"] == "interactive" and config["run_as"] == "user"
    assert config["asked_by"] == "123" and config["session_id"] == "s-1"
    assert config["asked_as_user"] == [] and config["user_timezone"] == "Europe/London"


def test_l3_b6_a_question_first_asked_as_this_user_is_flagged_before_the_ask():
    key = live_contract.question_key("What was revenue last year?")
    earlier = [{"run_id": "run-old", "config_json": json.dumps({"mode": "interactive", "asked_as_user": [key]})}]
    assert live.contamination_for("What was revenue last year?", earlier) == {"possibly": True,
                                                                              "marked_run_id": "run-old"}
    assert live.contamination_for("A new question", earlier) == {"possibly": False, "marked_run_id": None}
    assert live.contamination_for("What was revenue last year?", []) == {"possibly": False, "marked_run_id": None}


def test_l3_b7_the_sse_frame_is_the_event_name_then_the_json_data():
    frame = live.sse_frame("started", {"run_id": "r1"})
    assert frame == 'event: started\ndata: {"run_id": "r1"}\n\n'


def test_l3_b8_a_ref_is_run_question_and_repeat_and_anything_else_is_not_found():
    assert live.parse_ref("3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b:ask-1:1") == (
        "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", "ask-1", 1)
    for bad in ("r1:q1", "r1:q1:0", "r1:q:1:x", "", "r1:q1:one"):
        with pytest.raises(live.LiveAskNotFound):
            live.parse_ref(bad)


def test_l3_b9_only_the_asker_may_record_a_verdict_and_anyone_else_is_404_before_any_mlflow_call():
    recorded: list[dict] = []

    def record(**kw):
        recorded.append(kw)
        return {"recorded": True, "trace_id": "tr-1", "assessment_id": "a-1"}

    ref = f"{RUN}:q1:1"
    kwargs = dict(
        run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "123"},
        observation_of=lambda run_id, q, repeat: _obs("completed", answer="x").model_copy(update={"trace_id": "tr-1"}),
        record=record)
    with pytest.raises(live.LiveAskNotFound):
        live.record_verdict(ref, principal="999", verdict="right", note=None, **kwargs)
    assert recorded == []
    with pytest.raises(live.LiveAskNotFound):
        live.record_verdict(ref, principal="123", verdict="right", note=None,
                            **{**kwargs, "observation_of": lambda *a: None})
    assert recorded == []
    out = live.record_verdict(ref, principal="123", verdict="right", note="fine", **kwargs)
    assert out["verdict"] == "right" and out["trace_id"] == "tr-1" and len(recorded) == 1
    assert recorded[0]["source_id"] == "123" and recorded[0]["note"] == "fine"


def test_l3_b10_a_verdict_for_an_ask_with_no_trace_is_refused_in_words_and_nothing_is_written():
    recorded: list[dict] = []
    obs = _obs("completed", answer="x")  # trace_id None: the trace wasn't built
    with pytest.raises(live.LiveAskNoTrace):
        live.record_verdict(f"{RUN}:q1:1", principal="123", verdict="wrong", note=None,
                            run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "123"},
                            observation_of=lambda *a: obs, record=lambda **kw: recorded.append(kw))
    assert recorded == []


def test_l3_b23_the_callers_trace_step_writes_the_trace_and_the_id_is_written_back_onto_the_observation():
    """The live ask's trace is written by the caller (here, the trace step the service owns), never by the package's ask:
    the observation is written, then its traced copy, with the trace id."""
    transport = _Transport(posts=[_Stream(200, _sse(_created(), _answer_done("Revenue."), _completed()))])
    store_ = _Store()
    seen: list[tuple[str, str]] = []

    def trace_step(obs, question, run_id):
        seen.append((question.id, run_id))
        return obs.model_copy(update={"trace_id": "tr-live", "trace_status": "ok"})

    events = list(live.ask_events(_deps(transport, store_, trace_step=trace_step), question="What was revenue?",
                                  run_id=RUN, question_id="ask-9", conversation_id=None, session_id=None))
    # (the walk's C2): done goes before the trace is built, so it names no trace; the trace follows it.
    assert events[-1][0] == "done" and events[-1][1]["trace_id"] is None
    assert seen == [("ask-9", RUN)]
    assert [o.trace_id for o in store_.upserts] == [None, "tr-live"]


def test_l3_b22_a_verdict_whose_mlflow_write_fails_is_upstream_and_records_nothing():
    """api 1.90: MLflow refusing the write is a 502 (Upstream), with no verdict recorded and no MLflow text passed on."""
    written: list[dict] = []

    def refused(**kw):
        raise RuntimeError("mlflow: the tracking server refused, with its own text")

    with pytest.raises(live.LiveAskUpstream) as failed:
        live.record_verdict(f"{RUN}:q1:1", principal="123", verdict="right", note=None,
                            run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "123"},
                            observation_of=lambda *a: _obs("completed", answer="x").model_copy(
                                update={"trace_id": "tr-1"}),
                            record=refused)
    assert written == [] and "tracking server" not in str(failed.value)
    assert failed.value.__cause__ is None  # raised from None: the MLflow text doesn't travel with it


async def test_l3_b24_the_route_answers_502_naming_the_step_and_the_class_never_the_message(monkeypatch):
    """api 1.90: a failed MLflow write answers 502 Upstream; the detail names the step and the error's class, and the
    MLflow message stays out. The route runs its real body; only the service's MLflow call is made to fail."""
    from fastapi import HTTPException
    from starlette.requests import Request

    from backend.models import VerdictRequest

    def mlflow_refused(settings, token, ref, *, verdict, note, **kw):
        raise live.LiveAskUpstream(live.VERDICT_STEP, "RuntimeError")  # the service's own mapping, from a raised MLflow error

    monkeypatch.setattr(live, "verdict_for_caller", mlflow_refused)
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    request = Request({"type": "http", "method": "POST", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = USER_TOKEN
    with pytest.raises(HTTPException) as refused:
        await router_module.record_ask_verdict(f"{RUN}:ask-1:1", VerdictRequest(verdict="right"), request)
    assert refused.value.status_code == 502
    assert live.VERDICT_STEP in refused.value.detail and "RuntimeError" in refused.value.detail
    assert "tracking server" not in refused.value.detail and "refused" not in refused.value.detail


def test_l3_b11_the_interactive_run_is_left_out_of_the_baseline_and_guard_queries_in_sql(monkeypatch):
    from datetime import datetime

    seen: list[str] = []
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, sql, params=None: seen.append(sql) or [])
    settings = _settings()
    store.first_succeeded_runs(settings, ["scope"])
    store.last_finished_run(settings, "scope", "target", datetime(2026, 12, 3))
    store.newest_guard_run(settings, "scope")
    assert len(seen) == 3
    assert all("interactive" in sql for sql in seen), seen
    assert "interactive" in store._not_interactive()


def test_l3_b12_the_ask_starts_with_started_relays_and_ends_with_done_and_marks_the_question_on_the_run():
    transport = _Transport(posts=[_Stream(200, _sse(_created(), _answer_done("Revenue was 3.9M."), _completed()))])
    store_ = _Store()
    deps = _deps(transport, store_)
    events = list(live.ask_events(deps, question="What was revenue?", run_id=None, question_id="ask-1",
                                  conversation_id=None, session_id="s-1"))
    names = [name for name, _ in events]
    assert names[0] == "started" and names[-1] == "done"
    started = events[0][1]
    assert started["observation_ref"] == f"{RUN}:ask-1:1" and started["contamination"] == {
        "possibly": False, "marked_run_id": None}
    assert ("final_answer", {"text": "Revenue was 3.9M."}) in events
    assert len(store_.upserts) == 1 and store_.upserts[0].run_as == "user" and store_.upserts[0].persona == "base"
    assert live.contract.question_key("What was revenue?") in store_.configs[-1]["asked_as_user"]
    assert store_.questions == [(RUN, "target", "What was revenue?")]  # A reload reads the question back


def test_l3_b13_a_question_first_asked_in_an_earlier_run_is_flagged_before_the_ask():
    key = live.contract.question_key("What was revenue?")
    earlier = [{"run_id": "run-old", "config_json": json.dumps({"mode": "interactive", "asked_as_user": [key]})}]
    transport = _Transport(posts=[_Stream(200, _sse(_created(), _completed()))])
    events = list(live.ask_events(_deps(transport, _Store(), earlier=earlier), question="What was revenue?",
                                  run_id=RUN, question_id="ask-2", conversation_id=None, session_id=None))
    assert events[0] == ("started", events[0][1])
    assert events[0][1]["contamination"] == {"possibly": True, "marked_run_id": "run-old"}


def test_l3_b14_a_busy_conversation_is_an_error_event_with_the_question_recorded_and_no_retry():
    transport = _Transport(posts=[HttpResponse(409, {}, "")])
    store_ = _Store()
    events = list(live.ask_events(_deps(transport, store_), question="Again?", run_id=RUN, question_id="ask-3",
                                  conversation_id="cv_busy", session_id=None))
    assert [name for name, _ in events] == ["started", "error"]
    error = events[-1][1]
    assert error["code"] == "conversation_busy" and "still answering" in error["message"]
    assert len(transport.requests) == 1 and store_.upserts[-1].status == "error"


def test_l3_b15_a_client_that_leaves_early_still_gets_its_answer_recorded_by_one_read_and_no_second_post():
    head = [_created("resp_c", "cv_c"), {"type": "response.output_item.added", "output_index": 0, "item": {
        "type": "message", "phase": "commentary", "content": [{"type": "output_text", "text": "Looking",
                                                              "annotations": []}]}}]
    stream = _Stream(200, [line for event in head for line in (f"data: {json.dumps(event)}", "")], drop=True)  # no [DONE]
    read = HttpResponse(200, {}, json.dumps({"id": "resp_c", "status": "completed", "conversation_id": "cv_c", "output": [
        {"type": "message", "phase": "final_answer", "content": [{"type": "output_text", "text": "Read back.",
                                                                    "annotations": []}]}]}))
    transport = _Transport(posts=[stream], gets=[read])
    store_ = _Store()
    gen = live.ask_events(_deps(transport, store_), question="Read it back?", run_id=RUN, question_id="ask-4",
                          conversation_id=None, session_id=None)
    assert next(gen)[0] == "started"
    next(gen)  # the commentary; the consumer goes away here
    gen.close()
    assert len(store_.upserts) == 1 and store_.upserts[0].status == "completed"
    assert store_.upserts[0].final_answer == "Read back."
    assert [method for method, _ in transport.requests] == ["POST", "GET"]


async def test_l3_b16_the_frames_keep_reading_after_the_client_leaves_and_send_keepalives_when_quiet(monkeypatch):
    import asyncio

    finished: list[bool] = []

    def events():
        yield ("started", {"run_id": RUN})
        yield ("done", {"observation_ref": f"{RUN}:q:1"})
        finished.append(True)

    frames = live.background_frames(events())()
    first = await frames.__anext__()
    assert first.startswith("event: started")
    await frames.aclose()  # the client goes away
    for _ in range(100):
        if finished:
            break
        await asyncio.sleep(0.01)
    assert finished == [True]  # the ask was read to its end: nothing was cancelled

    monkeypatch.setattr(live, "KEEPALIVE_SECONDS", 0.01)

    def slow():
        import time as _t
        _t.sleep(0.2)
        yield ("done", {"observation_ref": "x"})

    got = [frame async for frame in live.background_frames(slow())()]
    assert got[0].startswith(": keepalive") and any(f.startswith("event: done") for f in got)


# --- every figure reads the runs table through the one predicate (the coordinator's item 1) ---------------------------

def _figure_readers():
    from backend.services.genie_one_eval_scorecard import _run_row as scorecard_run_row

    return [
        ("list_runs", lambda s: store.list_runs(s, 20)),
        ("runs_by_id", lambda s: store.runs_by_id(s, [RUN])),
        ("first_succeeded_runs", lambda s: store.first_succeeded_runs(s, ["scope"])),
        ("last_finished_run", lambda s: store.last_finished_run(s, "scope", "target", datetime(2026, 12, 3))),
        ("newest_guard_run", lambda s: store.newest_guard_run(s, "scope")),
        ("run_row", lambda s: store.run_row(s, RUN)),
        ("get_run", lambda s: store.get_run(s, RUN)),
        ("trend_runs", lambda s: store.trend_runs(s, "scope")),
        ("dataset_runs", lambda s: store.dataset_runs(s)),
        ("dataset_run_summaries", lambda s: store.dataset_run_summaries(s)),
        ("yaml_run_scopes", lambda s: store.yaml_run_scopes(s)),
        ("history_runs", lambda s: store.history_runs(s, RUN)),
        ("retests_going", lambda s: store.retests_going(s)),
        ("runs_going", lambda s: store.runs_going(s, "eval-id")),
        ("scorecard run row", lambda s: scorecard_run_row(s, RUN)),
    ]


@pytest.mark.parametrize(("name", "read"), _figure_readers(), ids=[n for n, _ in _figure_readers()])
def test_l3_b20_every_figure_reader_takes_the_runs_table_only_through_the_predicate(monkeypatch, name, read):
    seen: list[str] = []
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, sql, params=None: seen.append(sql) or [])
    monkeypatch.setattr(store, "execute", lambda settings, sql, params=None: seen.append(sql) or [])
    settings = _settings()
    read(settings)
    runs = settings.table("runs")
    touching = [sql for sql in seen if runs in sql]
    assert touching, f"{name} read no runs at all: the guard can't see it"
    for sql in touching:
        assert f"(SELECT * FROM {runs} WHERE" in sql and "'interactive'" in sql, f"{name}: {sql[:160]}"


def test_l3_b21_a_chat_sessions_run_is_named_by_its_draft_or_by_itself():
    assert live.session_question_set_ref("run-1", "a" * 32) == "draft:" + "a" * 32
    assert live.session_question_set_ref("run-1", None) == "interactive:run-1"


def test_the_production_deps_build_and_their_store_writes_through_the_app_executor(monkeypatch):
    """Every live ask on dev was a 500 before its stream, because production_deps
    built the writer mixin, which takes no arguments. The deps are built here as the route builds them, with only the
    two workspace calls stubbed, and the store they hold writes an observation's row through the app's executor."""
    from backend.services import genie_one_eval_schema as schema

    statements: list[str] = []
    monkeypatch.setattr(schema.store, "execute", lambda settings, sql, params=None: statements.append(sql) or [])
    monkeypatch.setattr(live, "principal_id", lambda token: "user-1")
    monkeypatch.setattr(live, "user_target", lambda settings, token, zone=None: object())

    deps = live.production_deps(_settings(), USER_TOKEN, caller="user-1", session_id=None)

    deps.store.upsert_observation(_obs("completed", answer="42"), created_at=_NOW)

    assert any("observations" in sql for sql in statements)
