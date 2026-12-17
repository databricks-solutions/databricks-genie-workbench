"""GET /ask/{ref}: a live answer read back for its asker (api 1.122). The stored observation is the one source
of the answer. The access rule is the verdict route's (_judged_observation): the asker of an interactive ask, or the
run's viewer rule for a run's answer. Anyone else, and an unknown or malformed ref, is 404, never 403, so a ref leaks
nothing. A read that fails is 502, naming the step and the error's class, never its message. Synthetic data only."""

from datetime import datetime, timezone

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts.observation import Citation, Observation, ObservationError

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:ask-1:1"
NOW = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)
USER_TOKEN = "user-t0ken-P9-synthetic"  # a placeholder value
ASKER = "123"
QUESTION = "What was net revenue last quarter?"
_MISSING = object()


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh-1")


def _obs(status="completed", *, answer="Net revenue was 3.9 million.", code=None, trace_id="tr-1", citations=()):
    error = ObservationError(code=code, message="a message that must never leave", retryable=False) if code else None
    return Observation(run_id=RUN, question_id="ask-1", repeat=1, identity="caller", status=status, error=error,
                       asked_at=NOW, completed_at=NOW if status == "completed" else None,
                       error_at=NOW if code else None, polls=1, final_answer=answer, run_as="user", persona="base",
                       trace_id=trace_id, trace_status="ok" if trace_id else None, citations=list(citations))


def _interactive(asked_by=ASKER):
    return {"mode": "interactive", "asked_by": asked_by}


def _read(*, principal=ASKER, config=_MISSING, obs=_MISSING, question=QUESTION, can_view=None):
    observed = _obs() if obs is _MISSING else obs
    return live.read_answer(
        REF, principal=principal,
        run_config_of=lambda run_id: _interactive() if config is _MISSING else config,
        observation_of=lambda run_id, qid, repeat: observed,
        question_of=lambda run_id, qid: question,
        can_view=can_view)


# --- the owner reads ------------------------------------------------------------------------------------------------

def test_ask_read_the_asker_reads_the_stored_answer_with_its_question_citations_and_status_and_no_trace_needed():
    citation = Citation(kind="table_or_metric_view", ref="main.demo.mv_revenue", label="Revenue", url="https://ws/mv")
    out = _read(obs=_obs(citations=[citation], trace_id=None))
    assert out["ref"] == REF and out["run_id"] == RUN and out["question_id"] == "ask-1"
    assert out["question"] == QUESTION
    assert out["status"] == "completed" and out["answer"] == "Net revenue was 3.9 million."
    assert out["citations"] == [{"kind": "table_or_metric_view", "ref": "main.demo.mv_revenue", "label": "Revenue",
                                 "url": "https://ws/mv", "names_a_source": True}]
    assert out["error"] is None  # a read with no trace is still a read; only a verdict needs one


def test_ask_read_an_error_answer_says_its_error_in_words_and_never_the_message():
    out = _read(obs=_obs("error", answer=None, code="timeout"))
    assert out["status"] == "error" and out["answer"] is None
    assert isinstance(out["error"], str) and out["error"]
    assert "a message that must never leave" not in out["error"]


def test_ask_read_tool_calls_are_listed_only_when_the_join_observed_them(monkeypatch):
    from genie_one_eval.tracing import build

    monkeypatch.setattr(build, "tool_calls_state", lambda obs: "observed")
    assert _read(obs=_obs().model_copy(update={"genie_one_tool_calls": []}))["tool_calls"] == []  # observed, none called
    monkeypatch.setattr(build, "tool_calls_state", lambda obs: "unknown")
    assert _read()["tool_calls"] is None


# --- another caller, and a run's answer -----------------------------------------------------------------------------

def test_ask_read_another_callers_ask_is_not_found_and_its_answer_is_not_read():
    read = []

    def observed(run_id, qid, repeat):
        read.append((run_id, qid, repeat))
        return _obs()

    with pytest.raises(live.LiveAskNotFound):
        live.read_answer(REF, principal="999", run_config_of=lambda run_id: _interactive(),
                         observation_of=observed, question_of=lambda *a: QUESTION, can_view=None)
    assert read == []  # refused before anything is read from the store, as the verdict route refuses


def test_ask_read_a_run_answer_takes_the_run_viewer_rule_and_a_non_viewer_is_not_found():
    batch = {"mode": "batch"}  # a non-interactive run
    with pytest.raises(live.LiveAskNotFound):
        _read(config=batch, can_view=lambda run_id, qid: False)
    assert _read(config=batch, can_view=lambda run_id, qid: True)["answer"] == "Net revenue was 3.9 million."


# --- an unknown ref, and a store that fails ------------------------------------------------------------------------

@pytest.mark.parametrize("ref", ["", "not-a-ref", f"{RUN}:ask-1:0", f"{RUN}:ask-1", f"{RUN}:ask 1:1"])
def test_ask_read_a_malformed_ref_is_not_found(ref):
    with pytest.raises(live.LiveAskNotFound):
        live.read_answer(ref, principal=ASKER, run_config_of=lambda run_id: _interactive(),
                         observation_of=lambda *a: _obs(), question_of=lambda *a: QUESTION, can_view=None)


def test_ask_read_an_unknown_observation_or_an_unknown_run_is_not_found():
    with pytest.raises(live.LiveAskNotFound):
        _read(obs=None)
    with pytest.raises(live.LiveAskNotFound):
        _read(config=None)


def test_ask_read_a_store_failure_is_read_failed_with_the_class_and_never_the_message(monkeypatch):
    monkeypatch.setattr(live, "principal_id", lambda token: ASKER)

    def broken(settings, run_id):
        raise RuntimeError("warehouse said: a secret detail")

    monkeypatch.setattr(store, "run_config", broken)
    with pytest.raises(live.LiveAskReadFailed) as failed:
        live.read_answer_for_caller(_settings(), USER_TOKEN, REF)
    assert failed.value.error_class == "RuntimeError"
    assert "secret detail" not in str(failed.value)


def test_ask_read_a_stored_row_that_doesnt_parse_is_read_failed_too(monkeypatch):
    """A stored config or observation that doesn't read as its contract raises a ValueError (JSON's and
    pydantic's errors are ValueErrors): the store's failure, read failed by its class, never a bare 500."""
    monkeypatch.setattr(live, "principal_id", lambda token: ASKER)
    monkeypatch.setattr(store, "run_config", lambda settings, run_id: '{"mode": "interactive", "asked_by": "123"}')
    monkeypatch.setattr(store, "question_observations", lambda settings, run_id, qid: [
        {"repeat": 1, "persona": "base", "observation": '{"schema_version": 1, "a secret detail": true}'}])
    with pytest.raises(live.LiveAskReadFailed) as failed:
        live.read_answer_for_caller(_settings(), USER_TOKEN, REF)
    assert failed.value.error_class and "secret detail" not in str(failed.value)


async def test_ask_read_the_route_answers_502_in_plain_words_naming_the_class_never_the_message(monkeypatch):
    def store_failed(settings, token, ref, **kw):  # The route passes its viewer
        raise live.LiveAskReadFailed("RuntimeError")

    monkeypatch.setattr(live, "read_answer_for_caller", store_failed)
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = USER_TOKEN
    with pytest.raises(HTTPException) as refused:
        await router_module.read_ask_answer(REF, request)
    assert refused.value.status_code == 502
    assert "RuntimeError" in refused.value.detail
    assert "couldn't be read" in refused.value.detail and "try again" in refused.value.detail.lower()
    assert "secret" not in refused.value.detail


@pytest.mark.parametrize("raised", [live.LiveAskNotFound(), live.LiveAskUnauthorized()])
async def test_ask_read_the_route_answers_404_for_another_caller_and_an_unknown_ref_and_401_without_a_sign_in(
        monkeypatch, raised):
    def refused(settings, token, ref, **kw):  # The route passes its viewer
        raise raised

    monkeypatch.setattr(live, "read_answer_for_caller", refused)
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = USER_TOKEN
    with pytest.raises(HTTPException) as answer:
        await router_module.read_ask_answer(REF, request)
    if isinstance(raised, live.LiveAskNotFound):
        assert answer.value.status_code == 404 and answer.value.detail == "Not Found"
    else:
        assert answer.value.status_code == 401


def test_ask_read_is_a_get_on_the_ask_ref_beside_the_verdict_routes():
    routes = [r for r in router_module.router.routes if getattr(r, "path", "").endswith("/ask/{ref}")]
    assert [sorted(r.methods) for r in routes] == [["GET"]]


async def test_ask_read_the_route_reads_a_run_answer_under_the_verdict_routes_viewer(monkeypatch):
    """The lead, at merge with lane M16: GET /ask/{ref} passes the same viewer as the verdict routes, so a run's
    answer redacted for the caller is 404 here too (live._run_answer_viewer under the Redactor)."""
    viewer, seen = object(), {}

    def read(settings, token, ref, **kw):
        seen.update(kw)
        raise live.LiveAskNotFound()

    monkeypatch.setattr(live, "read_answer_for_caller", read)
    monkeypatch.setattr(router_module, "_viewer", lambda request: viewer)
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = USER_TOKEN
    with pytest.raises(HTTPException):
        await router_module.read_ask_answer(REF, request)
    assert seen.get("viewer") is viewer
