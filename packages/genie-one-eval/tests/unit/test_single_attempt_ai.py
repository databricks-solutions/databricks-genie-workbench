"""No automatic paid retry in a restricted installation. Synthetic inputs and transport only."""

import json
from functools import partial
from types import SimpleNamespace

import httpx
import openai
import pytest
from genie_one_eval.generate import qualify
from genie_one_eval.jobs import execution_limits, generate_entry
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_g2_quality_completer import ENDPOINT, PARAMS, WORKSPACE
from .test_wi_m2_20_drafter import brief
from .test_wi_m3g_08_gate_qualify import GOOD, UNREALISTIC, helper, round_tripper, run
from .test_wi_m3g_10_entry import PROMPT, _argv


@pytest.fixture(autouse=True)
def restricted(monkeypatch):
    monkeypatch.setenv("MLFLOW_GENAI_EVAL_MAX_RETRIES", "3")
    monkeypatch.setattr(execution_limits, "single_attempt", lambda: True)
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: 181)


@pytest.fixture
def wire(monkeypatch):
    """Exercise the installed SDK. Every request after a failure would succeed, including a 307 replay."""
    from genie_space_optimizer.optimization import llm_client

    state = SimpleNamespace(sent=[], first=429, sleeps=[])

    def handle(request):
        state.sent.append(request)
        if len(state.sent) == 1:
            if state.first == "timeout":
                raise httpx.ReadTimeout("synthetic", request=request)
            if state.first in (307, 308):
                return httpx.Response(state.first, headers={"Location": "/replay"})
            if state.first in (429, 503):
                return httpx.Response(state.first, json={"error": {"message": "synthetic"}})
        text = "" if len(state.sent) == 1 and state.first == "empty" else "ok"
        return httpx.Response(200, json={
            "id": "synthetic", "object": "chat.completion", "created": 0, "model": ENDPOINT,
            "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": text}}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
        })

    client = partial(httpx.Client, transport=httpx.MockTransport(handle))
    monkeypatch.setattr(openai, "DefaultHttpxClient", client)
    with openai.OpenAI(api_key="synthetic", base_url=WORKSPACE.config.host,
                       http_client=client(follow_redirects=True)) as shared:
        monkeypatch.setattr(llm_client, "get_openai_client", lambda w: shared)
        yield state
        assert shared.max_retries > 0 and not shared.is_closed()


@pytest.mark.parametrize("failure", [429, 503, "timeout", "empty", 307, 308])
def test_generation_one_raw_attempt_no_sleep_and_closed_record(wire, failure):
    wire.first = failure
    calls = ai.ModelCalls()
    complete = ai.GenerateCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind="generate_phrase",
                                    run_id="test", calls=calls, attempts=99, sleep=wire.sleeps.append)
    with calls.about("cell"), pytest.raises(ai.GenerateCallError, match="exhausted"):
        complete(PROMPT, {})
    assert len(wire.sent) == 1 and not wire.sleeps
    assert calls.take() == {"generate_phrase": 1}
    record, = calls.records
    assert (record.subject, record.prompt, record.prompt_sha256) == ("cell", PROMPT.ref, PROMPT.sha256)
    assert record.attempts == 1 and not record.answered
    assert record.usage == ({"input_tokens": 3, "output_tokens": 2, "total_tokens": 5} if failure == "empty" else None)


@pytest.mark.parametrize("kind", ["draft", "simulate_user"])
def test_one_raw_attempt_also_applies_to_drafts_and_simulation(wire, kind):
    calls = ai.ModelCalls()
    if kind == "draft":
        drafter = ai.LlmDrafter(WORKSPACE, ENDPOINT, fake_registry(), calls=calls)
        with pytest.raises(ai.DraftFailed):
            ai.draft_text(brief(), drafter=drafter, run_id="test")
    else:
        complete = ai.SimulationCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind=kind, run_id="test", calls=calls)
        with pytest.raises(ai.SimulationCallError):
            complete(PROMPT, {})
    assert len(wire.sent) == 1 and calls.take() == {kind: 1}


@pytest.mark.parametrize("kind", ["draft", "simulate_user"])
def test_execution_stop_is_not_a_draft_or_simulation_failure(wire, monkeypatch, kind):
    def expired():
        raise execution_limits.ExecutionStopped("execution_window_expired")

    monkeypatch.setattr(execution_limits, "single_attempt", expired)
    calls = ai.ModelCalls()
    with pytest.raises(execution_limits.ExecutionStopped, match="execution_window_expired"):
        if kind == "draft":
            drafter = ai.LlmDrafter(WORKSPACE, ENDPOINT, fake_registry(), calls=calls)
            ai.draft_text(brief(), drafter=drafter, run_id="test")
        else:
            complete = ai.SimulationCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind=kind, run_id="test", calls=calls)
            complete(PROMPT, {})
    assert not wire.sent and not calls.take()


@pytest.mark.parametrize("kind", ["generate_repair", "generate_plan"])
def test_no_standalone_repair_or_self_retrying_brief_planner(wire, kind):
    calls = ai.ModelCalls()
    complete = ai.GenerateCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind=kind, run_id="test", calls=calls)
    with pytest.raises(execution_limits.ExecutionStopped, match="model_repair_forbidden"):
        complete(PROMPT, {})
    assert not wire.sent and not calls.take()


def test_single_attempt_is_per_intended_call_and_preserves_usage(wire):
    wire.first = 200
    calls = ai.ModelCalls()
    complete = ai.GenerateCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind="generate_phrase",
                                    run_id="test", calls=calls)
    for cell in ("a", "b"):
        with calls.about(cell):
            assert complete(PROMPT, {"cell": cell}) == "ok"
    assert [(r.subject, r.attempts, r.answered, r.usage["total_tokens"]) for r in calls.records] == [
        ("a", 1, True, 5), ("b", 1, True, 5)]
    assert len(wire.sent) == 2


def test_ordinary_installation_keeps_its_retry_and_registered_prompt(wire, monkeypatch):
    monkeypatch.setattr(execution_limits, "single_attempt", lambda: False)
    calls = ai.ModelCalls()
    complete = ai.GenerateCompleter(WORKSPACE, ENDPOINT, fake_registry(), kind="generate_phrase",
                                    run_id="test", calls=calls, sleep=wire.sleeps.append)
    assert complete(PROMPT, {}) == "ok"
    assert len(wire.sent) == 2 and calls.take() == {"generate_phrase": 2} and wire.sleeps == [1.0]
    assert json.loads(wire.sent[0].content)["messages"][0]["content"] == PROMPT.text


@pytest.mark.parametrize("first, reason", [(TimeoutError(), "quality_retry_forbidden"),
                                            (UNREALISTIC, "quality_repair_forbidden")])
def test_qualifying_stops_before_retry_repair_or_rejudging(first, reason):
    model = helper(quality=[first, GOOD])
    rt = round_tripper()
    with pytest.raises(execution_limits.ExecutionStopped, match=reason):
        run(rt=rt, repair=model)
    assert len(rt.calls) == len(model.asked("question_quality")) == 1
    assert not model.asked("repair_question")


def test_first_pass_without_repair_request_keeps_checks_without_a_sweep(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("the repair sweep must not start")

    monkeypatch.setattr(qualify, "run_bounded_repair", unexpected)
    passed, = run()
    assert passed.qualification.state == "qualified" and not passed.qualification.repair.attempted
    failed, = run(quality=helper(quality=UNREALISTIC), repair=None)
    assert failed.qualification.state == "excluded"
    assert failed.qualification.reasons == ["quality:judged_unrealistic"]
    assert not failed.qualification.repair.attempted


@pytest.fixture
def unsupported(monkeypatch):
    import importlib_metadata

    monkeypatch.setattr(importlib_metadata, "version", lambda _: "unsupported")


@pytest.mark.parametrize("judge", [ai.Judge, ai.SessionJudge])
def test_no_retriable_mlflow_judge_can_be_installed(judge, unsupported):
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        judge(WORKSPACE, ENDPOINT, fake_registry())


def test_route_refuses_mlflow_before_build_or_authentication(monkeypatch, unsupported):
    def unexpected(*args, **kwargs):
        pytest.fail("the retrying judge must not be built")

    monkeypatch.setattr(ai, "_make_judge", unexpected)
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        ai._route_completion(WORKSPACE, ENDPOINT, [], run_id="test", sleep=None, read=None, calls=None,
                             kind="generate_quality", judge=(generate_entry.QUALITY, generate_entry.QUALITY.text))


@pytest.mark.parametrize("entry", ["main", "generate"])
def test_generation_stops_before_services_and_before_any_phase(monkeypatch, entry, unsupported):
    def unexpected(*args, **kwargs):
        pytest.fail("a restricted generation must stop before service or store access")

    monkeypatch.setattr(generate_entry, "build_completers", unexpected)
    monkeypatch.setattr(generate_entry, "read_row", unexpected)
    with pytest.raises(execution_limits.ExecutionStopped, match="mlflow_single_attempt_unavailable"):
        if entry == "main":
            generate_entry.main(_argv(), store=object(), workspace_client=WORKSPACE)
        else:
            generate_entry.generate(PARAMS, object(), object(), object(), ai.ModelCalls())


def test_session_judging_never_builds_or_sends_in_pilot():
    judge = ai.SessionJudge(WORKSPACE, ENDPOINT, fake_registry(), build=lambda *a, **kw: pytest.fail("session judge"))
    with pytest.raises(execution_limits.ExecutionStopped, match="session_judge_forbidden"):
        judge.ask(generate_entry.QUALITY, [], run_id="test")
