"""Lane V (api 1.92): a Right or Wrong verdict on a run's answer, and the caller's read-back, against fakes.

- One verdict path for both kinds of answer. A live ask (an interactive run) and an interactive run's answers: the asker
  only. A run's answer (a non-interactive run): anyone who passes the run's viewer rule (results.question_detail, the
  check getRunQuestion makes). Anyone else, and an unknown ref, is 404 before any write.
- An answer with no trace is 409 (a write) and nothing is written.
- Each person's verdict is their own assessment (genie_one_eval.tracing.verdict); the read-back returns the caller's own.
- ChatNote's kinds verdict_recorded, sources_corrected and run_finished: their shape. Their check as the caller lives in
  the Chat track's notes.py, not in the core.

No Databricks, no MLflow server, no network: the store, the results reader, the principal and MLflow are fakes.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi.routing import APIRoute
from pydantic import ValidationError

from backend.models import ChatNote, CurrentVerdict, VerdictRequest
from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_access import AccessBeforeBodyRoute
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.tracing import verdict as verdict_mod

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:q-1:1"
VIEWER = "42"
OTHER = "43"
OFFICIAL = {"question_set_ref": "volume:/c/s/v/set.yaml"}  # an official run: no interactive mode
INTERACTIVE = {"mode": "interactive", "run_as": "user", "asked_by": VIEWER, "asked_as_user": []}
NOW = datetime(2026, 12, 4, 9, tzinfo=timezone.utc)


def _obs(*, trace_id: str | None = "tr-1", status: str = "completed") -> Observation:
    error = ObservationError(code=None, message="x", retryable=False) if status == "failed" else None
    return Observation(run_id=RUN, question_id="q-1", repeat=1, identity="eval", status=status, error=error,
                       asked_at=NOW, completed_at=NOW if status == "completed" else None, error_at=None,
                       polls=1, final_answer="Revenue was 3.9M.", run_as="user", persona="base",
                       trace_id=trace_id)


class _Mlflow:
    """The MLflow functions the verdict module calls, in memory: the trace's assessments, the writes recorded."""

    def __init__(self):
        self.assessments = []
        self.calls = []

    def get_trace(self, trace_id, **kw):
        return type("T", (), {"info": type("I", (), {"assessments": list(self.assessments)})()})()

    def log_feedback(self, **kw):
        self.calls.append(("log_feedback", kw))
        a = type("A", (), {"assessment_id": f"a-{len(self.calls)}", "name": kw["name"], "value": kw["value"],
                           "source": kw["source"], "valid": True})()
        self.assessments.append(a)
        return a

    def override_feedback(self, **kw):
        self.calls.append(("override_feedback", kw))
        for a in self.assessments:
            if a.assessment_id == kw["assessment_id"]:
                a.valid = False
        a = type("A", (), {"assessment_id": f"a-{len(self.calls)}", "name": "g1e.human_verdict", "value": kw["value"],
                           "source": kw["source"], "valid": True})()
        self.assessments.append(a)
        return a


def _record_with(mlflow):
    """The service's record step, over the verdict module and the given fake MLflow (the real write path)."""
    def record(**kw):
        result = verdict_mod.record_verdict(mlflow_api=mlflow, **kw)
        return {"recorded": result.recorded, "trace_id": result.trace_id, "assessment_id": result.assessment_id}
    return record


def _write(ref, *, principal, verdict="right", config=OFFICIAL, can_view=lambda run_id, qid: True, obs=None,
           record=None, note=None):
    return live.record_verdict(ref, principal=principal, verdict=verdict, note=note,
                               run_config_of=lambda run_id: config,
                               observation_of=lambda run_id, qid, repeat: obs if obs is not None else _obs(),
                               can_view=can_view, record=record or (lambda **kw: pytest.fail("no write expected")))


# --- a run's answer: the viewer rule ----------------------------------------------------------------------------------


def test_v_a_a_run_viewer_may_verdict_a_run_answer_and_the_write_is_under_their_own_id():
    mlflow = _Mlflow()
    out = _write(REF, principal=VIEWER, verdict="wrong", record=_record_with(mlflow))
    assert out["recorded"] is True and out["verdict"] == "wrong" and out["trace_id"] == "tr-1"
    (name, kw), = mlflow.calls
    assert name == "log_feedback" and kw["source"].source_id == VIEWER and kw["source"].source_type == "HUMAN"


def test_v_b_a_non_viewer_gets_404_for_a_run_answer_and_nothing_is_written():
    seen = []
    with pytest.raises(live.LiveAskNotFound):
        _write(REF, principal=OTHER, can_view=lambda run_id, qid: False,
               record=lambda **kw: seen.append(kw) or {"recorded": True, "trace_id": "tr-1", "assessment_id": "a"})
    assert seen == []


def test_v_c_a_run_answer_with_no_trace_is_409_and_nothing_is_written():
    with pytest.raises(live.LiveAskNoTrace):
        _write(REF, principal=VIEWER, obs=_obs(trace_id=None))


def test_v_d_an_unknown_run_is_404_whatever_the_viewer_rule_would_say():
    with pytest.raises(live.LiveAskNotFound):
        _write(REF, principal=VIEWER, config=None, can_view=lambda run_id, qid: True)


def test_v_e_without_a_viewer_rule_a_run_answer_is_refused_by_default():
    """No can_view given: a run's answer is not the asker's, so it is refused (nothing is open by default)."""
    with pytest.raises(live.LiveAskNotFound):
        live.record_verdict(REF, principal=VIEWER, verdict="right", note=None, run_config_of=lambda r: OFFICIAL,
                            observation_of=lambda *a: _obs(), record=lambda **kw: pytest.fail("no write expected"))


# --- two people, one answer -------------------------------------------------------------------------------------------


def test_v_f_two_viewers_verdicts_on_one_run_answer_are_kept_apart_and_each_reads_back_their_own():
    mlflow = _Mlflow()
    record = _record_with(mlflow)
    _write(REF, principal=VIEWER, verdict="right", record=record)
    _write(REF, principal=OTHER, verdict="wrong", record=record)
    assert [c[0] for c in mlflow.calls] == ["log_feedback", "log_feedback"]
    mine = live.read_verdict(REF, principal=VIEWER, run_config_of=lambda r: OFFICIAL,
                             observation_of=lambda *a: _obs(), can_view=lambda *a: True,
                             current=lambda **kw: verdict_mod.current_verdict(mlflow_api=mlflow, **kw))
    theirs = live.read_verdict(REF, principal=OTHER, run_config_of=lambda r: OFFICIAL,
                               observation_of=lambda *a: _obs(), can_view=lambda *a: True,
                               current=lambda **kw: verdict_mod.current_verdict(mlflow_api=mlflow, **kw))
    assert (mine["verdict"], theirs["verdict"]) == ("right", "wrong")


def test_v_g_the_same_verdict_again_writes_nothing_and_a_change_overrides_only_the_callers_own():
    mlflow = _Mlflow()
    record = _record_with(mlflow)
    _write(REF, principal=VIEWER, verdict="right", record=record)
    _write(REF, principal=OTHER, verdict="right", record=record)
    again = _write(REF, principal=VIEWER, verdict="right", record=record)
    assert again["recorded"] is False and len(mlflow.calls) == 2
    changed = _write(REF, principal=VIEWER, verdict="wrong", record=record)
    assert changed["recorded"] is True
    assert [c[0] for c in mlflow.calls] == ["log_feedback", "log_feedback", "override_feedback"]
    assert mlflow.calls[2][1]["assessment_id"] == "a-1"  # the viewer's own earlier verdict, not the other's


# --- an interactive run: the live-ask rule, not the run rule ----------------------------------------------------------


def test_v_h_the_live_ask_stays_the_askers_only_even_where_a_viewer_rule_would_pass():
    with pytest.raises(live.LiveAskNotFound):
        _write(REF, principal=OTHER, config=INTERACTIVE, can_view=lambda *a: True)


def test_v_i_the_asker_of_an_interactive_run_records_on_the_live_ask_rule():
    mlflow = _Mlflow()
    out = _write(REF, principal=VIEWER, config=INTERACTIVE, can_view=lambda *a: True, record=_record_with(mlflow))
    assert out["recorded"] is True and len(mlflow.calls) == 1


def test_v_j_an_interactive_run_is_not_judged_by_the_run_rule_when_the_viewer_check_is_never_asked():
    asked = []
    with pytest.raises(live.LiveAskNotFound):
        _write(REF, principal=OTHER, config=INTERACTIVE, can_view=lambda *a: asked.append(a) or True)
    assert asked == []  # the asker check comes first: the viewer rule is not consulted for a live ask


# --- the read-back ---------------------------------------------------------------------------------------------------


def test_v_k_the_read_back_returns_the_callers_own_verdict_and_null_when_they_have_none():
    mlflow = _Mlflow()
    _write(REF, principal=VIEWER, verdict="wrong", record=_record_with(mlflow))
    current = lambda **kw: verdict_mod.current_verdict(mlflow_api=mlflow, **kw)
    mine = live.read_verdict(REF, principal=VIEWER, run_config_of=lambda r: OFFICIAL, observation_of=lambda *a: _obs(),
                             can_view=lambda *a: True, current=current)
    assert mine == {"ref": REF, "verdict": "wrong", "assessment_id": "a-1", "trace_id": "tr-1"}
    nobody = live.read_verdict(REF, principal=OTHER, run_config_of=lambda r: OFFICIAL,
                               observation_of=lambda *a: _obs(), can_view=lambda *a: True, current=current)
    assert nobody["verdict"] is None and nobody["assessment_id"] is None


def test_v_l_the_read_back_is_the_same_access_rule_for_a_run_answer():
    with pytest.raises(live.LiveAskNotFound):
        live.read_verdict(REF, principal=OTHER, run_config_of=lambda r: OFFICIAL, observation_of=lambda *a: _obs(),
                          can_view=lambda *a: False, current=lambda **kw: pytest.fail("no read expected"))


def test_v_m_the_read_back_of_an_answer_with_no_trace_is_409_in_words():
    with pytest.raises(live.LiveAskNoTrace):
        live.read_verdict(REF, principal=VIEWER, run_config_of=lambda r: OFFICIAL,
                          observation_of=lambda *a: _obs(trace_id=None), can_view=lambda *a: True,
                          current=lambda **kw: pytest.fail("no read expected"))


def test_v_n_an_mlflow_failure_on_the_read_back_is_upstream_naming_only_the_step_and_the_class():
    def refused(**kw):
        raise RuntimeError("tracking server: internal text")

    with pytest.raises(live.LiveAskUpstream) as failed:
        live.read_verdict(REF, principal=VIEWER, run_config_of=lambda r: OFFICIAL, observation_of=lambda *a: _obs(),
                          can_view=lambda *a: True, current=refused)
    assert failed.value.step == live.READ_VERDICT_STEP and failed.value.error_class == "RuntimeError"
    assert "internal text" not in str(failed.value)


# --- the production wiring: the viewer check is results.question_detail --------------------------------------------


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh-1")


def _wire(monkeypatch, *, config, detail, recorded):
    monkeypatch.setattr(live, "principal_id", lambda token: VIEWER)
    monkeypatch.setattr(store, "run_config", lambda settings, run_id: config)
    monkeypatch.setattr(store, "question_observations", lambda settings, run_id, qid: [
        {"repeat": 1, "persona": "base", "observation": _obs().to_json()}])
    monkeypatch.setattr(results, "question_detail", lambda settings, run_id, qid: detail)
    # The viewer rule reads 's redaction too; here the caller sees the run whole (its own test:
    # test_lane_m16_redaction_gaps)
    from backend.services import genie_one_eval_redaction as redaction

    monkeypatch.setattr(redaction, "_owner_view", lambda settings, run_id, viewer: (True, False))
    monkeypatch.setattr(live, "_record_default", lambda **kw: recorded.append(kw) or {
        "recorded": True, "trace_id": kw["trace_id"], "assessment_id": "a-1"})


def test_v_o_the_production_run_answer_check_is_the_results_reader_the_question_detail_uses(monkeypatch):
    recorded: list[dict] = []
    _wire(monkeypatch, config=json_of(OFFICIAL), detail=None, recorded=recorded)
    with pytest.raises(live.LiveAskNotFound):
        live.verdict_for_caller(_settings(), "tok-viewer", REF, verdict="right", note=None)
    assert recorded == []
    _wire(monkeypatch, config=json_of(OFFICIAL), detail=SimpleNamespace(question_id="q-1", repeats=[]),
          recorded=recorded)
    out = live.verdict_for_caller(_settings(), "tok-viewer", REF, verdict="right", note=None)
    assert out["recorded"] is True and recorded[0]["source_id"] == VIEWER


def test_v_p_a_failed_viewer_read_is_a_named_refusal_and_the_message_is_not_kept(monkeypatch):
    recorded: list[dict] = []
    _wire(monkeypatch, config=json_of(OFFICIAL), detail=None, recorded=recorded)

    def broken(settings, run_id, qid):
        raise RuntimeError("secret warehouse detail")

    monkeypatch.setattr(results, "question_detail", broken)
    with pytest.raises(live.LiveAskReadFailed) as failed:
        live.verdict_for_caller(_settings(), "tok-viewer", REF, verdict="right", note=None)
    assert failed.value.error_class == "RuntimeError" and "secret" not in str(failed.value)
    assert recorded == []


def json_of(config: dict) -> str:
    import json

    return json.dumps(config)


# --- the routes -------------------------------------------------------------------------------------------------------


def test_v_q_the_read_back_route_sits_on_the_same_path_behind_the_eval_gate_and_before_body_route_class():
    routes = [r for r in router_module.router.routes if isinstance(r, APIRoute)
              and r.path == "/api/genie-one-eval/ask/{ref}/verdict"]
    methods = {m for r in routes for m in r.methods}
    assert {"GET", "POST"} <= methods
    assert all(isinstance(r, AccessBeforeBodyRoute) for r in routes)


async def test_v_r_the_read_route_answers_the_callers_verdict_and_404_for_a_non_viewer(monkeypatch):
    from starlette.requests import Request

    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = "tok-viewer"
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    monkeypatch.setattr(live, "read_verdict_for_caller", lambda settings, token, ref, **kw: {
        "ref": ref, "verdict": "right", "assessment_id": "a-1", "trace_id": "tr-1"})
    out = await router_module.read_ask_verdict(REF, request)
    assert isinstance(out, CurrentVerdict) and out.verdict == "right"

    def not_viewer(settings, token, ref, **kw):
        raise live.LiveAskNotFound()

    monkeypatch.setattr(live, "read_verdict_for_caller", not_viewer)
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as refused:
        await router_module.read_ask_verdict(REF, request)
    assert refused.value.status_code == 404


async def test_v_s_the_write_route_names_a_read_failure_of_the_run_answer_as_a_502_without_the_message(monkeypatch):
    from fastapi import HTTPException
    from starlette.requests import Request

    request = Request({"type": "http", "method": "POST", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = "tok-viewer"
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())

    def unreadable(settings, token, ref, *, verdict, note, **kw):
        raise live.LiveAskReadFailed("RuntimeError")

    monkeypatch.setattr(live, "verdict_for_caller", unreadable)
    with pytest.raises(HTTPException) as refused:
        await router_module.record_ask_verdict(REF, VerdictRequest(verdict="right"), request)
    assert refused.value.status_code == 502 and "RuntimeError" in refused.value.detail


async def test_v_s_the_read_back_route_names_a_read_failure_as_a_502_without_the_message(monkeypatch):
    """api 1.92's GET verdict documents 502: a failed read is said by its class only (test_wi_m1_13 names this test)."""
    from fastapi import HTTPException
    from starlette.requests import Request

    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = "tok-viewer"
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())

    def unreadable(settings, token, ref, **kw):
        raise live.LiveAskReadFailed("RuntimeError")

    monkeypatch.setattr(live, "read_verdict_for_caller", unreadable)
    with pytest.raises(HTTPException) as refused:
        await router_module.read_ask_verdict(REF, request)
    assert refused.value.status_code == 502 and "RuntimeError" in refused.value.detail
    assert "tok-viewer" not in refused.value.detail


# --- ChatNote's three kinds: the shape (the caller's check is Chat's notes.py) ----------------------------------------


def test_v_t_the_three_new_note_kinds_validate_with_their_fields():
    ok = [
        ChatNote(kind="verdict_recorded", observation_ref=REF, verdict="right"),
        ChatNote(kind="sources_corrected", draft_id="0" * 32, question_id="q-1", revision=3),
        ChatNote(kind="run_finished", run_id=RUN, status="partial"),
    ]
    assert [n.kind for n in ok] == ["verdict_recorded", "sources_corrected", "run_finished"]


@pytest.mark.parametrize("bad", [
    {"kind": "verdict_recorded", "verdict": "right"},  # no observation_ref
    {"kind": "verdict_recorded", "observation_ref": REF},  # no verdict
    {"kind": "verdict_recorded", "observation_ref": "r1:q1:1", "verdict": "right"},  # not a ref
    {"kind": "verdict_recorded", "observation_ref": REF, "verdict": "maybe"},
    {"kind": "sources_corrected", "draft_id": "0" * 32, "question_id": "q-1"},  # no revision
    {"kind": "sources_corrected", "draft_id": "zz", "question_id": "q-1", "revision": 1},
    {"kind": "run_finished", "run_id": RUN},  # no status
    {"kind": "run_finished", "run_id": RUN, "status": "running"},  # not a final status
    {"kind": "verdict_recorded", "observation_ref": REF, "verdict": "right", "extra": 1},
])
def test_v_u_a_note_missing_its_kinds_fields_or_with_a_wrong_value_is_refused(bad):
    with pytest.raises(ValidationError):
        ChatNote(**bad)


def test_v_v_the_read_back_model_holds_a_null_verdict_and_a_recorded_one():
    assert CurrentVerdict(ref=REF, verdict=None, assessment_id=None, trace_id="tr-1").verdict is None
    assert CurrentVerdict(ref=REF, verdict="wrong", assessment_id="a-2", trace_id="tr-1").verdict == "wrong"
    with pytest.raises(ValidationError):
        CurrentVerdict(ref=REF, verdict="maybe", assessment_id=None, trace_id="tr-1")
