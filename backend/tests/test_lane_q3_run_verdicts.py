"""The caller's own verdicts on a run's answers, in one call, for the question list.

- One {ref, verdict} per traced answer, read as the read-back reads it (the caller's own; another person's never).
- getVerdict's access rule, once for the run: an interactive run is the asker's only; any other run takes the run's
  viewer rule. Anyone else, and an unknown run, is 404 before MLflow is read.

No Databricks, no MLflow server: the store, the results reader, the principal and MLflow are fakes.
"""

import json

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from backend.models import RunVerdicts
from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.tests.test_genie_one_eval_run_verdicts import (
    INTERACTIVE, OFFICIAL, OTHER, RUN, VIEWER, _Mlflow, _obs, _record_with, _settings, _write,
)
from genie_one_eval.tracing import verdict as verdict_mod

ANSWERS = [("q-1", 1, "tr-1"), ("q-1", 2, None), ("q-2", 1, "tr-2")]


def _mlflow_per_trace():
    """One fake MLflow per trace, so each answer's assessments are its own."""
    return {"tr-1": _Mlflow(), "tr-2": _Mlflow()}


def _current(per_trace):
    return lambda *, trace_id, source_id: verdict_mod.current_verdict(trace_id=trace_id, source_id=source_id,
                                                                     mlflow_api=per_trace[trace_id])


def _list(principal, *, config=OFFICIAL, can_view=lambda run_id: True, answers=ANSWERS, current=None):
    return live.read_run_verdicts(RUN, principal=principal, run_config_of=lambda run_id: config,
                                  run_answers=lambda run_id: answers, can_view_run=can_view,
                                  current=current or (lambda **kw: pytest.fail("no MLflow read expected")))


def test_q3_a_each_traced_answer_reads_the_callers_own_verdict_and_null_where_they_have_none():
    per_trace = _mlflow_per_trace()
    _write(f"{RUN}:q-1:1", principal=VIEWER, verdict="wrong", record=_record_with(per_trace["tr-1"]))
    _write(f"{RUN}:q-2:1", principal=OTHER, verdict="right", record=_record_with(per_trace["tr-2"]),
           obs=_obs(trace_id="tr-2"))
    out = _list(VIEWER, current=_current(per_trace))
    assert out == {"run_id": RUN, "verdicts": [
        {"ref": f"{RUN}:q-1:1", "verdict": "wrong"},
        {"ref": f"{RUN}:q-2:1", "verdict": None},  # another person's verdict is never the caller's
    ]}


def test_q3_b_an_answer_with_no_trace_is_left_out():
    out = _list(VIEWER, answers=[("q-1", 2, None)])
    assert out["verdicts"] == []


def test_q3_c_a_non_viewer_is_refused_before_mlflow_is_read():
    with pytest.raises(live.LiveAskNotFound):
        _list(OTHER, can_view=lambda run_id: False)


def test_q3_d_an_unknown_run_is_refused():
    with pytest.raises(live.LiveAskNotFound):
        _list(VIEWER, config=None)


def test_q3_e_an_interactive_runs_answers_are_the_askers_only_whatever_the_viewer_rule_says():
    with pytest.raises(live.LiveAskNotFound):
        _list(OTHER, config=INTERACTIVE, can_view=lambda run_id: True)
    per_trace = _mlflow_per_trace()
    assert len(_list(VIEWER, config=INTERACTIVE, can_view=lambda run_id: pytest.fail("not asked"),
                     current=_current(per_trace))["verdicts"]) == 2


def test_q3_f_no_caller_is_refused():
    with pytest.raises(live.LiveAskNotFound):
        _list(None)


def test_q3_g_an_mlflow_failure_is_upstream_naming_only_the_step_and_the_class():
    def refused(**kw):
        raise RuntimeError("tracking server: internal text")

    with pytest.raises(live.LiveAskUpstream) as failed:
        _list(VIEWER, current=refused)
    assert failed.value.step == live.READ_VERDICT_STEP and failed.value.error_class == "RuntimeError"
    assert "internal text" not in str(failed.value)


# --- the production wiring: the run's viewer rule is the run reader getRun uses ---------------------------------------


def _wire(monkeypatch, *, detail, answers=ANSWERS):
    monkeypatch.setattr(live, "principal_id", lambda token: VIEWER)
    monkeypatch.setattr(store, "run_config", lambda settings, run_id: json.dumps(OFFICIAL))
    monkeypatch.setattr(store, "answer_traces", lambda settings, run_id: [
        {"question_id": q, "repeat": r, "trace_id": t} for q, r, t in answers])
    monkeypatch.setattr(results, "run_detail", lambda settings, run_id: detail)
    monkeypatch.setattr(live, "_current_default", lambda **kw: verdict_mod.VerdictState(verdict="right", assessment_id="a"))
    # The answers redacted for the caller are left out; here the caller sees the run whole (its own test:
    # test_lane_m17_redaction_edges)
    from backend.services import genie_one_eval_redaction as redaction

    monkeypatch.setattr(redaction, "_owner_view", lambda settings, run_id, viewer: (True, False))


def test_q3_h_the_production_viewer_rule_is_the_run_reader(monkeypatch):
    _wire(monkeypatch, detail=None)
    with pytest.raises(live.LiveAskNotFound):
        live.read_run_verdicts_for_caller(_settings(), "tok", RUN)
    _wire(monkeypatch, detail={"run": RUN})
    out = live.read_run_verdicts_for_caller(_settings(), "tok", RUN)
    assert [v["ref"] for v in out["verdicts"]] == [f"{RUN}:q-1:1", f"{RUN}:q-2:1"]


def test_q3_i_a_failed_run_read_is_a_named_refusal_without_the_message(monkeypatch):
    _wire(monkeypatch, detail=None)

    def broken(settings, run_id):
        raise RuntimeError("secret warehouse detail")

    monkeypatch.setattr(results, "run_detail", broken)
    with pytest.raises(live.LiveAskReadFailed) as failed:
        live.read_run_verdicts_for_caller(_settings(), "tok", RUN)
    assert failed.value.error_class == "RuntimeError" and "secret" not in str(failed.value)


# --- the route ---------------------------------------------------------------------------------------------------------


def _request():
    request = Request({"type": "http", "method": "GET", "headers": [], "path": "/", "query_string": b""})
    request.state.user_token = "tok-viewer"
    return request


async def test_q3_j_the_route_answers_the_callers_verdicts_and_404_for_a_non_viewer(monkeypatch):
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())
    monkeypatch.setattr(live, "read_run_verdicts_for_caller", lambda settings, token, run_id, **kw: {
        "run_id": run_id, "verdicts": [{"ref": f"{run_id}:q-1:1", "verdict": "wrong"}]})
    out = await router_module.list_run_verdicts(RUN, _request())
    assert isinstance(out, RunVerdicts) and out.verdicts[0].verdict == "wrong"

    def not_viewer(settings, token, run_id, **kw):
        raise live.LiveAskNotFound()

    monkeypatch.setattr(live, "read_run_verdicts_for_caller", not_viewer)
    with pytest.raises(HTTPException) as refused:
        await router_module.list_run_verdicts(RUN, _request())
    assert refused.value.status_code == 404


async def test_q3_k_the_route_names_an_mlflow_failure_as_a_502_without_the_message(monkeypatch):
    monkeypatch.setattr(router_module, "load_settings", lambda: _settings())

    def upstream(settings, token, run_id, **kw):
        raise live.LiveAskUpstream(live.READ_VERDICT_STEP, "RuntimeError")

    monkeypatch.setattr(live, "read_run_verdicts_for_caller", upstream)
    with pytest.raises(HTTPException) as failed:
        await router_module.list_run_verdicts(RUN, _request())
    assert failed.value.status_code == 502 and "RuntimeError" in failed.value.detail
