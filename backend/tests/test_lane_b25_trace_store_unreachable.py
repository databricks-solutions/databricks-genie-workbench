""", the root cause on dev : the app can't reach the workspace's storage host, where MLflow
writes and reads a trace's data. Nothing the app does in a request waits on it.

- The app's own MLflow requests are bounded in code (retries and timeout), never by app.yaml, unless a deploy sets them.
- A verdict whose re-read can't reach the trace store is a fast 409 naming that reason; a verdict's write or read that
  runs past its bound is a fast 502 naming TimeoutError.
- The first export failure in the process logs one line naming the host class, never a URL; MLflow's own failure line
  has its URL taken out.
Synthetic data only."""

from __future__ import annotations

import logging
import time

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_live_answer_read import _obs

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:ask-1:1"
PRESIGNED = "https://region.storage.cloud.databricks.com/ws/WorkspaceInternal/Jobs/mlflow-tracking/1/traces.json?X-Amz-Signature=abc"


def test_the_apps_mlflow_requests_are_bounded_in_code_unless_the_deploy_sets_them(monkeypatch):
    for name in ("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "MLFLOW_HTTP_REQUEST_TIMEOUT"):
        monkeypatch.delenv(name, raising=False)
    live.bound_mlflow_requests()
    import os

    assert int(os.environ["MLFLOW_HTTP_REQUEST_MAX_RETRIES"]) <= 1
    assert int(os.environ["MLFLOW_HTTP_REQUEST_TIMEOUT"]) <= 5
    monkeypatch.setenv("MLFLOW_HTTP_REQUEST_TIMEOUT", "30")  # a deploy's own setting wins
    live.bound_mlflow_requests()
    assert os.environ["MLFLOW_HTTP_REQUEST_TIMEOUT"] == "30"


def test_a_re_read_that_cant_reach_the_trace_store_is_a_fast_409_saying_so(monkeypatch):
    def refused(obs, run, **kw):
        raise ConnectionError("[Errno 111] Connection refused")

    monkeypatch.setattr(live, "landed_trace", refused)  # the re-read's own call, as the storage host refuses it
    stored = _obs(trace_id=None).model_copy(update={"trace_status": "failed", "run_id": RUN})
    recover = lambda obs: live.recover_trace(obs, experiment_id="exp-1", store=None)  # noqa: E731
    started = time.monotonic()
    with pytest.raises(live.LiveAskNoTrace) as refusal:
        live.record_verdict(REF, principal="42", verdict="right", note=None,
                            run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                            observation_of=lambda *a: stored, record=lambda **kw: pytest.fail("recorded"), recover=recover)
    assert time.monotonic() - started < 2
    assert refusal.value.reason == "store_unreachable"

    from backend.routers import genie_one_eval as router

    assert router.no_trace_detail("store_unreachable").startswith("answer_has_no_trace: trace_store_unreachable: ")


def test_a_verdict_write_past_its_bound_is_a_fast_502_naming_the_timeout(monkeypatch):
    monkeypatch.setattr(live, "VERDICT_TRACE_WAIT_SECONDS", 0.2)

    def stuck(**kw):
        time.sleep(2)
        return {"recorded": True, "trace_id": "tr-1", "assessment_id": "a-1"}

    started = time.monotonic()
    with pytest.raises(live.LiveAskUpstream) as upstream:
        live.record_verdict(REF, principal="42", verdict="right", note=None,
                            run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                            observation_of=lambda *a: _obs(), record=stuck)
    assert time.monotonic() - started < 1.5
    assert upstream.value.error_class == "TimeoutError"


class _Kept(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record):
        self.lines.append(record.getMessage())


def test_the_first_export_failure_logs_the_host_class_once_and_never_a_url(monkeypatch):
    """The watch is a filter on MLflow's exporter logger; its records are built here and passed through it, so a test
    process's logging state (another test's levels or config) can't hide the result."""
    live.watch_trace_export()
    live.reset_export_watch_for_tests()
    exporter = logging.getLogger("mlflow.tracing.export.mlflow_v3")
    watch = live._WATCH
    assert watch in exporter.filters  # watching MLflow's exporter logger
    kept = _Kept()
    live.log.addHandler(kept)
    monkeypatch.setattr(live.log, "disabled", False)
    monkeypatch.setattr(live.log, "level", logging.INFO)
    monkeypatch.setattr(logging.root.manager, "disable", logging.NOTSET)
    try:
        records = [logging.LogRecord(exporter.name, logging.WARNING, __file__, 1,
                                     "Failed to send trace to MLflow backend: HTTPSConnectionPool(host='region.storage."
                                     f"cloud.databricks.com', port=443): Max retries exceeded with url: {PRESIGNED} "
                                     "(Caused by NewConnectionError: [Errno 111] Connection refused)", (), None)
                   for _ in range(2)]
        assert all(watch.filter(r) for r in records)  # MLflow's line still goes out
    finally:
        live.log.removeHandler(kept)
    assert kept.lines == ["trace export failed: the workspace's storage host is unreachable from the app"]  # once
    shown = " ".join(r.getMessage() for r in records)
    assert "X-Amz-Signature" not in shown and PRESIGNED not in shown  # its URL taken out
