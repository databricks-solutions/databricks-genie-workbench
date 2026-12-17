""": a live ask's trace export that failed because the trace store is
unreachable is recorded on the observation (path reason trace_store_unreachable beside trace_status failed), so a
later verdict is a 409 saying so at once: no wait, no re-read. B25's bounds stay for every other case. Synthetic data."""

from __future__ import annotations

import logging
import time

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_genie_one_eval_live_ask import _answer_done, _completed, _created, _deps, _sse, _Store, _Stream, _Transport
from backend.tests.test_live_answer_read import _obs

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:ask-1:1"
MLFLOW_LINE = ("Failed to send trace to MLflow backend: HTTPSConnectionPool(host='region.storage.example.com', port=443): "
               "Max retries exceeded with url: https://region.storage.example.com/t?sig=x "
               "(Caused by NewConnectionError: [Errno 111] Connection refused)")


def _export_fails_on_the_store():
    """MLflow's exporter's own failure line, through the app's watch (as the export thread logs it)."""
    live.watch_trace_export()
    record = logging.LogRecord("mlflow.tracing.export.mlflow_v3", logging.WARNING, __file__, 1, MLFLOW_LINE, (), None)
    assert live._WATCH.filter(record)


def _failed(obs):
    return obs.model_copy(update={"trace_id": None, "trace_status": "failed"})


def test_w1a_a_build_whose_export_failed_on_the_store_is_marked_and_one_that_failed_otherwise_isnt():
    stored = _obs(trace_id=None)

    def build_on_unreachable_store():
        _export_fails_on_the_store()
        return _failed(stored)

    marked = live.trace_noting_store(build_on_unreachable_store)
    assert (marked.trace_status, marked.trace_id) == ("failed", None)
    assert marked.path_reasons == [live.TRACE_STORE_UNREACHABLE]
    assert live.store_unreachable_marked(marked).path_reasons == [live.TRACE_STORE_UNREACHABLE]  # once
    # A failure the watch didn't see on the store (a refused experiment, a span missing) is only failed.
    assert live.trace_noting_store(lambda: _failed(stored)).path_reasons in (None, [])
    # A trace that landed is never marked, whatever another export did meanwhile.
    def landed():
        _export_fails_on_the_store()
        return stored.model_copy(update={"trace_id": "tr-1", "trace_status": "ok"})
    assert live.TRACE_STORE_UNREACHABLE not in (live.trace_noting_store(landed).path_reasons or [])


def test_w1a_the_live_ask_writes_the_mark_back_onto_its_observation():
    def trace(obs, question, run_id):
        return live.store_unreachable_marked(_failed(obs))

    store = _Store()
    transport = _Transport(posts=[_Stream(200, _sse(_created(), _answer_done("3.9M."), _completed()))])
    events = live.ask_events(_deps(transport, store, trace_step=trace), question="What was revenue?", run_id=None,
                             question_id="ask-1", conversation_id=None, session_id=None)
    assert [name for name, _ in events][-1] == "done"
    assert store.upserts[-1].path_reasons == [live.TRACE_STORE_UNREACHABLE]
    assert store.upserts[-1].trace_status == "failed"


def _verdict(stored, recover, monkeypatch, wait=5.0):
    monkeypatch.setattr(live, "VERDICT_TRACE_WAIT_SECONDS", wait)
    return live.record_verdict(REF, principal="42", verdict="right", note=None,
                               run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                               observation_of=lambda *a: stored, record=lambda **kw: pytest.fail("recorded"),
                               recover=recover)


def test_w1a_a_verdict_on_a_marked_answer_is_store_unreachable_at_once_with_no_re_read(monkeypatch, caplog):
    stored = live.store_unreachable_marked(_failed(_obs(trace_id=None)))
    started = time.monotonic()
    with pytest.raises(live.LiveAskNoTrace) as refused:
        _verdict(stored, lambda obs: pytest.fail("re-read"), monkeypatch)
    assert time.monotonic() - started < 0.5  # no 5 s wait
    assert refused.value.reason == "store_unreachable"
    assert "verdict trace store unreachable (recorded at the ask)" in caplog.text


def test_w1a_an_unmarked_answer_keeps_b25s_bounded_re_read(monkeypatch):
    def slow(obs):
        time.sleep(2)
        return obs

    started = time.monotonic()
    with pytest.raises(live.LiveAskNoTrace) as refused:
        _verdict(_obs(trace_id=None), slow, monkeypatch, wait=0.2)  # the build after done hasn't finished
    assert time.monotonic() - started < 1.5
    assert refused.value.reason == "pending"
    with pytest.raises(live.LiveAskNoTrace) as failed:  # failed, not on the store: the re-read runs, then none
        _verdict(_failed(_obs(trace_id=None)), lambda obs: obs, monkeypatch)
    assert failed.value.reason == "none"
