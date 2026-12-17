"""Lane B28j (option 1; mlflow_conventions 1.45 assessments.human_verdict.pending_store).

The verdict write MLflow acknowledged is kept in a shared pending store (the app's Lakebase), so a second app process
and a restarted one read it too. Here two "processes" are two pending-write instances over one shared fake store; the
package itself never imports the app. MLflow is a fake that acknowledges writes and shows them only when told to.
Synthetic data only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.tracing import verdict

TRACE = "trace:/cat_a.schema_b.g1e_trace/" + "0" * 32
ME, OTHER = "1001", "2002"


class LaggingMlflow:
    def __init__(self):
        self.written: list[SimpleNamespace] = []
        self.visible = 0
        self.calls: list[str] = []

    def publish(self):
        self.visible = len(self.written)

    def get_trace(self, trace_id):
        return SimpleNamespace(info=SimpleNamespace(assessments=list(self.written[: self.visible])))

    def _new(self, value, source):
        a = SimpleNamespace(name=verdict.VERDICT_NAME, value=value, source=source, valid=None,
                            assessment_id=f"a-{len(self.written) + 1}")
        self.written.append(a)
        return a

    def log_feedback(self, *, trace_id, name, value, source, rationale=None):
        self.calls.append("log")
        return self._new(value, source)

    def override_feedback(self, *, trace_id, assessment_id, value, source, rationale=None):
        self.calls.append(f"override:{assessment_id}")
        return self._new(value, source)


class SharedStore(verdict.PendingWrites):
    """The shared rows (Lakebase's stand-in): get, put, drop, and what was asked."""

    def __init__(self):
        self.rows: dict[tuple[str, str], verdict.Pending] = {}
        self.dropped: list[tuple[str, str, str]] = []

    def get(self, trace_id, source_id):
        return self.rows.get((trace_id, source_id))

    def put(self, pending):
        self.rows[(pending.trace_id, pending.source_id)] = pending

    def drop(self, trace_id, source_id, assessment_id):
        self.dropped.append((trace_id, source_id, assessment_id))
        held = self.rows.get((trace_id, source_id))
        if held is not None and held.assessment_id == assessment_id:
            del self.rows[(trace_id, source_id)]


class Process(verdict.PendingWrites):
    """One app process's view of the shared store: it keeps nothing of its own."""

    def __init__(self, shared: SharedStore):
        self.shared = shared

    def get(self, trace_id, source_id):
        return self.shared.get(trace_id, source_id)

    def put(self, pending):
        self.shared.put(pending)

    def drop(self, trace_id, source_id, assessment_id):
        self.shared.drop(trace_id, source_id, assessment_id)


class Unreachable(verdict.PendingWrites):
    def get(self, trace_id, source_id):
        raise verdict.PendingWritesUnavailable()

    def put(self, pending):
        raise verdict.PendingWritesUnavailable()

    def drop(self, trace_id, source_id, assessment_id):
        raise verdict.PendingWritesUnavailable()


@pytest.fixture(autouse=True)
def _clock(monkeypatch):
    clock = [1_765_000_000.0]
    monkeypatch.setattr(verdict, "_now", lambda: clock[0])
    yield clock
    verdict.set_pending_writes(None)


def _record(api, store, value="right", who=ME):
    return verdict.record_verdict(trace_id=TRACE, verdict=value, source_id=who, mlflow_api=api, pending=store)


def _read(api, store, who=ME):
    return verdict.current_verdict(trace_id=TRACE, source_id=who, mlflow_api=api, pending=store)


def test_b28j_one_process_writes_and_another_reads_the_pending_write():
    api, shared = LaggingMlflow(), SharedStore()
    written = _record(api, Process(shared))
    assert _read(api, Process(shared)) == verdict.VerdictState(verdict="right", assessment_id=written.assessment_id)


def test_b28j_a_restarted_process_still_sees_the_pending_write():
    api, shared = LaggingMlflow(), SharedStore()
    _record(api, Process(shared))
    restarted = Process(shared)  # a fresh process over the same store, nothing of the first one's kept
    assert _read(api, restarted).verdict == "right"


def test_b28j_a_change_from_another_process_overrides_the_pending_write():
    api, shared = LaggingMlflow(), SharedStore()
    _record(api, Process(shared))
    _record(api, Process(shared), "wrong")
    assert api.calls == ["log", "override:a-1"]
    assert _read(api, Process(shared)) == verdict.VerdictState(verdict="wrong", assessment_id="a-2")


def test_b28j_the_row_lapses_on_sight_once_mlflow_shows_its_assessment():
    api, shared = LaggingMlflow(), SharedStore()
    _record(api, Process(shared))
    api.publish()
    assert _read(api, Process(shared)).verdict == "right"
    assert shared.rows == {} and shared.dropped == [(TRACE, ME, "a-1")]


def test_b28j_the_row_lapses_on_time(_clock):
    api, shared = LaggingMlflow(), SharedStore()
    _record(api, Process(shared))
    _clock[0] += verdict.ACKNOWLEDGED_FOR_S + 1
    assert _read(api, Process(shared)) == verdict.VerdictState(verdict=None, assessment_id=None)
    assert shared.rows == {}


def test_b28j_another_persons_row_is_never_laid_over_a_read():
    api, shared = LaggingMlflow(), SharedStore()
    _record(api, Process(shared), who=OTHER)
    assert _read(api, Process(shared), who=ME) == verdict.VerdictState(verdict=None, assessment_id=None)


def test_b28j_with_no_store_installed_the_in_process_fallback_carries_the_write():
    api = LaggingMlflow()
    verdict.set_pending_writes(None)
    assert isinstance(verdict.pending_writes(), verdict.InProcessPendingWrites)
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    assert verdict.current_verdict(trace_id=TRACE, source_id=ME, mlflow_api=api).verdict == "right"


def test_b28j_an_installed_store_is_the_one_every_call_uses():
    api, shared = LaggingMlflow(), SharedStore()
    verdict.set_pending_writes(Process(shared))
    verdict.record_verdict(trace_id=TRACE, verdict="right", source_id=ME, mlflow_api=api)
    assert set(shared.rows) == {(TRACE, ME)}


def test_b28j_an_unreachable_store_fails_the_read_and_the_write_never_the_fallback():
    api = LaggingMlflow()
    with pytest.raises(verdict.PendingWritesUnavailable):
        _read(api, Unreachable())
    with pytest.raises(verdict.PendingWritesUnavailable):
        _record(api, Unreachable())
