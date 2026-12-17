"""No two runs of one evaluation identity ask at once, clearing on or off.

A hand-off is claimed by time only when no other run of the identity was going, and clearing's own
in-progress check runs only when clearing is on and only once per run. So prepare,
after clearing, and ask, before its first question, each stop a run while another run of the identity
is running and started within the job's longest possible run: with clearing off, and on a repair,
whose recorded clearing never checks again. A runs read that fails stops them too: unknown is never
"nothing running". A queued run isn't asking; it stops itself when its own prepare starts.
"""

from datetime import datetime, timedelta, timezone

import pytest

from genie_one_eval.jobs.entry import run_task
from genie_one_eval.pipeline import PreflightError
from genie_one_eval.targets.fake import FakeGenieOneApi

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, RUN_2, _runs, _start, _target, _workspace

PARAMS = {"run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
          "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1"}
OFF = {**PARAMS, "clear_history": "false"}


def _setup(params=PARAMS):
    w = _workspace()
    _start(w)
    target = _target(history=FakeGenieOneApi([]))
    return w, target, (lambda phase: run_task(phase, params, workspace_client=w, target=target))


def _other(w, status="running", started_at=None):
    _start(w, run_id=RUN_2)
    for row in _runs(w):
        if row["run_id"] == RUN_2:
            row["status"] = status
            row["started_at"] = started_at or datetime.now(timezone.utc)


def _run(w):
    (run,) = [r for r in _runs(w) if r["run_id"] == RUN_1]
    return run


def _stopped(w, target, run, phase, reason, asked_before=0):
    calls_before = len(target.calls)
    with pytest.raises(PreflightError, match=f"^{reason}$"):
        run(phase)
    row = _run(w)
    assert (row["status"], row["error"]) == ("failed", f"{phase}: {reason}")
    assert len(target.calls) == calls_before  # nothing asked in this phase
    assert len(w.engine.table("observations").rows) == asked_before


@pytest.mark.parametrize("params", [PARAMS, OFF], ids=["clearing_on", "clearing_off"])
def test_wi_m2_29_ask_stops_before_its_first_question_when_another_run_started_after_prepare(params):
    w, target, run = _setup(params)
    assert run("prepare") == RUN_1
    _other(w)  # started while this run waited between tasks, or before a repair re-runs ask
    _stopped(w, target, run, "ask", "run_in_progress")


@pytest.mark.parametrize("phase", ["ask"])  # The guard is the asking run's, keyed by its asking groups
def test_wi_m2_29_the_runs_read_failing_stops_the_run_never_reads_as_nothing_running(monkeypatch, phase):
    from genie_one_eval.store.reader import StoreReader

    w, target, run = _setup(OFF)
    if phase == "ask":
        assert run("prepare") == RUN_1

    def unread(self, *a, **kw):
        raise OSError("the runs table can't be read")

    monkeypatch.setattr(StoreReader, "runs_in_progress_for_groups", unread)  # the ask's guard reads by asking group
    _stopped(w, target, run, phase, "runs_unread")


@pytest.mark.parametrize("other", [
    {"status": "running", "started_at": datetime.now(timezone.utc) - timedelta(hours=9)},
    {"status": "queued"},
    {"status": "succeeded"},
], ids=["older_than_the_longest_run", "queued", "finished"])
def test_wi_m2_29_a_run_that_is_not_going_now_stops_nothing(other):
    w, target, run = _setup(OFF)
    _other(w, **other)
    for phase in ("prepare", "ask"):
        assert run(phase) == RUN_1
    assert _run(w)["error"] is None and target.calls
