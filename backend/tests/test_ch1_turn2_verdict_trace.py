"""CH1 bug 1 : a turn-2 verdict note was refused with 422 ``notes[0]: no such answer``.

The 37-byte body is the note check's BadNote (chat/notes.py ``_check``: LiveAskNoTrace for verdict_recorded), not a
pydantic shape error, so the note's shape is fine. The verdict POST had recorded the verdict: its write re-read the
answer's trace (``recover=trace_recoverer``) and stored it on the observation. Two paths then undid that:

1. The ask's own trace build, which runs after done, writes its result back to the store even when it found no
   trace (a read-back that ran out). Its write replaced the stored row that the verdict's re-read had just given a
   trace_id (live_ask._trace), so the row holds no trace.
2. The verdict read-back (the note check) reads the row with no trace re-read (read_verdict passes no recover), while
   the write re-read it. The read then finds no trace and refuses the note.

Synthetic data; real code paths; no workspace."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_genie_one_eval_live_ask import _answer_done, _completed, _created, _deps, _sse, _Store, _Stream, _Transport
from backend.tests.test_live_answer_read import _obs
from genie_one_eval.contracts.question_set import Question

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
INTERACTIVE = {"mode": "interactive", "run_as": "user", "asked_by": "42", "asked_as_user": []}


def _stored_reader(store):
    """The store's own row for an ask: the last observation written for it (the production reader's rule)."""

    def stored(run_id, question_id, repeat):
        rows = [o for o in store.upserts if o.question_id == question_id and o.repeat == repeat]
        return rows[-1] if rows else None

    return stored


def test_ch1_a_late_trace_build_does_not_erase_the_trace_a_verdict_stored(monkeypatch):
    store = _Store()

    def trace(obs, question, run_id):
        # The verdict's re-read finds this ask's trace and stores it on the answer (recover_trace's write) while the
        # build below runs; then this build's own read-back runs out, so it ends with no trace.
        store.upsert_observation(obs.model_copy(update={"trace_id": "tr-verdict", "trace_status": "ok"}))
        return obs.model_copy(update={"trace_status": "failed"})

    transport = _Transport(posts=[_Stream(200, _sse(_created(), _answer_done("3.9M."), _completed()))])
    deps = _deps(transport, store, trace_step=trace)
    deps.stored = _stored_reader(store)  # the production reader of the store's row (AskDeps.stored)
    list(live.ask_events(deps, question="What was revenue?", run_id=RUN, question_id="ask-1",
                         conversation_id="cv-1", session_id=None))

    assert store.upserts[-1].trace_id == "tr-verdict", "the build's trace-less result replaced the stored trace"


def test_ch1_the_verdict_read_back_re_reads_a_trace_as_the_write_does(monkeypatch):
    """The write re-reads an answer with no trace (recover); the read-back that the note check makes must too."""
    monkeypatch.setattr(live, "VERDICT_TRACE_WAIT_SECONDS", 0.5)
    stored = _obs(trace_id=None).model_copy(update={"trace_status": "failed", "run_id": RUN, "question_id": "ask-1"})
    state = type("S", (), {"verdict": "right", "assessment_id": "a-1"})()
    recovered = []

    def recover(obs):
        recovered.append(obs.run_id)
        return obs.model_copy(update={"trace_id": "tr-verdict", "trace_status": "ok"})

    read = live.read_verdict(f"{RUN}:ask-1:1", principal="42", run_config_of=lambda run_id: INTERACTIVE,
                             observation_of=lambda *a: stored, current=lambda **kw: state, recover=recover)

    assert recovered == [RUN]
    assert (read["verdict"], read["trace_id"]) == ("right", "tr-verdict")


def test_ch1_a_read_back_of_a_trace_that_never_lands_is_still_no_trace():
    stored = _obs(trace_id=None).model_copy(update={"trace_status": "failed", "run_id": RUN, "question_id": "ask-1"})

    with pytest.raises(live.LiveAskNoTrace):
        live.read_verdict(f"{RUN}:ask-1:1", principal="42", run_config_of=lambda run_id: INTERACTIVE,
                          observation_of=lambda *a: stored, current=lambda **kw: None,
                          recover=lambda obs: obs)
