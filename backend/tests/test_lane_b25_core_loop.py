"""(the walk's fix plan, section 1: Chat's core loop). Synthetic data only.

- C1: a Genie One Page or knowledge snippet, named in a source block or a :citation directive, is its own kind.
- C2: the live ask sends done as soon as Genie One finishes; the trace is built after it.
- C3: a verdict never hangs on its trace: the wait is bounded, and the 409 says why, fast.
- C4: ChatNote live_asked and live_answered, each needing its ref and question_id; live_answered its answer status."""

from __future__ import annotations

import time

import pytest
from pydantic import ValidationError

from backend.models import ChatNote
from backend.services import genie_one_eval_live_ask as live
from backend.tests.test_genie_one_eval_live_ask import _answer_done, _completed, _created, _deps, _sse, _Store, _Stream, _Transport
from backend.tests.test_live_answer_read import _obs
from genie_one_eval.contracts.observation import parse_citations

HOST = "workspace.example.com"
PAGE = "7a1b2c3d-0000-4000-8000-f63af1abb502"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:ask-1:1"


# --- C1 -----------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("line,kind,ref", [
    (f"KNOWLEDGE_PAGE: {PAGE.upper()}", "page", PAGE),
    (f"PAGE: {PAGE}", "page", PAGE),
    ("KNOWLEDGE_SNIPPET: snip-01f0", "snippet", "snip-01f0"),
    ("SNIPPET: snip-01f0", "snippet", "snip-01f0"),
])
def test_c1_a_source_block_naming_a_page_or_a_snippet_is_its_kind_with_its_heading(line, kind, ref):
    answer = ('Each leg is one flight [Flight-Count Disambiguation](#source-b7-0-4).\n\n'
              f'<a id="source-b7-0-4"></a> **Source 4: Flight-Count Disambiguation**\n{line}\n')
    (citation,) = parse_citations(answer, HOST)
    assert (citation.kind, citation.ref, citation.label) == (kind, ref, "Flight-Count Disambiguation")


@pytest.mark.parametrize("directive", ["knowledge_snippet", "snippet"])
def test_c1_a_snippet_directive_is_a_snippet(directive):
    (citation,) = parse_citations(f"Counted per leg :citation[{directive}.snip-01f0].", HOST)
    assert (citation.kind, citation.ref) == ("snippet", "snip-01f0")


# --- C2 -----------------------------------------------------------------------------------------------------------------

def test_c2_done_is_sent_before_the_trace_is_built_and_the_trace_is_written_back_after_it():
    built = []

    def trace(obs, question, run_id):
        built.append(obs.run_id)
        return obs.model_copy(update={"trace_id": "tr-late", "trace_status": "ok"})

    store = _Store()
    transport = _Transport(posts=[_Stream(200, _sse(_created(), _answer_done("3.9M."), _completed()))])
    events = live.ask_events(_deps(transport, store, trace_step=trace), question="What was revenue?", run_id=None,
                             question_id="ask-1", conversation_id=None, session_id=None)
    for name, payload in events:
        if name == "done":
            assert built == []  # the grading row can show now: no trace build stood in front of done
            assert payload["trace_id"] is None and payload["trace_status"] is None
            break
    assert list(events) == []  # the stream then ends, after the build
    assert built == [RUN]
    assert store.upserts[-1].trace_id == "tr-late"  # written back onto the observation


# --- C3 -----------------------------------------------------------------------------------------------------------------

def _record_with(recover, monkeypatch, wait=0.2, trace_status=None):
    """A verdict on an answer with no trace: trace_status None is a build that hasn't finished (done goes first);
    failed is a build that ended with no trace."""
    monkeypatch.setattr(live, "VERDICT_TRACE_WAIT_SECONDS", wait)
    stored = _obs(trace_id=None).model_copy(update={"trace_status": trace_status})
    return live.record_verdict(REF, principal="42", verdict="right", note=None,
                               run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                               observation_of=lambda *a: stored, record=lambda **kw: pytest.fail("recorded"),
                               recover=recover)


def test_c3_a_trace_still_being_written_is_a_fast_409_saying_so(monkeypatch, caplog):
    def slow(obs):
        time.sleep(2)
        return obs

    started = time.monotonic()
    with pytest.raises(live.LiveAskNoTrace) as refused:
        _record_with(slow, monkeypatch)
    assert time.monotonic() - started < 1.5  # bounded: the person is never left waiting on the export
    assert refused.value.reason == "pending"
    assert "verdict trace wait timed out" in caplog.text


def test_c3_a_trace_never_built_is_a_409_saying_so(monkeypatch, caplog):
    caplog.set_level("INFO")
    with pytest.raises(live.LiveAskNoTrace) as refused:
        _record_with(lambda obs: obs, monkeypatch, trace_status="failed")
    assert refused.value.reason == "none"
    assert "verdict found no trace" in caplog.text
    with pytest.raises(live.LiveAskNoTrace) as building:  # the build after done hasn't finished: still being written
        _record_with(lambda obs: obs, monkeypatch)
    assert building.value.reason == "pending"


def test_c3_the_route_names_answer_has_no_trace_and_its_reason_in_words():
    from backend.routers import genie_one_eval as router

    assert router.no_trace_detail("pending").startswith("answer_has_no_trace: ")
    assert router.no_trace_detail("pending") != router.no_trace_detail("none")


# --- C4 -----------------------------------------------------------------------------------------------------------------

def test_c4_the_live_card_notes_name_their_answer_and_live_answered_its_status():
    asked = ChatNote(kind="live_asked", question_id="ask-1", observation_ref=REF)
    answered = ChatNote(kind="live_answered", question_id="ask-1", observation_ref=REF, status="completed")
    assert (asked.observation_ref, answered.status) == (REF, "completed")
    for bad in ({"kind": "live_asked", "question_id": "ask-1"}, {"kind": "live_answered", "question_id": "ask-1", "observation_ref": REF},
                {"kind": "live_answered", "question_id": "ask-1", "observation_ref": REF, "status": "succeeded"},
                {"kind": "run_finished", "run_id": RUN, "status": "completed"}):
        with pytest.raises(ValidationError):
            ChatNote(**bad)
