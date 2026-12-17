"""(Chat's request aa): the live ask names its Genie One conversation, and a follow-up continues only the
caller's own.

- started carries the conversation a follow-up continues (None for a new one); done carries the stored observation's.
- GET /ask/{ref} (read_answer) carries the stored observation's conversation_id.
- A follow-up naming a conversation none of the caller's own live asks recorded is LiveAskNotFound before the stream
  starts, and nothing is asked. The ownership read is the store's, over the caller's interactive runs' observations.
Synthetic data only."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_genie_one_eval_live_ask import (RUN, _answer_done, _completed, _created, _deps, _sse, _Store,
                                                        _Stream, _Transport)
from backend.tests.test_live_answer_read import _obs, _read


def _ask(deps, conversation_id=None):
    return list(live.ask_events(deps, question="What was revenue?", run_id=None, question_id="ask-1",
                                conversation_id=conversation_id, session_id=None))


def test_started_names_the_continued_conversation_and_done_the_stored_one():
    transport = _Transport(posts=[_Stream(200, _sse(_created(conv="cv_b"), _answer_done("3.9M."), _completed(conv="cv_b")))])
    events = dict(_ask(_deps(transport, _Store())))
    assert events["started"]["conversation_id"] is None  # a new conversation
    assert events["done"]["conversation_id"] == "cv_b"
    follow = _Transport(posts=[_Stream(200, _sse(_created(conv="cv_b"), _answer_done("And 3.6M."), _completed(conv="cv_b")))])
    again = dict(_ask(_deps(follow, _Store()), conversation_id="cv_b"))
    assert again["started"]["conversation_id"] == "cv_b" and again["done"]["conversation_id"] == "cv_b"


def test_a_follow_up_on_a_conversation_the_caller_never_held_is_refused_before_anything_is_asked(monkeypatch):
    transport = _Transport(posts=[])
    deps = _deps(transport, _Store())
    deps.owns_conversation = lambda conversation_id: conversation_id == "cv_mine"
    monkeypatch.setattr(live, "production_deps", lambda *a, **kw: deps)
    with pytest.raises(live.LiveAskNotFound):
        live.open_live_ask(None, "t0ken", caller="member@example.com", question="And the quarter before?",
                           run_id=None, question_id=None, conversation_id="cv_someone_elses", session_id=None)
    assert transport.requests == []  # nothing was asked
    live.open_live_ask(None, "t0ken", caller="member@example.com", question="And the quarter before?",
                       run_id=None, question_id=None, conversation_id="cv_mine", session_id=None)


def test_the_read_back_answer_names_its_conversation():
    assert _read(obs=_obs().model_copy(update={"conversation_id": "cv_b"}))["conversation_id"] == "cv_b"
    assert _read(obs=_obs())["conversation_id"] is None


def test_the_store_reads_a_conversation_as_the_callers_only_from_their_interactive_runs(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables("runs", "observations")
    for run_id, asked_by, mode in ((RUN, "42", "interactive"), ("run-batch", "42", "run")):
        g1e.warehouse.insert("runs", run_id=run_id, question_set_ref="interactive:x", status="running",
                             triggered_by="member@example.com", eval_identity=asked_by, repeats=1,
                             config_json=json.dumps({"mode": mode, "asked_by": asked_by}),
                             started_at="2026-12-05T09:00:00+00:00")
    for run_id, conversation in ((RUN, "cv_mine"), ("run-batch", "cv_batch")):
        g1e.warehouse.insert("observations", run_id=run_id, question_id="ask-1", repeat=1, status="completed",
                             latency_ms=1, observation=json.dumps({"conversation_id": conversation}),
                             created_at="2026-12-05T09:01:00+00:00")
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    assert store.user_owns_conversation(settings, "42", "cv_mine") is True
    assert store.user_owns_conversation(settings, "43", "cv_mine") is False  # another caller's
    assert store.user_owns_conversation(settings, "42", "cv_batch") is False  # a batch run's, not a live ask
    assert store.user_owns_conversation(settings, "42", "cv_unknown") is False
