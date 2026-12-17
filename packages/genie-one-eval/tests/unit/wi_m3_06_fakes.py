"""Fakes for WI-M3-06: the scripted conversation's target, user model, goal check, judge and tracer. Nothing here
calls a model or the workspace; each fake records what it was asked, so a test reads the calls back. Synthetic data only.
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.persona_ask import Route
from genie_one_eval.scorers.ai import GraderError, Verdict

NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
RUN = "5c1e0a7d-3b2f-4a6e-9d8c-7f6e5d4c3b2a"
IDENTITY = "eval-app-id"
PERSONA = "analyst"
RUN_AS = "g-analyst"


class ConversationTarget:
    """A fake Genie One target with ``conversation_id`` support (the EvalTarget ask). Each ask with no conversation
    opens a new one, ``conv-1``, ``conv-2``...; an ask with one continues it. ``error_at_turn`` answers that turn of a
    conversation with a timeout error; ``raise_at_turn`` raises instead. ``limit`` is the identity's concurrency
    slots (shared by copies, as the real target's are); ``delay`` holds each ask so asks overlap. ``asks`` holds
    (question, conversation_id) per call, in order, and ``max_in_flight`` the most asks at once."""

    contract_name = "genie_one_api"  # the target a live trace records for this fake (as ApiAskTarget does)

    def __init__(self, *, error_at_turn: int | None = None, raise_at_turn: int | None = None,
                 limit: int | None = None, delay: float = 0.0, contract_name: str | None = None):
        if contract_name is not None:
            self.contract_name = contract_name
        self.error_at_turn = error_at_turn
        self.raise_at_turn = raise_at_turn
        self.slots = threading.BoundedSemaphore(limit) if limit else None
        self.delay = delay
        self.asks: list[tuple[str, str | None]] = []
        self.in_flight = 0
        self.max_in_flight = 0
        self._turns: dict[str, int] = {}
        self._opened = 0
        self._lock = threading.Lock()

    def ask(self, question: str, *, identity: str, run_id: str, question_id: str, repeat: int,
            conversation_id: str | None = None, order_sensitive: bool = False, raw_sink=None, spec=None) -> Observation:
        if self.slots is not None:
            with self.slots:
                return self._answer(question, identity, run_id, question_id, repeat, conversation_id)
        return self._answer(question, identity, run_id, question_id, repeat, conversation_id)

    def _answer(self, question, identity, run_id, question_id, repeat, conversation_id) -> Observation:
        with self._lock:
            self.asks.append((question, conversation_id))
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            if conversation_id is None:
                self._opened += 1
                conversation_id = f"conv-{self._opened}"
            turn = self._turns.get(conversation_id, 0) + 1
            self._turns[conversation_id] = turn
        try:
            if self.delay:
                time.sleep(self.delay)
            if self.raise_at_turn == turn:
                raise RuntimeError("the target crashed on this turn")
            if self.error_at_turn == turn:
                return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                                   status="error", conversation_id=conversation_id,
                                   error=ObservationError(code="timeout", message="No final status", retryable=True),
                                   asked_at=NOW, error_at=NOW, polls=60)
            return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                               status="completed", conversation_id=conversation_id, final_answer=f"answer to {question}",
                               asked_at=NOW, completed_at=NOW, polls=1)
        finally:
            with self._lock:
                self.in_flight -= 1

    def conversations(self) -> list[str | None]:
        return [conv for _, conv in self.asks]


def analyst_route(target) -> Route:
    """The persona's route: the target carrying the analyst's role (persona_ask.Route, as ask.route_question builds it)."""
    return Route(persona=PERSONA, run_as=RUN_AS, target=target)


class ScriptedUserModel:
    """The fake user model: its ``n``th follow-up turn is ``follow-up n``. ``calls`` holds the history length it saw."""

    def __init__(self, *, raise_on_call: int | None = None):
        self.calls: list[int] = []
        self.raise_on_call = raise_on_call

    def next_message(self, scenario, history, *, run_id: str) -> str:
        self.calls.append(len(history))
        if self.raise_on_call == len(self.calls):
            raise RuntimeError("the user model failed")
        return f"follow-up {len(self.calls)}"


class ReachedAt:
    """The fake per-turn goal check: the goal is reached once the session has ``turn`` answers (never if None)."""

    def __init__(self, turn: int | None):
        self.turn = turn
        self.calls = 0

    def reached(self, scenario, history, *, run_id: str) -> bool:
        self.calls += 1
        answers = sum(1 for m in history if m["role"] == "assistant")
        return self.turn is not None and answers >= self.turn


class FakeJudge:
    """The fake session judge (SessionJudge's shape): ``ask(prompt, traces, run_id=)`` gives a Verdict. ``passed`` is the
    verdict for every prompt; ``raise_for`` holds prompt ids that fail. ``asked`` holds the prompt ids and ``sizes`` the
    number of traces each call was given, in order."""

    def __init__(self, *, passed: bool = True, raise_for: frozenset = frozenset()):
        self.passed = passed
        self.raise_for = raise_for
        self.asked: list[str] = []
        self.sizes: list[int] = []

    def ask(self, prompt, traces, *, run_id: str):
        self.asked.append(prompt.id)
        self.sizes.append(len(traces))
        if prompt.id in self.raise_for:
            raise GraderError.because("grader_error", "the judge failed")
        return Verdict(passed=self.passed, rationale="fake rationale")


class RecordingTracer:
    """The live per-turn trace sink: one dict per turn asked, and the trace ID it returns (as EmitTracer does)."""

    def __init__(self):
        self.turns: list[dict] = []

    def turn(self, *, run_id: str, session_id: str, turn: int, persona: str, question_id: str, target: str,
             message: str = "", answer: str = "") -> str:
        self.turns.append({"run_id": run_id, "session_id": session_id, "turn": turn, "persona": persona,
                           "question_id": question_id, "target": target, "message": message, "answer": answer})
        return f"trace-{session_id}-{turn}"


@pytest.fixture(autouse=True)
def _fake_session_traces(monkeypatch):
    """The session judges read the turn traces back from MLflow (tracing/session.py). These tests read no store: each
    trace ID stands for one fake trace, in order, so a judge is given as many traces as the session had turns."""
    from genie_one_eval.simulate import session

    monkeypatch.setattr(session, "load_session", lambda trace_ids: [SimpleNamespace(trace_id=t) for t in trace_ids])


class RecordingStore:
    """The store's write surface for a session: every observation and every score write, in order."""

    def __init__(self):
        self.observations: list = []
        self.score_writes: list[list] = []

    def upsert_observation(self, obs, created_at=None) -> None:
        self.observations.append(obs)

    def upsert_scores(self, scores) -> None:
        self.score_writes.append(list(scores))

    @property
    def scores(self) -> list:
        return [s for write in self.score_writes for s in write]
