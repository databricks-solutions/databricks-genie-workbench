"""The scripted conversation's live per-turn trace (mlflow_conventions simulate_trace 1.35).

One trace per turn asked, written as the turn ends, beside the observation traces of the same run. It carries the run's
ID and the session's ID (its ``mlflow.trace.session``, never the Genie One conversation's), the turn, the persona and the
question. It goes through ``tracing/emit.py``, the one module that calls MLflow's span API, so this module names no MLflow
call of its own.
"""

from __future__ import annotations

import time

from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.tracing import emit


def target_name(target) -> str:
    """The target a turn was asked through, as the contract names it (mlflow_conventions targets): the target's own
    ``contract_name`` (ApiAskTarget: genie_one_api; GenieOneMcpTarget: genie_one_mcp). A target with no contract name, or
    one the contract doesn't list, is a TypeError: a live trace never records a target it didn't use."""
    try:  # a plain attribute read (the reflection guard, WI-M2-29: no getattr)
        name = target.contract_name
    except AttributeError:
        name = None
    if name not in c.TARGETS:
        raise TypeError("target: no contract name, so the live trace can't record which target asked")
    return name


class NullTracer:
    """A tracer that writes nothing: a session run without a live trace sink. It returns no trace ID, so its session
    can't be judged (the verdict is not evaluable, reason no_trace)."""

    def turn(self, *, run_id: str, session_id: str, turn: int, persona: str, question_id: str, target: str,
             message: str = "", answer: str = "") -> None:
        return None


class EmitTracer:
    """Writes each turn's live trace in the run's experiment, through ``tracing/emit.py``. The trace's input is the user's
    message and its output the assistant's answer, so a session judge reads the conversation from these traces."""

    def __init__(self, experiment_id: str):
        if not isinstance(experiment_id, str) or not experiment_id:
            raise ValueError("experiment_id: required for the live turn trace")
        self.experiment_id = experiment_id

    def turn(self, *, run_id: str, session_id: str, turn: int, persona: str, question_id: str, target: str,
             message: str = "", answer: str = "") -> str:
        root = emit.start_root(
            c.SpanName.SIMULATE_TURN, span_type=c.SIMULATE_SPANS[c.SIMULATE_TRACE_NAME],
            inputs={"messages": [{"role": "user", "content": message}]}, attributes={},
            tags={c.TagKey.RUN_ID: run_id, c.TagKey.SESSION_ID: session_id, c.TagKey.TURN: turn,
                  c.TagKey.PERSONA: persona, c.TagKey.QUESTION_ID: question_id, c.TagKey.TARGET: target},
            metadata={c.TagKey.TRACE_SESSION: session_id}, experiment_id=self.experiment_id,
            start_time_ns=time.time_ns(),
        )
        root.end(outputs={"messages": [{"role": "assistant", "content": answer}]}, end_time_ns=time.time_ns())
        return root.trace_id
