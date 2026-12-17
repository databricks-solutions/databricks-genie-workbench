"""A scripted conversation's turn traces, read back for its session judges (mlflow_conventions allowlist
``tracing/``: get_trace, flush_trace_async_logging). The traces were written through tracing/emit.py, one per turn, in
the order the session asked them. A session judge reads them as its ``session``."""

from __future__ import annotations

import mlflow


def load_session(trace_ids: list[str]) -> list:
    """The session's traces in the order given, each as MLflow reads it. Flushes the async trace queue first, so a trace
    written at the turn's end is readable. A trace MLflow can't give back is a ValueError: the session is not judged
    on a partial conversation."""
    mlflow.flush_trace_async_logging()
    traces = []
    for trace_id in trace_ids:
        trace = mlflow.get_trace(trace_id)
        if trace is None:
            raise ValueError(f"trace {trace_id}: not readable, so the session can't be judged")
        traces.append(trace)
    return traces
