"""Run scripted conversations.

``simulate`` runs its sessions concurrently, up to ``max_workers`` at once. The identity's concurrency limit is the
target's own, held in its slots and shared by every route's target, so running sessions side by side never gets past it: ``max_workers`` is set no higher than that limit. Each session runs turn by turn through its
own route. MLflow's ConversationSimulator isn't the driver: its goal check calls its own model client,
outside the package's route seam, its conversation loop swallows a turn's error, its worker limit is
process-wide and its traces carry none of the run's tags. This loop is the only path; MLflow supplies the session
judges, the traces and evaluate."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from genie_one_eval.simulate.session import GoalCheck, SessionJudge, SessionResult, SessionSpec, UserModel, run_session


def simulate(specs: list[SessionSpec], *, run_id: str, identity: str, store, now: datetime, user_model: UserModel,
             goal_check: GoalCheck, judge: SessionJudge, tracer=None, max_workers: int = 2) -> list[SessionResult]:
    """Every session in ``specs``, run concurrently up to ``max_workers``; the results in the order given. One session
    raising is a bug in its own path (run_session records every turn failure itself), so it is raised, never dropped."""
    if max_workers < 1:
        raise ValueError("max_workers: at least one session at a time")
    if not specs:
        return []

    def one(spec: SessionSpec) -> SessionResult:
        return run_session(spec, run_id=run_id, identity=identity, store=store, now=now, user_model=user_model,
                           goal_check=goal_check, judge=judge, tracer=tracer)

    with ThreadPoolExecutor(max_workers=min(max_workers, len(specs)), thread_name_prefix="g1e-simulate") as pool:
        return list(pool.map(one, specs))
