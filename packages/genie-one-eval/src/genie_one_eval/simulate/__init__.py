"""Scripted conversations, one Genie One conversation per session.

Our driver, MLflow's session judges. Every model call goes through ``scorers.ai.SimulationCompleter`` and every ask
through ``ask.ask_question``, so persona routing and fail-closed hold. The modules: ``session`` (one session's turns, its
turn-error path and its verdict), ``driver`` (the concurrent runs), ``user_model`` and ``goal`` (the two model calls),
and ``trace`` (the live per-turn trace).
"""

from genie_one_eval.simulate.driver import simulate
from genie_one_eval.simulate.goal import SeamGoalCheck
from genie_one_eval.simulate.session import (
    ENDED_GOAL, ENDED_MAX_TURNS, NO_TRACE, TURN_ERRORED, USER_MODEL_ERRORED, Scenario, SessionResult, SessionSpec,
    ask_turns, run_session,
)
from genie_one_eval.simulate.trace import EmitTracer, NullTracer
from genie_one_eval.simulate.user_model import SeamUserModel
