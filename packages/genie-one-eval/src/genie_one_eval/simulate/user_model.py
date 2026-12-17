"""The scripted conversation's user model: the simulated user writes each turn after the
opening. Its one model call goes through ``scorers.ai.SimulationCompleter`` (the package's route seam); this
module builds no client and no URL. Its message is the completer's text, stripped, and nothing else."""

from __future__ import annotations

from genie_one_eval.scorers.prompts import SIMULATED_USER_V1
from genie_one_eval.simulate.session import Scenario


class SeamUserModel:
    """``next_message(scenario, history, run_id=)``: the simulated user's next message, from its own completer."""

    def __init__(self, completer):
        self.completer = completer  # a scorers.ai.SimulationCompleter of kind simulate_user

    def next_message(self, scenario: Scenario, history: list[dict], *, run_id: str) -> str:
        text = self.completer(SIMULATED_USER_V1, {"goal": scenario.goal, "persona": scenario.persona,
                                                   "turns": history})
        message = text.strip() if isinstance(text, str) else ""
        if not message:
            raise ValueError("the user model gave no message")  # the session ends as user_model_errored
        return message
