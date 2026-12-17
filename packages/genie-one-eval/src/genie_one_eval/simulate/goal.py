"""The scripted conversation's per-turn goal check: after each turn, the model says whether
the goal is reached, and a yes ends the session early. Its one model call goes through ``scorers.ai.SimulationCompleter``
(the package's route seam); this module builds no client and no URL. A reply that isn't a yes is not reached."""

from __future__ import annotations

import re

from genie_one_eval.scorers.prompts import GOAL_CHECK_V1
from genie_one_eval.simulate.session import Scenario

_FIRST_WORD = re.compile(r"[a-z]+")


class SeamGoalCheck:
    """``reached(scenario, history, run_id=)``: True only when the completer's reply opens with yes."""

    def __init__(self, completer):
        self.completer = completer  # a scorers.ai.SimulationCompleter of kind simulate_goal

    def reached(self, scenario: Scenario, history: list[dict], *, run_id: str) -> bool:
        reply = self.completer(GOAL_CHECK_V1, {"goal": scenario.goal, "turns": history})
        if not isinstance(reply, str):
            return False
        words = _FIRST_WORD.findall(reply.strip().lower())
        return bool(words) and words[0] == "yes"
