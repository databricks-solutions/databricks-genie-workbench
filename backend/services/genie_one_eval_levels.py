"""The one level map (package/benchmark.yaml §1b) as the backend shows it: a stored key strength's level, derived from the
engine's map (``genie_one_eval.contracts.benchmark.LEVEL_OF_STRENGTH``), never a second copy. A strength with no level
reads as its not-level name: routing is a Hand-off check and draft is Not scored (the screen's words, ``handoff_check``
and ``not_scored``).

In its own module so the scorecard reads the same map without importing the review.
"""

from __future__ import annotations

from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH as _ENGINE_LEVEL
from genie_one_eval.contracts.benchmark import NOT_LEVELS

# §1b not_levels, as the level names the backend's LevelScorecard shows (api 1.61).
_NOT_LEVEL_NAME = {"hand_off_check": "handoff_check", "not_scored": "not_scored"}

LEVEL_OF_STRENGTH: dict[str, str] = {
    strength: level if level is not None else _NOT_LEVEL_NAME[NOT_LEVELS[strength]]
    for strength, level in _ENGINE_LEVEL.items()
}
