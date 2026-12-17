"""A group run's estimated minutes, tested against the two observations: a 5-question run (2 repeats) took 19
minutes, and the estimate for 7 questions x 2 repeats said about 113 to 136 minutes. The run's own history gives its
start-up (run start to its first ask) and its seconds per ask (asking window over its asks), so the estimate is the
start-up once plus each ask at its pace. Synthetic history only."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from genie_one_eval.generate import plan as pl

T0 = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)


def _group_run(*, startup_min: float, window_min: float, asks: int, at: int) -> dict:
    """A succeeded group run: it started, its first ask came ``startup_min`` later, and its asking window ran
    ``window_min`` over ``asks`` asks (questions times repeats; each persona's asks are inside the window)."""
    started = T0 + timedelta(hours=at)
    asked = started + timedelta(minutes=startup_min)
    ended = asked + timedelta(minutes=window_min)
    return {"status": "succeeded", "started_at": started, "finished_at": ended + timedelta(minutes=1),
            "cost_json": json.dumps({"schema_version": 1, "genie_calls": asks,
                                     "asking_window": {"started_at": asked.isoformat(), "ended_at": ended.isoformat()}})}


# Observation 1: 5 questions x 2 repeats = 10 asks, 19 minutes in all: a 4-minute start-up, then 15 minutes of asks.
OBSERVED = [_group_run(startup_min=4, window_min=15, asks=10, at=i) for i in range(3)]


def test_the_history_gives_the_start_up_once_and_each_ask_at_its_own_pace():
    pace = pl.run_pace(OBSERVED)
    assert pace.startup == 4 * 60
    assert pace.per_ask == 90  # 15 minutes over 10 asks


def test_the_observed_five_question_run_is_reproduced_in_19_minutes():
    pace = pl.run_pace(OBSERVED)
    assert pl._run_minutes(pace, 5 * 2) == 19


def test_seven_questions_by_two_repeats_is_about_25_minutes_not_113_to_136():
    pace = pl.run_pace(OBSERVED)
    # 4 minutes of start-up, then 14 asks at 90 seconds: 4 + 21 = 25 minutes.
    assert pl._run_minutes(pace, 7 * 2) == 25


def test_a_run_with_no_asking_window_is_never_history():
    bare = {"status": "succeeded", "started_at": T0, "finished_at": T0 + timedelta(minutes=19),
            "cost_json": json.dumps({"schema_version": 1, "genie_calls": 10})}
    assert pl.run_pace([bare]) is None
    assert pl.run_pace([bare, *OBSERVED]).per_ask == 90


def test_no_asks_takes_no_minutes_and_no_history_gives_none():
    assert pl._run_minutes(pl.run_pace(OBSERVED), 0) == 0
    assert pl._run_minutes(None, 14) is None
