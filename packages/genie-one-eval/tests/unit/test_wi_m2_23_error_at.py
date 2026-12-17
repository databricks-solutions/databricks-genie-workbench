"""observation 1.6 error_at, written by ask (architect's history-trace-rulings item 4):
for status error, when ask recorded the error. A timeout's is when the last poll returned, before
the cancel; any other error's is when ask caught it. It is null for every other status, and never
guessed. The trace builder ends an errored repeat's trace there (test_wi_m2_23_trace_builder)."""

from datetime import datetime, timedelta, timezone

import pytest

from genie_one_eval.contracts.observation import Observation, observation_from_polls
from genie_one_eval.targets.fake import PollingServer
from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget

T0 = datetime(2026, 11, 2, 9, 0, tzinfo=timezone.utc)


def _ask(server):
    """The real MCP target, its clock reading how many requests the server has seen (one second each)."""
    target = GenieOneMcpTarget(host="https://workspace.example.com", workspace_id="1", token_provider=lambda r: "t",
                               transport=server, sleep=lambda s: None, now=lambda: T0 + timedelta(seconds=len(server.requests)))
    return target.ask("A synthetic question?", identity="app", run_id="run-1", question_id="q-1", repeat=1)


def test_wi_m2_23_a_timeouts_error_at_is_when_the_last_poll_returned_before_the_cancel():
    server = PollingServer(finish_at=None)
    obs = _ask(server)
    assert (obs.status, obs.error.code, obs.completed_at) == ("error", "timeout", None)
    # initialize, initialized, ask, 60 polls: the 60th poll returned at request 63; the cancel is 64,
    # then the settle wait's 30 polls (serving contract 1.3)
    assert obs.error_at == T0 + timedelta(seconds=63)
    assert len(server.requests) == 64 + 30


def test_wi_m2_23_another_errors_error_at_is_when_ask_caught_it():
    server = PollingServer(finish_at=None, fail_at=3)  # poll 3 answers isError
    obs = _ask(server)
    assert (obs.status, obs.error.code, obs.completed_at) == ("error", "tool_error", None)
    # initialize, initialized, ask, 3 polls: caught at request 6, before the settle wait's polls
    assert obs.error_at == T0 + timedelta(seconds=6)


def test_wi_m2_23_a_finished_repeat_has_no_error_at():
    obs = _ask(PollingServer(finish_at=2))
    assert obs.status == "completed" and obs.error_at is None and obs.completed_at is not None


@pytest.mark.parametrize("final_status", ["completed", "incomplete", "failed"])
def test_wi_m2_23_error_at_is_dropped_on_any_status_but_error(final_status):
    poll = {"status": final_status, "conversation_id": "c", "response_id": "r", "final_answer": "x"}
    obs = observation_from_polls(run_id="r", question_id="q", repeat=1, identity="app", asked_at=T0, polls=[poll],
                                 completed_at=T0 + timedelta(seconds=5), error_at=T0 + timedelta(seconds=9))
    assert obs.status == final_status and obs.error_at is None


def test_wi_m2_23_error_at_round_trips_and_is_absent_before_1_6():
    obs = _ask(PollingServer(finish_at=None))
    assert Observation.from_json(obs.to_json()).error_at == obs.error_at
    old = obs.model_dump(mode="json")
    old.pop("error_at")  # an observation written before 1.6
    assert Observation.model_validate(old).error_at is None
