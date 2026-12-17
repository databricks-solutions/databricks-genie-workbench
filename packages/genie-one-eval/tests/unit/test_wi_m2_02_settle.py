"""A stopped ask's provable end (serving genie_one_mcp 1.3, observation 1.14).

An ask stopped before Genie One's final answer polls on until its response is shown final (settled_at)
or a bounded wait ends (settle_expired_at). The server is targets/fake.py's PollingServer: synthetic.
"""

from datetime import datetime, timedelta, timezone

from genie_one_eval.targets.fake import PollingServer
from genie_one_eval.targets.genie_one_mcp import MAX_POLLS, SETTLE_POLLS, GenieOneMcpTarget

T0 = datetime(2026, 11, 12, 9, 0, tzinfo=timezone.utc)


def _ask(server):
    clock = [T0]

    def sleep(seconds):
        clock[0] += timedelta(seconds=seconds)

    target = GenieOneMcpTarget(host="https://workspace.example.com", workspace_id="1",
                               token_provider=lambda refresh: "token", transport=server, sleep=sleep,
                               now=lambda: clock[0])
    return target.ask("A synthetic question?", identity="eval-identity", run_id="run-145", question_id="q1", repeat=1)


def _tools(server):
    return [r["body"]["params"]["name"] for r in server.requests if r["body"]["method"] == "tools/call"]


def _at(seconds):
    return T0 + timedelta(seconds=seconds)


def test_wi_m2_02_a_timed_out_ask_polls_after_its_cancel_until_the_response_is_final():
    server = PollingServer(finish_at=None, settle_at=MAX_POLLS + 3)
    obs = _ask(server)
    assert SETTLE_POLLS == 30
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 60 + ["genie_cancel_response"] + ["genie_poll_response"] * 3
    assert server.tool_calls("genie_poll_response")[-1] == {"conversation_id": "conv-stall", "response_id": "resp-stall"}
    assert obs.error_at == _at(240) and obs.settled_at == _at(252) and obs.settle_expired_at is None
    # The settle polls change nothing else: still a timeout, 60 polls, no answer, no end of its own.
    assert (obs.status, obs.error.code, obs.polls, obs.completed_at, obs.final_answer) == ("error", "timeout", 60, None, None)
    assert obs.citations == [] and obs.query_items == []


def test_wi_m2_02_a_response_never_shown_final_records_when_the_bounded_wait_ended():
    server = PollingServer(finish_at=None)
    obs = _ask(server)
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 60 + ["genie_cancel_response"] + ["genie_poll_response"] * 30
    assert obs.settled_at is None and obs.settle_expired_at == _at(240 + 30 * 4)
    assert (obs.status, obs.error.code, obs.polls) == ("error", "timeout", 60)


def test_wi_m2_02_an_error_mid_ask_settles_without_a_cancel_and_failed_settle_polls_count():
    # Poll 5 fails and stops the repeat; settle polls 6 and 7 fail too, and 8 shows the response final.
    server = PollingServer(finish_at=None, fail_at=5, settle_at=8)
    obs = _ask(server)
    assert "genie_cancel_response" not in _tools(server)
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 8
    assert (obs.status, obs.error.code, obs.polls) == ("error", "tool_error", 5)
    assert obs.error_at == _at(20) and obs.settled_at == _at(32) and obs.settle_expired_at is None


def test_wi_m2_02_an_error_that_never_clears_expires_the_wait_after_thirty_polls():
    server = PollingServer(finish_at=None, fail_at=5)
    obs = _ask(server)
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 35
    assert obs.settled_at is None and obs.settle_expired_at == _at(20 + 30 * 4) and obs.polls == 5


def test_wi_m2_02_an_ask_with_no_response_to_poll_expires_the_wait_at_once():
    server = PollingServer(ask_error=True)
    obs = _ask(server)
    assert _tools(server) == ["genie_ask"]
    assert (obs.status, obs.error.code) == ("error", "tool_error")
    assert obs.settled_at is None and obs.settle_expired_at == obs.error_at == T0


def test_wi_m2_02_a_final_answer_needs_no_wait_even_when_a_result_fetch_fails():
    server = PollingServer(finish_at=3, fetch_error=True)
    obs = _ask(server)
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 3 + ["genie_get_query_result"]
    assert (obs.status, obs.error.code) == ("error", "tool_error")
    assert obs.completed_at == _at(12) and obs.settled_at is None and obs.settle_expired_at is None


def test_wi_m2_02_a_finished_ask_has_no_settle_fields():
    obs = _ask(PollingServer(finish_at=2))
    assert obs.status == "completed" and obs.settled_at is None and obs.settle_expired_at is None
