"""A timed-out ask is cancelled (serving/genie_one_mcp 1.1, ADR-003 amendment).

The server is targets/fake.py's PollingServer: synthetic, never a recorded run.
"""

import logging

import pytest

from genie_one_eval.targets.fake import PollingServer
from genie_one_eval.targets.genie_one_mcp import MAX_POLLS, SETTLE_POLLS, GenieOneMcpTarget, REQUEST_TIMEOUT_S

RUN, QID, REPEAT = "run-31", "q-stall", 2
LOGGER = "genie_one_eval.targets.genie_one_mcp"
VOLATILE = {"asked_at", "completed_at", "error_at", "settle_expired_at", "latency_ms"}  # wall-clock times


def _ask(server, sleeps=None):
    target = GenieOneMcpTarget(
        host="https://workspace.example.com",
        workspace_id="1234567890123456",
        token_provider=lambda refresh: "token",
        transport=server,
        sleep=(sleeps.append if sleeps is not None else (lambda s: None)),
    )
    return target.ask("A synthetic question?", identity="eval-identity", run_id=RUN, question_id=QID, repeat=REPEAT)


def _tools(server):
    return [r["body"]["params"]["name"] for r in server.requests if r["body"]["method"] == "tools/call"]


def _cancel_logs(caplog):
    return [r for r in caplog.records if r.name == LOGGER and "genie_cancel_response" in r.getMessage()]


# --- AC-28: one cancel after the 60th poll, conversation_id only ----------------


def test_wi_m2_31_sixty_unfinished_polls_send_one_cancel_after_the_last_poll(caplog):
    server = PollingServer(finish_at=None)
    sleeps = []
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        obs = _ask(server, sleeps)
    assert MAX_POLLS == 60
    # Then the settle wait's polls (serving contract 1.3), never another cancel.
    assert _tools(server) == ["genie_ask"] + ["genie_poll_response"] * 60 + ["genie_cancel_response"] + ["genie_poll_response"] * SETTLE_POLLS
    assert server.tool_calls("genie_cancel_response") == [{"conversation_id": "conv-stall"}]
    cancel = next(r for r in server.requests if r["body"].get("params", {}).get("name") == "genie_cancel_response")
    assert cancel["timeout"] == REQUEST_TIMEOUT_S  # the call timeout bounds the cancel
    assert (obs.status, obs.error.code, obs.error.retryable) == ("error", "timeout", True)
    assert obs.error.message == "No final status after 60 polls" and obs.polls == 60
    assert obs.conversation_id == "conv-stall" and obs.completed_at is None
    assert sleeps == [4.0] * (60 + SETTLE_POLLS)  # no wait before the cancel, no back-off after it
    assert _cancel_logs(caplog) == []  # a cancel that worked logs nothing


# --- AC-29: a failed cancel is logged and changes nothing -----------------------


@pytest.mark.parametrize(("reply", "code"), [
    ("http_error", "http_503"), ("is_error", "tool_error"), ("timeout", "transport"), ("unparseable", "bad_response"),
])
def test_wi_m2_31_a_failed_cancel_is_logged_and_the_repeat_is_still_a_timeout(caplog, reply, code):
    baseline = _ask(PollingServer(finish_at=None, cancel="ok"))
    server = PollingServer(finish_at=None, cancel=reply)
    sleeps = []
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        obs = _ask(server, sleeps)
    assert obs.model_dump(exclude=VOLATILE) == baseline.model_dump(exclude=VOLATILE)  # otherwise unchanged
    assert (obs.status, obs.error.code) == ("error", "timeout")
    (log,) = _cancel_logs(caplog)
    assert log.levelno == logging.WARNING
    assert log.getMessage() == f"genie_cancel_response failed (run={RUN}, question={QID}, repeat={REPEAT}): {code}"
    # Sent once: no back-off, no token refresh, no second ask.
    assert _tools(server).count("genie_cancel_response") == 1 and _tools(server).count("genie_ask") == 1
    assert len(server.requests) == 2 + 1 + 60 + 1 + SETTLE_POLLS  # initialize, initialized, ask, 60 polls, one cancel, the settle wait
    assert sleeps == [4.0] * (60 + SETTLE_POLLS)


# --- AC-30: no cancel in any other case ----------------------------------------


@pytest.mark.parametrize("status", ["completed", "failed", "incomplete"])
@pytest.mark.parametrize("finish_at", [1, 30, 60])
def test_wi_m2_31_a_final_status_before_or_at_the_limit_sends_no_cancel(status, finish_at):
    server = PollingServer(finish_at=finish_at, finish_status=status)
    obs = _ask(server)
    assert "genie_cancel_response" not in _tools(server)
    assert obs.polls == finish_at and obs.status == status


@pytest.mark.parametrize("fail_at", [1, 59, 60])
def test_wi_m2_31_an_error_before_or_at_the_limit_sends_no_cancel(fail_at):
    server = PollingServer(finish_at=None, fail_at=fail_at)
    obs = _ask(server)
    assert "genie_cancel_response" not in _tools(server)
    assert (obs.status, obs.error.code) == ("error", "tool_error") and obs.polls == fail_at
