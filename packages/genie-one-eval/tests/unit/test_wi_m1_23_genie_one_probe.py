"""The read-only Genie One probe in prepare, recorded on the run (ADR-035,
serving/genie_one_mcp.yaml@1, uc/genie_one_eval.yaml@1.4 runs.config_json)."""

import json

import pytest

from genie_one_eval import run_eval
from genie_one_eval.pipeline import PreflightError, run_phase
from genie_one_eval.targets.genie_one_mcp import GENIE_ONE_TOOLS, GenieOneMcpTarget, HttpResponse, TransportError

from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace


class FakeMcpServer:
    """Answers initialize and tools/list; records every JSON-RPC method it's sent."""

    def __init__(self, *, status=200, tools=GENIE_ONE_TOOLS, timeout_on=None):
        self.status, self.tools, self.timeout_on = status, list(tools), timeout_on
        self.methods: list[str] = []

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        self.methods.append(msg["method"] if "method" in msg else "?")
        if msg["method"] == self.timeout_on:
            raise TransportError("timed out")
        if self.status != 200:
            return HttpResponse(self.status, {}, "Forbidden")
        if "id" not in msg:
            return HttpResponse(202, {}, "")
        if msg["method"] == "initialize":
            result = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "genie_chat"}}
        elif msg["method"] == "tools/list":
            result = {"tools": [{"name": t, "description": "", "inputSchema": {}} for t in self.tools]}
        else:
            return HttpResponse(500, {}, f"unexpected {msg['method']}")
        return HttpResponse(200, {"content-type": "application/json"}, json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}))


def _target(server):
    from genie_one_eval.targets.fake import FakeGenieOneApi

    return GenieOneMcpTarget(host="ws.example.com", workspace_id="1", token_provider=lambda refresh: "token",
                             transport=server, sleep=lambda s: None, history=FakeGenieOneApi([]))


def _preflight(s):
    return json.loads(s.store.get_run(RUN_1)["config_json"])["preflight"]["genie_one_mcp"]


# --- AC-WI-M1-23.1 -------------------------------------------------------------------------------


ASKING = {"probed_by": "asking_run"}  # The probe is the asking group's; prepare records it as not yet probed


def test_wi_m1_23_prepare_never_probes_and_the_asking_run_records_ok_from_initialize_and_tools_list():
    server = FakeMcpServer()
    s = _start(_workspace())
    s.target = _target(server)
    run_phase("prepare", RUN_1, _config(), s)
    assert server.methods == []  # prepare never reaches Genie One, as the app or anyone
    assert _preflight(s) == {"status": "unknown", "http_status": None, "tools": [], **ASKING}
    run_phase("ask", RUN_1, _config(), s)  # the asking run's own probe, as the group
    assert _preflight(s) == {"status": "ok", "http_status": 200, "tools": list(GENIE_ONE_TOOLS), **ASKING}
    assert server.methods[:3] == ["initialize", "notifications/initialized", "tools/list"]
    assert s.store.get_run(RUN_1)["error"] is None


# --- AC-WI-M1-23.2 -------------------------------------------------------------------------------


@pytest.mark.parametrize("server, http", [
    (FakeMcpServer(status=403), 403),
    (FakeMcpServer(status=401), 401),  # after the one token refresh
    (FakeMcpServer(tools=("genie_ask", "genie_poll_response", "genie_cancel_response")), 200),
])
def test_wi_m1_23_missing_access_or_a_missing_tool_stops_the_asking_run_before_any_ask(server, http):
    w = _workspace()
    with pytest.raises(PreflightError, match="genie_one_mcp missing"):
        run_eval(_config(), workspace_client=w, target=_target(server), run_id=RUN_1)
    (run,) = w.engine.table("runs").rows
    assert (run["status"], run["phase"]) == ("failed", "ask")
    assert run["error"].startswith("ask: asking run ") and run["error"].endswith("genie_one_mcp missing (http %d)" % http)
    pre = json.loads(run["config_json"])["preflight"]["genie_one_mcp"]
    assert (pre["status"], pre["http_status"]) == ("missing", http)
    assert "tools/call" not in server.methods
    assert w.engine.table("observations").rows == []


def test_wi_m1_23_a_timeout_records_unknown_and_the_asking_run_goes_on():
    server = FakeMcpServer(timeout_on="tools/list")
    s = _start(_workspace())
    s.target = _target(server)
    run_phase("prepare", RUN_1, _config(), s)
    run_phase("ask", RUN_1, _config(), s)
    assert _preflight(s) == {"status": "unknown", "http_status": None, "tools": [], **ASKING}
    assert s.store.get_run(RUN_1)["error"] is None


def test_wi_m1_23_a_first_run_probes_in_its_asking_runs_and_a_resume_still_accepts_the_config():
    w = _workspace()
    from genie_one_eval.targets.fake import FakeGenieOneTarget

    from .test_wi_m1_08_job_phases import _target as fixtures_target

    target = fixtures_target()
    run_eval(_config(), workspace_client=w, target=target, run_id=RUN_1)
    assert isinstance(target, FakeGenieOneTarget) and target.probes >= 1  # every asking task probes, as the group
    run_eval(_config(), workspace_client=w, target=target, run_id=RUN_1)  # preflight isn't a config change
    assert w.engine.table("runs").rows[0]["status"] == "succeeded"
