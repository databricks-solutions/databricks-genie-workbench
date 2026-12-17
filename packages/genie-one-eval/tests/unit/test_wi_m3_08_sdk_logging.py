"""WI-M3-08 review r1 R1: the tool-call reads leak nothing through any logger or stream, through the
real SDK and transport, on a success and on a 403.

As F-048's certifying check (test_wi_m2_19_owner_privacy.py): a real ``WorkspaceClient`` and the real
``requests`` / ``urllib3`` / ``http.client`` stack, real sockets and DNS refused, only the socket replaced
in memory. Root logs at DEBUG and ``http.client``'s debuglevel is on. Every record any logger hands to
its handlers is captured at ``logging.Logger.callHandlers``, and both streams at the file descriptors.
The diagnostics are off when the test starts (``diagnostics_off``; importing ``pipeline`` installs them), so the
containment must come from the read itself (``SqlSystemTables`` installs the boundary). Synthetic values only.
"""

from __future__ import annotations

import http.client
import io
import json
import logging
import socket
import traceback
from datetime import datetime, timedelta, timezone

import pytest
import urllib3.connection
from databricks.sdk import WorkspaceClient

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.store.sql import StatementExecutionExecutor
from genie_one_eval.targets.genie_one_mcp import user_agent
from genie_one_eval.tracing.gateway_join import SERVICE_NAME, SqlSystemTables, fill_gateway

HOST = "dbc-synthetic-f101.cloud.databricks.com"
CANARY = "CANARY-f101-r1"
RUN = "00000000-0000-4000-8000-000000000b01"
EVAL = "00000000-0000-4000-8000-0000000000e1"
CONV = "000000000000000000000000000000c1"
T0 = datetime(2026, 11, 5, 12, 0, tzinfo=timezone.utc)
SECRETS = (CANARY, HOST, "/api/2.0/sql/statements", "mcpToolInvocation", "invocation_metadata", "system.ai.slack")


def _iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _obs():
    return Observation(run_id=RUN, question_id="q1", repeat=1, identity=EVAL, conversation_id=CONV, status="completed",
                       asked_at=T0, completed_at=T0 + timedelta(seconds=40), polls=1, final_answer="**42**")


UA = user_agent(RUN, "q1", 1)
ROWS = {  # what each statement answers on a success: synthetic, a canary in every free-text column
    "mcpToolInvocation": [{"event_time": _iso(T0 + timedelta(seconds=11)), "user_agent": UA, "conversation_id": CONV,
                           "mcp_server_name": "system.ai.slack", "tool_name": "slack_read_thread",
                           "status": f"{CANARY} status"}],
    "invocation_metadata.source": [{"event_time": _iso(T0 + timedelta(seconds=10)), "requester": EVAL,
                                    "service_name": "system.ai.slack", "status_code": "200", "latency_ms": "120",
                                    "tool_name": "slack_read_thread"}],
    "createGenieChatResponse": [{"event_time": _iso(T0 + timedelta(seconds=2)), "service_name": "genieChat",
                                 # F-030's audit turn is stored as read (gateway.audit_turn): no canary here
                                 "action_name": "createGenieChatResponse", "request_id": "req-1",
                                 "user_agent": UA, "conversation_id": CONV, "source": "slack", "status_code": "200",
                                 "run_as": None}],
    "service_name = :service_name": [{"request_id": "r-1", "event_time": _iso(T0 + timedelta(seconds=1)),
                                      "requester": EVAL, "service_name": SERVICE_NAME, "user_agent": UA,
                                      "status_code": "200", "latency_ms": "90", "tool_name": "genie_ask",
                                      "json_rpc_method": "tools/call"}],
}


class Server:
    def __init__(self, refused: bool):
        self.refused, self.statements = refused, []

    def answer(self, body: dict) -> tuple[int, dict]:
        statement = body.get("statement", "")
        self.statements.append(statement)
        if self.refused:
            return 403, {"error_code": "PERMISSION_DENIED",
                         "message": f"{CANARY}: user {EVAL} lacks SELECT on system.access.audit at {HOST}"}
        rows = next((r for key, r in ROWS.items() if key in statement), [])
        names = list(rows[0]) if rows else ["event_time"]
        return 200, {"statement_id": "s-1", "status": {"state": "SUCCEEDED"},
                     "manifest": {"schema": {"columns": [{"name": n, "type_text": "STRING"} for n in names]},
                                  "total_row_count": len(rows), "total_chunk_count": 1 if rows else 0,
                                  "truncated": False, "chunks": [{"chunk_index": 0, "row_count": len(rows)}] if rows else []},
                     "result": {"chunk_index": 0, "row_count": len(rows),
                                "data_array": [[r[n] for n in names] for r in rows]} if rows else {}}


class FakeSocket:
    """The request bytes in (line, headers, JSON body), one HTTP/1.1 response out."""

    def __init__(self, server: Server):
        self.server, self.sent = server, b""

    def sendall(self, data):
        self.sent += bytes(data)

    def makefile(self, mode="rb", *args, **kwargs):
        body = self.sent.split(b"\r\n\r\n", 1)[1] if b"\r\n\r\n" in self.sent else b""
        status, answer = self.server.answer(json.loads(body or b"{}"))
        payload = json.dumps(answer).encode()
        head = (f"HTTP/1.1 {status} {http.client.responses.get(status, 'X')}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n").encode()
        return io.BytesIO(head + payload)

    def settimeout(self, value):
        pass

    def setsockopt(self, *args):
        pass

    def close(self):
        pass


@pytest.fixture
def transport(monkeypatch):
    def refused(*args, **kwargs):
        raise AssertionError("a real socket or DNS lookup was attempted")

    monkeypatch.setattr(socket, "getaddrinfo", refused)
    monkeypatch.setattr(socket, "create_connection", refused)
    monkeypatch.setattr(socket.socket, "connect", refused)
    servers = []

    def connect(self):
        self.sock = FakeSocket(servers[-1])
        self.is_verified = True

    monkeypatch.setattr(urllib3.connection.HTTPSConnection, "connect", connect)
    monkeypatch.setattr(urllib3.connection.HTTPConnection, "connect", connect)
    monkeypatch.setattr(http.client.HTTPConnection, "debuglevel", 1)
    for key in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
                "DATABRICKS_CONFIG_PROFILE"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", "/dev/null")
    client = WorkspaceClient(host=f"https://{HOST}", token="synthetic-token", auth_type="pat")

    def tables_for(refused_: bool):
        servers.append(Server(refused_))
        return SqlSystemTables(StatementExecutionExecutor(client, "wh-synthetic", sleep=lambda s: None)), servers[-1]

    return tables_for


def _texts(record: logging.LogRecord) -> list[str]:
    out = [str(record.msg), repr(record.args), str(record.exc_text or ""), str(record.stack_info or "")]
    try:
        out.append(record.getMessage())
    except Exception:  # noqa: BLE001 -- a message that can't render still has its parts above
        pass
    if record.exc_info:
        out.append("".join(traceback.format_exception(*record.exc_info)))
    return out


@pytest.mark.parametrize("refused", [False, True], ids=["success", "403"])
def test_wi_m3_08_tool_reads_leak_nothing_through_the_real_sdk(diagnostics_off, transport, capfd, monkeypatch, refused):
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)  # clears every logger's level cache
    seen: list[tuple[str, list[str]]] = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):  # every record any logger hands to its handlers, before any filter runs
        seen.append((record.name, _texts(record)))
        return original(self, record)

    monkeypatch.setattr(logging.Logger, "callHandlers", call_handlers)
    tables, server = transport(refused)
    try:
        (out,) = fill_gateway([_obs()], tables, eval_identity=EVAL)
    finally:
        root.setLevel(before)
    o, e = capfd.readouterr()
    assert len(server.statements) >= 4, "the reads never reached the transport: nothing was tested"
    assert seen, "no logger handled any record: root at DEBUG must log the transport"
    if refused:
        assert out.genie_one_tool_calls is None and out.gateway.join_status == "not_evaluable"
    else:
        assert [(c.tool, c.source, c.status) for c in out.genie_one_tool_calls] == [
            ("slack_read_thread", "gateway", "ok")]
    leaks = sorted({(name, s) for name, texts in seen for t in texts for s in SECRETS if s in t})
    assert leaks == [], f"leaked through a logger: {leaks}"
    assert [s for s in SECRETS if s in o or s in e] == [], "leaked through stdout or stderr"
    assert CANARY not in out.to_json()
