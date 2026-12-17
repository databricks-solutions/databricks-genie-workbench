"""The signal collectors leak nothing through any logger or stream, through the real SDK
and transport, on a success and on a 403 (F-101 review r1 R1's rule, applied here before review).

The harness is test_wi_m3_08_sdk_logging.py's: a real ``WorkspaceClient`` over the real ``requests`` /
``urllib3`` / ``http.client`` stack, real sockets and DNS refused, only the socket replaced in memory,
root at DEBUG, ``http.client`` debuglevel on, every record captured at ``logging.Logger.callHandlers``
and both streams at the file descriptors. The diagnostics are off when the test starts (``diagnostics_off``):
the collectors' read must withhold the SDK's diagnostics itself. Synthetic values only.
"""

from __future__ import annotations

import http.client
import logging
import socket
from datetime import datetime, timezone

import pytest
import urllib3.connection
from databricks.sdk import WorkspaceClient

from genie_one_eval.signals import collectors as col
from genie_one_eval.store.sql import StatementExecutionExecutor

from .test_wi_m3_08_sdk_logging import FakeSocket, _texts

HOST = "dbc-synthetic-f102.cloud.databricks.com"
CANARY = "CANARY-f102-sdk"
SINCE = datetime(2026, 11, 1, tzinfo=timezone.utc)
UNTIL = datetime(2026, 11, 5, tzinfo=timezone.utc)
IN = "2026-11-02T10:00:00.000000Z"
FREE = f"{CANARY} free text: {{\"q\": 1}}"  # upstream text that matches no allow-list
ROWS = {
    "system.billing.usage": {"usage_start_time": IN, "usage_end_time": IN, "sku_name": FREE, "usage_unit": FREE,
                             "usage_quantity": FREE},
    "system.ai_gateway.usage": {"event_time": IN, "service_name": FREE, "tool_name": FREE, "json_rpc_method": FREE,
                                "source": FREE, "status_code": FREE, "latency_ms": FREE},
    "service_name = 'pages'": {"event_time": IN, "action_name": "updatePage", "page_id": FREE, "domain_id": FREE,
                               "status_code": FREE},
    "system.access.audit": {"event_time": IN, "service_name": "genieChat", "action_name": "createGenieChatResponse",
                            "conversation_id": FREE, "space_id": FREE, "channel": FREE, "rating": FREE,
                            "status_code": FREE},
}
SECRETS = (CANARY, HOST, "/api/2.0/sql/statements", "system.access.audit", "system.billing.usage")


class Server:
    def __init__(self, refused: bool):
        self.refused, self.statements = refused, []

    def answer(self, body: dict) -> tuple[int, dict]:
        statement = body.get("statement", "")
        self.statements.append(statement)
        if self.refused:
            return 403, {"error_code": "PERMISSION_DENIED",
                         "message": f"{CANARY}: user lacks SELECT on system.access.audit at {HOST}"}
        row = next(r for key, r in ROWS.items() if key in statement)  # pages is checked before audit
        names = list(row)
        return 200, {"statement_id": "s-1", "status": {"state": "SUCCEEDED"},
                     "manifest": {"schema": {"columns": [{"name": n, "type_text": "STRING"} for n in names]},
                                  "total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                                  "chunks": [{"chunk_index": 0, "row_count": 1}]},
                     "result": {"chunk_index": 0, "row_count": 1, "data_array": [[row[n] for n in names]]}}


@pytest.fixture
def executor_for(monkeypatch):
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

    def make(refused_: bool):
        servers.append(Server(refused_))
        return StatementExecutionExecutor(client, "wh-synthetic", sleep=lambda s: None), servers[-1]

    return make


@pytest.mark.parametrize("refused", [False, True], ids=["success", "403"])
def test_wi_m3_09_collectors_leak_nothing_through_the_real_sdk(diagnostics_off, executor_for, capfd, monkeypatch,
                                                               refused):
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)
    seen: list[tuple[str, list[str]]] = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):
        seen.append((record.name, _texts(record)))
        return original(self, record)

    monkeypatch.setattr(logging.Logger, "callHandlers", call_handlers)
    executor, server = executor_for(refused)
    try:
        reads = col.collect_all(executor, since=SINCE, until=UNTIL)
    finally:
        root.setLevel(before)
    out, err = capfd.readouterr()
    assert len(server.statements) == 4, "the reads never reached the transport: nothing was tested"
    assert seen, "no logger handled any record: root at DEBUG must log the transport"
    if refused:
        assert {(r.status, r.reason) for r in reads.values()} == {("not_evaluable", col.NO_ACCESS[s]) for s in reads}
    else:
        assert all(r.status == "ok" and len(r.rows) == 1 for r in reads.values())
    leaks = sorted({(name, s) for name, texts in seen for t in texts for s in SECRETS if s in t})
    assert leaks == [], f"leaked through a logger: {leaks}"
    assert [s for s in SECRETS if s in out or s in err] == [], "leaked through stdout or stderr"
    assert CANARY not in repr(reads)
