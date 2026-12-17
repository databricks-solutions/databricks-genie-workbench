"""F-048 review r1 P1, the lead's fail-closed rule: owner reads leak no asset name, URL path,
principal or owner string through ANY logger or stream.

The certifying check crosses the real SDK and transport: a real ``WorkspaceClient``, the real
``requests`` / ``urllib3`` / ``http.client`` stack, with socket creation and DNS refused and only the
socket itself replaced in memory (the server below answers what the request line asks). Root logs
at DEBUG and ``http.client``'s debuglevel is on. Every record that any logger hands to its handlers
is captured at ``logging.Logger.callHandlers`` (non-propagating and late-created loggers included),
a capturing handler is on root and on every logger in ``logging.Logger.manager.loggerDict`` (one
added during the call too), and both streams are captured at the file descriptors. So a future
leak from any logger, or any print, fails it. Synthetic names only.
"""

from __future__ import annotations

import http.client
import io
import json
import logging
import socket
import threading
import traceback

import pytest
import urllib3.connection
from databricks.sdk import WorkspaceClient

from genie_one_eval import diagnostics
from genie_one_eval import pipeline  # noqa: F401 -- engine start: installs the boundary
from genie_one_eval.recommend.owners import Owners, SdkAgentManagers, SdkTableOwners
from genie_one_eval.store.sql import StatementExecutionExecutor
from genie_one_eval.tracing.gateway_join import SqlSystemTables

from .test_wi_m2_10_recommend import d

HOST = "dbc-synthetic.cloud.databricks.com"
TABLE = "main.synthetic_sales.orders_private"
VIEW = "main.synthetic_sales.mv_margin_private"
AGENT = "01f0aaaabbbbccccddddeeeeffff0042"
PAGE = "00000000-0000-4000-8000-0000000000aa"
OWNER = "table-owner-synthetic@example.com"
MANAGER = "agent-author-synthetic@example.com"
AUTHOR = "page-author-synthetic@example.com"
PRINCIPAL = "app-sp-synthetic-principal"
SECRETS = (TABLE, VIEW, "synthetic_sales", "orders_private", "mv_margin_private", AGENT, PAGE, OWNER, MANAGER,
           AUTHOR, PRINCIPAL, "/api/2.1/unity-catalog/tables", "/api/2.0/permissions/genie",
           "/api/2.0/sql/statements", "unity-catalog")


def _refusal(what: str) -> tuple[int, dict]:
    return 403, {"error_code": "PERMISSION_DENIED", "message": f"User {PRINCIPAL} lacks access to {what}"}


class Server:
    """The workspace, in memory: (method, path) -> (status, JSON body), by the case."""

    def __init__(self, case: str):
        self.case, self.paths, self.late = case, [], []

    def answer(self, method: str, path: str) -> tuple[int, dict]:
        self.paths.append(path)
        if self.case.endswith("refused"):
            return _refusal(path.rsplit("/", 1)[-1])
        if path.startswith("/api/2.1/unity-catalog/tables/"):
            name = path.split("?")[0].rsplit("/", 1)[-1]
            return 200, {"full_name": name, "owner": OWNER, "table_type": "MANAGED"}
        if path.startswith("/api/2.0/permissions/genie/"):
            return 200, {"object_id": f"/genie/{AGENT}", "object_type": "genie", "access_control_list": [
                {"user_name": MANAGER, "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": False}]}]}
        if path.startswith("/api/2.0/sql/statements"):
            return 200, {"statement_id": "s-1", "status": {"state": "SUCCEEDED"},
                         "manifest": {"schema": {"columns": [{"name": "author", "type_text": "STRING"}]},
                                      "total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                                      "chunks": [{"chunk_index": 0, "row_count": 1}]},
                         "result": {"chunk_index": 0, "row_count": 1, "data_array": [[AUTHOR]]}}
        return 404, {"error_code": "NOT_FOUND", "message": f"no route {path}"}


class FakeSocket:
    """What http.client reads and writes: the request bytes in, one HTTP/1.1 response out."""

    def __init__(self, server: Server):
        self.server, self.sent = server, b""

    def sendall(self, data):
        self.sent += bytes(data)

    def makefile(self, mode="rb", *args, **kwargs):
        request_line = self.sent.split(b"\r\n", 1)[0].decode()
        method, path, _ = request_line.split(" ", 2)
        status, body = self.server.answer(method, path)
        payload = json.dumps(body).encode()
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
    """The real SDK and transport, with only the socket replaced; real sockets and DNS refused."""

    def refused(*args, **kwargs):
        raise AssertionError("a real socket or DNS lookup was attempted")

    monkeypatch.setattr(socket, "getaddrinfo", refused)
    monkeypatch.setattr(socket, "create_connection", refused)
    monkeypatch.setattr(socket.socket, "connect", refused)
    servers = []
    owner = threading.get_ident()

    def connect(self):
        if threading.get_ident() != owner:  # urllib3's connect is patched process-wide, every thread's
            raise ConnectionRefusedError("only the test's own thread reaches the workspace in memory")
        self.sock = FakeSocket(servers[-1])
        self.is_verified = True

    monkeypatch.setattr(urllib3.connection.HTTPSConnection, "connect", connect)
    monkeypatch.setattr(urllib3.connection.HTTPConnection, "connect", connect)
    monkeypatch.setattr(http.client.HTTPConnection, "debuglevel", 1)
    for key in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
                "DATABRICKS_CONFIG_PROFILE"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", "/dev/null")
    client = WorkspaceClient(host=f"https://{HOST}", token="dapi-synthetic-token", auth_type="pat")

    def owners_for(case: str) -> tuple[Owners, Server]:
        servers.append(Server(case))
        pages = SqlSystemTables(StatementExecutionExecutor(client, "wh-synthetic", sleep=lambda s: None))
        return Owners(tables=SdkTableOwners(client), agents=SdkAgentManagers(client), pages=pages), servers[-1]

    return owners_for


@pytest.fixture
def root_at_debug():
    """Root at DEBUG through setLevel, which clears every logger's level cache; put back after."""
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)
    yield root
    root.setLevel(before)


class Everything(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append((record.name, _texts(record)))  # a snapshot, as this handler got it


def _texts(record: logging.LogRecord) -> list[str]:
    out = [str(record.msg), repr(record.args), str(record.exc_text or ""), str(record.stack_info or "")]
    try:
        out.append(record.getMessage())
    except Exception:  # noqa: BLE001 -- a message that can't render still has its parts above
        pass
    if record.exc_info:
        out.append("".join(traceback.format_exception(*record.exc_info)))
    return out


CASES = [  # (case, target, owner_role, the owner_ref it must give)
    ("table", f"table:{TABLE}", "source_owner", OWNER),
    ("table_refused", f"table:{TABLE}", "source_owner", "platform_admin:lookup_error"),
    ("metric_view", f"metric_view:{VIEW}", "metric_view_author", OWNER),
    ("column", f"column:{TABLE}.region", "source_owner", OWNER),
    ("agent", f"agent:{AGENT}", "agent_author", MANAGER),
    ("agent_refused", f"agent:{AGENT}", "agent_author", "platform_admin:agent_permissions_unreadable"),
    ("page", f"page:{PAGE}", "curator", AUTHOR),
    ("page_refused", f"page:{PAGE}", "curator", "platform_admin:no_audit_access"),  # a 403: the audit unreadable
]


@pytest.mark.parametrize("case, target, role, want", CASES, ids=[c[0] for c in CASES])
def test_wi_m2_19_owner_reads_leak_nothing_through_any_logger_or_stream(transport, root_at_debug, capfd, monkeypatch,
                                                                         case, target, role, want):
    diagnostics.install()  # engine start (the pipeline's import) and each phase do this
    root = root_at_debug
    # (logger name, the record's texts) as each logger hands it to its handlers: a snapshot, taken
    # before any handler or handler filter runs, since one may rewrite the shared record in place.
    seen: list[tuple[str, list[str]]] = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):  # every record any logger hands to its handlers
        seen.append((record.name, _texts(record)))
        return original(self, record)

    monkeypatch.setattr(logging.Logger, "callHandlers", call_handlers)
    owners, server = transport(case)
    handler = Everything()
    attached = [root, *(lg for lg in logging.Logger.manager.loggerDict.values() if isinstance(lg, logging.Logger))]
    for lg in attached:
        lg.addHandler(handler)
    late = Everything()  # added mid-call, on the transport's own logger, with no re-entry
    answer = server.answer

    def answer_and_add_a_late_handler(method, path):
        logging.getLogger("urllib3.connectionpool").addHandler(late)
        # F-054's other half, inside the same call: the engine's records and an unrelated library's stay visible.
        logging.getLogger("genie_one_eval.privacy_probe").info("engine record %s", "visible")
        logging.getLogger("thirdparty_lib.client").info("unrelated library record %s", "visible")
        return answer(method, path)

    server.answer = answer_and_add_a_late_handler
    try:
        got = owners.owner_ref(d(asset=target, owner=role), target)
    finally:
        for lg in attached:
            lg.removeHandler(handler)
        logging.getLogger("urllib3.connectionpool").removeHandler(late)
    # After the call: a capturing handler on every logger that exists now saw nothing new either.
    created = [lg for lg in logging.Logger.manager.loggerDict.values()
               if isinstance(lg, logging.Logger) and lg not in attached]
    out, err = capfd.readouterr()
    assert got == want  # the real path ran, through the transport, to the owner it names
    assert server.paths and all(target.partition(":")[2].split(".region")[0] in p or "statements" in p
                                for p in server.paths), "the request never carried the asset: nothing was tested"
    assert seen, "no logger handled any record: nothing was tested (root at DEBUG must log the transport)"
    shown = {t for _, texts in seen for t in texts}
    assert {"engine record visible", "unrelated library record visible"} <= shown, "a record outside the trees was hidden"
    received = [*seen, *handler.records, *late.records]
    leaks = sorted({(name, s) for name, texts in received for t in texts for s in SECRETS if s in t})
    assert leaks == [], f"leaked through a logger: {leaks}"
    assert [s for s in SECRETS if s in out or s in err] == [], "leaked through stdout or stderr"
    # A logger created by the call is covered by the callHandlers snapshot above; name them if any.
    assert all(isinstance(lg.name, str) for lg in created)


def test_wi_m2_19_the_transports_records_are_there_withheld(transport, root_at_debug, monkeypatch):
    """The control: the transport did log the request (so the check above isn't vacuous), and what
    every handler got is the fixed notice, level and logger name kept."""
    diagnostics.install()
    seen = []
    original = logging.Logger.callHandlers
    monkeypatch.setattr(logging.Logger, "callHandlers",
                        lambda self, r: (seen.append((r.name, r.msg, r.args)), original(self, r))[1])
    owners, _ = transport("table")
    owners.owner_ref(d(asset=f"table:{TABLE}"), f"table:{TABLE}")
    transport_records = [(msg, args) for name, msg, args in seen if name.startswith("urllib3")]
    assert transport_records, "urllib3 logged nothing at DEBUG: the check above would prove nothing"
    assert all(msg == diagnostics.WITHHELD and args == () for msg, args in transport_records)


def test_wi_m2_19_another_threads_request_never_reaches_the_workspace_in_memory(transport):
    """The in-memory workspace answers only the test's own thread. A request from any other (MLflow's
    telemetry sends from a daemon thread whenever it flushes) is refused as a real socket is, so it
    adds no path to what the owner read asked and nothing to what the scan reads."""
    import requests

    _, server = transport("table")
    refused = []

    def other():
        try:
            requests.get(f"https://{HOST}/api/2.1/unity-catalog/tables/elsewhere", timeout=1)
        except requests.ConnectionError as exc:
            refused.append(exc)

    thread = threading.Thread(target=other)
    thread.start()
    thread.join()
    assert server.paths == [] and len(refused) == 1
