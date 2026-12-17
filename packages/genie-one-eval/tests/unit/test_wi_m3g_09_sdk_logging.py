"""The store's reads leak nothing through any logger or stream, through the real SDK and
transport, on a success and on a 403 (the read-level boundary of F-101 review r1 R1).

The harness is test_wi_m3_08_sdk_logging.py's: a real ``WorkspaceClient`` over the real transport, sockets and
DNS refused, only the socket in memory, root at DEBUG, ``http.client`` debuglevel on, every record captured at
``callHandlers`` and both streams. The success case is a re-run of a stored version: the statement API answers
the version's rows (a canary in the question text), the dataset already holds the same records, and the store
writes nothing. The diagnostics are off when the test starts (``diagnostics_off``). Synthetic values only.
"""

from __future__ import annotations

import http.client
import logging
import socket
from datetime import datetime, timezone

import mlflow.genai
import pytest
import urllib3.connection
from databricks.sdk import WorkspaceClient

from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.generate import store as gs
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import BENCHMARK_ITEMS
from genie_one_eval.store.sql import StatementExecutionExecutor
from genie_one_eval.store.writer import to_param_value

from .test_wi_m3_08_sdk_logging import FakeSocket, _texts
from .test_wi_m3g_09_store import CAT, EXP, SCH, SCOPE, SEED, FakeDataset, FakeMlflow, _item

HOST = "dbc-synthetic-f085.cloud.databricks.com"
CANARY = "CANARY-f085-store"
SECRETS = (CANARY, HOST, "/api/2.0/sql/statements", "benchmark_items")
ITEM = BenchmarkItem.model_validate(_item(1, question=f"{CANARY}: what was net revenue?"))
STORED = ITEM.model_copy(update={"holdout": gs.held_out(ITEM.item_id, SEED, gs.HOLDOUT_SHARE)})
ROW = gs.item_row(STORED, version=1, holdout=STORED.holdout, created_at=datetime(2026, 11, 5, tzinfo=timezone.utc))


class Server:
    def __init__(self, refused: bool):
        self.refused, self.statements = refused, []

    def answer(self, body: dict) -> tuple[int, dict]:
        self.statements.append(body.get("statement", ""))
        if self.refused:
            return 403, {"error_code": "PERMISSION_DENIED",
                         "message": f"{CANARY}: user lacks SELECT on {CAT}.{SCH}.benchmark_items at {HOST}"}
        names = [c.name for c in BENCHMARK_ITEMS.columns]
        return 200, {"statement_id": "s-1", "status": {"state": "SUCCEEDED"},
                     "manifest": {"schema": {"columns": [{"name": n, "type_text": "STRING"} for n in names]},
                                  "total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                                  "chunks": [{"chunk_index": 0, "row_count": 1}]},
                     "result": {"chunk_index": 0, "row_count": 1,
                                "data_array": [[to_param_value(ROW[n]) for n in names]]}}


@pytest.fixture
def store_for(monkeypatch):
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
    mlf = FakeMlflow()
    monkeypatch.setattr(mlflow.genai, "get_dataset", mlf.get_dataset)
    monkeypatch.setattr(mlflow.genai, "create_dataset", mlf.create_dataset)
    name = mlflow_uc.benchmark_ref(CAT, SCH, SCOPE, 1)
    mlf.datasets[name] = FakeDataset(name, mlf)
    mlf.datasets[name].rows = [gs.dataset_record(STORED)]

    def make(refused_: bool):
        servers.append(Server(refused_))
        return Store(StatementExecutionExecutor(client, "wh-synthetic", sleep=lambda s: None), CAT, SCH), servers[-1], mlf

    return make


@pytest.mark.parametrize("refused", [False, True], ids=["success", "403"])
def test_wi_m3g_09_store_leaks_nothing_through_the_real_sdk(diagnostics_off, store_for, capfd, monkeypatch, refused):
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)
    seen: list[tuple[str, list[str]]] = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):
        seen.append((record.name, _texts(record)))
        return original(self, record)

    monkeypatch.setattr(logging.Logger, "callHandlers", call_handlers)
    store, server, mlf = store_for(refused)
    error = None
    try:
        out = gs.store_version(store, catalog=CAT, schema=SCH, experiment_id=EXP, scope_id=SCOPE, scope_version=3,
                               version=1, fresh=[ITEM], retire={}, rejected=frozenset(), target=10, seed=SEED)
    except gs.StoreError as exc:
        error, out = exc, None
    finally:
        root.setLevel(before)
    o, e = capfd.readouterr()
    assert server.statements, "the store never reached the transport: nothing was tested"
    assert seen, "no logger handled any record: root at DEBUG must log the transport"
    if refused:
        assert str(error) == "benchmark_items: read failed"
    else:
        assert error is None and (out.wrote_rows, out.wrote_dataset) == (False, False)  # a re-run: nothing written
        assert all(s.startswith("SELECT ") for s in server.statements)
    leaks = sorted({(name, s) for name, texts in seen for t in texts for s in SECRETS if s in t})
    assert leaks == [], f"leaked through a logger: {leaks}"
    assert [s for s in SECRETS if s in o or s in e] == [], "leaked through stdout or stderr"
