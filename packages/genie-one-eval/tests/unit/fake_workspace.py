"""A fake Databricks WorkspaceClient: the SDK surface the engine uses, over the in-memory SQL engine.

Answers with real SDK response types, so the engine's SDK adapters
(StatementExecutionExecutor, WorkspaceFiles) run unchanged in tests.
"""

import io
from types import SimpleNamespace

from databricks.sdk.service.sql import (
    ColumnInfo,
    ResultData,
    ResultManifest,
    ResultSchema,
    ServiceError,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from genie_one_eval.store.fake import FakeFiles, FakeSqlEngine
from genie_one_eval.store.sql import Param, SqlError


class _StatementExecution:
    def __init__(self, engine: FakeSqlEngine):
        self.engine = engine
        self.warehouse_ids = set()

    def execute_statement(self, *, statement, warehouse_id, parameters=None, **_):
        self.warehouse_ids.add(warehouse_id)
        params = [Param(p.name, p.value, p.type) for p in parameters or []]
        try:
            r = self.engine.execute(statement, params)
        except SqlError as exc:
            return StatementResponse(
                statement_id="stmt", status=StatementStatus(state=StatementState.FAILED, error=ServiceError(message=str(exc)))
            )
        return StatementResponse(
            statement_id="stmt",
            status=StatementStatus(state=StatementState.SUCCEEDED),
            manifest=ResultManifest(
                schema=ResultSchema(columns=[ColumnInfo(name=c["name"], type_text=c.get("type_text")) for c in r.columns]),
                total_chunk_count=1 if r.rows else 0,  # a zero-row result advertises no chunk
                total_row_count=len(r.rows),  # the real API states both
                truncated=False,
            ),
            result=ResultData(data_array=r.rows),
        )


class _Files:
    def __init__(self, files: FakeFiles):
        self.store = files

    def upload(self, file_path, contents, overwrite=False):
        self.store.write_bytes(file_path, contents.read())

    def download(self, file_path):
        return SimpleNamespace(contents=io.BytesIO(self.store.read_bytes(file_path)))


class FakeWorkspaceClient:
    def __init__(self, engine: FakeSqlEngine | None = None, files: FakeFiles | None = None):
        self.engine = engine or FakeSqlEngine()
        self.fake_files = files or FakeFiles()
        self.statement_execution = _StatementExecution(self.engine)
        self.files = _Files(self.fake_files)
        self.config = SimpleNamespace(
            host="https://workspace.example.com", authenticate=lambda: {"Authorization": "Bearer fake-token"}
        )

    def get_workspace_id(self):
        return 1234567890123456
