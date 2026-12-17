"""The engine's Delta tables and volumes: additive DDL, idempotent writes."""

from __future__ import annotations

from genie_one_eval.store.ddl import RUNTIME_TABLES, TABLES, VOLUMES, ensure_tables
from genie_one_eval.store.reader import StoreReader
from genie_one_eval.store.sql import Files, SqlExecutor, ident
from genie_one_eval.store.writer import StoreWriter


class Store(StoreWriter, StoreReader):
    def __init__(self, executor: SqlExecutor, catalog: str, schema: str = "genie_one_eval", files: Files | None = None):
        ident(catalog), ident(schema)  # refuse anything that isn't a plain name up front
        self.executor = executor
        self.catalog = catalog
        self.schema = schema
        self.files = files

    def ensure_tables(self) -> list[str]:
        return ensure_tables(self.executor, self.catalog, self.schema, RUNTIME_TABLES)


__all__ = ["Store", "TABLES", "VOLUMES", "ensure_tables"]
