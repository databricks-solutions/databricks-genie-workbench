"""benchmark.yaml 1.16 GenerateProgress: what a generate run has decided so far, written to
generate_progress (uc 1.25) as the job goes. A write that fails is skipped, and generating never reads it, so a
saved plan generates the same items with or without it."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from datetime import datetime

from genie_one_eval.contracts.benchmark import GenerateProgress
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import GENERATE_PROGRESS, ensure_tables

EVERY_S = 10.0  # during qualify, at most one write this often


class ProgressWriter:
    """One run's progress row. ``write`` never raises: a failure counts in ``unwritten``."""

    def __init__(self, store: Store, generate_run_id: str, *, now: Callable[[], datetime],
                 clock: Callable[[], float] = time.monotonic):
        self.store, self.generate_run_id, self.now, self.clock = store, generate_run_id, now, clock
        self.unwritten = 0
        self._ensured = False
        self._last: float | None = None

    def due(self) -> bool:
        return self._last is None or self.clock() - self._last >= EVERY_S

    def write(self, *, planned: int, ready: int, set_aside: int, seconds_left: int | None = None,
              stop_reason: str | None = None) -> None:
        self._last = self.clock()  # a failed write waits its turn too
        try:
            at = self.now()
            body = GenerateProgress(schema_version=1, planned=planned, generated=ready + set_aside, ready=ready,
                                    set_aside=set_aside, seconds_left=seconds_left, stop_reason=stop_reason,
                                    updated_at=at)
            if not self._ensured:
                ensure_tables(self.store.executor, self.store.catalog, self.store.schema, (GENERATE_PROGRESS,))
                self._ensured = True
            self.store.merge(GENERATE_PROGRESS, [{
                "generate_run_id": self.generate_run_id, "updated_at": at,
                "progress_json": json.dumps(body.model_dump(mode="json"), sort_keys=True)}])
        except Exception:  # noqa: BLE001 - progress never changes the run
            self.unwritten += 1
