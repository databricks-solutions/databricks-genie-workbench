"""GET /runs/{run_id}/memory (the run's memory report, read from the
memory_results rows publish writes (attribution/memory.py's memory_rows). Reported, never scored: scored is always
false, and nothing here reads or writes a score."""

from __future__ import annotations

import json

from backend.models import MemoryReport, MemoryResult
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_results import READY_STATUSES
from backend.services.genie_one_eval_settings import EvalSettings


def _ids(text) -> list[str]:
    """uc 1.53 isolation_question_ids_json: a JSON list of question IDs; [] when absent (a row from before it)."""
    if not text:
        return []
    value = json.loads(text)
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ValueError("memory_results.isolation_question_ids_json: not a list of question IDs")
    return value


def _int(value) -> int | None:
    return None if value is None else int(value)


def _bool(value) -> bool | None:
    if value is None:
        return None
    return value if isinstance(value, bool) else str(value).lower() in ("true", "1")


def _result(row: dict) -> MemoryResult:
    rate = row.get("recall_rate")
    return MemoryResult(
        persona=row["persona"], scenario_id=row["scenario_id"], isolation_ok=_bool(row.get("isolation_ok")),
        cross_role_citations=_int(row.get("cross_role_citations")),
        isolation_question_ids=_ids(row.get("isolation_question_ids_json")),
        recall_rate=None if rate is None else float(rate), recall_helped=_int(row.get("recall_helped")),
        recall_hurt=_int(row.get("recall_hurt")), recall_reason=row.get("recall_reason") or None,
        carry_over_changed=_int(row.get("carry_over_changed")),
        carry_over_cited_earlier=_int(row.get("carry_over_cited_earlier")), cleared=_bool(row.get("cleared")))


def run_memory(settings: EvalSettings, run_id: str) -> MemoryReport | None:
    """The run's memory report, or None for an unknown run. Before the run is finished, ready is false and results
    empty; a finished run with no rows (no persona or scenario ran) is ready and empty."""
    row = store.run_row(settings, run_id)
    if row is None:
        return None
    ready = row["status"] in READY_STATUSES
    results = [_result(r) for r in store.memory_result_rows(settings, run_id)] if ready else []
    return MemoryReport(run_id=run_id, status=row["status"], ready=ready, scored=False, results=results)
