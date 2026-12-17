"""W40 (found on dev): a succeeded group run's detail dropped its asking runs. The run row's read didn't select config_json, so
the detail's asking_runs came back empty. The reader also has to take the record's forms: an integer asking_run_id and an
offset submitted_at. Synthetic rows shaped like the dev record, with synthetic IDs only."""

from __future__ import annotations

import json
from datetime import datetime

from backend.models import AskingRun
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_grants import EvalSettings

SETTINGS = EvalSettings(enabled=True, group="", catalog="cat", schema="sch", job_id=None, warehouse_id=None)
RUN_ID = "11111111-2222-3333-4444-555555555555"


def _config(asking_run_id=987654321) -> str:
    """config_json shaped like the dev run: asking_runs with an integer ID and a +00:00 time."""
    return json.dumps({
        "schema_version": 1,
        "question_set_ref": "cat.sch.benchmark_synthetic_scope__b3",
        "asking_groups": [{"group_name": "Synthetic Analysts", "group_id": "grp-1", "source": "chosen"}],
        "asking_runs": [{
            "asking_run_id": asking_run_id,
            "error": None,
            "group_id": "grp-1",
            "group_name": "Synthetic Analysts",
            "history": {"deleted": 0, "failed": 0, "reason": None, "status": "cleared"},
            "run_page_url": "https://workspace.example/jobs/1/runs/2",
            "status": "succeeded",
            "submitted_at": "2026-12-07T10:00:00+00:00",
        }],
    })


def _row(config: str | None = None) -> dict:
    """The run row as run_row returns it: the summary columns with config_json, and no scope columns on a
    run whose prepare recorded none."""
    return {"run_id": RUN_ID, "status": "succeeded", "question_set_ref": "cat.sch.benchmark_synthetic_scope__b3",
            "config_json": _config() if config is None else config, "scope_id": None, "scope_version": None,
            "benchmark_version": None}


def test_the_detail_reads_the_asking_runs_from_the_run_row():
    out = results._asking_runs(_row())
    assert [r["group_name"] for r in out] == ["Synthetic Analysts"]
    assert out[0]["status"] == "succeeded"
    assert out[0]["history"] == {"status": "cleared", "reason": None, "deleted": 0, "failed": 0}


def test_an_integer_asking_run_id_is_the_contracts_string():
    out = results._asking_runs(_row())
    assert out[0]["asking_run_id"] == "987654321"
    assert AskingRun(**out[0]).asking_run_id == "987654321"


def test_an_offset_submitted_at_parses_into_the_model():
    out = results._asking_runs(_row())
    assert out[0]["submitted_at"] == datetime.fromisoformat("2026-12-07T10:00:00+00:00")
    assert AskingRun(**out[0]).submitted_at == datetime.fromisoformat("2026-12-07T10:00:00+00:00")


def test_a_zulu_or_unparseable_time_and_a_bool_id_never_break_the_model():
    config = json.dumps({"asking_runs": [
        {"group_name": "A", "asking_run_id": "r-1", "submitted_at": "2026-12-07T10:00:00Z", "status": "succeeded"},
        {"group_name": "B", "asking_run_id": True, "submitted_at": "yesterday", "status": "succeeded"},
    ]})
    out = results._asking_runs({"config_json": config})
    assert [AskingRun(**r).asking_run_id for r in out] == ["r-1", None]
    assert out[0]["submitted_at"] is not None and out[1]["submitted_at"] is None


def test_the_run_row_read_selects_config_json_so_the_asking_runs_are_not_empty(monkeypatch):
    seen: list[str] = []

    def fake_rows(settings, sql, params=None):
        seen.append(sql)
        return [_row()]

    monkeypatch.setattr(store, "_rows_or_empty", fake_rows)
    row = store.get_run(SETTINGS, RUN_ID)
    assert row is not None and "config_json" in row
    assert [r["group_name"] for r in results._asking_runs(row)] == ["Synthetic Analysts"]
    assert any("config_json" in sql for sql in seen)


def test_a_run_without_config_has_no_asking_runs():
    assert results._asking_runs({"config_json": None}) == []
    assert results._asking_runs({}) == []
