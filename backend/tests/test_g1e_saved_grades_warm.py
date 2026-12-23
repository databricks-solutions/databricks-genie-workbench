"""A run's first view after a restart doesn't wait on MLflow for its benchmark's saved grades.

- The saved grades and the items read a version's records once between them (benchmarks._records_named).
- The app reads ahead the saved grades of the authored benchmark versions recent runs pinned, in the background at
  startup (benchmarks.warm_saved_grades_at_startup), and never fails startup for it.

Fakes only."""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_cache as read_cache

A1 = "c.s.benchmark_finance_checks__b1"
A2 = "c.s.benchmark_sales__b3"
QUESTION_SET = "c.s.question_set_orders"
SETTINGS = SimpleNamespace(catalog="c", schema="s", enabled=True, configured=True, experiment_folder="/Users/sp/g1e")


@pytest.fixture(autouse=True)
def _fresh():
    benchmarks.clear_saved_grades_cache()
    read_cache.clear_all()
    yield
    benchmarks.clear_saved_grades_cache()
    read_cache.clear_all()


@pytest.fixture
def reads(monkeypatch):
    """Each MLflow read of a version's records, by dataset name; every authored key has a benchmarks row."""
    sent: list[str] = []
    monkeypatch.setattr(benchmarks, "valid_key", lambda key: True)
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: {"benchmark_id": key})
    monkeypatch.setattr(benchmarks, "dataset_name", lambda settings, key, version: f"c.s.benchmark_{key}__b{version}")
    monkeypatch.setattr(benchmarks.mlflow_uc, "benchmark_records",
                        lambda name, timings=None: sent.append(name) or [{"question_id": "q-1"}])
    monkeypatch.setattr(benchmarks.mlflow_uc, "saved_grade_of", lambda record: ("right", "42"))
    monkeypatch.setattr(benchmarks.mlflow_uc, "record_fields", lambda record: record)
    return sent


def _runs(monkeypatch, refs):
    monkeypatch.setattr(benchmarks.store, "list_runs",
                        lambda settings, limit: [{"run_id": f"r{i}", "question_set_ref": r} for i, r in enumerate(refs)])


# --- one read of a version for the items and the saved grades ----------------------------------------------------------

def test_the_items_read_then_the_saved_grades_read_the_version_once(reads):
    assert benchmarks.version_records(SETTINGS, "finance_checks", 1) == [{"question_id": "q-1"}]
    assert benchmarks.saved_grades(SETTINGS, A1) == {"q-1": ("right", "42")}
    assert reads == [A1]


def test_the_saved_grades_read_then_the_items_read_the_version_once(reads):
    benchmarks.saved_grades(SETTINGS, A1)
    assert benchmarks.version_records(SETTINGS, "finance_checks", 1) == [{"question_id": "q-1"}]
    assert reads == [A1]


def test_a_failed_saved_grades_read_keeps_nothing_and_is_read_again(reads, monkeypatch):
    def fails(name, timings=None):
        reads.append(name)
        raise RuntimeError("upstream")

    monkeypatch.setattr(benchmarks.mlflow_uc, "benchmark_records", fails)
    with pytest.raises(benchmarks.BenchmarkUpstream):
        benchmarks.saved_grades(SETTINGS, A1)
    monkeypatch.setattr(benchmarks.mlflow_uc, "benchmark_records",
                        lambda name, timings=None: reads.append(name) or [{"question_id": "q-1"}])
    assert benchmarks.saved_grades(SETTINGS, A1) == {"q-1": ("right", "42")}
    assert reads == [A1, A1]


# --- reading ahead ------------------------------------------------------------------------------------------------------

def test_reading_ahead_reads_each_authored_version_once_and_nothing_else(reads, monkeypatch):
    _runs(monkeypatch, [A1, QUESTION_SET, A1, A2, "", None])
    assert benchmarks.warm_saved_grades(SETTINGS) == 2
    assert reads == [A1, A2]
    benchmarks.saved_grades(SETTINGS, A1)  # a run's first view after it
    benchmarks.saved_grades(SETTINGS, A2)
    assert reads == [A1, A2]


def test_reading_ahead_is_bounded(reads, monkeypatch):
    refs = [f"c.s.benchmark_set_{i}__b1" for i in range(benchmarks.WARM_REFS_MAX + 3)]
    _runs(monkeypatch, refs)
    assert benchmarks.warm_saved_grades(SETTINGS) == benchmarks.WARM_REFS_MAX
    assert reads == refs[:benchmarks.WARM_REFS_MAX]  # the newest runs' versions first


def test_a_version_that_fails_is_skipped_and_the_rest_are_read(reads, monkeypatch, caplog):
    def some_fail(name, timings=None):
        reads.append(name)
        if name == A1:
            raise RuntimeError("private upstream text")
        return [{"question_id": "q-1"}]

    monkeypatch.setattr(benchmarks.mlflow_uc, "benchmark_records", some_fail)
    _runs(monkeypatch, [A1, A2])
    with caplog.at_level(logging.WARNING):
        assert benchmarks.warm_saved_grades(SETTINGS) == 1
    assert reads == [A1, A2]
    assert "BenchmarkUpstream" in caplog.text and "private upstream text" not in caplog.text


@pytest.mark.parametrize("change", [{"enabled": False}, {"configured": False}, {"experiment_folder": ""}])
async def test_reading_ahead_at_startup_is_skipped_when_eval_cant_read(reads, monkeypatch, change):
    _runs(monkeypatch, [A1])
    await benchmarks.warm_saved_grades_at_startup(SimpleNamespace(**{**vars(SETTINGS), **change}))
    assert reads == []


async def test_reading_ahead_at_startup_logs_its_count(reads, monkeypatch, caplog):
    _runs(monkeypatch, [A1, A2])
    with caplog.at_level(logging.INFO):
        await benchmarks.warm_saved_grades_at_startup(SETTINGS)
    assert reads == [A1, A2]
    assert "saved grades of 2 benchmark version(s) read ahead" in caplog.text


async def test_reading_ahead_at_startup_never_raises_and_logs_the_class_only(monkeypatch, caplog):
    def fails(settings, limit):
        raise RuntimeError("private warehouse text")

    monkeypatch.setattr(benchmarks.store, "list_runs", fails)
    with caplog.at_level(logging.WARNING):
        await benchmarks.warm_saved_grades_at_startup(SETTINGS)
    assert "RuntimeError" in caplog.text and "private warehouse text" not in caplog.text


async def test_reading_ahead_at_startup_stops_at_its_bound(monkeypatch, caplog):
    import threading

    release = threading.Event()
    monkeypatch.setattr(benchmarks, "WARM_TIMEOUT_S", 0.05)
    monkeypatch.setattr(benchmarks, "warm_saved_grades", lambda settings: release.wait(5) or 0)
    try:
        with caplog.at_level(logging.WARNING):
            await benchmarks.warm_saved_grades_at_startup(SETTINGS)
    finally:
        release.set()
    assert "TimeoutError" in caplog.text


async def test_the_startup_task_is_kept_until_it_ends(monkeypatch):
    import asyncio

    ran = []

    async def warm(settings=None):
        ran.append(1)

    monkeypatch.setattr(benchmarks, "warm_saved_grades_at_startup", warm)
    benchmarks.start_warm_saved_grades()
    assert len(benchmarks._warm_background) == 1
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert ran == [1] and not benchmarks._warm_background
