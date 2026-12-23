"""(the pre-walk review's 2.15): a question open never re-reads what can't have changed.

- A benchmark version's saved grades are read once per version ref (its records are written once), in a bounded cache.
- The run's verdicts list reads each answer's verdict from MLflow once per (trace, person) within a short window, and a
  verdict the person records forgets that answer's, so a verdict just given is never read stale. Bounded too.

Fakes only."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_live_ask as live

RUN = "run-1"
ANSWERS = [("q-1", 1, "tr-1"), ("q-2", 1, "tr-2")]


@pytest.fixture(autouse=True)
def _fresh():
    benchmarks.clear_saved_grades_cache()
    read_cache.clear_all()  # the version records the saved grades share with the items
    live.clear_verdict_cache()
    yield
    benchmarks.clear_saved_grades_cache()
    read_cache.clear_all()
    live.clear_verdict_cache()


def test_m24i_a_versions_saved_grades_are_read_once_per_version(monkeypatch):
    reads: list[str] = []
    monkeypatch.setattr(benchmarks, "benchmark_parts", lambda ref: ("finance_checks", 1))
    monkeypatch.setattr(benchmarks, "valid_key", lambda key: True)
    monkeypatch.setattr(benchmarks, "_row", lambda settings, key: {"benchmark_id": key})
    monkeypatch.setattr(benchmarks.mlflow_uc, "benchmark_records", lambda ref, timings=None: reads.append(ref) or [])
    for _ in range(3):
        benchmarks.saved_grades(SimpleNamespace(), "c.s.benchmark_finance_checks__b1")
    benchmarks.saved_grades(SimpleNamespace(), "c.s.benchmark_finance_checks__b2")
    assert reads == ["c.s.benchmark_finance_checks__b1", "c.s.benchmark_finance_checks__b2"]
    assert benchmarks.SAVED_GRADES_CACHE_MAX >= 1


def _list(principal="42"):
    return live.read_run_verdicts(RUN, principal=principal, run_config_of=lambda run_id: {"schema_version": 1},
                                  run_answers=lambda run_id: ANSWERS, can_view_run=lambda run_id: True)


def test_m24i_the_run_verdicts_are_read_once_and_a_recorded_verdict_is_read_again(monkeypatch):
    reads: list[tuple[str, str]] = []

    def current(*, trace_id, source_id):
        reads.append((trace_id, source_id))
        return SimpleNamespace(verdict="right", assessment_id=None)

    monkeypatch.setattr(live, "_current_default", current)
    assert [v["verdict"] for v in _list()["verdicts"]] == ["right", "right"]
    _list()
    assert sorted(reads) == [("tr-1", "42"), ("tr-2", "42")]  # the second open read nothing
    _list("43")  # another person's verdicts are their own reads
    assert len(reads) == 4
    live.forget_verdict("tr-1", "42")  # what record_verdict does once it writes
    _list()
    assert reads[-1] == ("tr-1", "42") and len(reads) == 5
    assert live.VERDICT_CACHE_MAX >= 1
