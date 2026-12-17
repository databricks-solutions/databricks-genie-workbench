"""PF3b: a benchmark version's records are read from MLflow once per process (benchmarks.version_records).

A version's dataset (``<catalog>.<schema>.benchmark_<key>__b<N>``) is written once and never merged into, edited or
deleted (mlflow_uc.write_benchmark; benchmarks.write_version refuses other records for a written version; the curated
store refuses ``version_written_once``): an edit writes version N+1, a new name. So the name, which carries the version
number, names one set of records for good, and the raw records are kept by it. Only a read that found records is kept
(a version not written yet is read again), never a failure. Every per-caller rule still runs on each request after it:
the owner check, the corrections, whose grade is the caller's. Nothing kept is a caller's view.
"""

from __future__ import annotations

import copy

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import rig  # noqa: F401 - rig is a fixture
from backend.tests.test_pf3_benchmark_reads_round_trips import (AUTHORED, AUTHORED_ITEMS, GENERATED, GENERATED_ITEMS,
                                                                 OWNER, _name, _record, world)  # noqa: F401 - fixture
from genie_one_eval.datasets import mlflow_uc


@pytest.fixture
def reads(world, monkeypatch):  # noqa: F811
    """Each MLflow read of a version's records, by dataset name."""
    sent: list[str] = []
    held = world.datasets.by_name

    def benchmark_records(name, timings=None):
        sent.append(name)
        if timings is not None:
            timings.update(get_dataset=0.25, to_df=0.5)
        return copy.deepcopy(held.get(name))

    monkeypatch.setattr(mlflow_uc, "benchmark_records", benchmark_records)
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    return sent


def _items(world, path, headers=MEMBER):  # noqa: F811
    response = world.get(path, headers=headers)
    assert response.status_code == 200, response.text
    return response.json()


def test_pf3b_a_second_read_of_a_version_sends_no_mlflow_read(world, reads):  # noqa: F811
    first = _items(world, AUTHORED_ITEMS)
    assert _items(world, AUTHORED_ITEMS) == first
    assert reads == [_name(AUTHORED, 1)]


def test_pf3b_another_version_is_read(world, reads):  # noqa: F811
    world.datasets.by_name[_name(AUTHORED, 2)] = [_record("q-2", "How many orders shipped?")]
    _items(world, AUTHORED_ITEMS)
    assert [i["question_id"] for i in _items(world, f"/benchmarks/{AUTHORED}/versions/2/items")] == ["q-2"]
    assert reads == [_name(AUTHORED, 1), _name(AUTHORED, 2)]


def test_pf3b_a_version_not_written_yet_is_read_again(world, reads):  # noqa: F811
    path = f"/benchmarks/{AUTHORED}/versions/2/items"
    assert world.get(path, headers=MEMBER).status_code == 404
    world.datasets.by_name[_name(AUTHORED, 2)] = [_record("q-2", "How many orders shipped?")]
    assert [i["question_id"] for i in _items(world, path)] == ["q-2"]
    assert reads == [_name(AUTHORED, 2), _name(AUTHORED, 2)]


def test_pf3b_a_failed_read_is_never_kept(world, reads, monkeypatch):  # noqa: F811
    def fails(name, timings=None):
        reads.append(name)
        raise RuntimeError("upstream")

    monkeypatch.setattr(mlflow_uc, "benchmark_records", fails)
    assert world.get(AUTHORED_ITEMS, headers=MEMBER).status_code == 502
    monkeypatch.setattr(mlflow_uc, "benchmark_records", lambda name, timings=None: reads.append(name) or copy.deepcopy(
        world.datasets.by_name.get(name)))
    _items(world, AUTHORED_ITEMS)
    assert reads == [_name(AUTHORED, 1), _name(AUTHORED, 1)]


def test_pf3b_the_owner_check_and_the_callers_grade_still_run_on_every_read(world, reads, monkeypatch):  # noqa: F811
    owned = _items(world, GENERATED_ITEMS, OWNER)
    assert world.get(GENERATED_ITEMS, headers=MEMBER).status_code == 403  # the kept records never pass the check
    assert _items(world, GENERATED_ITEMS, OWNER) == owned
    assert _items(world, AUTHORED_ITEMS)[0]["graded_by_you"] is True
    monkeypatch.setattr(live, "principal_id", lambda token: "43")
    assert _items(world, AUTHORED_ITEMS)[0]["graded_by_you"] is False
    assert reads == [_name(GENERATED, 1), _name(AUTHORED, 1)]


def test_pf3b_what_is_kept_is_the_raw_records_never_a_callers_view(world, reads):  # noqa: F811
    """The kept value is the dataset's records as MLflow gave them: no correction, no grade for anyone, and a caller's
    copy changed in place never changes it."""
    _items(world, GENERATED_ITEMS, OWNER)
    _items(world, AUTHORED_ITEMS)
    settings = load_settings()
    for key in (GENERATED, AUTHORED):
        got = benchmarks.version_records(settings, key, 1)
        assert got == world.datasets.by_name[_name(key, 1)]
        got[0]["inputs"]["question"] = "changed by a caller"
        assert benchmarks.version_records(settings, key, 1) == world.datasets.by_name[_name(key, 1)]
    assert reads == [_name(GENERATED, 1), _name(AUTHORED, 1)]


# --- the timing line (systematic debugging, phase 1.4) and the /versions probe -------------------------------------------


def test_pf3b_each_records_read_logs_one_timing_line_with_no_name(world, reads, caplog):  # noqa: F811
    """One INFO line per read: the version number, whether the process had the records, and each MLflow stage's time;
    never the benchmark's key, its dataset's name, a catalog or schema, or a record's value."""
    caplog.set_level("INFO", logger=benchmarks.logger.name)
    _items(world, AUTHORED_ITEMS)
    _items(world, AUTHORED_ITEMS)
    lines = [r.getMessage() for r in caplog.records if r.name == benchmarks.logger.name and "records" in r.getMessage()]
    assert lines == ["Genie One Eval: benchmark version 1 records read (get_dataset 0.250s, to_df 0.500s)",
                     "Genie One Eval: benchmark version 1 records hit (get_dataset -, to_df -)"]
    for line in lines:
        for secret in (AUTHORED, "finance", "main.", "genie_one_eval.", "net revenue", "q-1", "42"):
            assert secret not in line, line


def test_pf3b_a_version_the_process_read_needs_no_existence_read(world, reads, monkeypatch):  # noqa: F811
    """The /versions probe asks MLflow only about a version the process doesn't hold (here, the next one)."""
    asked: list[str] = []
    monkeypatch.setattr(mlflow_uc, "benchmark_exists", lambda name: asked.append(name) or name in world.datasets.by_name)
    _items(world, AUTHORED_ITEMS)
    with world.warehouse.lock:
        world.warehouse.db.execute("UPDATE benchmarks SET latest_version = NULL WHERE benchmark_id = :b",
                                   {"b": AUTHORED})
        world.warehouse.db.commit()
    versions = world.get(f"/benchmarks/{AUTHORED}/versions", headers=MEMBER)
    assert [v["version"] for v in versions.json()] == [1]
    assert asked == [_name(AUTHORED, 2)]
