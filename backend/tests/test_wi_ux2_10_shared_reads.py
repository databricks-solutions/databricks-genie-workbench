"""A screen's endpoints start at once and several of them read
the same statement (a run's row, its scores, its fixes). On dev's warehouse every statement
waits its turn, so an identical read already running is shared rather than run again. Never a
write, never across a write the app made, and each caller gets its own copy of the rows.
"""

from __future__ import annotations

import threading
import time

import pytest

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

def _settings(warehouse_id: str) -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=None, warehouse_id=warehouse_id)


SETTINGS = _settings("w")
READ = "SELECT run_id FROM `c`.`s`.runs WHERE run_id = :run_id"


class Warehouse:
    """A stand-in for _execute: each statement takes `delay` seconds and is counted."""

    def __init__(self, delay: float = 0.2):
        self.delay, self.calls, self.lock = delay, [], threading.Lock()
        self.fail: Exception | None = None

    def __call__(self, settings, sql, params=None):
        with self.lock:
            self.calls.append((sql, dict(params or {})))
            n = len(self.calls)
        time.sleep(self.delay)
        if self.fail is not None:
            raise self.fail
        return [{"run_id": (params or {}).get("run_id"), "n": n}]


@pytest.fixture
def wh(monkeypatch):
    warehouse = Warehouse()
    monkeypatch.setattr(store, "_execute", warehouse)
    return warehouse


def _at_once(*calls):
    out: list = [None] * len(calls)

    def run(i, call):
        try:
            out[i] = call()
        except Exception as exc:  # noqa: BLE001 - the test reads it
            out[i] = exc

    threads = [threading.Thread(target=run, args=(i, c)) for i, c in enumerate(calls)]
    for t in threads:
        t.start()
        time.sleep(0.02)
    for t in threads:
        t.join()
    return out


def test_wi_ux2_10_an_identical_read_already_running_is_shared(wh):
    a, b = _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}),
                    lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}))

    assert len(wh.calls) == 1
    assert a == b == [{"run_id": "r1", "n": 1}]


def test_wi_ux2_10_each_caller_gets_its_own_rows(wh):
    a, b = _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}),
                    lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}))

    a[0]["run_id"] = "changed"
    a.append({})
    assert b == [{"run_id": "r1", "n": 1}]


def test_wi_ux2_10_a_read_that_ended_is_never_reused(wh):
    store.execute(SETTINGS, READ, {"run_id": "r1"})
    store.execute(SETTINGS, READ, {"run_id": "r1"})

    assert len(wh.calls) == 2


@pytest.mark.parametrize("other", [
    (SETTINGS, READ, {"run_id": "r2"}),
    (SETTINGS, READ.replace("run_id = :run_id", "run_id <> :run_id"), {"run_id": "r1"}),
    (_settings("w2"), READ, {"run_id": "r1"}),
])
def test_wi_ux2_10_only_the_same_statement_params_and_warehouse_share(wh, other):
    _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}), lambda: store.execute(*other))

    assert len(wh.calls) == 2


def test_wi_ux2_10_a_write_is_never_shared(wh):
    write = "INSERT INTO `c`.`s`.baselines (run_id) VALUES (:run_id)"
    _at_once(lambda: store.execute(SETTINGS, write, {"run_id": "r1"}),
             lambda: store.execute(SETTINGS, write, {"run_id": "r1"}))

    assert len(wh.calls) == 2


def test_wi_ux2_10_a_read_after_a_write_never_joins_one_from_before_it(wh):
    write = "INSERT INTO `c`.`s`.baselines (run_id) VALUES (:run_id)"
    wh.delay = 0.3
    before, _, after = _at_once(
        lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}),
        lambda: store.execute(SETTINGS, write, {"run_id": "r1"}),
        lambda: (time.sleep(0.05), store.execute(SETTINGS, READ, {"run_id": "r1"}))[1])

    assert [sql for sql, _ in wh.calls].count(READ) == 2
    assert before != after


def test_wi_ux2_10_a_read_started_while_a_write_runs_never_joins_one_from_before_it(wh):
    write = "UPDATE `c`.`s`.runs SET status = 'cancelled' WHERE run_id = :run_id"
    wh.delay = 0.3
    _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}),
             lambda: store.execute(SETTINGS, write, {"run_id": "r1"}),
             lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}))

    assert [sql for sql, _ in wh.calls].count(READ) == 2


def test_wi_ux2_10_a_shared_read_that_fails_fails_every_caller(wh):
    wh.fail = store.StatementError("FAILED: no warehouse")
    a, b = _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}),
                    lambda: store.execute(SETTINGS, READ, {"run_id": "r1"}))

    assert len(wh.calls) == 1
    assert isinstance(a, store.StatementError) and isinstance(b, store.StatementError)
    wh.fail = None
    assert store.execute(SETTINGS, READ, {"run_id": "r1"}) == [{"run_id": "r1", "n": 2}]


def test_wi_ux2_10_a_read_with_a_param_that_cant_key_runs_alone(wh):
    _at_once(lambda: store.execute(SETTINGS, READ, {"run_id": ["r1"]}),
             lambda: store.execute(SETTINGS, READ, {"run_id": ["r1"]}))

    assert len(wh.calls) == 2
