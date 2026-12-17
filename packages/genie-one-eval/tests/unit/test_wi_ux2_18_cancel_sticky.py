"""WI-UX2-18, the engine's part of AC-WI-UX2-18.7: once the router has marked a run
cancelled, the job's own status writes leave it cancelled (uc 1.19)."""

from __future__ import annotations

import pytest

from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine

RUN = "-".join(("7" * 8, "7" * 4, "4777", "8777", "7" * 12))


@pytest.fixture
def store():
    s = Store(FakeSqlEngine(), "main", "genie_one_eval")
    s.ensure_tables()
    s.create_run(run_id=RUN, question_set_ref="main.genie_one_eval.dataset_x",
                 triggered_by="eval-runner", eval_identity="app", repeats=2, status="running")
    return s


def _row(store) -> dict:
    (row,) = store.executor.table("runs").rows
    return row


def test_wi_ux2_18_a_status_write_leaves_a_cancelled_run_cancelled(store):
    store.update_run(RUN, status="cancelled", error="cancel: someone")

    store.update_run(RUN, status="failed", error="task stopped", phase="publish")

    row = _row(store)
    assert (row["status"], row["error"], row["phase"]) == ("cancelled", "cancel: someone", None)


def test_wi_ux2_18_a_status_write_still_lands_on_a_live_run(store):
    store.update_run(RUN, status="succeeded", phase="publish")

    assert (_row(store)["status"], _row(store)["phase"]) == ("succeeded", "publish")


def test_wi_ux2_18_a_write_without_status_still_lands_on_a_cancelled_run(store):
    store.update_run(RUN, status="cancelled")

    store.update_run(RUN, phase="publish")

    assert (_row(store)["status"], _row(store)["phase"]) == ("cancelled", "publish")


def test_wi_ux2_18_only_a_status_write_carries_the_cancelled_guard(store):
    store.update_run(RUN, phase="grade")
    store.update_run(RUN, status="partial")

    (plain, _), (guarded, _) = store.executor.statements[-2:]
    assert "<> 'cancelled'" not in plain
    assert guarded.endswith("WHERE `run_id` = :run_id AND `status` <> 'cancelled'")
