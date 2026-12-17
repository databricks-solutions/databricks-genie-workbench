"""CV1 problem A: the progress counts judge a conversation's repeat by its turns, as publish does (rules/asks.py).
Before the fix ask_counts read plain asks only, so a run of only a conversation item showed "0 of 2 asks" and the
stop title "every ask failed". Synthetic data only; the in-memory warehouse runs the SQL."""

import pytest

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import CATALOG, SCHEMA, FakeWarehouse

RUN = "run-synthetic-cv1-asks"
SETTINGS = EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA, job_id=None, warehouse_id=None)
OBS = '{"identity": "app"}'


@pytest.fixture
def warehouse(monkeypatch):
    fake = FakeWarehouse()
    fake.create_job_tables()
    monkeypatch.setattr(store, "execute", fake)
    return fake


def _row(warehouse, question_id, repeat, status, turn=None, persona=None):
    warehouse.insert("observations", run_id=RUN, question_id=question_id, repeat=repeat, status=status, latency_ms=1,
                     observation=OBS, created_at="2026-12-10T09:00:00+00:00", persona=persona, turn=turn)


def test_cv1_a_conversation_only_run_counts_each_repeat_once_by_its_turns(warehouse):
    # two repeats of one conversation; each repeat's turn 1 errored and turn 2 answered: both are answered asks
    for repeat in (1, 2):
        _row(warehouse, "c-only", repeat, "error", turn=1)
        _row(warehouse, "c-only", repeat, "completed", turn=2)
    assert store.ask_counts(SETTINGS, RUN) == (2, 0)


def test_cv1_a_conversation_repeat_with_no_answered_turn_is_a_failed_ask(warehouse):
    _row(warehouse, "c-only", 1, "error", turn=1)
    _row(warehouse, "c-only", 2, "completed", turn=1)
    assert store.ask_counts(SETTINGS, RUN) == (2, 1)


def test_cv1_plain_asks_and_a_conversation_count_together(warehouse):
    _row(warehouse, "q13", 1, "completed")
    _row(warehouse, "q13", 2, "error")
    _row(warehouse, "c-only", 1, "completed", turn=1)
    _row(warehouse, "c-only", 1, "completed", turn=2)
    assert store.ask_counts(SETTINGS, RUN) == (3, 1)
