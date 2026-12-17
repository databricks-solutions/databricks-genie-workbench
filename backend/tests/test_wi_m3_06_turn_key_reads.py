""" uc 1.50: every backend read of the observations table keeps plain asks only. A scripted turn
(turn 1 or more) is never a question's repeat, so each query carries the plain-ask predicate on the rows it reads. The
SQL of each reader is captured and checked; no query runs. Synthetic data only.
"""

import pytest

from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import CATALOG, SCHEMA, FakeWarehouse

RUN = "run-synthetic-f100"
SETTINGS = EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA, job_id=None, warehouse_id=None)

READERS = {
    "observation_facts": lambda: store.observation_facts(SETTINGS, RUN),
    "handoff_facts": lambda: store.handoff_facts(SETTINGS, [RUN]),
    "observations": lambda: store.observations(SETTINGS, RUN),
    "cited": lambda: store.cited(SETTINGS, RUN),
    "ask_counts": lambda: store.ask_counts(SETTINGS, RUN),
    "recent_asks": lambda: store.recent_asks(SETTINGS, RUN, 5),
    "question_observations": lambda: store.question_observations(SETTINGS, RUN, "q-synthetic-1"),
    "answer_traces": lambda: store.answer_traces(SETTINGS, RUN),
    "domain_pages": lambda: scopes._domain_pages(SETTINGS, "domain-synthetic", None, 5),
}


@pytest.fixture
def captured(monkeypatch):
    sql: list[str] = []
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, text, params: sql.append(text) or [])
    monkeypatch.setattr(scopes, "_domain_scope_ids", lambda settings, key: ["scope-synthetic"])
    return sql


# CV1 (problem A): ask_counts counts an ask as one (question, repeat, persona) unit, so a conversation's repeat (its turns)
# is one ask (rules/asks.py). It is the one reader that reads turns, and it groups them by that unit.
UNIT_READERS = {"ask_counts"}


@pytest.mark.parametrize("reader", sorted(READERS))
def test_wi_m3_06_turn_key_reads_every_observation_query_keeps_plain_asks_only(captured, reader):
    READERS[reader]()
    observation_reads = [text for text in captured if SETTINGS.table("observations") in text]
    assert observation_reads, f"{reader}: reads the observations table"
    for text in observation_reads:
        if reader in UNIT_READERS:
            assert "GROUP BY question_id, repeat" in text, f"{reader}: counts asks by unit, not by row"
            continue
        assert store.plain_ask("o") in text or store.plain_ask() in text, f"{reader}: no plain-ask predicate"


def test_wi_m3_06_turn_key_a_question_reads_its_plain_asks_and_never_a_scripted_turn(monkeypatch):
    """The reads run on the in-memory warehouse: a row from before the turn column (null) and a turn-0 row are plain
    asks; the scripted turns of the same question and repeat are not read as repeats."""
    warehouse = FakeWarehouse()
    warehouse.create_job_tables()
    monkeypatch.setattr(store, "execute", warehouse)
    obs = '{"identity": "app"}'
    for repeat, turn, status in ((1, None, "completed"), (2, 0, "completed"), (1, 1, "error"), (1, 2, "completed")):
        warehouse.insert("observations", run_id=RUN, question_id="q-synthetic-1", repeat=repeat, status=status,
                         latency_ms=1, observation=obs, created_at="2026-12-03T09:00:00+00:00", persona=None,
                         turn=turn)
    assert [r["repeat"] for r in store.question_observations(SETTINGS, RUN, "q-synthetic-1")] == [1, 2]
    assert store.ask_counts(SETTINGS, RUN) == (2, 0)  # the errored turn is no failed repeat
    assert len(store.observation_facts(SETTINGS, RUN)) == 2
