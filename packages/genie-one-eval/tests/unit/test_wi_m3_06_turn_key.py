"""WI-M3-06, uc 1.50: a scripted turn is never a question's repeat. The observations key carries turn with
key_nulls turn "0", so a plain ask re-written updates its own row and a turn is its own row; the base readers
(``StoreReader.observations``, the headline's input) return plain asks only, and ``scripted_turns`` returns the turns.
Synthetic data only.
"""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS
from genie_one_eval.store.fake import FakeSqlEngine

RUN = "00000000-0000-4000-8000-0000000000f6"
CATALOG, SCHEMA = "main", "genie_one_eval"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)


def _store():
    engine = FakeSqlEngine()
    ensure_tables(engine, CATALOG, SCHEMA)
    return Store(engine, CATALOG, SCHEMA), engine


def _obs(turn=None, repeat=1):
    return Observation(run_id=RUN, question_id="q-synthetic-1", repeat=repeat, identity="app", status="completed",
                       final_answer="answer", asked_at=NOW, completed_at=NOW, polls=1, persona="base", turn=turn,
                       session_id=None if turn is None else "s-synthetic-1")


def _rows(store, engine):
    return [r for r in engine.tables[store.full(OBSERVATIONS)].rows if r["run_id"] == RUN]


def test_wi_m3_06_turn_key_a_plain_ask_rewritten_updates_its_own_row_and_a_turn_is_its_own_row():
    store, engine = _store()
    store.upsert_observation(_obs())
    store.upsert_observation(_obs())  # the same plain ask again: one row, as before the turn key
    assert len(_rows(store, engine)) == 1
    store.upsert_observation(_obs(turn=1))  # a turn of a scripted conversation on the same repeat: its own row
    assert len(_rows(store, engine)) == 2


def test_wi_m3_06_turn_key_each_turn_of_a_session_is_its_own_row_and_a_rewrite_updates_it():
    store, engine = _store()
    for turn in (1, 2, 3):
        store.upsert_observation(_obs(turn=turn))
    store.upsert_observation(_obs(turn=2))
    assert sorted(int(r["turn"]) for r in _rows(store, engine)) == [1, 2, 3]


def test_wi_m3_06_turn_key_a_row_written_before_the_turn_column_reads_as_a_plain_ask():
    # A row from before the turn key has a null turn: a plain ask re-written now matches it (key_nulls turn "0").
    store, engine = _store()
    store.upsert_observation(_obs())
    for row in _rows(store, engine):
        row["turn"] = None
    store.upsert_observation(_obs())
    assert len(_rows(store, engine)) == 1


def test_wi_m3_06_turn_key_base_readers_read_plain_asks_and_never_a_scripted_turn_as_a_repeat():
    store, _ = _store()
    store.upsert_observation(_obs())  # the question's one plain repeat
    store.upsert_observation(_obs(turn=1))  # a scripted conversation's turns, on the same question and repeat
    store.upsert_observation(_obs(turn=2))
    plain = store.observations(RUN)
    assert [(o.repeat, o.turn) for o in plain] == [(1, None)]  # one repeat, not three: the headline counts one
    assert [o.turn for o in store.scripted_turns(RUN)] == [1, 2]
