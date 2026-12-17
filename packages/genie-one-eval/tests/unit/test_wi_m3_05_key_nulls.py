"""WI-M3-05 at 5.2, uc 1.40: observations' persona key, and a null persona read as base.

Rows written before 5.2 have persona null. The writer's MERGE matches a null key column the table names in key_nulls
as that value (coalesce(persona, 'base')), so a base ask over a legacy row updates it instead of adding a second
row. A persona's row stays its own. Synthetic data only.
"""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS
from genie_one_eval.store.fake import FakeSqlEngine

RUN = "00000000-0000-4000-8000-0000000000b2"
CATALOG, SCHEMA = "main", "genie_one_eval"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)


def _store():
    engine = FakeSqlEngine()
    ensure_tables(engine, CATALOG, SCHEMA)
    return Store(engine, CATALOG, SCHEMA), engine


def _obs(persona, status="completed", run_as=None):
    return Observation(run_id=RUN, question_id="q-synthetic-1", repeat=1, identity="app", status=status,
                       final_answer="answer", asked_at=NOW, completed_at=NOW, polls=1, persona=persona, run_as=run_as)


def _rows(store, engine):
    return [r for r in engine.tables[store.full(OBSERVATIONS)].rows if r["run_id"] == RUN]


def test_uc_1_40_a_base_ask_over_a_legacy_null_persona_row_updates_it_and_adds_nothing():
    store, engine = _store()
    # a row as or wrote it: no persona (null)
    store.merge(OBSERVATIONS, [{"run_id": RUN, "question_id": "q-synthetic-1", "repeat": 1, "status": "completed",
                                "latency_ms": None, "observation": "{}", "created_at": NOW,
                                "persona": None, "run_as": None}])
    store.upsert_observation(_obs("base"))
    rows = _rows(store, engine)
    assert len(rows) == 1, "a null persona must match base, not add a second row"
    assert rows[0]["persona"] == "base"


def test_uc_1_40_a_persona_row_never_overwrites_the_base_row_of_the_same_question_and_repeat():
    store, engine = _store()
    store.upsert_observation(_obs("base"))
    store.upsert_observation(_obs("analyst", status="error", run_as="g-analyst"))
    rows = {r["persona"]: r for r in _rows(store, engine)}
    assert set(rows) == {"base", "analyst"}
    assert rows["base"]["status"] == "completed" and rows["analyst"]["status"] == "error"


def test_uc_1_40_a_null_persona_is_not_read_as_a_persona_of_its_own():
    store, engine = _store()
    store.merge(OBSERVATIONS, [{"run_id": RUN, "question_id": "q-synthetic-1", "repeat": 1, "status": "completed",
                                "latency_ms": None, "observation": "{}", "created_at": NOW,
                                "persona": None, "run_as": None}])
    store.upsert_observation(_obs("analyst", status="error", run_as="g-analyst"))
    rows = {r["persona"]: r for r in _rows(store, engine)}
    assert set(rows) == {None, "analyst"}  # the legacy null row stays base's; the persona adds its own row
