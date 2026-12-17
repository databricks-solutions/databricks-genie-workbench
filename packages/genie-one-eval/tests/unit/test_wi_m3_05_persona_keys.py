"""WI-M3-05 and AC-WI-M3-21.6 at 5.2, step 2 (uc 1.41): a persona's scores and diagnoses are its own.

scores key on (run, question, repeat, check, persona) and diagnoses on (run, question, persona), so a persona's row
never overwrites the base's row for the same question, repeat and check. A null persona (a row from before 5.2) is
base's, so a base write updates it rather than adding a second row. Synthetic data only.
"""

from datetime import datetime, timezone

from genie_one_eval.contracts.score import Score
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import DIAGNOSES, SCORES
from genie_one_eval.store.fake import FakeSqlEngine

RUN = "00000000-0000-4000-8000-0000000000c3"
CATALOG, SCHEMA = "main", "genie_one_eval"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)


def _store():
    engine = FakeSqlEngine()
    ensure_tables(engine, CATALOG, SCHEMA)
    return Store(engine, CATALOG, SCHEMA), engine


def _score(persona, outcome):
    return Score(run_id=RUN, question_id="q-synthetic-1", repeat=1, check_id="rows_match", outcome=outcome,
                 grader_ref="exact.rows_match@1", persona=persona)


def _rows(engine, store, table, column="persona"):
    return {r[column]: r for r in engine.tables[store.full(table)].rows if r["run_id"] == RUN}


def test_uc_1_41_a_persona_score_does_not_overwrite_the_base_score_of_the_same_repeat_and_check():
    store, engine = _store()
    store.upsert_scores([_score(None, "pass")])          # the base verdict, as grade writes it
    store.upsert_scores([_score("analyst", "fail")])     # the persona's, same question, repeat and check
    rows = _rows(engine, store, SCORES)
    assert set(rows) == {"base", "analyst"}
    assert (rows["base"]["outcome"], rows["analyst"]["outcome"]) == ("pass", "fail")


def test_uc_1_41_a_legacy_null_persona_score_is_base_and_a_base_write_updates_it():
    store, engine = _store()
    store.merge(SCORES, [{**store._score_row(_score(None, "pass")), "persona": None}])  # a row from before 5.2
    store.upsert_scores([_score(None, "fail")])
    rows = [r for r in engine.tables[store.full(SCORES)].rows if r["run_id"] == RUN]
    assert len(rows) == 1 and rows[0]["outcome"] == "fail"


def test_uc_1_41_a_persona_diagnosis_does_not_overwrite_the_base_diagnosis_of_the_question():
    from genie_one_eval.contracts.diagnosis import Diagnosis

    def diagnosis(persona, category):
        return Diagnosis.model_validate({
            "run_id": RUN, "question_id": "q-synthetic-1", "step": 2, "category": category,
            "owner_role": "curator", "asset_ref": None, "reason": "A synthetic reason.", "confidence": "exact",
            "provisional": True, "inconsistent": False, "secondary": []}).as_persona(persona)

    store, engine = _store()
    store.upsert_diagnoses([diagnosis(None, "missing_context")])
    store.upsert_diagnoses([diagnosis("analyst", "wrong_query_in_agent")])
    rows = _rows(engine, store, DIAGNOSES)
    assert set(rows) == {"base", "analyst"}
    assert rows["base"]["category"] == "missing_context"
    assert rows["analyst"]["category"] == "wrong_query_in_agent"
