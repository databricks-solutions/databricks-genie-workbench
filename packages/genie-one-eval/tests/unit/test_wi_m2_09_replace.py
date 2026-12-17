"""A re-grade replaces the run's diagnoses, recommendations and
``recommendation`` scores, each in one run-scoped MERGE; the schema guard allows that one shape.

Synthetic data and the recorded fixtures only.
"""

import json

import pytest
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.score import Score
from genie_one_eval.pipeline import run_phase
from genie_one_eval.recommend import firewall
from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.sql import SqlError

from .test_s004_wiring import RUN_1, RUN_2
from .test_s005_wiring import _known_miss
from .test_wi_m1_08_job_phases import _config, _start, _workspace


def _rows(w, table, run_id=RUN_1):
    return [r for r in w.engine.table(table).rows if r["run_id"] == run_id]


def _graded(w=None):
    w = w or _workspace()
    config = _config()
    s = _start(w, run_id=RUN_1, config=config)
    _known_miss(w, s.target)
    for phase in ("prepare", "ask", "grade"):
        run_phase(phase, RUN_1, config, s)
    return w, config, s


def _diagnosis(run_id=RUN_1, qid="q13") -> Diagnosis:
    return Diagnosis(run_id=run_id, question_id=qid, step=4, category="wrong_query_in_agent", owner_role="agent_author",
                     asset_ref=None, reason="A synthetic reason.", confidence="exact", provisional=True,
                     inconsistent=False, secondary=[])


# --- the two transitions ---------------------------------------------------------------------------


def test_wi_m2_09_a_regrade_that_turns_the_miss_into_a_pass_leaves_no_diagnosis_or_recommendation(monkeypatch):
    import genie_one_eval.attribution.rules as rules

    w, config, s = _graded()
    assert [r["question_id"] for r in _rows(w, "diagnoses")] == ["q01"] and len(_rows(w, "recommendations")) == 1
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([], {"q01": "no_miss"}))  # the miss is now a pass
    run_phase("grade", RUN_1, config, s)
    assert _rows(w, "diagnoses") == [] and _rows(w, "recommendations") == []
    assert [r for r in _rows(w, "scores") if r["check_id"] == "recommendation"] == []
    assert [r for r in _rows(w, "scores") if r["check_id"] == "rows_match"]  # the other scores stay


def test_wi_m2_09_a_newly_refused_recommendation_drops_the_old_one_and_back_again(monkeypatch):
    w, config, s = _graded()
    (before,) = _rows(w, "recommendations")
    real = firewall.gate
    monkeypatch.setattr(firewall, "gate", lambda text, corpus, **kw: firewall.CORPUS_TEXT)
    run_phase("grade", RUN_1, config, s)
    assert _rows(w, "recommendations") == []
    (leak,) = [r for r in _rows(w, "scores") if r["check_id"] == "recommendation"]
    assert (leak["question_id"], leak["reason"]) == ("q01", "leakage")
    monkeypatch.setattr(firewall, "gate", real)
    run_phase("grade", RUN_1, config, s)  # clean again: the leakage row goes, the recommendation is back
    assert [r for r in _rows(w, "scores") if r["check_id"] == "recommendation"] == []
    assert [r["recommendation_id"] for r in _rows(w, "recommendations")] == [before["recommendation_id"]]


def test_wi_m2_09_a_regrade_touches_no_other_runs_rows(monkeypatch):
    import genie_one_eval.attribution.rules as rules

    w, config, s = _graded()
    other = _diagnosis(RUN_2)
    s.store.replace_diagnoses(RUN_2, [other])
    s.store.replace_recommendation_scores(RUN_2, [Score(run_id=RUN_2, question_id="q13", repeat=0, check_id="recommendation",
                                                        outcome="not_evaluable", reason="leakage")])
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([], {}))
    run_phase("grade", RUN_1, config, s)
    assert _rows(w, "diagnoses") == [] and [r["question_id"] for r in _rows(w, "diagnoses", RUN_2)] == ["q13"]
    assert [r["check_id"] for r in _rows(w, "scores", RUN_2)] == ["recommendation"]


def test_wi_m2_09_the_same_grade_twice_writes_the_same_rows():
    w, config, s = _graded()
    first = {t: sorted(json.dumps(r, sort_keys=True, default=str) for r in _rows(w, t)) for t in ("diagnoses", "recommendations")}
    run_phase("grade", RUN_1, config, s)
    assert {t: sorted(json.dumps(r, sort_keys=True, default=str) for r in _rows(w, t)) for t in first} == first


# --- the writer ----------------------------------------------------------------------------------


def _store():
    engine = FakeSqlEngine()
    store = Store(SchemaGuard(engine, "main", "genie_one_eval"), "main")
    store.ensure_tables()
    return engine, store


def test_wi_m2_09_an_empty_set_is_one_statement_that_still_deletes_the_runs_rows():
    engine, store = _store()
    store.replace_diagnoses(RUN_1, [_diagnosis(), _diagnosis(qid="q01")])
    before = len(engine.statements)
    store.replace_diagnoses(RUN_1, [])
    (sql, params), = engine.statements[before:]
    assert "WHERE 1 = 0" in sql and sql.endswith("WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id THEN DELETE")
    assert {p.name: p.value for p in params}["run_id"] == RUN_1
    assert engine.table("`main`.`genie_one_eval`.`diagnoses`").rows == []


def test_wi_m2_09_a_replace_is_never_batched():
    engine, store = _store()
    many = [_diagnosis(qid=f"q{i:03d}") for i in range(120)]  # past the upsert batch of 50
    before = len(engine.statements)
    store.replace_diagnoses(RUN_1, many)
    assert len(engine.statements) - before == 1
    assert len(engine.table("`main`.`genie_one_eval`.`diagnoses`").rows) == 120


def test_wi_m2_09_the_scores_replace_touches_only_recommendation_rows():
    engine, store = _store()
    store.upsert_scores([Score(run_id=RUN_1, question_id="q13", repeat=1, check_id="rows_match", outcome="pass")])
    store.replace_recommendation_scores(RUN_1, [])
    assert [r["check_id"] for r in engine.table("`main`.`genie_one_eval`.`scores`").rows] == ["rows_match"]


@pytest.mark.parametrize("call", [
    lambda s: s.replace_diagnoses(RUN_1, [_diagnosis(RUN_2)]),
    lambda s: s.replace_recommendation_scores(RUN_1, [Score(run_id=RUN_1, question_id="q13", repeat=1,
                                                            check_id="rows_match", outcome="pass")]),
])
def test_wi_m2_09_a_replace_holding_another_runs_or_checks_row_is_refused_before_any_statement(call):
    engine, store = _store()
    before = len(engine.statements)
    with pytest.raises(ValueError):
        call(store)
    assert len(engine.statements) == before


def test_wi_m2_09_only_the_three_tables_are_replaced():
    from genie_one_eval.store.ddl import TABLES

    _, store = _store()
    observations = next(t for t in TABLES if t.name == "observations")
    with pytest.raises(ValueError, match="observations"):
        store.replace_for_run(observations, RUN_1, [])


# --- the guard -------------------------------------------------------------------------------------

OURS = "`main`.`genie_one_eval`"
BODY = (f"MERGE INTO {OURS}.`{{table}}` AS t USING (SELECT * FROM VALUES (:r0_run_id) AS v(`run_id`)) AS s "
        "ON t.`run_id` = s.`run_id` WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
RUN_TAIL = " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id THEN DELETE"
CHECK_TAIL = " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id AND t.`check_id` = 'recommendation' THEN DELETE"


@pytest.mark.parametrize("sql", [
    BODY.format(table="diagnoses") + RUN_TAIL,
    BODY.format(table="recommendations") + RUN_TAIL,
    BODY.format(table="scores") + CHECK_TAIL,
])
def test_wi_m2_09_the_guard_allows_the_replace_on_the_three_tables(sql):
    assert _refusal(sql) is None


def _refusal(sql: str) -> str | None:
    """The guard's refusal of ``sql``, or None when it is allowed."""
    try:
        SchemaGuard(FakeSqlEngine(), "main", "genie_one_eval").check(sql)
    except OutsideSchemaError as exc:
        return str(exc)
    return None


def test_wi_m2_09_the_store_emits_exactly_the_shapes_the_guard_allows():
    """The writer's own replace statements, each run through the guard on its own."""
    engine = FakeSqlEngine()
    store = Store(engine, "main")  # unguarded here, so every statement the writer emits is recorded
    store.ensure_tables()
    store.replace_diagnoses(RUN_1, [_diagnosis()])
    store.replace_recommendations(RUN_1, [])
    store.replace_recommendation_scores(RUN_1, [Score(run_id=RUN_1, question_id="q13", repeat=0,
                                                      check_id="recommendation", outcome="not_evaluable", reason="leakage")])
    emitted = [sql for sql, _ in engine.statements if "NOT MATCHED BY SOURCE" in sql]
    assert len(emitted) == 3
    assert [_refusal(sql) for sql in emitted] == [None, None, None]


@pytest.mark.parametrize("sql", [
    f"DELETE FROM {OURS}.`diagnoses` WHERE `run_id` = :run_id",  # a bare DELETE
    BODY.format(table="diagnoses").replace("WHEN MATCHED THEN UPDATE SET *", "WHEN MATCHED THEN DELETE"),
    BODY.format(table="diagnoses") + " WHEN MATCHED THEN DELETE",
    BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE THEN DELETE",  # unscoped
    BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE AND t.`question_id` = :run_id THEN DELETE",
    BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = 'r' THEN DELETE",  # not the param
    BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :other THEN DELETE",
    BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id OR 1 = 1 THEN DELETE",
    BODY.format(table="diagnoses") + CHECK_TAIL,  # the scores clause on another table
    BODY.format(table="scores") + RUN_TAIL,  # scores without the check_id term
    BODY.format(table="observations") + RUN_TAIL,  # another of our tables
    BODY.format(table="runs") + RUN_TAIL,
    BODY.format(table="diagnoses").replace(OURS, "`main`.`finance`") + RUN_TAIL,  # another schema
    BODY.format(table="diagnoses") + RUN_TAIL + " WHEN NOT MATCHED BY SOURCE THEN DELETE",  # a second clause
])
def test_wi_m2_09_the_guard_refuses_every_other_delete(sql):
    with pytest.raises(OutsideSchemaError):
        SchemaGuard(FakeSqlEngine(), "main", "genie_one_eval").check(sql)


def test_wi_m2_09_the_fake_warehouse_refuses_a_delete_outside_the_clause():
    engine, _ = _store()
    with pytest.raises(SqlError):
        engine.execute(BODY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE THEN DELETE")
