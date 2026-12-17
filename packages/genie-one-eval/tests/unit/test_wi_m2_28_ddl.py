"""WI-M2-28 AC-WI-M2-28.1: ensure_tables evolves an schema to uc/genie_one_eval.yaml@1.2."""

import re
from dataclasses import replace
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.score import Score
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS, QUESTIONS, RUNS, SCORES, TABLES
from genie_one_eval.store.fake import FakeSqlEngine

UC_CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "uc" / "genie_one_eval.yaml"
DESTRUCTIVE = re.compile(r"\b(DROP|RENAME|TRUNCATE|DELETE|REPLACE)\b|\bALTER\s+COLUMN\b|\bALTER\s+TABLE\b(?!.*\bADD COLUMNS\b)", re.I)
SCHEMA = "`main`.`genie_one_eval`"
M1_SCORES = replace(SCORES, columns=tuple(c for c in SCORES.columns if c.name not in ("trace_id", "persona", "turn")))
M1_TABLES = (RUNS, QUESTIONS, OBSERVATIONS, M1_SCORES)


def _strip_literals(sql):
    return re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)


def _m1_schema() -> FakeSqlEngine:
    """The schema an deploy left: the 4 tables, scores without trace_id, one score."""
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval", M1_TABLES)
    m1 = Store(engine, "main", "genie_one_eval")
    m1.merge(M1_SCORES, [{**Score(run_id="r1", question_id="q1", repeat=0, check_id="rows_match", outcome="pass").model_dump(),
                          "evidence_json": "{}"}])
    engine.statements.clear()
    return engine


@pytest.mark.skipif(not UC_CONTRACT.is_file(), reason="contract files are not in this checkout")
def test_wi_m2_28_ensure_tables_adds_the_m2_tables_and_scores_trace_id_to_an_m1_schema():
    contract = {t["name"]: t for t in load_yaml(UC_CONTRACT)["tables"]}
    engine = _m1_schema()
    assert f"{SCHEMA}.`diagnoses`" not in engine.tables

    # uc 1.41; uc 1.56: scores.turn
    assert ensure_tables(engine, "main", "genie_one_eval") == ["scores.trace_id", "scores.persona", "scores.turn"]

    for name in ("diagnoses", "recommendations"):
        cols = engine.table(name).columns
        assert [(c.name, c.type, c.nullable) for c in cols] == [
            (c["name"], c["type"], c["nullable"]) for c in contract[name]["columns"]
        ]
        assert list(next(t for t in TABLES if t.name == name).primary_key) == contract[name]["primary_key"]
    scores = engine.table("scores")
    assert [c.name for c in scores.columns] == [c["name"] for c in contract["scores"]["columns"]]
    assert (scores.columns[-1].name, scores.columns[-1].nullable) == ("turn", True)  # appended, nullable (uc 1.56)
    assert (scores.columns[-2].name, scores.columns[-2].nullable) == ("persona", True)  # uc 1.41
    assert (scores.columns[-3].name, scores.columns[-3].nullable) == ("trace_id", True)
    # The row is kept; its trace_id and persona read as null (the fake doesn't backfill the new keys).
    assert [(r["check_id"], r["outcome"], r.get("trace_id"), r.get("persona")) for r in scores.rows] == [
        ("rows_match", "pass", None, None)]
    assert not any(DESTRUCTIVE.search(_strip_literals(s)) for s, _ in engine.statements)


def test_wi_m2_28_ensure_tables_a_second_run_changes_nothing():
    engine = _m1_schema()
    ensure_tables(engine, "main", "genie_one_eval")
    after_first, count = engine.snapshot(), len(engine.statements)

    assert ensure_tables(engine, "main", "genie_one_eval") == []
    second = [s for s, _ in engine.statements[count:]]
    assert engine.snapshot() == after_first
    assert all(s.startswith(("CREATE SCHEMA IF NOT EXISTS", "CREATE VOLUME IF NOT EXISTS",
                             "CREATE TABLE IF NOT EXISTS", "DESCRIBE TABLE")) for s in second)
    assert not any(DESTRUCTIVE.search(_strip_literals(s)) for s, _ in engine.statements)


def test_wi_m2_28_observation_trace_fields_are_nullable_json_with_no_ddl():
    # trace_id and trace_status live in the Observation JSON (observations.observation), not as
    # columns, so no DDL adds them; they default to null.
    assert {"trace_id", "trace_status"}.isdisjoint(c.name for c in OBSERVATIONS.columns)
    for name in ("trace_id", "trace_status"):
        field = Observation.model_fields[name]
        assert field.default is None and not field.is_required()
